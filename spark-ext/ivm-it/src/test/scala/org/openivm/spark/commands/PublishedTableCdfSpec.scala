package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Files, Paths}
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.actions.{CommitInfo, RemoveFile}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshTypeCode
}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBConf, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.{Millis, Seconds, Span}

class PublishedTableCdfSpec extends IvmParitySpecBase("published-table") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )
  private def head(table: String): Snapshot = DeltaTableVersion.registeredDeltaLogOption(spark, table).get.update()
  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
  private def guard(table: String): String = { val s = head(table); s"${s.metadata.id}@${s.version}" }
  private def publish(name: String, table: String, query: String, options: String = ""): String =
    s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('openivm.publish.table'='$table'$options) REFRESH POLICY INCREMENTAL STRICT AS $query"
  private def adopt(name: String, table: String, query: String): String =
    publish(name, table, query, s",'openivm.publish.takeover'='${guard(table)}'")

  it("checks the stored feature level before CREATE, REFRESH or publication, but permits DROP") {
    val src       = "pub_feature_src"
    val mv        = "pub_feature_mv"
    val out       = "pub_feature_out"
    val key       = MaterializedViewLifecycle.FeatureLevelKey
    val supported = MaterializedViewLifecycle.FeatureLevel
    sql(s"CREATE TABLE $src(k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(s"CREATE TABLE $out USING DELTA AS SELECT k FROM $src")
    val body = s"SELECT k FROM $src"
    val ddl  = adopt(mv, out, body)
    val cine = ddl.replace("CREATE MATERIALIZED VIEW", "CREATE MATERIALIZED VIEW IF NOT EXISTS")
    sql(ddl)
    meta(mv).properties(key) shouldBe supported.toString
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(mv)
    meta(mv).properties(key) shouldBe supported.toString
    assertMvCorrect(out, body)

    val recorded = meta(mv)
    MvCatalog.updateProperties(spark, recorded.name, recorded.properties - key)
    sql(cine).head().getAs[String]("outcome") shouldBe "create_already_exists"
    sql(s"INSERT INTO $src VALUES (3)")
    refreshMv(mv)
    assertMvCorrect(out, body)

    val newer = meta(mv)
    MvCatalog.updateProperties(spark, newer.name, newer.properties + (key -> (supported + 1).toString))
    val before = (meta(mv), mvDataVersion(mv), head(out).version)
    def refuse(action: => Any): Unit = {
      val error = intercept[IllegalStateException](action)
      error.getMessage should include(s"requires OpenIVM feature level ${supported + 1}")
      error.getMessage should include("Use the newer OpenIVM JAR, or DROP and CREATE")
      (meta(mv), mvDataVersion(mv), head(out).version) shouldBe before
    }
    Seq(mv, s"${spark.catalog.currentDatabase}.$mv").foreach { name =>
      refuse(sql(cine.replace(s"EXISTS $mv ", s"EXISTS $name ")).collect())
    }
    sql(s"INSERT INTO $src VALUES (4)")
    refuse(sql(cine).collect())
    refuse(refreshMv(mv))
    refuse(PublishedTable.publish(spark, newer.name, None, "future-feature-level", rebuild = false))
    sql(s"DROP MATERIALIZED VIEW $mv")
    MvCatalog.lookupReadOnly(spark, newer.name) shouldBe None
  }

  it("checks a qualified stored feature level before a bare-name warm CREATE") {
    val source    = "pub_feature_qualified_src"
    val bare      = "pub_feature_qualified_mv"
    val qualified = s"${spark.catalog.currentDatabase}.$bare"
    val body      = s"SELECT k FROM $source"
    sql(s"CREATE TABLE $source(k INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $qualified REFRESH POLICY INCREMENTAL STRICT AS $body")
    val stored = meta(qualified)
    stored.name.database shouldBe Some(spark.catalog.currentDatabase)
    val newer = MaterializedViewLifecycle.FeatureLevel + 1
    MvCatalog.updateProperties(
      spark,
      stored.name,
      stored.properties + (MaterializedViewLifecycle.FeatureLevelKey -> newer.toString)
    )
    val before = (meta(qualified), mvDataVersion(qualified))
    val error = intercept[IllegalStateException] {
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $bare REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    }
    error.getMessage should include(s"requires OpenIVM feature level $newer")
    (meta(qualified), mvDataVersion(qualified)) shouldBe before
  }

  Seq("append", "copy", "dv").foreach { layout =>
    it(s"#829 proves $layout publication and downstream readers across VACUUM") {
      val input  = s"pub829_${layout}_src"
      val view   = s"pub829_${layout}_mv"
      val out    = s"pub829_${layout}_out"
      val query  = s"SELECT k FROM $input"
      val legacy = layout == "copy"
      sql(s"CREATE TABLE $input(k INT) USING DELTA")
      sql(s"INSERT INTO $input VALUES (1),(1),(2),(3)")
      sql(
        publish(
          view,
          out,
          query,
          s",'delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='${layout == "dv"}'" +
            (if (layout == "append") ",'delta.checkpointInterval'='1'" else "")
        )
      )
      val readers = Seq("log", "cdf").map { mode =>
        val reader = s"${view}_$mode"
        sql(
          s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS " +
            s"SELECT k FROM $out WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')"
        )
        reader
      }
      val before = head(out)
      if (layout == "copy") before.numOfFiles shouldBe 1L
      val other = spark.newSession()
      other.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
      val target = s"delta.`${before.deltaLog.dataPath}`"
      if (layout == "append") sql(s"INSERT INTO $input VALUES (4),(4)")
      else sql(s"UPDATE $input SET k=4 WHERE k=2")
      def race(): Unit = CommandConcurrencyInjection.withPublicationPoint { committed =>
        if (!committed) {
          other.sql(s"VACUUM $target RETAIN 168 HOURS").collect()
          head(out).version shouldBe before.version + 2L
        } else if (legacy) throw new IllegalStateException("old publisher stopped after committing")
      }(refreshMv(view))
      if (legacy) {
        intercept[IllegalStateException](race()).getMessage should include("old publisher stopped after committing")
      } else race()
      val actual = head(out)
      actual.version shouldBe before.version + 3L
      actual.metadata.configuration("openivm.publication.commit") shouldBe (before.version + 1L).toString
      assertMvCorrect(out, query)
      val actions = sql(s"SELECT k,_change_type FROM table_changes('$out',${actual.version},${actual.version})")
      val expected = layout match {
        case "append" => "(4,'insert'),(4,'insert')"
        // Without DVs, the copied file contributes both images of its unchanged rows.
        case "copy" =>
          "(1,'delete'),(1,'delete'),(2,'delete'),(3,'delete')," +
            "(1,'insert'),(1,'insert'),(3,'insert'),(4,'insert')"
        case _ => "(2,'delete'),(4,'insert')"
      }
      val feed = sql(s"SELECT * FROM VALUES $expected AS t(k,_change_type)")
      actions.exceptAll(feed).count() shouldBe 0L
      feed.exceptAll(actions).count() shouldBe 0L
      readers.foreach { reader =>
        refreshMv(reader)
        assertMvCorrect(reader, query)
      }
      val ready = if (layout == "append") {
        actual.deltaLog.checkpoint(actual)
        refreshMv(view)
        val renewed = head(out)
        renewed.version shouldBe actual.version + 1L
        renewed.metadata.configuration("openivm.publication.commit") shouldBe renewed.version.toString
        renewed.allFiles.collect().toSet shouldBe actual.allFiles.collect().toSet
        renewed.deltaLog.checkpoint(renewed)
        val fs = renewed.deltaLog.logPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
        (0L until actual.version).foreach { version =>
          fs.delete(new Path(renewed.deltaLog.logPath, f"$version%020d.json"), false) shouldBe true
        }
        DeltaLog.clearCache()
        renewed
      } else actual
      sql(s"INSERT INTO $input VALUES (5)")
      refreshMv(view)
      head(out).version shouldBe ready.version + 1L
      assertMvCorrect(out, query)
      readers.foreach { reader =>
        refreshMv(reader)
        assertMvCorrect(reader, query)
      }
    }
  }

  it("#829 refuses to adopt a displaced publication with a foreign write in its suffix") {
    val input = "pub829_foreign_src"
    val view  = "pub829_foreign_mv"
    val out   = "pub829_foreign_out"
    sql(s"CREATE TABLE $input(k INT) USING DELTA")
    sql(s"INSERT INTO $input VALUES (1)")
    sql(publish(view, out, s"SELECT k FROM $input"))
    val before = head(out)
    val target = s"delta.`${before.deltaLog.dataPath}`"
    val other  = spark.newSession()
    other.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
    sql(s"INSERT INTO $input VALUES (2)")
    intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withPublicationPoint { committed =>
        if (!committed) other.sql(s"VACUUM $target RETAIN 168 HOURS").collect()
        else other.sql(s"INSERT INTO $target VALUES (99)").collect()
      }(refreshMv(view))
    }.getMessage should include("Publication version changed during commit")
    val foreign = head(out)
    foreign.version shouldBe before.version + 4L
    intercept[IllegalArgumentException](refreshMv(view)).getMessage should include("changed outside OpenIVM")
    head(out).version shouldBe foreign.version
    assertMvCorrect(out, "SELECT * FROM VALUES (1),(2),(99) AS t(k)")
  }

  Seq("backing", "public").foreach { side =>
    it(s"recovers when skipped $side maintenance history expires independently") {
      val view   = s"pubret_${side}_mv"
      val out    = s"pubret_${side}_copy"
      val source = s"pubret_${side}_src"
      val query  = s"SELECT k FROM $source"
      sql(s"CREATE TABLE $source(k INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1),(1),(2)")
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
          s"('openivm.publish.table'='$out','openivm.publish.replace'='true'," +
          s"'delta.enableChangeDataFeed'='true') AS $query"
      )
      val first   = head(out)
      val backing = DeltaLog.forTable(spark, new Path(meta(view).location))
      sql(s"VACUUM delta.`${backing.dataPath}` RETAIN 168 HOURS")
      sql(s"VACUUM $out RETAIN 168 HOURS")
      val maintained = head(out)
      refreshMv(view)
      head(out).version shouldBe maintained.version
      sql(s"INSERT INTO $source VALUES (3),(3)")
      intercept[IllegalStateException] {
        CommandConcurrencyInjection.withPublicationPoint(committed =>
          if (!committed) throw new IllegalStateException("stop before retention cleanup")
        )(refreshMv(view))
      }.getMessage should include("stop before retention cleanup")
      head(out).version shouldBe maintained.version
      val current = if (side == "backing") backing.update() else head(out)
      current.deltaLog.checkpoint(current)
      val fs = current.deltaLog.logPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
      (0L until current.version).foreach { version =>
        fs.delete(new Path(current.deltaLog.logPath, f"$version%020d.json"), false) shouldBe true
      }
      DeltaLog.clearCache()
      refreshMv(view)
      val published = head(out)
      published.metadata.id shouldBe first.metadata.id
      published.metadata.configuration("openivm.publication.version") shouldBe backing.update().version.toString
      published.metadata.configuration("openivm.publication.commit") shouldBe published.version.toString
      assertMvCorrect(out, query)
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", published.version)
        .load(published.deltaLog.dataPath.toString)
        .select("k", "_change_type")
      val expected = spark.sql("SELECT * FROM VALUES (3, 'insert'), (3, 'insert') AS t(k, _change_type)")
      changes.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(changes).count() shouldBe 0L
    }
  }

  it("advances maintenance receipts before the configured retention expires") {
    val view = "pubage_mv"
    val out  = "pubage_copy"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='$out', " +
        "'delta.logRetentionDuration'='interval 1 day'," +
        "'delta.deletedFileRetentionDuration'='interval 1 day') AS SELECT 1 AS k"
    )
    val backing = DeltaLog.forTable(spark, new Path(meta(view).location))
    val before  = head(out)
    Seq(backing.update(), before).foreach { snapshot =>
      val fs = snapshot.deltaLog.logPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
      (0L to snapshot.version).foreach { version =>
        fs.setTimes(
          new Path(snapshot.deltaLog.logPath, f"$version%020d.json"),
          System.currentTimeMillis() - TimeUnit.HOURS.toMillis(18),
          -1L
        )
      }
    }
    sql(s"VACUUM delta.`${backing.dataPath}` RETAIN 168 HOURS")
    sql(s"VACUUM $out RETAIN 168 HOURS")
    val maintained = head(out)
    refreshMv(view)
    val advanced = head(out)
    advanced.version shouldBe maintained.version + 1L
    advanced.metadata.configuration("openivm.publication.version") shouldBe backing.update().version.toString
    advanced.metadata.configuration("openivm.publication.commit") shouldBe advanced.version.toString
    advanced.allFiles.collect().toSet shouldBe maintained.allFiles.collect().toSet
    refreshMv(view)
    head(out).version shouldBe advanced.version
    assertMvCorrect(out, "SELECT 1 AS k")
  }

  it("#777 refuses to reserve a new destination containing a foreign Parquet file") {
    sql("CREATE TABLE pub777_src(k INT) USING DELTA")
    sql("INSERT INTO pub777_src VALUES (1)")
    val out      = "pub777_copy"
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(out)
    val root     = Paths.get(spark.sessionState.catalog.defaultTablePath(id))
    val foreign  = Files.createDirectories(root).resolve("foreign.parquet")
    val contents = Array[Byte](1, 2, 3)
    Files.write(foreign, contents)
    val ddl = publish("pub777_mv", out, "SELECT k FROM pub777_src", ",'openivm.publish.replace'='true'")
    intercept[IllegalArgumentException](sql(ddl)).getMessage should include(
      "Refusing existing publication destination"
    )
    MvCatalog.relationExists(spark, out) shouldBe false
    Files.exists(root.resolve("_delta_log")) shouldBe false
    Files.readAllBytes(foreign).toSeq shouldBe contents.toSeq
  }

  Seq(false, true).foreach { feed =>
    it(s"#830 writes a few hundred changed rows as one file, change feed $feed") {
      val source = s"pub830_${feed}_src"
      val view   = s"pub830_${feed}_mv"
      val out    = s"pub830_${feed}_copy"
      val query  = s"SELECT k, v FROM $source"
      sql(s"CREATE TABLE $source(k INT, v STRING) USING DELTA")
      sql(s"INSERT INTO $source SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(0, 400)")
      sql(publish(view, out, query, if (feed) ",'delta.enableChangeDataFeed'='true'" else ""))
      def added(change: => Unit): Seq[String] = {
        val before = head(out).allFiles.collect().map(_.path).toSet
        change
        refreshMv(view)
        head(out).allFiles.collect().map(_.path).filterNot(before).toSeq
      }
      // Without merging, every partition of the comparison is a file unless the publication sizes its writes.
      val split =
        Map("spark.sql.shuffle.partitions" -> "20", "spark.sql.adaptive.coalescePartitions.enabled" -> "false")
      MvCommandHelper.withSessionConf(spark, split) {
        added(
          sql(s"INSERT INTO $source SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(400, 700)")
        ) should have size 1
        assertMvCorrect(out, query)
        added(sql(s"UPDATE $source SET v = concat(v, 'x') WHERE k < 300")) should have size 1
        assertMvCorrect(out, query)
      }
    }
  }

  it("reserves an empty destination for its registered publisher before staging the first file") {
    sql("CREATE TABLE pub_empty_src USING DELTA AS SELECT 1 AS k")
    val out   = "pub_empty_out"
    val query = "SELECT k FROM pub_empty_src"
    val ddl   = publish("pub_empty_first", out, query).replace("VIEW ", "VIEW IF NOT EXISTS ")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.beforeFirstPublication.withValue(
        Some(() => throw new IllegalStateException("stop before staging"))
      )(sql(ddl))
    }.getMessage should include("stop before staging")
    val registered = meta("pub_empty_first")
    val contender  = "pub_empty_second"
    intercept[IllegalArgumentException](
      sql(publish(contender, out, query, ",'openivm.publish.replace'='true'"))
    ).getMessage should include("Cannot replace another publisher's table")
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(contender)) shouldBe None
    spark.catalog.tableExists(out) shouldBe false
    meta("pub_empty_first") shouldBe registered
    sql(ddl)
    assertMvCorrect(out, query)
  }

  it("refuses a first publication retry after another table claimed the staged folder") {
    sql("CREATE TABLE pub_alias_src USING DELTA AS SELECT 1 AS k")
    val ddl = publish("pub_alias_mv", "pub_alias_out", "SELECT k FROM pub_alias_src")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("first publication interrupted")
      )(sql(ddl))
    }.getMessage should include("first publication interrupted")
    val path =
      spark.sessionState.catalog.defaultTablePath(spark.sessionState.sqlParser.parseTableIdentifier("pub_alias_out"))
    sql(s"CREATE TABLE pub_alias_foreign USING PARQUET LOCATION '$path'")
    val files = spark.table("pub_alias_foreign").inputFiles.toSet
    files should not be empty
    intercept[IllegalArgumentException](sql(ddl)).getMessage should include("Missing publication destination")
    spark.catalog.tableExists("pub_alias_out") shouldBe false
    spark.table("pub_alias_foreign").inputFiles.toSet shouldBe files
  }

  it("requires CREATE to finish an unowned first replacement before REFRESH writes the backing table") {
    val view  = "pub_first_mv"
    val out   = "pub_first_out"
    val query = "SELECT k FROM pub_first_src"
    sql("CREATE TABLE pub_first_src USING DELTA AS SELECT 1 AS k")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false') AS SELECT 9 AS k")
    val ddl = publish(view, out, query, ",'openivm.publish.replace'='true','delta.enableChangeDataFeed'='true'")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    val original = head(out).version
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("first replacement interrupted")
      )(sql(ddl))
    }.getMessage should include("first replacement interrupted")
    val before = meta(view)
    sql("INSERT INTO pub_first_src VALUES (2)")
    intercept[IllegalArgumentException](refreshMv(view)).getMessage should include("retry CREATE")
    meta(view) shouldBe before
    mvDataVersion(view) shouldBe before.lastVersion
    head(out).version shouldBe original
    sql(ddl)
    head(out).metadata.configuration("delta.enableChangeDataFeed") shouldBe "true"
    assertMvCorrect(out, "SELECT 1 AS k")
    refreshMv(view)
    assertMvCorrect(view, query)
    assertMvCorrect(out, query)
  }

  it("#564 keeps idle publications unchanged and only appends the new rows") {
    sql("CREATE TABLE pub564_src(k INT,v STRING) USING DELTA")
    sql("INSERT INTO pub564_src VALUES (1,'a'),(2,NULL)")
    val query = "SELECT k,v FROM pub564_src"
    val out   = "pub564_copy"
    sql(publish("pub564_mv", out, query))
    assertMvCorrect(out, query)
    val start = head(out)
    val files = start.allFiles.collect().toSet
    CommandConcurrencyInjection.withPublicationPoint(_ => fail("Unchanged publication attempted a commit")) {
      (1 to 2).foreach { _ =>
        refreshMv("pub564_mv")
        val idle = head(out)
        idle.version shouldBe start.version
        idle.metadata shouldBe start.metadata
        idle.allFiles.collect().toSet shouldBe files
        assertMvCorrect(out, query)
      }
    }
    sql(s"ALTER TABLE $out SET TBLPROPERTIES ('business.owner'='team')")
    val changedMetadata = head(out)
    refreshMv("pub564_mv")
    head(out).version shouldBe changedMetadata.version + 1L
    head(out).metadata.configuration("business.owner") shouldBe "team"
    assertMvCorrect(out, query)
    spark.catalog.cacheTable(out)
    try {
      assertMvCorrect(out, query)
      sql("INSERT INTO pub564_src VALUES (3,'b')")
      intercept[IllegalStateException] {
        CommandConcurrencyInjection.withPublicationPoint(committed =>
          if (committed) throw new IllegalStateException("stop after the append")
        )(refreshMv("pub564_mv"))
      }.getMessage should include("stop after the append")
      val published = head(out).version
      refreshMv("pub564_mv")
      head(out).version shouldBe published
      assertMvCorrect(out, query)
    } finally spark.catalog.uncacheTable(out)
    val appended = head(out)
    appended.deltaLog
      .getChanges(appended.version, failOnDataLoss = true)
      .next()
      ._2
      .exists(_.isInstanceOf[RemoveFile]) shouldBe false
    assertMvCorrect(out, query)
    sql("UPDATE pub564_src SET v='x' WHERE k=2")
    val profiled = spark.newSession()
    profiled.conf.set("spark.openivm.profile.refresh", "true")
    profiled.sql("REFRESH MATERIALIZED VIEW pub564_mv").collect()
    val steps = profiled.sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getString(1).endsWith("pub564_mv"))
    val names = Set("publish", "publish_read", "publish_write", "publish_commit")
    steps.map(_.getString(4)).toSet should contain allElementsOf names
    def interval(detail: String): (Long, Long) = {
      val fields = detail.split(";").map(_.split("=", 2)).collect { case Array(k, v) => k -> v }.toMap
      fields("status") shouldBe "success"
      val begin = fields("start_monotonic_ns").toLong
      begin -> (begin + fields("duration_ns").toLong)
    }
    val (begin, end) = interval(steps.find(_.getString(4) == "publish").get.getString(6))
    steps.filter(r => names(r.getString(4))).foreach { row =>
      val (start, finish) = interval(row.getString(6))
      start should be >= begin
      finish should be <= end
    }
    assertMvCorrect(out, query)
    sql("DELETE FROM pub564_src WHERE k=3")
    sql("REFRESH MATERIALIZED VIEW pub564_mv FULL")
    assertMvCorrect(out, query)
    head(out).metadata.id shouldBe start.metadata.id
    sql(s"INSERT INTO $out VALUES (99,'foreign')")
    val foreign = head(out)
    intercept[IllegalArgumentException](refreshMv("pub564_mv")).getMessage should include(
      "Published table changed outside OpenIVM"
    )
    head(out).version shouldBe foreign.version
    assertMvCorrect(out, s"$query UNION ALL SELECT 99,'foreign'")
  }

  it(
    "#177 adopts a grouped result without moving or rewriting it, and preserves the table through maintenance and DROP"
  ) {
    val out   = "pub177_prod"
    val view  = "pub177_internal"
    val query = "SELECT k, SUM(v) AS total FROM pub177_src GROUP BY k"
    sql("CREATE TABLE pub177_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub177_src VALUES (1,4),(1,5),(2,3)")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('business.owner'='team') AS $query")
    val start = head(out)
    val files = spark.table(out).inputFiles.toSet
    val ddl   = adopt(view, out, query)
    sql(ddl)
    spark.table(out).inputFiles.toSet shouldBe files
    spark.table(out).columns.toList shouldBe List("k", "total")
    head(out).metadata.configuration("openivm.publication.originalVersion") shouldBe start.version.toString
    val first = guard(out)
    sql(ddl.replace("VIEW ", "VIEW IF NOT EXISTS "))
    guard(out) shouldBe first
    // #727: a STRICT consumer stays idle, then sees inserts, updates, deletes and a full overwrite.
    val reader = "pub727_reader"
    val body   = s"SELECT k, SUM(total) AS amount FROM $out GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS $body")
    def consume(): Unit = {
      refreshMv(reader)
      assertMvCorrect(reader, body)
    }
    val baseline = mvDataVersion(reader)
    refreshMv(view)
    consume()
    mvDataVersion(reader) shouldBe baseline
    sql("INSERT INTO pub177_src VALUES (4,6)")
    refreshMv(view)
    consume()
    sql("INSERT INTO pub177_src VALUES (1,7),(3,8)")
    refreshMv(view)
    meta(view).refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect(out, query)
    consume()
    sql(s"OPTIMIZE $out").collect()
    sql(s"VACUUM $out RETAIN 168 HOURS").collect()
    sql(s"VACUUM delta.`${meta(view).location}` RETAIN 168 HOURS").collect()
    val maintained = head(out)
    CommandConcurrencyInjection.withPublicationPoint(_ => fail("Maintenance-only publication attempted a commit")) {
      refreshMv(view)
    }
    head(out).version shouldBe maintained.version
    assertMvCorrect(out, query)
    consume()
    val backing = DeltaLog.forTable(spark, new Path(meta(view).location)).update()
    backing.deltaLog.checkpoint(backing)
    refreshMv(view)
    val advanced = head(out)
    advanced.version shouldBe maintained.version + 1L
    advanced.metadata.configuration("openivm.publication.version") shouldBe backing.version.toString
    advanced.metadata.configuration("openivm.publication.commit") shouldBe advanced.version.toString
    advanced.allFiles.collect().toSet shouldBe maintained.allFiles.collect().toSet
    consume()
    sql("DELETE FROM pub177_src WHERE k=2")
    refreshMv(view)
    assertMvCorrect(out, query)
    consume()
    sql(s"DROP MATERIALIZED VIEW $view")
    head(out).metadata.id shouldBe start.metadata.id
    head(out).deltaLog.dataPath shouldBe start.deltaLog.dataPath
    head(out).metadata.configuration("business.owner") shouldBe "team"
    assertMvCorrect(out, query)
    sql(s"INSERT OVERWRITE TABLE $out VALUES (5,6L),(5,6L)")
    consume()
  }

  it(
    "#177 refuses duplicate-count drift, stale UUID/version, incompatible schema and implicit takeover without touching the original"
  ) {
    sql("CREATE TABLE pub177_badsrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_badsrc VALUES (1),(1),(2)")
    val out   = "pub177_bad"
    val query = "SELECT k FROM pub177_badsrc"
    spark.sql(s"CREATE TABLE $out(k INT) USING DELTA")
    val stale = adopt("pub177_stale", out, query)
    sql(s"INSERT INTO $out VALUES (1),(2),(2)")
    val original = guard(out)
    Seq(
      stale                                                                         -> "UUID@version",
      publish("pub177_implicit", out, query)                                        -> "without an explicit takeover",
      adopt("pub177_type", out, "SELECT CAST(k AS BIGINT) AS k FROM pub177_badsrc") -> "schema mismatch",
      adopt("pub177_counts", out, query)                                            -> "row parity"
    ).foreach { case (ddl, reason) =>
      intercept[IllegalArgumentException](sql(ddl)).getMessage should include(reason)
      guard(out) shouldBe original
    }
    assertMvCorrect(out, "SELECT * FROM VALUES(1),(2),(2) AS t(k)")
  }

  it("#23 publishes a changed definition from a new generation and keeps the reader identity") {
    val out  = "pub23_copy"
    val view = "pub23_mv"
    sql("CREATE TABLE pub23_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub23_src VALUES (1,1),(2,2)")
    val first = "SELECT k,v FROM pub23_src WHERE k=1"
    val next  = "SELECT k,v FROM pub23_src WHERE k>1"
    sql(publish(view, out, first))
    val before  = head(out)
    val old     = meta(view).properties(MvMetadata.TargetDeltaTableIdKey)
    val replace = publish(view, out, next).replace("CREATE MATERIALIZED", "CREATE OR REPLACE MATERIALIZED")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop handoff")
      )(sql(replace))
    }.getMessage should include("stop handoff")
    head(out).version shouldBe before.version
    assertMvCorrect(out, first)
    val staged = meta(view).properties(MvMetadata.TargetDeltaTableIdKey)
    refusesSecondPublisher("pub23_second", out, next)
    sql(replace)
    meta(view).properties(MvMetadata.TargetDeltaTableIdKey) shouldBe staged
    head(out).metadata.id shouldBe before.metadata.id
    meta(view).properties(MvMetadata.TargetDeltaTableIdKey) should not be old
    assertMvCorrect(out, next)
    sql("INSERT INTO pub23_src VALUES (3,3)")
    refreshMv(view)
    assertMvCorrect(out, next)
  }

  private def refusesSecondPublisher(view: String, out: String, query: String): Unit = {
    val version = head(out).version
    intercept[IllegalArgumentException](
      sql(publish(view, out, query, ",'openivm.publish.replace'='true'"))
    ).getMessage should include("Cannot replace another publisher's table")
    head(out).version shouldBe version
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)) shouldBe None
  }

  it("keeps the table a stopped reclaim declared for its retry, whatever its columns are called") {
    val out     = "pubclaim_out"
    val columns = "k, v, v AS openivm_group_1_0"
    sql("CREATE TABLE pubclaim_src(k INT, v DOUBLE) USING DELTA")
    sql("INSERT INTO pubclaim_src VALUES (1,0.5D),(2,-0.0D)")
    sql(publish("pubclaim_old", out, s"SELECT $columns FROM pubclaim_src WHERE k=1"))
    sql("DROP MATERIALIZED VIEW pubclaim_old")
    val next = s"SELECT $columns FROM pubclaim_src WHERE k>1"
    val reclaim = publish("pubclaim_next", out, next, ",'openivm.publish.replace'='true'")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop reclaim")
      )(sql(reclaim))
    }.getMessage should include("stop reclaim")
    refusesSecondPublisher("pubclaim_second", out, next)
    // An unrelated view that an earlier build registered without its table's ID doesn't keep others from publishing.
    sql("CREATE MATERIALIZED VIEW pubclaim_legacy AS SELECT k FROM pubclaim_src")
    val legacy = meta("pubclaim_legacy")
    MvCatalog.upsert(spark, legacy.copy(properties = legacy.properties - MvMetadata.TargetDeltaTableIdKey))
    sql(reclaim)
    assertMvCorrect(out, next)
  }

  it("#23 moves a stable Delta publication between two named generations and fences the old publisher") {
    val out = "pub23_public"
    sql("CREATE TABLE pub23_switch(k INT) USING DELTA")
    sql("INSERT INTO pub23_switch VALUES (1),(2)")
    val previous = "SELECT k FROM pub23_switch WHERE k=1"
    val next     = "SELECT k FROM pub23_switch WHERE k>1"
    sql(publish("pub23_old", out, previous))
    val owner = head(out).metadata.configuration("openivm.publication.generation")
    val start = head(out).metadata.id
    sql(publish("pub23_new", out, next, s",'openivm.publish.previous'='$owner@${guard(out)}'"))
    head(out).metadata.id shouldBe start
    assertMvCorrect(out, next)
    sql("INSERT INTO pub23_switch VALUES (3)")
    intercept[IllegalArgumentException](refreshMv("pub23_old")).getMessage should include("ownership differs")
    val second = head(out).metadata.configuration("openivm.publication.generation")
    val third  = publish("pub23_third", out, next, s",'openivm.publish.previous'='$second@${guard(out)}'")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop handoff")
      )(sql(third))
    }.getMessage should include("stop handoff")
    sql("DROP MATERIALIZED VIEW pub23_new")
    refusesSecondPublisher("pub23_fourth", out, next)
    sql(third.replace("VIEW ", "VIEW IF NOT EXISTS "))
    sql("DROP MATERIALIZED VIEW pub23_old")
    refreshMv("pub23_third")
    assertMvCorrect(out, next)
  }

  it("#177 conflicts with a path append between the parity proof and the metadata commit") {
    sql("CREATE TABLE pub177_txsrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_txsrc VALUES (1)")
    val query = "SELECT k FROM pub177_txsrc"
    spark.sql(s"CREATE TABLE pub177_tx USING DELTA AS $query")
    val initial = head("pub177_tx")
    val ddl     = adopt("pub177_txmv", "pub177_tx", query)
    val writer  = spark.newSession()
    val error = intercept[Exception] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) {
          writer.sql("SELECT 99 AS k").write.format("delta").mode("append").save(initial.deltaLog.dataPath.toString)
        }
      )(sql(ddl))
    }
    error.getMessage.toLowerCase should include("concurrent")
    val current = head("pub177_tx")
    current.version shouldBe initial.version + 1
    current.metadata.configuration shouldBe initial.metadata.configuration
    assertMvCorrect("pub177_tx", "SELECT * FROM VALUES(1),(99) AS t(k)")
  }

  it("#564 publishes only accepted rows for an input with skipChangeCommits") {
    sql("CREATE TABLE pub564_skip_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub564_skip_src VALUES (1,10),(2,20)")
    val query = "SELECT k,v FROM pub564_skip_src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val hash  = RetypeStopRestart.Hash
    val ddl = publish("pub564_skip_mv", "pub564_skip", query, s",'${MaterializedViewLifecycle.QueryHashKey}'='$hash'")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    sql(ddl)
    sql("UPDATE pub564_skip_src SET v=90 WHERE k=1")
    sql("INSERT INTO pub564_skip_src VALUES (3,30)")
    sql(ddl)
    val receipt = sql(s"REFRESH MATERIALIZED VIEW pub564_skip_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    head("pub564_skip").metadata.configuration("openivm.publication.refreshId") shouldBe receipt.getString(4)
    val accepted = "SELECT * FROM VALUES(1,10),(2,20),(3,30) AS t(k,v)"
    assertMvCorrect("pub564_skip_mv", accepted)
    assertMvCorrect("pub564_skip", accepted)
  }

  it("reconciles missing legacy UTF-8 copies and publishes their actual before images") {
    val out   = "pub_text_out"
    val view  = "pub_text_mv"
    val query = "SELECT k,v FROM pub_text_src"
    sql(s"CREATE TABLE pub_text_src (k INT,v STRING) USING DELTA TBLPROPERTIES ($cdfTblProps)")
    sql("INSERT INTO pub_text_src VALUES (1,CAST(X'80' AS STRING)),(2,'old'),(3,'keep')")
    sql(publish(view, out, query))
    sql(
      s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='false')"
    )
    val start  = head(out)
    val txn    = new OptimisticTransaction(start.deltaLog, None, start)
    val legacy = sql("SELECT * FROM VALUES (1,CAST(X'EFBFBD' AS STRING)),(2,'old'),(3,'keep') AS t(k,v)")
    txn.updateMetadata(
      start.metadata.copy(configuration =
        start.metadata.configuration.updated("openivm.publication.commit", (start.version + 1L).toString)
      )
    )
    txn.commit(PublishedTable.replace(txn, legacy), DeltaOperations.Write(SaveMode.Overwrite))
    sql(s"SELECT hex(CAST(v AS BINARY)) FROM $view WHERE k=1").head().getString(0) shouldBe "80"
    sql(s"SELECT hex(CAST(v AS BINARY)) FROM $out WHERE k=1").head().getString(0) shouldBe "EFBFBD"
    sql("UPDATE pub_text_src SET v='new' WHERE k IN (1,2)")
    refreshMv(view)
    assertMvCorrect(out, query)
    val version = head(out).version
    val actual  = sql(s"SELECT k,hex(CAST(v AS BINARY)),_change_type FROM table_changes('$out',$version,$version)")
    val expected = sql(
      "SELECT * FROM VALUES (1,'EFBFBD','delete'),(2,'6F6C64','delete')," +
        "(1,'6E6577','insert'),(2,'6E6577','insert') AS t(k,v,kind)"
    )
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("rewrites published files with grouping columns disabled") {
    val out   = "pub_nogroup_out"
    val view  = "pub_nogroup_mv"
    val query = "SELECT k FROM pub_nogroup_src"
    sql("CREATE TABLE pub_nogroup_src (k INT) USING DELTA")
    sql("INSERT INTO pub_nogroup_src VALUES (1),(2)")
    // Delta's own DELETE needs the grouping columns to write a deletion vector.
    val settings =
      Map("spark.sql.retainGroupColumns" -> "false", DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "false")
    MvCommandHelper.withSessionConf(spark, settings) {
      sql(publish(view, out, query))
      sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableDeletionVectors'='false')")
      sql("DELETE FROM pub_nogroup_src WHERE k=1")
      refreshMv(view)
    }
    assertMvCorrect(out, query)
  }

  it("reconciles mixed raw and normalized copies after backing maintenance and before a legacy text delete") {
    val out   = "pub_mixed_text_out"
    val view  = "pub_mixed_text_mv"
    val query = "SELECT v FROM pub_mixed_text_src"
    sql(s"CREATE TABLE pub_mixed_text_src (k INT,v STRING) USING DELTA TBLPROPERTIES ($cdfTblProps)")
    sql("INSERT INTO pub_mixed_text_src VALUES (1,CAST(X'80' AS STRING)),(2,CAST(X'80' AS STRING))")
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.maxRecordsPerFile" -> "1")) {
      sql(publish(view, out, query))
    }
    sql(
      s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='false')"
    )
    val start  = head(out)
    val txn    = new OptimisticTransaction(start.deltaLog, None, start)
    val legacy = sql("SELECT * FROM VALUES (CAST(X'80' AS STRING)),(CAST(X'EFBFBD' AS STRING)) AS t(v)")
    txn.updateMetadata(
      start.metadata.copy(configuration =
        start.metadata.configuration.updated("openivm.publication.commit", (start.version + 1L).toString)
      )
    )
    txn.commit(PublishedTable.replace(txn, legacy), DeltaOperations.Write(SaveMode.Overwrite))
    val legacyHead = head(out)
    val backing    = DeltaLog.forTable(spark, new Path(meta(view).location))
    val oldBacking = backing.update()
    sql(s"OPTIMIZE delta.`${meta(view).location}`").collect()
    val compacted = backing.update()
    compacted.version should be > oldBacking.version
    backing.checkpoint(compacted)
    refreshMv(view)
    val maintained = head(out)
    maintained.version shouldBe legacyHead.version + 1L
    maintained.allFiles.collect().toSet shouldBe legacyHead.allFiles.collect().toSet
    maintained.deltaLog.getChanges(maintained.version).next()._2.collectFirst { case info: CommitInfo =>
      info.userMetadata.exists(_.contains(";text=exact-v1"))
    } shouldBe Some(false)
    sql("DELETE FROM pub_mixed_text_src WHERE k=1")
    MvCommandHelper.withSessionConf(spark, Map(DeltaSQLConf.DELTA_USER_METADATA.key -> "run-42"))(refreshMv(view))
    assertMvCorrect(out, query)
    val after = head(out)
    after.metadata.configuration.keySet shouldBe start.metadata.configuration.keySet
    after.deltaLog.getChanges(after.version, failOnDataLoss = true).next()._2.collectFirst { case info: CommitInfo =>
      info.userMetadata.exists(_.endsWith(";text=exact-v1;run-42"))
    } shouldBe Some(true)
    val actual = sql(
      s"SELECT hex(CAST(v AS BINARY)),_change_type FROM table_changes('$out',${after.version},${after.version})"
    )
    val expected = sql("SELECT * FROM VALUES ('EFBFBD','delete') AS t(v,kind)")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("#564 removes only the requested duplicate copies from a DV-enabled published table") {
    sql("CREATE TABLE pub564_dvsrc(k INT, v STRING) USING DELTA")
    sql("INSERT INTO pub564_dvsrc VALUES (1,'x'),(2,'x'),(3,'x'),(4,NULL)")
    val query = "SELECT v FROM pub564_dvsrc"
    spark.sql(
      s"CREATE TABLE pub564_dv USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false','delta.enableDeletionVectors'='true') AS $query"
    )
    val initial = head("pub564_dv")
    initial.allFiles.collect().map(_.numPhysicalRecords).toList shouldBe List(Some(4L))
    sql(adopt("pub564_dvmv", "pub564_dv", query))
    Seq(1, 2).foreach { k =>
      sql(s"DELETE FROM pub564_dvsrc WHERE k=$k")
      refreshMv("pub564_dvmv")
      assertMvCorrect("pub564_dv", query)
      val current = head("pub564_dv")
      withClue(s"delete $k, ${current.metadata.configuration}, ${current.protocol}: ") {
        current.allFiles.collect().flatMap(f => Option(f.deletionVector).map(_.cardinality)).sum shouldBe k.toLong
      }
    }
  }

  private def checkVectorPublication(out: String, query: String, before: Snapshot, changes: String): Snapshot = {
    val after = head(out)
    after.metadata.id shouldBe before.metadata.id
    after.version shouldBe before.version + 1
    assertMvCorrect(out, query)
    val feed     = sql(s"SELECT v,_change_type FROM table_changes('$out',${after.version},${after.version})")
    val expected = sql(s"SELECT * FROM VALUES $changes AS t(v,kind)")
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    val original = before.allFiles.collect().map(_.path).toSet
    after.allFiles.collect().exists(f => original(f.path) && f.deletionVector != null) shouldBe true
    after
  }

  it("#792 publishes only the changed copies into CDF across successive deletion vectors") {
    val out   = "pub792_copies"
    val view  = "pub792_mv"
    val query = "SELECT v FROM pub792_src"
    sql("CREATE TABLE pub792_src(k INT,v STRING) USING DELTA")
    sql("INSERT INTO pub792_src VALUES (1,NULL),(2,NULL),(3,NULL),(4,'old'),(5,'keep')")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true') AS $query")
    sql(adopt(view, out, query))
    val start = head(out)
    sql(
      s"CREATE MATERIALIZED VIEW pub792_skip REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT v FROM $out WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    )
    sql("UPDATE pub792_src SET v='new' WHERE k <= 2")
    refreshMv(view)
    val changes = "(NULL,'delete'),(NULL,'delete'),('new','insert'),('new','insert')"
    val updated = checkVectorPublication(out, query, start, changes)
    sql("DELETE FROM pub792_src WHERE k=4")
    refreshMv(view)
    checkVectorPublication(out, query, updated, "('old','delete')")
    head(out).allFiles.collect().flatMap(f => Option(f.deletionVector).map(_.cardinality)).sum shouldBe 3L
    refreshMv("pub792_skip")
    assertMvCorrect("pub792_skip", s"SELECT v FROM $out VERSION AS OF ${start.version}")
  }

  it("#792 preserves the precommit table and republishes after a plain overwrite with CDF and DVs") {
    val out     = "pub792_retake"
    val query   = "SELECT v FROM pub792_retake_src"
    val foreign = "SELECT * FROM VALUES ('keep'),('other'),('other') AS t(v)"
    sql("CREATE TABLE pub792_retake_src USING DELTA AS SELECT * FROM VALUES ('keep'),(NULL) AS t(v)")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true') AS $foreign")
    val ddl = publish("pub792_owner", out, query, ",'openivm.publish.replace'='true'")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    val start = head(out)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop before publishing vectors")
      )(sql(ddl))
    }.getMessage shouldBe "stop before publishing vectors"
    head(out).version shouldBe start.version
    assertMvCorrect(out, foreign)
    sql(ddl)
    val changes = "('other','delete'),('other','delete'),(NULL,'insert')"
    checkVectorPublication(out, query, start, changes)
    spark.sql(s"INSERT OVERWRITE TABLE $out $foreign")
    val plain = head(out)
    assertMvCorrect(out, foreign)
    refreshMv("pub792_owner")
    checkVectorPublication(out, query, plain, changes)
    head(out).metadata.id shouldBe start.metadata.id
  }

  it("keeps existing plain and clocked STRICT children incremental across publication takeovers") {
    val input = "pub_children_src"
    val out   = "pub_children_out"
    val view  = "pub_children_mv"
    val query = s"SELECT k,v,d FROM $input"
    val hash  = "0123456789abcdef0123456789abcdef"
    sql(s"CREATE TABLE $input(k INT,v INT,d DATE) USING DELTA")
    sql(s"INSERT INTO $input VALUES (1,4,current_date()),(2,5,current_date()),(3,6,current_date())")
    sql(s"CREATE TABLE $out USING DELTA AS $query")
    val original = head(out)
    val readers = Seq("" -> "plain", "WHERE d <= current_date()" -> "clocked").map { case (filter, suffix) =>
      val name = s"pub_children_$suffix"
      val body = s"SELECT k,SUM(v) AS total FROM $out $filter GROUP BY k"
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      name -> body
    }
    def consume(changed: Boolean = true): Unit = readers.foreach { case (name, body) =>
      val before  = mvDataVersion(name)
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
      if (changed) receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      else mvDataVersion(name) shouldBe before
      assertMvCorrect(name, body)
    }
    sql(s"DELETE FROM $input WHERE k=3")
    sql(s"UPDATE $input SET v=9 WHERE k=2")
    sql(publish(view, out, query, ",'openivm.publish.replace'='true'"))
    head(out).metadata.id shouldBe original.metadata.id
    consume()
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.databricks.delta.allowArbitraryProperties.enabled" -> "true")
    )(sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.parquet.vorder.enabled'='true')"))
    sql(s"INSERT INTO $input VALUES (8,11,current_date())")
    refreshMv(view)
    consume()
    sql(s"INSERT OVERWRITE TABLE $out SELECT 99 AS k,99 AS v,current_date() AS d")
    sql(s"INSERT INTO $input VALUES (4,7,current_date())")
    refreshMv(view)
    head(out).metadata.id shouldBe original.metadata.id
    consume()
    sql(s"INSERT OVERWRITE TABLE $out $query")
    refreshMv(view)
    consume(changed = false)
    Seq(false, true).foreach { retake =>
      val prior = head(out).metadata.id
      sql(
        s"CREATE OR REPLACE TABLE $out USING DELTA AS SELECT k,v,current_date() AS d FROM VALUES (98,98),(98,98),(99,99) AS t(k,v)"
      )
      val intermediate = head(out).metadata.id
      intermediate should not be prior
      sql(s"OPTIMIZE $out")
      sql(
        s"CREATE OR REPLACE TABLE $out USING DELTA AS SELECT k,v,current_date() AS d FROM VALUES (97,97),(97,97),(99,99) AS t(k,v)"
      )
      head(out).metadata.id should not be intermediate
      sql(s"OPTIMIZE $out")
      if (retake) {
        sql(s"INSERT INTO $input VALUES (5,8,current_date())")
        refreshMv(view)
      }
      consume()
    }
    sql(s"INSERT INTO $input VALUES (6,9,current_date())")
    refreshMv(view)
    consume()
    Seq("metadata", "history").foreach { gap =>
      if (gap == "metadata") sql(s"ALTER TABLE $out SET TBLPROPERTIES ('business.owner'='changed')")
      else sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql(s"INSERT OVERWRITE TABLE $out SELECT 97 AS k,97 AS v,current_date() AS d")
      if (gap == "history") sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      refreshMv(view)
      readers.foreach { case (name, body) =>
        val before  = meta(name)
        val version = mvDataVersion(name)
        intercept[Exception](refreshMv(name)).getMessage should include(s"REFRESH MATERIALIZED VIEW `$name` FULL")
        meta(name) shouldBe before
        mvDataVersion(name) shouldBe version
        sql(s"REFRESH MATERIALIZED VIEW $name FULL")
        assertMvCorrect(name, body)
      }
      sql(s"INSERT INTO $input VALUES (7,10,current_date())")
      refreshMv(view)
      consume()
    }
  }

  it("replays partial publications beside retained skip-listed inputs without resetting their accepted rows") {
    Seq("log", "cdf").foreach { mode =>
      val input    = s"pub_mixed_${mode}_src"
      val out      = s"pub_mixed_${mode}_out"
      val view     = s"pub_mixed_${mode}_mv"
      val retained = s"pub_mixed_${mode}_retained"
      val accepted = s"pub_mixed_${mode}_accepted"
      val query    = s"SELECT k,v,d FROM $input"
      val hash     = "0123456789abcdef0123456789abcdef"
      sql(s"CREATE TABLE $input(k INT,v INT,d DATE) USING DELTA")
      sql(s"INSERT INTO $input VALUES (1,4,current_date()),(2,5,current_date()),(3,6,current_date())")
      sql(s"CREATE TABLE $retained(k INT,w INT) USING DELTA")
      sql(s"INSERT INTO $retained VALUES (1,10),(2,20),(3,30)")
      sql(s"CREATE TABLE $accepted USING DELTA AS SELECT * FROM $retained")
      sql(publish(view, out, query, ",'openivm.publish.replace'='true'"))
      if (mode == "cdf")
        sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      val readers = Seq("" -> "plain", "WHERE p.d <= current_date()" -> "clocked").map { case (filter, suffix) =>
        val name = s"pub_mixed_${mode}_$suffix"
        def body(left: String, right: String) =
          s"SELECT p.k,SUM(p.v*r.w) AS total FROM $left p JOIN $right r ON p.k=r.k $filter GROUP BY p.k"
        val definition = body(
          s"$out WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')",
          s"$retained WITH ('changeFeedMode'='$mode','skipChangeCommits'='true')"
        )
        sql(
          s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $definition"
        )
        name -> body(out, accepted)
      }
      def consume(changed: Boolean = true, outcome: String = "incremental_executed"): Unit = readers.foreach {
        case (name, expected) =>
          val before  = mvDataVersion(name)
          val receipt = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
          if (changed) receipt.getAs[String]("outcome") shouldBe outcome
          else mvDataVersion(name) shouldBe before
          assertMvCorrect(name, expected)
      }
      sql(s"INSERT INTO $input VALUES (1,7,current_date()),(1,8,current_date())")
      Seq(retained, accepted).foreach(t => sql(s"INSERT INTO $t VALUES (1,11)"))
      refreshMv(view)
      consume()
      sql(s"UPDATE $input SET v=v+2 WHERE k=1")
      sql(s"DELETE FROM $input WHERE k=2")
      sql(s"UPDATE $retained SET w=999 WHERE k=1")
      sql(s"DELETE FROM $retained WHERE k=3")
      refreshMv(view)
      consume()
      sql(s"INSERT OVERWRITE TABLE $out SELECT 99 AS k,99 AS v,current_date() AS d")
      sql(s"INSERT INTO $input VALUES (3,8,current_date())")
      refreshMv(view)
      consume(outcome = "correctness_repair_executed")
      refreshMv(view)
      consume(changed = false)
    }
  }

  it("accepts insert-only publications and skips updates when the destination itself is skip-listed") {
    val db     = "pub767_incoming"
    val out    = s"$db.rows"
    val source = "pub767_source"
    val writer = s"$db.publisher"
    val hash   = "0123456789abcdef0123456789abcdef"
    val date   = "DATE '2000-01-01'"
    val seed   = s"(1,4,$date),(1,4,$date),(2,5,$date)"
    val added  = s"(1,8,$date),(1,8,$date)"
    val query  = s"SELECT k,v,d FROM $source"
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $source (k INT,v INT,d DATE) USING DELTA")
    sql(s"INSERT INTO $source VALUES $seed")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS $query")
    sql(publish(writer, "rows", query, ",'openivm.publish.replace'='true'"))
    val readers = Seq("pub767_plain" -> "", "pub767_clocked" -> " WHERE d < current_date()")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> db)) {
      readers.foreach { case (name, filter) =>
        sql(
          s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS SELECT k,v,d FROM $out$filter"
        )
        DeltaInputs.recordedPolicies(meta(name))(out).skip shouldBe true
      }
    }
    def consume(rows: String, append: Boolean = false): Unit = readers.foreach { case (name, _) =>
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
      if (append) receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(name, s"SELECT k,v,d FROM VALUES $rows AS expected(k,v,d)")
    }
    sql(s"INSERT INTO $source VALUES $added")
    refreshMv(writer)
    consume(s"$seed,$added", append = true)
    sql(s"UPDATE $source SET v=99 WHERE k=1")
    sql(s"INSERT INTO $source VALUES (3,9,$date)")
    val before = head(out).version
    refreshMv(writer)
    head(out).version shouldBe before + 1L
    assertMvCorrect(out, query)
    consume(s"$seed,$added")
    refreshMv(writer)
    consume(s"$seed,$added")
  }

  private val wholePublications = Seq("full", "array", "handoff", "redefined", "reclaimed", "takeover", "repaired")
  (wholePublications :+ "net").foreach { kind =>
    it(s"restarts a skip-listed reader only at a publication that wrote every row again or a foreign one's ($kind)") {
      val (src, out, view) = (s"pubskip_${kind}_src", s"pubskip_${kind}_out", s"pubskip_${kind}_mv")
      val reader           = s"pubskip_${kind}_reader"
      val column           = if (kind == "array") "array(k) AS a" else "k AS a"
      val replace          = ",'openivm.publish.replace'='true'"
      sql(s"CREATE TABLE $src USING DELTA AS SELECT k, $column FROM VALUES (1),(2),(3) AS t(k)")
      def query(filter: String) = s"SELECT k, a FROM $src WHERE $filter"
      kind match {
        case "takeover" => sql(s"CREATE TABLE $out USING DELTA AS SELECT 7 AS k, 7 AS a")
        case "repaired" => sql(publish(view, out, query("k<>3"), replace))
        case _          => sql(publish(view, out, query("k<>3")))
      }
      val files = head(out).numOfFiles
      sql(
        s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT k FROM $out WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      )
      def reads(rows: String): Unit = {
        refreshMv(reader)
        assertMvCorrect(reader, s"SELECT * FROM VALUES $rows AS t(k)")
      }
      kind match {
        case "full" =>
          sql(s"INSERT INTO $src VALUES (4,4)")
          sql(s"REFRESH MATERIALIZED VIEW $view FULL")
          reads("(1),(2),(4)")
        case "array" =>
          sql(s"INSERT INTO $src VALUES (4,array(4))")
          refreshMv(view)
          reads("(1),(2),(4)")
        case "handoff" =>
          val owner = head(out).metadata.configuration("openivm.publication.generation")
          sql(publish(s"${view}_next", out, query("k>1"), s",'openivm.publish.previous'='$owner@${guard(out)}'"))
          reads("(2),(3)")
        case "redefined" =>
          sql(publish(view, out, query("k>1")).replace("CREATE ", "CREATE OR REPLACE "))
          reads("(2),(3)")
        case "reclaimed" =>
          sql(s"DROP MATERIALIZED VIEW $view")
          sql(publish(s"${view}_next", out, query("k>1"), replace))
          reads("(2),(3)")
        case "takeover" =>
          sql(publish(view, out, query("k<>3"), replace))
          reads("(1),(2)")
        case "repaired" =>
          val copy = s"SELECT * FROM VALUES (1,1),(9,9) AS t(k,a)"
          sql(s"CREATE TABLE ${out}_copy USING DELTA AS $copy")
          val original = head(out).version
          val writes = Seq(
            s"INSERT INTO $out VALUES (8,8)",
            s"UPDATE $out SET k=8 WHERE k=1",
            s"DELETE FROM $out WHERE k=1",
            s"DELETE FROM $out",
            s"INSERT OVERWRITE $out $copy",
            s"CREATE OR REPLACE TABLE $out USING DELTA AS $copy",
            s"DELETE FROM $out;CREATE OR REPLACE TABLE $out SHALLOW CLONE ${out}_copy",
            s"RESTORE TABLE $out TO VERSION AS OF $original"
          )
          for ((write, i) <- writes.zipWithIndex; seen <- Seq(false, true)) withClue(s"$write, read before: $seen: ") {
            sql(s"UPDATE $src SET a=${10 * i + 1} WHERE k=1")
            refreshMv(view)
            refreshMv(reader)
            write.split(';').foreach(sql(_))
            if (seen) refreshMv(reader)
            MvCommandHelper.withSessionConf(spark, Map(DeltaSQLConf.DELTA_USER_METADATA.key -> "run-42"))(
              refreshMv(view)
            )
            assertMvCorrect(out, query("k<>3"))
            reads("(1),(2)")
          }
          sql(s"DESCRIBE HISTORY $out").head().getAs[String]("userMetadata") should endWith(";run-42")
        case _ =>
          files shouldBe 1L
          sql(s"UPDATE $src SET k=9 WHERE k=2")
          refreshMv(view)
          assertMvCorrect(out, query("k<>3"))
          reads("(1),(2)")
          sql(s"INSERT INTO $src VALUES (4,4)")
          refreshMv(view)
          reads("(1),(2),(4)")
      }
    }
  }

  it("#177 fences an independent writer before advancing the publisher") {
    sql("CREATE TABLE pub177_racesrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_racesrc VALUES (1)")
    val query = "SELECT k FROM pub177_racesrc"
    spark.sql(s"CREATE TABLE pub177_race USING DELTA AS $query")
    sql(adopt("pub177_racemv", "pub177_race", query))
    val before = meta("pub177_racemv")
    sql("INSERT INTO pub177_racesrc VALUES (2)")
    spark.sql("INSERT INTO pub177_race VALUES (99)")
    intercept[IllegalArgumentException](refreshMv("pub177_racemv")).getMessage should include("outside OpenIVM")
    meta("pub177_racemv") shouldBe before
    assertMvCorrect("pub177_race", "SELECT * FROM VALUES(1),(99) AS t(k)")
  }

  it("#791 reclaims multiple CASCADE-retired publishers after maintenance, with only logical CDF changes") {
    val root    = "pub791_cascade"
    val first   = "pub791_first"
    val second  = "pub791_second"
    val left    = "pub791_left"
    val right   = "pub791_right"
    val replace = ",'openivm.publish.replace'='true'"
    val body    = s"SELECT k,v FROM $root"
    val changed = s"SELECT k,CASE WHEN k=2 THEN v+1 ELSE v END AS v FROM $root"
    sql("CREATE TABLE pub791_src USING DELTA AS SELECT * FROM VALUES (1,10),(2,20),(3,30) AS t(k,v)")
    sql(s"CREATE MATERIALIZED VIEW $root AS SELECT k,v FROM pub791_src")
    sql(publish(first, left, body, replace))
    sql(publish(second, right, body, replace))
    sql(s"ALTER TABLE $right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    val owned = head(right)
    intercept[IllegalArgumentException](sql(publish("pub791_rival", right, body, replace))).getMessage should include(
      "another publisher"
    )
    head(right).version shouldBe owned.version

    sql(s"DROP MATERIALIZED VIEW $root CASCADE").collect().map(_.getString(0).split("\\.").last).toSet shouldBe
      Set(first, second)
    sql(s"OPTIMIZE $right")
    sql(s"VACUUM $right RETAIN 168 HOURS")
    val beforeLeft  = head(left)
    val beforeRight = head(right)
    sql(s"CREATE MATERIALIZED VIEW $root AS SELECT k,v FROM pub791_src")
    intercept[IllegalArgumentException](sql(adopt("pub791_without_optin", right, body))).getMessage should include(
      "original unowned Delta UUID@version"
    )
    head(right).version shouldBe beforeRight.version

    val unreadable = Paths.get(warehouseDir).resolve("_openivm/mvs/pub791_unreadable/rocksdb")
    Files.createDirectories(unreadable)
    try
      MvCommandHelper
        .withSessionConf(spark, Map(OpenIvmRocksDBConf.LockTimeoutKey -> "1s"))(
          intercept[IOException](sql(publish("pub791_unproven", right, body, replace)))
        )
        .getMessage should include("Cannot read MV registration")
    finally { Files.delete(unreadable); Files.delete(unreadable.getParent) }
    head(right).version shouldBe beforeRight.version

    sql(publish(first, left, body, replace))
    sql(publish(second, right, changed, replace))
    head(left).metadata.id shouldBe beforeLeft.metadata.id
    head(left).allFiles.collect().toSet shouldBe beforeLeft.allFiles.collect().toSet
    head(right).metadata.id shouldBe beforeRight.metadata.id
    assertMvCorrect(left, body)
    assertMvCorrect(right, changed)
    val changes = sql(s"SELECT k,v,_change_type FROM table_changes('$right', ${head(right).version})")
    changes.createOrReplaceTempView("pub791_exact_changes")
    assertMvCorrect(
      "pub791_exact_changes",
      "SELECT * FROM VALUES (2,20,'delete'),(2,21,'insert') AS t(k,v,_change_type)"
    )
  }

  it("evolves schema on retired-owner reclaim, preserving exact changes for compatible columns") {
    val input  = "pub_add_src"
    val out    = "pub_add_out"
    val view   = "pub_add_mv"
    val reader = "pub_add_reader"
    def publication =
      DeltaCommitClassifier.marker(sql(s"DESCRIBE HISTORY $out LIMIT 1").head().getAs[String]("userMetadata"))
    val replace = ",'openivm.publish.replace'='true'"
    val hash    = "0123456789abcdef0123456789abcdef"
    sql(s"CREATE TABLE $input USING DELTA AS SELECT * FROM VALUES (1,10),(2,20),(2,20) AS t(k,v)")
    sql(publish(view, out, s"SELECT k,v FROM $input", replace))
    sql(
      s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='false')"
    )
    val body = s"SELECT k,SUM(v) AS total FROM $out GROUP BY k"
    sql(
      s"CREATE MATERIALIZED VIEW $reader TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    sql(s"DROP MATERIALIZED VIEW $view CASCADE")
    val before = head(out)
    Seq("k" -> "v", "k,v AS renamed" -> "renamed", "k,CAST(v AS BIGINT) AS v" -> "BIGINT").zipWithIndex.foreach {
      case ((columns, difference), idx) =>
        val error = intercept[IllegalArgumentException] {
          sql(adopt(s"${view}_bad$idx", out, s"SELECT $columns FROM $input"))
        }
        error.getMessage should include("Publication schema mismatch")
        error.getMessage should include(difference)
    }
    head(out).version shouldBe before.version
    sql(s"UPDATE $input SET v=21 WHERE k=2")
    val next = s"SELECT k,CASE WHEN k=2 THEN v END AS extra,v FROM $input"
    sql(publish(view, out, next, replace))
    val after = head(out)
    after.version shouldBe before.version + 1L
    after.metadata.id shouldBe before.metadata.id
    spark.table(out).schema.fieldNames.toSeq shouldBe Seq("k", "extra", "v")
    after.schema("extra").nullable shouldBe true
    publication shouldBe DeltaSourceChanges.WholePublication
    assertMvCorrect(out, next)
    sql(s"SELECT k,extra,v,_change_type FROM table_changes('$out', ${after.version})")
      .createOrReplaceTempView("pub_add_feed")
    assertMvCorrect(
      "pub_add_feed",
      "SELECT * FROM VALUES (2,NULL,20,'delete'),(2,NULL,20,'delete'),(2,21,21,'insert'),(2,21,21,'insert') AS t(k,extra,v,_change_type)"
    )
    sql(s"REFRESH MATERIALIZED VIEW $reader EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe
      "incremental_executed"
    assertMvCorrect(reader, body)

    sql(s"DROP MATERIALIZED VIEW $view CASCADE")
    val reordered = s"SELECT v,CASE WHEN k=2 THEN v END AS extra,k FROM $input"
    sql(publish(view, out, reordered, replace))
    val layout = head(out)
    layout.metadata.id shouldBe after.metadata.id
    layout.version shouldBe after.version + 1L
    layout.allFiles.collect().toSet shouldBe after.allFiles.collect().toSet
    publication shouldBe DeltaSourceChanges.WholePublication
    spark.table(out).schema.fieldNames.toSeq shouldBe Seq("v", "extra", "k")
    sql(s"SELECT * FROM table_changes('$out', ${layout.version})").count() shouldBe 0L
    assertMvCorrect(out, reordered)
    sql(s"UPDATE $input SET v=11 WHERE k=1")
    refreshMv(view)
    sql(s"REFRESH MATERIALIZED VIEW $reader EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(reader, body)

    sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.dataSkippingStatsColumns'='extra,v','retained.label'='test')")
    sql(s"DROP MATERIALIZED VIEW $view CASCADE")
    val previous = head(out)
    val changed  = s"SELECT k,CAST(v AS BIGINT) AS v FROM $input"
    sql(publish(view, out, changed, replace))
    val replaced = head(out)
    replaced.metadata.id shouldBe previous.metadata.id
    replaced.version shouldBe previous.version + 1L
    replaced.schema.fields.map(f => f.name -> f.dataType.sql).toSeq shouldBe Seq("k" -> "INT", "v" -> "BIGINT")
    replaced.metadata.configuration("delta.dataSkippingStatsColumns") shouldBe "v"
    replaced.metadata.configuration("retained.label") shouldBe "test"
    publication shouldBe DeltaSourceChanges.WholePublication
    assertMvCorrect(out, changed)
  }

  it("keeps a log reader of a published MAP current after the publisher replaced every row") {
    sql("CREATE TABLE pubmap_src USING DELTA AS SELECT 1 AS id, map('a', 1) AS attrs")
    sql(publish("pubmap_mv", "pubmap_out", "SELECT id, attrs FROM pubmap_src").replace("INCREMENTAL STRICT", "FULL"))
    sql("CREATE MATERIALIZED VIEW pubmap_ids AS SELECT id FROM pubmap_out WITH ('changeFeedMode'='log')")
    sql("INSERT OVERWRITE pubmap_src SELECT 2, map('b', 2)")
    refreshMv("pubmap_mv")
    refreshMv("pubmap_ids")
    assertMvCorrect("pubmap_ids", "SELECT 2 AS id")
  }

  Seq(("log", "true"), ("cdf", "true"), ("cdf", "false")).foreach { case (mode, rows) =>
    it(s"keeps a $mode reader current after the files of a whole replacement (rows $rows) expired") {
      val Seq(src, mv, out, ids) = Seq("src", "mv", "out", "ids").map(part => s"pubexp_${mode}_${rows}_$part")
      def ddl(view: String)      = publish(view, out, s"SELECT id FROM $src", ",'openivm.publish.replace'='true'")
      sql(s"CREATE TABLE $src USING DELTA AS SELECT 1 AS id")
      sql(ddl(mv))
      if (mode == "cdf") sql(s"ALTER TABLE $out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(
        s"CREATE MATERIALIZED VIEW $ids REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $out " +
          s"WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')"
      )
      def files() = head(out).allFiles.collect().map(_.path).toSet
      val before  = files()
      sql(s"DROP MATERIALIZED VIEW $mv")
      sql(s"INSERT OVERWRITE $src SELECT 2 WHERE $rows")
      sql(ddl(s"${mv}_2"))
      before.intersect(files()) shouldBe empty
      val root    = Paths.get(head(out).path.getParent.toUri)
      val changes = root.resolve("_change_data")
      Files.exists(changes) shouldBe (mode == "cdf")
      before.foreach(path => Files.delete(root.resolve(path)))
      if (mode == "cdf") org.apache.commons.io.FileUtils.cleanDirectory(changes.toFile)
      refreshMv(ids)
      assertMvCorrect(ids, s"SELECT 2 AS id WHERE $rows")
    }
  }

  it("reclaims a retired publication of an ARRAY column, or refuses it before registering the view") {
    sql("CREATE TABLE pubarr_src USING DELTA AS SELECT 1 AS k, array(1, 2) AS items")
    val query = "SELECT k, items FROM pubarr_src"
    def ddl(view: String): String =
      publish(view, s"${view}_out", query, ",'openivm.publish.replace'='true'").replace("INCREMENTAL STRICT", "FULL")
    val views = Seq("pubarr_plain", "pubarr_feed")
    views.foreach { view =>
      sql(ddl(view))
      sql(s"DROP MATERIALIZED VIEW $view")
    }
    sql("ALTER TABLE pubarr_feed_out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO pubarr_src VALUES (2, array(3))")

    sql(ddl("pubarr_plain"))
    assertMvCorrect("pubarr_plain_out", query)
    val before = head("pubarr_feed_out")
    intercept[IllegalArgumentException](sql(ddl("pubarr_feed"))).getMessage should include("exact publication changes")
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("pubarr_feed")) shouldBe None
    head("pubarr_feed_out").version shouldBe before.version
    sql("ALTER TABLE pubarr_feed_out SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
    sql(ddl("pubarr_feed"))
    assertMvCorrect("pubarr_feed_out", query)
  }

  it("#791 reclaims two publications while another CREATE is opening its first metadata shard") {
    val root    = "pub791_parallel_root"
    val first   = "pub791_parallel_first"
    val second  = "pub791_parallel_second"
    val plain   = "pub791_parallel_plain"
    val left    = "pub791_parallel_left"
    val right   = "pub791_parallel_right"
    val replace = ",'openivm.publish.replace'='true'"
    val body    = "SELECT k FROM pub791_parallel_src"
    sql("CREATE TABLE pub791_parallel_src USING DELTA AS SELECT 1 AS k")
    sql(s"CREATE MATERIALIZED VIEW $root AS $body")
    sql(publish(first, left, s"SELECT k FROM $root", replace))
    sql(publish(second, right, s"SELECT k FROM $root", replace))
    val ids = Seq(left, right).map(head(_).metadata.id)
    sql(s"DROP MATERIALIZED VIEW $root CASCADE")

    val ordinaryOpening  = new CountDownLatch(1)
    val publisherOpens   = new CountDownLatch(2)
    val resumePublishers = new CountDownLatch(1)
    val resumeOrdinary   = new CountDownLatch(1)
    val shardOwners = (for {
      name <- Seq(plain, first, second)
      key  <- Seq(name, s"${spark.catalog.currentDatabase}.$name")
    } yield RocksDBCodec.safePathSegment(key) -> name).toMap
    OpenIvmRocksDBRegistry.setBeforeFirstOpenForTesting { path =>
      shardOwners.get(Paths.get(path).getParent.getFileName.toString).foreach { name =>
        Files.createDirectories(Paths.get(path))
        assert(Files.notExists(Paths.get(path).resolve("CURRENT")))
        if (name == plain) {
          ordinaryOpening.countDown()
          assert(resumeOrdinary.await(120, TimeUnit.SECONDS))
        } else {
          publisherOpens.countDown()
          assert(resumePublishers.await(60, TimeUnit.SECONDS))
        }
      }
    }
    def start(statement: String): FutureTask[Unit] = {
      val task   = new FutureTask[Unit](() => { sql(statement).collect(); () })
      val thread = new Thread(task, "concurrent-publisher-create")
      thread.setDaemon(true)
      thread.start()
      task
    }
    val ordinary = start(s"CREATE MATERIALIZED VIEW $plain AS $body")
    try {
      ordinaryOpening.await(30, TimeUnit.SECONDS) shouldBe true
      val publishers = Seq(start(publish(first, left, body, replace)), start(publish(second, right, body, replace)))
      publisherOpens.await(40, TimeUnit.SECONDS) shouldBe true
      resumePublishers.countDown()
      publishers.foreach(_.get(80, TimeUnit.SECONDS))
      Seq(left, right).map(head(_).metadata.id) shouldBe ids
      resumeOrdinary.countDown()
      ordinary.get(60, TimeUnit.SECONDS)
      assertMvCorrect(plain, body)
    } finally {
      resumePublishers.countDown()
      resumeOrdinary.countDown()
      OpenIvmRocksDBRegistry.setBeforeFirstOpenForTesting(_ => ())
    }
  }

  it("#818 revalidates publication ownership after an unrelated multi-process first open") {
    val multiProcess = OpenIvmRocksDBConf.MultiProcessKey -> "true"
    stopSpark()
    startSpark(extraSparkConf + multiProcess)
    val view    = "pub818_view"
    val out     = "pub818_public"
    val other   = "pub818_other.opening"
    val query   = "SELECT k FROM default.pub818_src"
    val replace = ",'openivm.publish.replace'='true'"
    val ddl     = publish(view, out, query, replace)
    val changed = query + " WHERE k > 1"
    sql("CREATE TABLE pub818_src(k INT) USING DELTA")
    sql("INSERT INTO pub818_src VALUES (1),(2),(2)")
    sql(ddl)
    val id = head(out).metadata.id
    sql(s"DROP MATERIALIZED VIEW $view")
    sql("CREATE DATABASE pub818_other")
    val store = Paths.get(warehouseDir, "_openivm", "mvs", RocksDBCodec.safePathSegment(other), "rocksdb")
    Files.createDirectories(store)
    val waits    = OpenIvmMetrics.counter("rocksdb.registry.read.await_first_open")
    val before   = waits.getCount
    val takeOver = new FutureTask[Unit](() => { sql(publish(view, out, changed, replace)).collect(); () })
    val reader   = new Thread(takeOver, "publication-takeover")
    reader.setDaemon(true)
    reader.start()
    try {
      eventually(timeout(Span(20, Seconds)), interval(Span(20, Millis))) {
        if (takeOver.isDone) takeOver.get()
        waits.getCount should be > before
      }
      Files.exists(store.resolve("CURRENT")) shouldBe false
      sql(s"CREATE MATERIALIZED VIEW $other AS $query")
      Files.isRegularFile(store.resolve("CURRENT")) shouldBe true
      takeOver.get(80, TimeUnit.SECONDS)
      head(out).metadata.id shouldBe id
      assertMvCorrect(out, changed)
    } finally {
      if (!takeOver.isDone) takeOver.cancel(true)
      reader.join(TimeUnit.SECONDS.toMillis(10))
      stopSpark()
      startSpark(extraSparkConf)
    }
  }

  Seq("current", "changed", "stopped", "unproven", "absent", "partitioned").foreach { kind =>
    it(s"#834 publishes a view that an older build registered without its publication ($kind)") {
      val (src, out, view) = (s"pub834_${kind}_src", s"pub834_${kind}_out", s"pub834_${kind}_mv")
      val query            = s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"
      val hash             = "0123456789abcdef0123456789abcdef"
      val ddl = publish(
        view,
        out,
        query,
        s",'openivm.publish.replace'='true','${MaterializedViewLifecycle.QueryHashKey}'='$hash'"
      ).replace("VIEW ", "VIEW IF NOT EXISTS ")
        .replace(
          " REFRESH POLICY ",
          if (kind == "partitioned") " PARTITIONED BY (k) REFRESH POLICY " else " REFRESH POLICY "
        )
      sql(s"CREATE TABLE $src(k INT,v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,10),(2,20)")
      if (kind != "absent" && kind != "partitioned") {
        sql(s"CREATE TABLE $out USING DELTA AS SELECT * FROM VALUES (1,10L),(9,90L) AS t(k,total)")
        sql(s"CREATE MATERIALIZED VIEW ${view}_reader REFRESH POLICY INCREMENTAL STRICT AS SELECT k,total FROM $out")
      }
      val existing = DeltaTableVersion.registeredDeltaLogOption(spark, out).map(_.update().metadata.id)
      // An older build stores both properties and publishes nothing.
      val declared = "'openivm.publish.[a-z]+'='[^']+',".r
      sql(declared.replaceAllIn(ddl, ""))
      val old = meta(view)
      if (kind == "partitioned")
        DeltaTableVersion.requireSnapshot(spark, old.location).metadata.partitionColumns shouldBe Seq("k")
      // The oldest builds recorded no SQL settings either.
      val settings = if (kind == "stopped" || kind == "unproven") Nil else WindowPartitionKeys.SettingsKeys
      def declare(): Unit = MvCatalog.updateProperties(
        spark,
        old.name,
        meta(view).properties -- settings ++ Map("openivm.publish.table" -> out, "openivm.publish.replace" -> "true")
      )
      if (Set("changed", "stopped", "unproven")(kind)) sql(s"INSERT INTO $src VALUES (2,5),(3,30)")
      if (kind != "unproven") declare()
      if (kind == "stopped" || kind == "unproven")
        intercept[RuntimeException](
          CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stop"))(
            RefreshMaterializedViewCommand(old.name, onCompleted = Some(_ => ())).run(spark)
          )
        ).getMessage should include("stop")
      if (kind == "unproven") declare()

      val probe = s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$hash'"
      sql(probe).head().getAs[String]("reason") shouldBe "public_relation_missing"
      val stored = DeltaTableVersion.requireSnapshot(spark, old.location).version
      intercept[IllegalArgumentException](refreshMv(view)).getMessage should include(
        "repeat its original CREATE MATERIALIZED VIEW IF NOT EXISTS"
      )
      DeltaTableVersion.requireSnapshot(spark, old.location).version shouldBe stored
      if (kind == "unproven") {
        intercept[IllegalStateException](sql(ddl)).getMessage should include("SET REFRESH POLICY FULL")
        Seq("FULL", "INCREMENTAL STRICT").foreach(p => sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $p"))
      }
      sql(ddl)
      existing.foreach(head(out).metadata.id shouldBe _)
      if (kind == "partitioned") head(out).metadata.partitionColumns shouldBe Seq("k")
      assertMvCorrect(out, query)
      if (kind == "partitioned")
        sql(s"CREATE MATERIALIZED VIEW ${view}_reader REFRESH POLICY INCREMENTAL STRICT AS SELECT k,total FROM $out")

      sql(probe).head().getAs[String]("status") shouldBe "eligible"
      sql(s"INSERT INTO $src VALUES (1,1),(4,40)")
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
        .head()
        .getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(out, query)
      if (kind != "absent") {
        refreshMv(s"${view}_reader")
        assertMvCorrect(s"${view}_reader", query)
      }
    }
  }

  it("#746 replaces foreign publication rows only with permanent opt-in and fences a racing writer") {
    Seq("refresh", "create", "overwrite", "receipt", "race", "restore-owned", "restore-before", "strict", "enable")
      .foreach { mode =>
        val prefix   = s"pub_retake_${mode.replace('-', '_')}"
        val input    = s"${prefix}_src"
        val out      = s"${prefix}_out"
        val view     = s"${prefix}_mv"
        val query    = s"SELECT v FROM $input"
        val accepted = "SELECT * FROM VALUES (1,'a'),(2,'a'),(3,CAST(NULL AS STRING)) AS t(k,v)"
        sql(s"CREATE TABLE $input USING DELTA AS $accepted")
        val foreign      = "SELECT * FROM VALUES ('a'),('foreign'),(CAST(NULL AS STRING)) AS t(v)"
        val restoredRows = if (mode == "restore-owned") s"SELECT v FROM ($accepted) initial" else foreign
        val options =
          if (mode == "enable") ",'dbt.fabricspark.materialized_view.query_hash'='0123456789abcdef0123456789abcdef'"
          else ""
        if (mode == "enable") sql(publish(view, out, query, options))
        else sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('business.owner'='team') AS $foreign")
        val initial = head(out)
        val ddl = publish(view, out, query, options + ",'openivm.publish.replace'='true'")
          .replace("VIEW ", "VIEW IF NOT EXISTS ")
        if (mode == "strict") {
          intercept[IllegalArgumentException](sql(publish(view, out, query))).getMessage should include(
            "explicit takeover"
          )
          intercept[IllegalArgumentException](sql(adopt(view, out, query))).getMessage should include("row parity")
          head(out).version shouldBe initial.version
          assertMvCorrect(out, foreign)
          spark.sql(s"INSERT OVERWRITE TABLE $out $query")
          sql(adopt(view, out, query))
          val owned = head(out).version
          sql(s"INSERT INTO $input VALUES (7,'strict')")
          refreshMv(view)
          Seq(owned, initial.version).foreach { cut =>
            spark.sql(s"RESTORE TABLE $out TO VERSION AS OF $cut").collect()
            val restored = head(out)
            intercept[IllegalArgumentException](refreshMv(view)).getMessage should include(
              "openivm.publish.replace=true"
            )
            head(out).version shouldBe restored.version
            assertMvCorrect(out, if (cut == owned) s"SELECT v FROM ($accepted) initial" else foreign)
          }
        } else {
          if (mode == "race")
            intercept[IllegalStateException] {
              CommandConcurrencyInjection.withPublicationPoint(committed =>
                if (!committed) throw new IllegalStateException("first publication interrupted")
              )(sql(ddl))
            }.getMessage should include("first publication interrupted")
          val beforeEnable = if (mode == "enable") Some(meta(view) -> spark.table(out).inputFiles.toSet) else None
          beforeEnable.foreach { case (before, _) =>
            Seq(
              ddl.replace("'true'", "'false'"),
              ddl.replace(query, query + " WHERE v IS NOT NULL"),
              ddl.replace(options, options + ",'openivm.publish.takeover'='invalid'")
            ).foreach { changed =>
              intercept[IllegalArgumentException](sql(changed))
              meta(view) shouldBe before
              head(out).version shouldBe initial.version
            }
          }
          sql(ddl)
          head(out).version shouldBe initial.version + (if (mode == "enable") 0 else 1)
          head(out).metadata.id shouldBe initial.metadata.id
          if (mode != "enable") {
            head(out).metadata.configuration("business.owner") shouldBe "team"
            head(out).metadata.configuration("openivm.publication.originalVersion") shouldBe initial.version.toString
          }
          beforeEnable.foreach { case (before, files) =>
            meta(view).lastVersion shouldBe before.lastVersion
            spark.table(out).inputFiles.toSet shouldBe files
            meta(view).properties("openivm.publish.replace") shouldBe "true"
            intercept[IllegalArgumentException](sql(ddl.replace(",'openivm.publish.replace'='true'", "")))
          }
          assertMvCorrect(out, query)
          val retained = meta(view)
          if (mode.startsWith("restore-")) {
            sql(s"INSERT INTO $input VALUES (6,'intermediate')")
            refreshMv(view)
            val cut = if (mode == "restore-owned") initial.version + 1 else initial.version
            spark.sql(s"RESTORE TABLE $out TO VERSION AS OF $cut").collect()
          } else if (mode == "overwrite" || mode == "receipt") {
            spark.sql(s"INSERT OVERWRITE TABLE $out $foreign")
            if (mode == "receipt") spark.sql(s"ALTER TABLE $out UNSET TBLPROPERTIES ('openivm.publication.commit')")
          } else {
            spark.sql(s"CREATE OR REPLACE TABLE $out USING DELTA AS $foreign")
            head(out).metadata.id should not be initial.metadata.id
          }
          val rebuilt = head(out)
          sql(s"INSERT INTO $input VALUES (4,'new')")
          if (mode == "race") {
            val writer = spark.newSession()
            intercept[IllegalArgumentException] {
              CommandConcurrencyInjection.withPublicationPoint(committed =>
                if (!committed)
                  writer
                    .sql("SELECT 'raced' AS v")
                    .write
                    .format("delta")
                    .mode("append")
                    .save(rebuilt.deltaLog.dataPath.toString)
              )(refreshMv(view))
            }.getMessage should include("target changed before commit")
            head(out).version shouldBe rebuilt.version + 1
            head(out).metadata.configuration shouldBe rebuilt.metadata.configuration
            assertMvCorrect(out, s"$foreign UNION ALL SELECT 'raced'")
          }
          val before      = head(out)
          val beforeFiles = spark.table(out).inputFiles.toSet
          sql(ddl)
          head(out).version shouldBe before.version
          spark.table(out).inputFiles.toSet shouldBe beforeFiles
          assertMvCorrect(out, if (mode == "race") s"$foreign UNION ALL SELECT 'raced'" else restoredRows)
          refreshMv(view)
          val published = head(out)
          published.version shouldBe before.version + 1
          published.metadata.id shouldBe rebuilt.metadata.id
          published.deltaLog.dataPath shouldBe rebuilt.deltaLog.dataPath
          published.metadata.configuration("openivm.publication.originalVersion") shouldBe before.version.toString
          published.metadata.configuration("openivm.publication.reason") shouldBe "replace_takeover"
          assertMvCorrect(out, s"SELECT v FROM $view")
          sql(ddl)
          head(out).version shouldBe published.version
          meta(view).location shouldBe retained.location
          meta(view).properties(MvMetadata.TargetDeltaTableIdKey) shouldBe retained.properties(
            MvMetadata.TargetDeltaTableIdKey
          )
          refreshMv(view)
          assertMvCorrect(out, query)
          spark.sql(s"OPTIMIZE $out").collect()
          spark.sql(s"VACUUM $out RETAIN 168 HOURS").collect()
          sql(s"INSERT INTO $input VALUES (5,'next')")
          refreshMv(view)
          meta(view).refreshType should not be RefreshTypeCode.FullRefresh
          assertMvCorrect(view, query)
          assertMvCorrect(out, query)
          if (mode == "create") {
            spark.sql(s"RESTORE TABLE $out TO VERSION AS OF ${before.version}").collect()
            assertMvCorrect(out, foreign)
            refreshMv(view)
            assertMvCorrect(out, query)
            spark.sql(s"ALTER TABLE $out SET TBLPROPERTIES ('openivm.publication.generation'='another-publisher')")
            val protectedCut = guard(out)
            intercept[IllegalArgumentException](refreshMv(view)).getMessage should include("another publisher")
            intercept[IllegalArgumentException](sql(ddl)).getMessage should include("another publisher")
            guard(out) shouldBe protectedCut
          }
        }
      }
  }
}
