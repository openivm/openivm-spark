package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.hadoop.fs.local.FirstCommitStopFs
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object PublishedTableStop {
  val input          = "default.pub_stop_input"
  val out            = "default.pub_stop_output"
  val query          = s"SELECT k, SUM(v) AS total FROM $input GROUP BY k"
  val additiveQuery  = query.replace("SUM(v) AS total", "COALESCE(MAX(v), 0) AS extra, SUM(v)+1 AS total")
  val rewrittenQuery = query.replace("SUM(v) AS total", "COALESCE(SUM(v), CAST(0 AS BIGINT)) AS extra")
  def snapshot(spark: SparkSession) = DeltaTableVersion.registeredDeltaLogOption(spark, out).get.update()
  def viewName(root: Path): String  = s"default.pub_stop_${root.getFileName.toString.replace('-', '_')}"
  def destination(spark: SparkSession, root: Path, managed: Boolean): HadoopPath = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(out)
    if (managed) {
      PrecommitCreateStop.tables(spark, root)
      new HadoopPath(MvCommandHelper.mvLocation(spark, id))
    } else new HadoopPath(spark.sessionState.catalog.defaultTablePath(id))
  }
  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val view   = viewName(root)
    val rename = args(2) == "fresh-rename" || args(2) == "fresh-managed"
    if (rename)
      System.setProperty("spark.hadoop.fs.AbstractFileSystem.file.impl", classOf[FirstCommitStopFs].getName)
    val spark = RetypeStopRestart.start(root, 0)
    if (rename) {
      val path = destination(spark, root, args(2) == "fresh-managed")
      FirstCommitStopFs.destination = Some(new HadoopPath(path, "_delta_log/00000000000000000000.json").toUri.getPath)
    }
    spark.sql(s"CREATE TABLE $input(k INT,v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $input VALUES (1,10),(1,20),(2,30)")
    if (args(2).startsWith("reclaim-")) {
      val plain = args(2) == "reclaim-additive-before"
      val initial = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        "('openivm.publish.table'='pub_stop_output', 'openivm.publish.replace'='true', " +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      if (plain) spark.sql(s"CREATE TABLE $out USING DELTA PARTITIONED BY (total) AS $query").collect()
      else spark.sql(initial).collect()
      val next = initial.replace(
        query,
        if (plain) rewrittenQuery
        else if (args(2).startsWith("reclaim-additive")) additiveQuery
        else query.replace("SUM(v) AS total", "SUM(v)+1 AS total")
      )
      Files.write(root.resolve("ddl"), next.getBytes("UTF-8"))
      if (!plain) spark.sql(s"DROP MATERIALIZED VIEW $view CASCADE").collect()
      if (args(2) == "reclaim-dropped") Runtime.getRuntime.halt(73)
      CommandConcurrencyInjection
        .withPublicationPoint(committed => if (committed == args(2).endsWith("after")) Runtime.getRuntime.halt(73))(
          spark.sql(next).collect()
        )
      throw new IllegalStateException("Reclaim did not reach its stop point")
    }
    val unfinished = args(2).startsWith("finalize")
    val fresh      = args(2).startsWith("fresh-")
    val takeover =
      if (args(2) == "fresh-before" || rename) ", 'openivm.publish.replace'='true'"
      else if (unfinished || fresh) ""
      else {
        spark.sql(s"CREATE TABLE $out USING DELTA AS $query")
        val initial = snapshot(spark)
        s", 'openivm.publish.takeover'='${initial.metadata.id}@${initial.version}'"
      }
    if (unfinished) spark.sql(s"ALTER TABLE $input SET TBLPROPERTIES ('openivm.skipChangeCommits'='true')")
    val policy = if (args(2) == "finalize-auto") "AUTO" else "INCREMENTAL STRICT"
    val ddl =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        s"('openivm.publish.table'='pub_stop_output'$takeover, " +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') REFRESH POLICY $policy AS $query"
    Files.write(root.resolve("ddl"), ddl.getBytes("UTF-8"))
    val refresh = args(1) == "refresh"
    if (refresh) {
      spark.sql(ddl)
      spark.sql(s"INSERT INTO $input VALUES (2,20),(3,5)")
    }
    if (unfinished) {
      val failure = new IOException("publisher refresh interrupted")
      try {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw failure) {
          spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        }
        throw new IllegalStateException("Expected interrupted refresh")
      } catch { case error: IOException if error eq failure => () }
      spark.sql(s"INSERT INTO $input VALUES (3,7),(4,10)")
      spark.sql(s"CREATE MATERIALIZED VIEW pub_stop_sibling REFRESH POLICY INCREMENTAL STRICT AS $query")
      Runtime.getRuntime.halt(73)
    }
    CommandConcurrencyInjection.withPublicationPoint(committed =>
      if (!rename && committed == args(2).endsWith("after")) Runtime.getRuntime.halt(73)
    ) {
      spark.sql(if (refresh) s"REFRESH MATERIALIZED VIEW $view" else ddl).collect()
    }
  }
}

private[commands] object WindowPublisherStop {
  val view = "default.pub_cold_window"
  val out  = "default.pub_cold_out"
  val base = "default.pub_cold_base"
  val src  = "default.pub_cold_events"
  val body = s"SELECT id, CAST(ts AS DATE) AS d, COUNT(*) OVER (PARTITION BY CAST(ts AS DATE)) AS n FROM $src"
  val ddl =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES (" +
      s"'openivm.publish.table'='pub_cold_out', 'openivm.publish.replace'='true', " +
      s"'${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}', " +
      """'openivm.contract.notNullColumns'='["id"]') """ +
      s"REFRESH POLICY INCREMENTAL STRICT AS $body"

  def main(args: Array[String]): Unit = {
    val spark = RetypeStopRestart.start(Paths.get(args(0)), 0)
    spark.sql(
      s"CREATE TABLE $base(id INT, ts TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(s"INSERT INTO $base VALUES (1,TIMESTAMP '2026-01-01 10:00:00'),(2,TIMESTAMP '2026-01-01 11:00:00')")
    spark.sql(s"CREATE MATERIALIZED VIEW $src REFRESH POLICY INCREMENTAL STRICT AS SELECT id, ts FROM $base")
    spark.sql(s"CREATE TABLE $out USING DELTA AS SELECT 99 AS id, DATE '2000-01-01' AS d, 9L AS n")
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (promoted && path.getName == "_openivm-direct-create-v1") Runtime.getRuntime.halt(73)
    }(spark.sql(ddl).collect())
    throw new IllegalStateException("Window CREATE did not reach its stop point")
  }
}

class PublishedTableRestartCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  it("recovers a cold constrained window publisher and refreshes it under STRICT") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-cold-window-")
    stopDriver(root, "org.openivm.spark.commands.WindowPublisherStop")
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = RetypeStopRestart.start(root, 1)
    try {
      import WindowPublisherStop._
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path = MvCommandHelper.mvLocation(spark, id)
      val snap = DeltaTableVersion.requireSnapshot(spark, path)
      snap.version shouldBe 2L
      spark.sql(ddl).collect()
      val adopted = DeltaTableVersion.requireSnapshot(spark, path)
      (adopted.metadata.id, adopted.version) shouldBe ((snap.metadata.id, snap.version))
      spark.sql(s"INSERT INTO $base VALUES (3,TIMESTAMP '2026-01-01 12:00:00')")
      spark.sql(s"REFRESH MATERIALIZED VIEW $src").collect()
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      val expected = spark.sql(body)
      val actual   = spark.table(out)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  import PublishedTableStop._
  Seq("fresh-before", "fresh-rename", "fresh-managed", "fresh-after", "before", "after").foreach { point =>
    it(s"routes a cold first-publication probe at $point without modifying the destination") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-probe-")
      val view = viewName(root)
      stopDriver(root, "org.openivm.spark.commands.PublishedTableStop", "create", point)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val spark = RetypeStopRestart.start(root, 1)
      try {
        val managed = point == "fresh-managed"
        val path    = destination(spark, root, managed)
        if (managed) {
          val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
          Seq("conversion_history.json", "latest_conversion_log.txt").foreach { file =>
            fs.create(new HadoopPath(path, s"metadata/$file"), false).close()
          }
          PrecommitCreateStop.discover(spark, spark.sessionState.sqlParser.parseTableIdentifier(out), path)
        }
        val probe = s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}'"
        val cold  = spark.sql(probe).head()
        val ddl   = new String(Files.readAllBytes(root.resolve("ddl")), "UTF-8")
        if (point == "after") cold.getAs[String]("status") shouldBe "eligible"
        else {
          cold.getAs[String]("status") shouldBe "lifecycle_required"
          cold.getAs[String]("reason") shouldBe "public_relation_missing"
          cold.getAs[String]("target_table_id") shouldBe null
        }
        val staged = if (point == "fresh-before" || point == "fresh-rename" || managed) {
          val log = DeltaLog.forTable(spark, path)
          log.update().version shouldBe -1L
          val fs = log.dataPath.getFileSystem(log.newDeltaHadoopConf())
          val files = fs
            .listStatus(log.dataPath)
            .iterator
            .filter(status => status.isFile && status.getPath.getName.endsWith(".parquet"))
            .map(_.getPath)
            .toVector
          files should not be empty
          if (managed) {
            val foreign  = Paths.get(fs.makeQualified(path).toUri).resolve("foreign.parquet")
            val original = Files.readAllBytes(Paths.get(fs.makeQualified(files.head).toUri))
            Files.write(foreign, original)
            intercept[IllegalArgumentException](spark.sql(ddl).collect()).getMessage should include(
              "Missing publication destination"
            )
            log.update().version shouldBe -1L
            Files.readAllBytes(foreign).toVector shouldBe original.toVector
            Files.delete(foreign)
          }
          if (point == "fresh-rename" || managed) {
            val temps = fs.listStatus(log.logPath).filter(_.isFile).map(_.getPath).toVector
            temps.size shouldBe 1
            fs.getFileStatus(temps.head).getLen should be > 0L
            val empty = new HadoopPath(log.logPath, s".00000000000000000000.json.${UUID.randomUUID()}.tmp")
            fs.create(empty, false).close()
            val later = new HadoopPath(log.logPath, s".00000000000000000001.json.${UUID.randomUUID()}.tmp")
            fs.create(later, false).close()
            intercept[IllegalArgumentException](spark.sql(ddl).collect()).getMessage should include(
              "Missing publication destination"
            )
            log.update().version shouldBe -1L
            fs.delete(later, false) shouldBe true
            files ++ temps :+ empty
          } else files
        } else Vector.empty
        val initial = if (point.startsWith("fresh-")) {
          MvCatalog.relationExists(spark, out) shouldBe managed
          None
        } else {
          val cut = snapshot(spark)
          if (point == "before") ddl should include(s"${cut.metadata.id}@${cut.version}")
          Some((cut, spark.table(out).inputFiles.toSet))
        }
        spark.sql(ddl).collect()
        if (point.startsWith("fresh-")) snapshot(spark).version shouldBe 0L
        if (staged.nonEmpty) {
          val activeFiles =
            snapshot(spark).allFiles.collect().map(add => new org.apache.hadoop.fs.Path(add.path).getName).toSet
          staged.foreach { path =>
            path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path) shouldBe true
            activeFiles should not contain path.getName
          }
        }
        initial.foreach { case (cut, files) =>
          val published = snapshot(spark)
          published.metadata.id shouldBe cut.metadata.id
          published.version shouldBe cut.version + (if (point == "before") 1L else 0L)
          spark.table(out).inputFiles.toSet shouldBe files
        }
        val ready = spark.sql(probe).head()
        ready.getAs[String]("status") shouldBe "eligible"
        val refresh =
          s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}' " +
            s"EXPECT TABLE ID '${ready.getAs[String]("target_table_id")}' IF EXISTS"
        def parity(expectedSql: String): Unit = {
          val actual   = spark.table(out)
          val expected = spark.sql(expectedSql)
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
        parity(query)
        spark.sql(refresh).collect()
        parity(query)
        spark.sql(s"INSERT INTO $input VALUES (3,15),(4,10)")
        spark.sql(refresh).head().getAs[String]("outcome") shouldBe "incremental_executed"
        parity(query)
        if (point == "before") {
          val (cut, files) = initial.get
          spark.sql(s"RESTORE TABLE $out TO VERSION AS OF ${cut.version}").collect()
          val restored = snapshot(spark)
          Seq(probe, ddl).foreach { statement =>
            intercept[IllegalArgumentException](spark.sql(statement).collect()).getMessage should include(
              "Takeover target changed before commit"
            )
            snapshot(spark).version shouldBe restored.version
            spark.table(out).inputFiles.toSet shouldBe files
          }
          parity("SELECT * FROM VALUES (1,30L),(2,30L) AS t(k,total)")
        }
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }

  Seq("before", "after").foreach { point =>
    it(s"cold retry finishes a schema-evolving takeover stopped $point commit") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-additive-stop-")
      val view = viewName(root)
      stopDriver(root, "org.openivm.spark.commands.PublishedTableStop", "create", s"reclaim-additive-$point")
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val spark = RetypeStopRestart.start(root, 1)
      try {
        val before = snapshot(spark)
        val ddl    = new String(Files.readAllBytes(root.resolve("ddl")), "UTF-8")
        val probe  = s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}'"
        before.schema.fieldNames.toSeq shouldBe (if (point == "before") Seq("k", "total")
                                                 else Seq("k", "extra", "total"))
        val status = spark.sql(probe).head()
        if (point == "before") {
          before.metadata.partitionColumns shouldBe Seq("total")
          status.getAs[String]("reason") shouldBe "public_relation_missing"
        } else status.getAs[String]("status") shouldBe "eligible"
        def parity(): Unit = {
          val actual   = spark.table(out)
          val expected = spark.sql(if (point == "before") rewrittenQuery else additiveQuery)
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
        spark.sql(ddl).collect()
        val after = snapshot(spark)
        after.metadata.id shouldBe before.metadata.id
        after.schema("extra").nullable shouldBe true
        after.metadata.partitionColumns shouldBe empty
        after.version shouldBe before.version + (if (point == "before") 1L else 0L)
        parity()
        spark.sql(ddl).collect()
        snapshot(spark).version shouldBe after.version
        val ready = spark.sql(probe).head()
        spark.sql(s"INSERT INTO $input VALUES (3,15)")
        val refresh =
          s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}' " +
            s"EXPECT TABLE ID '${ready.getAs[String]("target_table_id")}' IF EXISTS"
        spark.sql(refresh).head().getAs[String]("outcome") shouldBe "incremental_executed"
        parity()
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }

  Seq("reclaim-dropped", "reclaim-before").foreach { cut =>
    it(s"#791 cold retry reclaims a retired publication at $cut") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-reclaim-stop-")
      val view = viewName(root)
      stopDriver(root, "org.openivm.spark.commands.PublishedTableStop", "create", cut)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val spark = RetypeStopRestart.start(root, 1)
      try {
        val before = snapshot(spark)
        val ddl    = new String(Files.readAllBytes(root.resolve("ddl")), "UTF-8")
        def parity(expected: String): Unit = {
          val a = spark.table(out)
          val b = spark.sql(expected)
          a.exceptAll(b).count() shouldBe 0L
          b.exceptAll(a).count() shouldBe 0L
        }
        val probe = s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}'"
        parity(query)
        if (cut == "reclaim-dropped") {
          spark.sql(probe).head().getAs[String]("reason") shouldBe "registration_missing"
          intercept[IllegalStateException] {
            CommandConcurrencyInjection.withPublicationPoint(committed =>
              if (!committed) throw new IllegalStateException("stop reclaim")
            )(spark.sql(ddl).collect())
          }.getMessage should include("stop reclaim")
        }
        val pending = spark.sql(probe).head()
        pending.getAs[String]("status") shouldBe "lifecycle_required"
        pending.getAs[String]("reason") shouldBe "public_relation_missing"
        snapshot(spark).version shouldBe before.version
        spark.sql(ddl).collect()
        snapshot(spark).metadata.id shouldBe before.metadata.id
        snapshot(spark).version shouldBe before.version + 1L
        val changed = query.replace("SUM(v) AS total", "SUM(v)+1 AS total")
        parity(changed)
        spark.sql(ddl).collect()
        snapshot(spark).version shouldBe before.version + 1L
        val ready = spark.sql(probe).head()
        ready.getAs[String]("status") shouldBe "eligible"
        spark.sql(s"INSERT INTO $input VALUES (3,15)")
        val refresh =
          s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '${RetypeStopRestart.Hash}' " +
            s"EXPECT TABLE ID '${ready.getAs[String]("target_table_id")}' IF EXISTS"
        spark.sql(refresh).head().getAs[String]("outcome") shouldBe "incremental_executed"
        parity(changed)
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }
  Seq(
    "refresh" -> "before",
    "refresh" -> "after",
    "refresh" -> "finalize-strict",
    "refresh" -> "finalize-auto"
  ).foreach { case (operation, point) =>
    it(s"#177 #564 recovers a cold driver stopped $point the $operation publication without duplicating rows") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-stop-")
      val view = viewName(root)
      stopDriver(root, "org.openivm.spark.commands.PublishedTableStop", operation, point)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val spark = RetypeStopRestart.start(root, 1)
      try {
        val ddl = new String(Files.readAllBytes(root.resolve("ddl")), "UTF-8")
        def parity(expected: String): Unit = {
          val a = spark.table(out)
          val b = spark.sql(expected)
          a.exceptAll(b).count() shouldBe 0L
          b.exceptAll(a).count() shouldBe 0L
        }
        val before = snapshot(spark)
        if (!point.startsWith("finalize")) ddl should include(before.metadata.id)
        if (point == "before" || point.startsWith("finalize"))
          parity("SELECT * FROM VALUES (1,30L),(2,30L) AS t(k,total)")
        else parity(query)
        if (point.startsWith("finalize")) {
          val backing    = DeltaTableVersion.registeredDeltaLogOption(spark, view).get.update().version
          val id         = spark.sessionState.sqlParser.parseTableIdentifier(view)
          val beforeMeta = MvCatalog.lookup(spark, id).get
          spark.sql(ddl)
          snapshot(spark).version shouldBe before.version
          DeltaTableVersion.registeredDeltaLogOption(spark, view).get.update().version shouldBe backing
          MvCatalog.lookup(spark, id).get shouldBe beforeMeta
        }
        spark.sql(s"REFRESH MATERIALIZED VIEW $view")
        parity(query)
        if (!point.startsWith("finalize")) {
          val recovered = snapshot(spark)
          recovered.version shouldBe before.version + (if (point == "before") 1L else 0L)
          val files = recovered.allFiles.collect().toSet
          (1 to 2).foreach { _ =>
            spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
            val idle = snapshot(spark)
            idle.version shouldBe recovered.version
            idle.metadata shouldBe recovered.metadata
            idle.allFiles.collect().toSet shouldBe files
            parity(query)
          }
        }
        spark.sql(s"INSERT INTO $input VALUES (3,15),(4,10)")
        spark.sql(s"REFRESH MATERIALIZED VIEW $view")
        parity(query)
        snapshot(spark).metadata.id shouldBe before.metadata.id
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }
}
