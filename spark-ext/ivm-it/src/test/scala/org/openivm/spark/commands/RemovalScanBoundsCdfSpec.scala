package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.{col, hex, lit, sum, when}
import org.apache.spark.sql.openivm.{ParquetScanMetrics, SparkSessionAccess}
import org.openivm.spark.common.{
  CollectedChangeFeed,
  DeltaTableVersion,
  FeatureGate,
  FloatingPointBits,
  MvCatalog,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RemovalScanBoundsCdfSpec extends IvmParitySpecBase("removal-scan-bounds") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    FeatureGate.ProfileRefreshKey                            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )

  private def registered(name: String): Snapshot =
    DeltaTableVersion.registeredDeltaLogOption(spark, name).get.update()

  private def view(name: String): Snapshot = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    DeltaLog.forTable(spark, new Path(MvCatalog.lookup(spark, id).get.location)).update()
  }

  private def adopt(name: String, table: String, query: String): Unit = {
    val head = registered(table)
    sql(
      s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('openivm.publish.table'='$table'," +
        s"'openivm.publish.takeover'='${head.metadata.id}@${head.version}') REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
  }

  private def bag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def feed(head: Snapshot): DataFrame =
    CollectedChangeFeed.read(spark, head.deltaLog.dataPath.toString, head.version, head, byteExact = true)

  Seq("minimum", "ordinary", "collision").foreach { shape =>
    it(s"limits stored partition repair to affected keys for $shape regions") {
      val mv  = s"rsb_${shape}_region"
      val src = s"${mv}_input"
      sql(s"CREATE TABLE $src (d INT, region STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      val region = if (shape == "collision") "" else "west"
      sql(s"INSERT INTO $src VALUES (1,'$region'),(2,'$region'),(3,'east')")
      val query =
        if (shape == "minimum") s"SELECT d, count(*) AS n, min(region) AS region FROM $src GROUP BY d"
        else s"SELECT d, count(*) AS n, region FROM $src GROUP BY d,region"
      sql(s"CREATE MATERIALIZED VIEW $mv PARTITIONED BY (region) REFRESH POLICY INCREMENTAL STRICT AS $query")
      val mixed = if (shape == "collision") ",(1,NULL),(3,'east')" else ""
      sql(s"INSERT INTO $src VALUES (1,'$region')$mixed")
      refreshMv(mv)
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
      if (shape == "collision") {
        feed(view(mv)).where("d = 2").count() shouldBe 0L
      } else {
        steps should not contain "stored_partition_groups"
        steps should contain("execute_refresh_sql_attempt")
      }
      bag(sql(s"SELECT d,n,region FROM $mv"), sql(s"SELECT d,n,nullif(region,'') FROM ($query)"))
    }
  }

  Seq("group", "projection", "published", "mean", "extrema").foreach { shape =>
    it(s"repairs empty string partitions together with NULL for a $shape") {
      val src    = s"rsb_${shape}_empty_input"
      val mv     = s"rsb_${shape}_empty"
      val served = if (shape == "published") s"${mv}_table" else mv
      val props  = if (shape == "published") s"TBLPROPERTIES ('openivm.publish.table'='$served')" else ""
      val query =
        if (shape == "projection") s"SELECT id,v,k FROM $src"
        else if (shape == "mean")
          s"WITH t AS (SELECT k, count(*) AS n, sum(v) AS total FROM $src GROUP BY k) SELECT k,n,total,total/n AS mean FROM t"
        else if (shape == "extrema") s"SELECT min(v) AS n, max(v) AS total, k FROM $src GROUP BY k"
        else s"SELECT count(*) AS n, sum(v) AS total, k FROM $src GROUP BY k"
      sql(s"CREATE TABLE $src (id INT,v INT,k STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s"INSERT INTO $src VALUES (1,10,''),(2,20,'west')")
      sql(s"CREATE MATERIALIZED VIEW $mv $props PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query")
      val expected = if (shape == "projection") "id,v" else if (shape == "mean") "n,total,mean" else "n,total"
      def check(change: String): Unit = {
        sql(change)
        refreshMv(mv)
        bag(sql(s"SELECT $expected,k FROM $served"), sql(s"SELECT $expected, nullif(k,'') AS k FROM ($query)"))
      }
      check(s"INSERT INTO $src VALUES (4,40,'')")
      if (shape == "mean" || shape == "extrema") {
        check(s"UPDATE $src SET k='' WHERE id=2")
        RefreshProfileCatalog
          .scanAll(spark)
          .count(r => r.viewName.endsWith(mv) && r.stepName == "stored_partition_groups") shouldBe 2
      }
      check(s"INSERT INTO $src VALUES (1,10,NULL),(4,40,NULL)")
      check(s"DELETE FROM $src WHERE k = ''")
      check(s"DELETE FROM $src WHERE k IS NULL")
    }
  }

  it("keeps the exact projection and CDF when a row moves between partitions and a NULL partition empties") {
    val query = "SELECT value, d, region FROM rsb_projection_source"
    sql("CREATE TABLE rsb_projection_source(id INT, d DATE, region STRING, value INT) USING DELTA")
    sql("""INSERT INTO rsb_projection_source VALUES
          | (1, DATE '2026-01-01', 'east', 7), (2, DATE '2026-01-01', 'east', 7),
          | (3, DATE '2026-01-02', NULL, 8), (4, DATE '2026-01-02', 'west', 9)
          |""".stripMargin)
    sql("""INSERT INTO rsb_projection_source
          |SELECT CAST(id AS INT) + 10, date_add(DATE '2026-01-03', CAST(id AS INT)), 'other', 9
          |FROM range(16)""".stripMargin)
    sql(
      s"CREATE MATERIALIZED VIEW rsb_projection PARTITIONED BY (d, region) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    val before = view("rsb_projection")
    before.numOfFiles should be >= 19L
    sql("UPDATE rsb_projection_source SET d=DATE '2026-01-02', region='west' WHERE id=1")
    val moved = measure(before) { refreshMv("rsb_projection") }
    withClue(s"projection target files and bytes read: $moved: ") {
      moved._1 should be > 0L
      moved._1 should be < before.numOfFiles
    }
    assertMvCorrect("rsb_projection", query)
    def changes: DataFrame =
      feed(view("rsb_projection"))
        .groupBy("d", "region", "value")
        .agg(sum(when(col("_change_type") === "insert", lit(1L)).otherwise(lit(-1L))).as("copies"))
        .filter(col("copies") =!= 0L)
    bag(
      changes,
      sql("""SELECT * FROM VALUES (DATE '2026-01-01', 'east', 7, -1L),
            |(DATE '2026-01-02', 'west', 7, 1L) AS t(d, region, value, copies)""".stripMargin)
    )

    sql("DELETE FROM rsb_projection_source WHERE id=3")
    refreshMv("rsb_projection")
    assertMvCorrect("rsb_projection", query)
    bag(
      changes,
      sql("SELECT DATE '2026-01-02', CAST(NULL AS STRING), 8, -1L")
    )
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("rsb_projection") && r.stepName == "signed_projection_replace") shouldBe 2
  }

  it("prunes a mapped published table without changing duplicate, malformed-text or floating-point identities") {
    val query = "SELECT k, raw, d FROM rsb_published_source"
    val table = "rsb_published"
    sql("CREATE TABLE rsb_published_source(id INT, k INT, raw STRING, d DOUBLE) USING DELTA")
    sql("""INSERT INTO rsb_published_source VALUES
          |(1, NULL, CAST(X'FF' AS STRING), CAST('-0.0' AS DOUBLE)),
          |(2, NULL, CAST(X'FF' AS STRING), CAST('-0.0' AS DOUBLE)),
          |(3, NULL, CAST(X'FF' AS STRING), CAST('0.0' AS DOUBLE)),
          |(4, 91, repeat('long text', 50), CAST('NaN' AS DOUBLE)),
          |(5, 12, 'keep', CAST('1.0' AS DOUBLE))
          |""".stripMargin)
    sql(
      s"""CREATE TABLE $table(k INT, raw STRING, d DOUBLE) USING DELTA TBLPROPERTIES
         |('delta.columnMapping.mode'='name','delta.enableDeletionVectors'='true',
         | 'delta.dataSkippingStatsColumns'='k,raw')""".stripMargin
    )
    sql(s"INSERT INTO $table SELECT k,raw,d FROM rsb_published_source WHERE id < 4")
    sql(s"INSERT INTO $table SELECT k,raw,d FROM rsb_published_source WHERE id >= 4")
    adopt("rsb_published_view", table, query)

    def exact(rows: DataFrame): DataFrame =
      rows.select(col("k"), hex(col("raw")), FloatingPointBits.doubleBits(col("d")))

    val before   = registered(table)
    val original = before.allFiles.collect().map(_.path).toSet
    Seq(1, 2).foreach { id =>
      sql(s"DELETE FROM rsb_published_source WHERE id=$id")
      refreshMv("rsb_published_view")
      val deleted = registered(table)
      bag(exact(spark.table(table)), exact(sql(query)))
      val images = feed(deleted)
      bag(
        exact(images.filter(col("_change_type") === "delete")),
        exact(sql("SELECT CAST(NULL AS INT) k, CAST(X'FF' AS STRING) raw, CAST('-0.0' AS DOUBLE) d"))
      )
      images.count() shouldBe 1L
      deleted.allFiles
        .collect()
        .exists(f => original(f.path) && Option(f.deletionVector).exists(_.cardinality == id.toLong)) shouldBe true
    }

    sql("UPDATE rsb_published_source SET k=700 WHERE id=4")
    refreshMv("rsb_published_view")
    val updated = registered(table)
    bag(exact(spark.table(table)), exact(sql(query)))
    val changes = feed(updated).select("k", "_change_type")
    bag(changes, sql("SELECT * FROM VALUES (91, 'delete'), (700, 'insert') AS t(k, kind)"))
  }

  private def measure(head: Snapshot)(run: => Unit): (Long, Long) =
    ParquetScanMetrics.measure(spark, head.deltaLog.dataPath)(run)

  it("reads only candidate files for sparse projection deletes beside a large append") {
    val name = "rsb_mixed"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> "America/Los_Angeles")) {
      sql(
        s"CREATE TABLE $name(t TIMESTAMP, v STRING) USING DELTA " +
          "TBLPROPERTIES ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true')"
      )
      sql(s"INSERT INTO $name SELECT timestamp_seconds(id), 'untouched' FROM range(0, 64, 1, 1)")
      val other  = new Path(spark.table(name).inputFiles.head)
      val hidden = new Path(other.getParent, "_unrelated")
      val fs     = other.getFileSystem(spark.sparkContext.hadoopConfiguration)
      val stamp  = "TIMESTAMP '2026-11-01 01:30:00.123456-08:00'"
      sql(
        s"INSERT INTO $name SELECT /*+ COALESCE(1) */ * FROM VALUES " +
          s"($stamp,'old'),($stamp,'old'),(NULL,'gone'),($stamp,'keep') AS t(t,v)"
      )
      val head   = registered(name)
      val marker = DeltaInputRefresh.nextMarker("projection", head).get
      val changes = sql(s"SELECT * FROM VALUES ($stamp,'old',-1),(NULL,'gone',-1),($stamp,'new',1) AS t(t,v,n)")
        .union(sql("SELECT timestamp_seconds(id), 'added', 1 FROM range(100000)"))
        .selectExpr("t", "v", "CAST(n AS DECIMAL(38,0)) AS openivm_multiplicity")
      fs.rename(other, hidden) shouldBe true
      try {
        DeltaInputRefresh.withTransaction(spark, marker) {
          org.openivm.spark.analyzer.DeltaWriteTransactions.fenced(head) {
            NetProjection.write(
              NetProjection.consolidated(changes),
              name,
              head.deltaLog.dataPath.toString,
              head.version
            )((_, _) => None)
          }
        }
      } finally fs.rename(hidden, other) shouldBe true
      val after = registered(name)
      after.version shouldBe head.version + 1L
      after.transactions(marker.appId) shouldBe marker.version
      val actual = spark.table(name)
      bag(
        actual.where("v NOT IN ('added','untouched')"),
        sql(s"SELECT * FROM VALUES ($stamp,'old'),($stamp,'new'),($stamp,'keep') AS t(t,v)")
      )
      actual.where("v='added'").count() shouldBe 100000L
      actual.where("v='untouched'").count() shouldBe 64L
      bag(
        feed(after).where("_change_type='delete'").select("t", "v"),
        sql(s"SELECT * FROM VALUES ($stamp,'old'),($stamp,'old'),(NULL,'gone') AS t(t,v)")
      )
      bag(feed(after).where("_change_type='insert'").select("t", "v"), actual.where("v IN ('added','new','old')"))
    }
  }

  it("keeps sparse mixed deletes exact when the bound misses a shrinking key") {
    val name = "rsb_missed_key"
    val near = "TIMESTAMP '1970-01-01 00:00:00Z'"
    val far  = "TIMESTAMP '2041-01-01 00:00:00.123456Z'"
    sql(
      s"CREATE TABLE $name(t TIMESTAMP, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $name VALUES ($near,'copies'),($near,'copies')")
    sql(s"INSERT INTO $name VALUES ($far,'gone')")
    val head   = registered(name)
    val marker = DeltaInputRefresh.nextMarker("projection", head).get
    SparkSessionAccess.withIsolatedSession(spark) { isolated =>
      isolated.udf.register("unix_micros", (_: java.sql.Timestamp) => 0L)
      val changes = isolated
        .sql(s"SELECT * FROM VALUES ($near,'copies',-1),($far,'gone',-1) AS t(t,v,n)")
        .union(isolated.sql("SELECT timestamp_seconds(id), 'added', 1 FROM range(100000)"))
        .selectExpr("t", "v", "CAST(n AS DECIMAL(38,0)) AS openivm_multiplicity")
      DeltaInputRefresh.withTransaction(isolated, marker) {
        org.openivm.spark.analyzer.DeltaWriteTransactions.fenced(head) {
          NetProjection.write(
            NetProjection.consolidated(changes),
            name,
            head.deltaLog.dataPath.toString,
            head.version
          )((_, _) => None)
        }
      }
    }
    val after = registered(name)
    after.version shouldBe head.version + 1L
    after.transactions(marker.appId) shouldBe marker.version
    val actual = spark.table(name)
    bag(actual.where("v <> 'added'"), sql(s"SELECT $near AS t, 'copies' AS v"))
    actual.where("v = 'added'").count() shouldBe 100000L
    bag(
      feed(after).where("_change_type = 'delete'").select("t", "v"),
      sql(s"SELECT * FROM VALUES ($near,'copies'),($near,'copies'),($far,'gone') AS t(t,v)")
    )
    bag(feed(after).where("_change_type = 'insert'").select("t", "v"), actual)
  }

  it("keeps locked-parent projection deletes exact when a date bound omits the key") {
    val name = "rsb_locked_date"
    val near = "DATE '1970-01-01'"
    val far  = "DATE '2041-01-01'"
    sql(
      s"CREATE TABLE $name(d DATE, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $name VALUES ($near,'keep')")
    sql(s"INSERT INTO $name VALUES ($far,'gone'),($far,'gone')")
    val head   = registered(name)
    val marker = DeltaInputRefresh.nextMarker("projection", head).get
    SparkSessionAccess.withIsolatedSession(spark) { isolated =>
      isolated.udf.register("unix_date", (_: java.sql.Date) => 0)
      val net     = isolated.sql(s"SELECT $far AS d, 'gone' AS v, CAST(-2 AS DECIMAL(38,0)) AS openivm_multiplicity")
      val current = isolated.sql(s"SELECT $near AS d, 'keep' AS v")
      DeltaInputRefresh.withTransaction(isolated, marker) {
        org.openivm.spark.analyzer.DeltaWriteTransactions.fenced(head) {
          NetProjection.write(net, name, head.deltaLog.dataPath.toString, head.version, Some(current))((_, _) =>
            Some("true")
          )
        }
      }
    }
    val after = registered(name)
    after.version shouldBe head.version + 1L
    after.transactions(marker.appId) shouldBe marker.version
    bag(spark.table(name), sql(s"SELECT $near AS d, 'keep' AS v"))
    bag(
      feed(after).where("v = 'gone'").select("d", "_change_type"),
      sql(s"SELECT * FROM VALUES ($far,'delete'),($far,'delete') AS t(d,kind)")
    )
  }

  it("keeps a published date delete exact when the bound omits the key") {
    val table = "rsb_date_copy"
    val owner = "rsb_date_owner"
    val query = "SELECT d,v FROM rsb_date_input"
    val near  = "DATE '1970-01-01'"
    val far   = "DATE '2041-01-01'"
    sql("CREATE TABLE rsb_date_input (id INT,d DATE,v STRING) USING DELTA")
    sql(s"INSERT INTO rsb_date_input VALUES (1,$near,'keep'),(2,$far,'copy'),(3,$far,'copy')")
    sql(
      s"CREATE TABLE $table (d DATE,v STRING) USING DELTA TBLPROPERTIES " +
        "('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $table SELECT d,v FROM rsb_date_input WHERE id=1")
    sql(s"INSERT INTO $table SELECT d,v FROM rsb_date_input WHERE id>1")
    adopt(owner, table, query)
    registered(table).numOfFiles should be > 1L
    sql("DELETE FROM rsb_date_input WHERE id=2")
    SparkSessionAccess.withIsolatedSession(spark) { isolated =>
      isolated.udf.register("unix_date", (_: java.sql.Date) => 0)
      isolated.sql(s"REFRESH MATERIALIZED VIEW $owner").collect()
    }
    bag(spark.table(table), sql(query))
    bag(feed(registered(table)).select("d", "v", "_change_type"), sql(s"SELECT $far, 'copy', 'delete'"))
  }

  it("reads one published data file rather than all 32 files to delete one row") {
    val query = "SELECT k, payload FROM rsb_cost_source"
    sql("CREATE TABLE rsb_cost_source(k BIGINT, payload STRING) USING DELTA")
    sql("""INSERT INTO rsb_cost_source
          |SELECT id, sha2(CAST(id AS STRING), 256) FROM range(64)""".stripMargin)

    def copy(table: String, owner: String, stats: String): Snapshot = {
      sql(
        s"CREATE TABLE $table(k BIGINT, payload STRING) USING DELTA " +
          s"TBLPROPERTIES ('delta.enableDeletionVectors'='true',$stats," +
          "'delta.autoOptimize.optimizeWrite'='false','delta.autoOptimize.autoCompact'='false')"
      )
      sql(s"""INSERT INTO $table
             |SELECT id, sha2(CAST(id AS STRING), 256) FROM range(0, 64, 1, 32)""".stripMargin)
      adopt(owner, table, query)
      val head = registered(table)
      head.numOfFiles shouldBe 32L
      head
    }

    val unindexed     = "rsb_cost_unindexed"
    val indexed       = "rsb_cost_indexed"
    val unindexedHead = copy(unindexed, "rsb_cost_unindexed_view", "'delta.dataSkippingNumIndexedCols'='0'")
    val indexedHead   = copy(indexed, "rsb_cost_indexed_view", "'delta.dataSkippingStatsColumns'='k'")

    sql("DELETE FROM rsb_cost_source WHERE k=17")
    val baseline = measure(unindexedHead) { refreshMv("rsb_cost_unindexed_view") }
    val reduced  = measure(indexedHead) { refreshMv("rsb_cost_indexed_view") }
    info(s"One-row delete (files, bytes): unindexed=$baseline, indexed=$reduced")
    baseline shouldBe ((unindexedHead.numOfFiles, unindexedHead.sizeInBytes))
    withClue(s"files and bytes read: baseline=$baseline, delete=$reduced: ") {
      reduced._1 shouldBe 1L
      reduced._2 should be > 0L
      reduced._2 should be < baseline._2 / 8
    }
    assertMvCorrect(unindexed, query)
    assertMvCorrect(indexed, query)
  }
}
