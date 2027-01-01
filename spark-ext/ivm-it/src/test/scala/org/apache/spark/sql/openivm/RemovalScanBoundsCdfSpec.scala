package org.apache.spark.sql.openivm

import java.util.concurrent.ConcurrentLinkedQueue

import org.apache.hadoop.fs.Path
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.apache.spark.sql.functions.{col, hex, lit, sum, when}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, FloatingPointBits, MvCatalog, RefreshProfileCatalog}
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
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", head.version)
      .option("endingVersion", head.version)
      .load(head.deltaLog.dataPath.toString)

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

  private def measure(head: Snapshot)(run: => Unit): (Long, Long) = {
    val path    = head.deltaLog.dataPath.toUri.getPath
    val metrics = new ConcurrentLinkedQueue[(Long, Long)]
    def scans(plan: SparkPlan): Seq[FileSourceScanExec] = plan match {
      case scan: FileSourceScanExec        => Seq(scan)
      case adaptive: AdaptiveSparkPlanExec => scans(adaptive.executedPlan)
      case stage: QueryStageExec           => scans(stage.plan)
      case other                           => other.children.flatMap(scans)
    }
    val listener = new SparkListener {
      override def onOtherEvent(e: SparkListenerEvent): Unit = e match {
        case event: SparkListenerSQLExecutionEnd if event.qe != null =>
          scans(event.qe.executedPlan).foreach { scan =>
            if (scan.relation.location.rootPaths.exists(_.toUri.getPath == path)) {
              val files = scan.metrics("numFiles").value
              val bytes = scan.metrics("filesSize").value
              if (files > 0 && bytes > 0) metrics.add((files, bytes))
            }
          }
        case _ => ()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      run
      spark.sparkContext.listenerBus.waitUntilEmpty(10000L)
      Iterator.continually(metrics.poll()).takeWhile(_ != null).foldLeft((0L, 0L)) {
        case ((files, bytes), (additionalFiles, additionalBytes)) =>
          (files + additionalFiles, bytes + additionalBytes)
      }
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  it("reads one published data file rather than all 32 files to delete one row") {
    val query = "SELECT k, payload FROM rsb_cost_source"
    val table = "rsb_cost_copy"
    sql("CREATE TABLE rsb_cost_source(k BIGINT, payload STRING) USING DELTA")
    sql("""INSERT INTO rsb_cost_source
          |SELECT id, sha2(CAST(id AS STRING), 256) FROM range(64)""".stripMargin)
    sql(
      s"CREATE TABLE $table(k BIGINT, payload STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true','delta.dataSkippingStatsColumns'='k'," +
        "'delta.autoOptimize.optimizeWrite'='false','delta.autoOptimize.autoCompact'='false')"
    )
    sql(s"""INSERT INTO $table
           |SELECT id, sha2(CAST(id AS STRING), 256) FROM range(0, 64, 1, 32)""".stripMargin)
    adopt("rsb_cost_view", table, query)
    val head = registered(table)
    head.numOfFiles shouldBe 32L
    val baseline = measure(head) { sql(s"SELECT sum(length(payload)) FROM $table").collect(); () }
    baseline shouldBe ((head.numOfFiles, head.sizeInBytes))

    sql("DELETE FROM rsb_cost_source WHERE k=17")
    val reduced = measure(head) { refreshMv("rsb_cost_view") }
    withClue(s"files and bytes read: baseline=$baseline, delete=$reduced: ") {
      reduced._1 shouldBe 1L
      reduced._2 should be > 0L
      reduced._2 should be < baseline._2 / 8
    }
    assertMvCorrect(table, query)
  }
}
