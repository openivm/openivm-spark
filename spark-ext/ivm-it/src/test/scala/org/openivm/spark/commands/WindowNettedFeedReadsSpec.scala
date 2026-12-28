package org.apache.spark.sql {

  import org.apache.spark.sql.execution.QueryExecution
  import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd

  /** The query execution an end event closes, which Spark keeps package-private. */
  object WindowNettedFeedReadsAccess {
    def qe(end: SparkListenerSQLExecutionEnd): Option[QueryExecution] = Option(end.qe)
  }
}

package org.openivm.spark.commands {

  import org.apache.spark.OpenIvmCostCountBus
  import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
  import org.apache.spark.sql.WindowNettedFeedReadsAccess
  import org.apache.spark.sql.delta.files.{CdcAddFileIndex, TahoeChangeFileIndex, TahoeRemoveFileIndex}
  import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
  import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
  import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
  import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
  import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
  import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
  import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

  import java.util.{Collections, IdentityHashMap}
  import java.util.concurrent.atomic.AtomicLong

  import scala.util.Try

  /** A window over a composite partition whose input is replaced a quarter at a time, as an upstream view's partition
    * replace writes it: a large change feed whose images mostly cancel (#600). Netting reads the whole feed before it
    * can drop a row, so a refresh nets it once and its statements and probes read that copy. The refresh reads the
    * feed twice: once to test it for a net change and once to net its images.
    */
  class WindowNettedFeedReadsSpec extends IvmParitySpecBase("window-netted-feed-reads") with CdfMode {
    override protected def extraSparkConf: Map[String, String] = Map(
      FeatureGate.ProfileRefreshKey        -> "true",
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      "spark.sql.adaptive.enabled"         -> "true"
    )

    private val Rows = 20000L
    // A quarter of the input, deleted and inserted again.
    private val Feed = Rows / 2L

    private def rows(ts: String, where: String): String =
      s"SELECT id, concat('g', CAST(id / 1000 AS BIGINT) % 5) AS g1, concat('h', CAST(id / 1000 AS BIGINT) % 4) " +
        s"AS g2, $ts AS ts, id % 1000 = 0 AS keep FROM range($Rows) WHERE $where"

    private def query(source: String): String =
      s"SELECT g1, g2, id, ts, LAG(ts) OVER (PARTITION BY g1, g2 ORDER BY ts, id) AS prev_ts FROM $source WHERE keep"

    private def create(source: String, view: String): Unit = {
      sql(s"CREATE TABLE $source (id BIGINT, g1 STRING, g2 STRING, ts TIMESTAMP, keep BOOLEAN) USING DELTA")
      sql(
        s"INSERT INTO $source SELECT /*+ REPARTITION(1) */ * FROM (${rows("timestamp_seconds(1700000000 + id)", "true")})"
      )
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${query(source)}")
    }

    /** Deletes the quarter of `source` that holds `id` and inserts it again, `moved` rows a second later. */
    private def replaceQuarter(source: String, id: Long, moved: String): Unit = {
      val quarter = s"CAST(id / 1000 AS BIGINT) % 4 = ${(id / 1000L) % 4L}"
      sql(s"DELETE FROM $source WHERE $quarter")
      sql(
        s"INSERT INTO $source " +
          rows(s"timestamp_seconds(1700000000 + id + CASE WHEN $moved THEN 1 ELSE 0 END)", quarter)
      )
    }

    /** The change-feed rows the scans of `body`'s SQL executions read. A cached plan's scans count once. */
    private def feedRowsRead(body: => Unit): Long = {
      val sc      = spark.sparkContext
      val read    = new AtomicLong()
      val counted = Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean]())
      def visit(plan: SparkPlan): Unit = plan match {
        case adaptive: AdaptiveSparkPlanExec => visit(adaptive.executedPlan)
        case stage: QueryStageExec           => visit(stage.plan)
        case _: ReusedExchangeExec           => ()
        case cached: InMemoryTableScanExec   => visit(cached.relation.cacheBuilder.cachedPlan)
        case scan: FileSourceScanExec =>
          val feed = scan.relation.location match {
            case _: CdcAddFileIndex | _: TahoeChangeFileIndex | _: TahoeRemoveFileIndex => true
            case _                                                                      => false
          }
          if (feed && counted.add(scan)) read.addAndGet(scan.metrics.get("numOutputRows").fold(0L)(_.value))
        case other =>
          other.children.foreach(visit)
          other.subqueries.foreach(visit)
      }
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
          case end: SparkListenerSQLExecutionEnd =>
            WindowNettedFeedReadsAccess.qe(end).flatMap(qe => Try(qe.executedPlan).toOption).foreach(visit)
          case _ =>
        }
      }
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        body
        OpenIvmCostCountBus.drain(sc)
        read.get
      } finally sc.removeSparkListener(listener)
    }

    private def steps(view: String): Seq[String] =
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split("\\.").last == view).map(_.stepName)

    it("nets a large change feed once when its images cancel to one changed row") {
      create("wnfr_s", "wnfr_v")
      replaceQuarter("wnfr_s", 1000L, "id = 1000")
      RefreshProfileCatalog.removeAll(spark)
      val read = feedRowsRead(refreshMv("wnfr_v"))
      assertMvCorrect("wnfr_v", query("wnfr_s"))
      steps("wnfr_v") should contain("change_images_netted")
      withClue(s"change-feed rows read for a feed of $Feed rows: ") {
        read should be <= 2L * Feed
      }
    }

    it("nets a large change feed once when every changed row survives netting") {
      create("wnfr_t", "wnfr_w")
      replaceQuarter("wnfr_t", 2000L, "true")
      RefreshProfileCatalog.removeAll(spark)
      val read = feedRowsRead(refreshMv("wnfr_w"))
      assertMvCorrect("wnfr_w", query("wnfr_t"))
      steps("wnfr_w") should contain("change_images_netted")
      withClue(s"change-feed rows read for a feed of $Feed rows: ") {
        read should be <= 2L * Feed
      }
    }

    it("does not stage the images for a repair of the changed keys, which nets the feeds itself") {
      sql("CREATE TABLE wnfr_f (id BIGINT, k BIGINT, ts TIMESTAMP, note STRING) USING DELTA")
      sql("CREATE TABLE wnfr_d (k BIGINT, name STRING, note STRING) USING DELTA")
      sql("INSERT INTO wnfr_f SELECT id, id % 50, timestamp_seconds(1700000000 + id), 'a' FROM range(1000)")
      sql("INSERT INTO wnfr_d SELECT id, concat('n', id), 'a' FROM range(50)")
      val ranked =
        "SELECT id, k, name, rn FROM (SELECT f.id, f.k, d.name, ROW_NUMBER() OVER (PARTITION BY f.k " +
          "ORDER BY f.ts DESC, f.id, d.name) AS rn FROM wnfr_f f LEFT JOIN wnfr_d d ON f.k = d.k) WHERE rn = 1"
      sql(s"CREATE MATERIALIZED VIEW wnfr_k REFRESH POLICY INCREMENTAL STRICT AS $ranked")
      // One change each that the view reads, and one that it doesn't.
      sql("UPDATE wnfr_f SET ts = timestamp_seconds(1800000000) WHERE id = 7")
      sql("UPDATE wnfr_f SET note = 'b' WHERE id = 8")
      sql("UPDATE wnfr_d SET name = 'moved' WHERE k = 9")
      sql("UPDATE wnfr_d SET note = 'b' WHERE k = 10")
      RefreshProfileCatalog.removeAll(spark)
      refreshMv("wnfr_k")
      assertMvCorrect("wnfr_k", ranked)
      val taken = steps("wnfr_k")
      taken should contain("change_images_netted")
      taken should contain("window_partition_keys")
      taken should not contain "change_images_staged"
    }
  }
}
