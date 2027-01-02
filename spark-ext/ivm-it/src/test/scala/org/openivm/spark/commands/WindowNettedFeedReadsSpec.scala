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
    * can drop a row, so the presence check and generated refresh statements share the same netted images.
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
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${query(source)}"
      )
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

    private def steps(view: String): Seq[(String, String)] =
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split("\\.").last == view).map(r => r.stepName -> r.detail)

    it("nets a large change feed once when its images cancel to one changed row") {
      create("wnfr_s", "wnfr_v")
      replaceQuarter("wnfr_s", 1000L, "id = 1000")
      RefreshProfileCatalog.removeAll(spark)
      val before = mvDataVersion("wnfr_v")
      val read   = feedRowsRead(refreshMv("wnfr_v"))
      assertMvCorrect("wnfr_v", query("wnfr_s"))
      steps("wnfr_v") should contain("window_tuple_slice" -> "write=direct;by=replace")
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1L)
        .load(mvDataLocation("wnfr_v"))
        .select("_change_type", "id")
        .collect()
        .map(row => row.getString(0) -> row.getLong(1))
      changes.toSeq should contain theSameElementsAs Seq("delete" -> 1000L, "insert" -> 1000L)
      withClue(s"change-feed rows read for a feed of $Feed rows: ") {
        read shouldBe Feed
      }
    }

    it("shares a retracted edge feed across the different keys of a strict window repair") {
      sql(
        "CREATE TABLE wnfr_edges(src STRING, dst STRING) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql("INSERT INTO wnfr_edges VALUES ('a','b'),('b','c'),('c','d'),('a','e'),('e','d'),('e','d'),(NULL,'b')")
      val query = """WITH edges AS (SELECT DISTINCT src,dst FROM wnfr_edges),
                    |one AS (SELECT dst AS k,src AS ancestor,1 AS depth FROM edges),
                    |two AS (
                    | SELECT DISTINCT p.k,e.src AS ancestor,2 AS depth FROM one p JOIN edges e ON p.ancestor=e.dst
                    | WHERE e.src<>p.k
                    |), three AS (
                    | SELECT DISTINCT p.k,e.src AS ancestor,3 AS depth FROM two p JOIN edges e ON p.ancestor=e.dst
                    | WHERE e.src<>p.k
                    |), paths AS (SELECT * FROM one UNION ALL SELECT * FROM two UNION ALL SELECT * FROM three),
                    |ranked AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k,ancestor ORDER BY depth) pos FROM paths)
                    |SELECT k,ancestor,depth FROM ranked WHERE pos=1""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW wnfr_paths REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql("UPDATE wnfr_edges SET dst='e' WHERE src='b' AND dst='c'")
      RefreshProfileCatalog.removeAll(spark)
      val read = feedRowsRead(refreshMv("wnfr_paths"))
      assertMvCorrect("wnfr_paths", query)
      steps("wnfr_paths").map(_._1) should contain("window_partition_keys")
      withClue(s"change-feed rows read for one update preimage and postimage: $read") {
        // The independent presence check may also read both images.
        read should be >= 2L
        read should be <= 4L
      }
    }

    it("nets a large change feed once when every changed row survives netting") {
      create("wnfr_t", "wnfr_w")
      replaceQuarter("wnfr_t", 2000L, "true")
      RefreshProfileCatalog.removeAll(spark)
      val read = feedRowsRead(refreshMv("wnfr_w"))
      assertMvCorrect("wnfr_w", query("wnfr_t"))
      steps("wnfr_w").map(_._1) should contain("change_images_netted")
      withClue(s"change-feed rows read for a feed of $Feed rows: ") {
        read should be <= 2L * Feed
      }
    }
  }
}
