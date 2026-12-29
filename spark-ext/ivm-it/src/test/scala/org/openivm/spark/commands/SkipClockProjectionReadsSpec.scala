package org.openivm.spark.commands

import org.apache.logging.log4j.LogManager
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageCompleted, SparkListenerTaskEnd}
import org.apache.spark.sql.WindowNettedFeedReadsAccess
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{LocalDate, ZoneOffset}
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.atomic.AtomicLong
import scala.util.Try

class SkipClockProjectionReadsSpec extends IvmParitySpecBase("skip-clock-projection-reads") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private def reads(source: String)(body: => Unit): (Long, Long) = {
    val rows  = new AtomicLong()
    val parts = new AtomicLong()
    val seen  = Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean]())
    def visit(plan: SparkPlan): Unit = plan match {
      case p: AdaptiveSparkPlanExec => visit(p.executedPlan)
      case p: QueryStageExec        => visit(p.plan)
      case p: InMemoryTableScanExec => visit(p.relation.cacheBuilder.cachedPlan)
      case scan: FileSourceScanExec if seen.add(scan) =>
        if (
          scan.relation.location.rootPaths
            .exists(p => p.toUri.getPath.split("/").contains(source) && !p.toString.contains("_delta_log"))
        )
          rows.addAndGet(scan.metrics("numOutputRows").value)
      case p => p.children.foreach(visit); p.subqueries.foreach(visit)
    }
    val sc = spark.sparkContext
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case e: SparkListenerSQLExecutionEnd =>
          WindowNettedFeedReadsAccess.qe(e).flatMap(q => Try(q.executedPlan).toOption).foreach(visit)
        case _ =>
      }
      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = e.stageInfo.rddInfos
        .filter(_.callSite.contains("RetainedDeltaRows"))
        .foreach(r => parts.addAndGet(r.numPartitions.toLong))
    }
    OpenIvmCostCountBus.drain(sc); sc.addSparkListener(listener)
    try { body; OpenIvmCostCountBus.drain(sc); rows.get() -> parts.get() }
    finally sc.removeSparkListener(listener)
  }

  it("reads only appends while all rolling rank winners survive the forward date floor") {
    val src    = "scpr_rank_src"
    val ledger = "scpr_rank_ledger"
    val mv     = "scpr_rank_mv"
    val start  = LocalDate.now(ZoneOffset.UTC)
    def at[A](day: LocalDate)(f: => A): A =
      EvaluationClock.withFixedClock(day.atTime(12, 0).toInstant(ZoneOffset.UTC))(f)
    def query(t: String, clock: String): String =
      s"SELECT k, id, event_date FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC, struct(*)) AS rn " +
        s"FROM $t WHERE event_date >= date_sub($clock, 90)) r WHERE rn=1"
    Seq(src, ledger).foreach { t =>
      sql(s"CREATE TABLE $t (k INT, id BIGINT, event_date DATE) USING DELTA")
      sql(s"INSERT INTO $t SELECT 1, id, IF(id < 4095, DATE '${start.minusDays(90)}', DATE '$start') FROM range(4096)")
      sql(s"INSERT INTO $t VALUES (2, 10, DATE '$start'), (2, 9, DATE '${start.plusDays(15)}')")
    }
    at(start)(
      sql(
        s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
          query(s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')", "current_date()")
      ).collect()
    )
    Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (1, 5000, DATE '$start')"))
    val day   = start.plusDays(1)
    val total = new AtomicLong()
    val sc    = spark.sparkContext
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(m => total.addAndGet(m.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      at(day)(refreshMv(mv))
      OpenIvmCostCountBus.drain(sc)
    } finally sc.removeSparkListener(listener)
    assertMvCorrect(mv, query(ledger, s"DATE '$day'"))
    LogManager.getLogger(getClass).info(s"SIS_RANK task_input_records=${total.get()}")
    withClue("rolling rank task input records including the two-key target: ") { total.get() should be < 1024L }
    sql(s"DELETE FROM $src WHERE k=2 AND id=9")
    val later = start.plusDays(92)
    at(later)(refreshMv(mv))
    assertMvCorrect(mv, query(ledger, s"DATE '$later'"))
  }

  it("measures accepted input reads with a fixed append and expiry at increasing history sizes") {
    val start = LocalDate.now(ZoneOffset.UTC)
    val opt   = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    for (partitioned <- Seq(true, false); n <- Seq(256, 4096)) {
      val prefix = s"scpr_${if (partitioned) "p" else "u"}$n"
      val src    = prefix + "_src"; val ledger = prefix + "_ledger"; val view = prefix + "_mv"
      val parts  = if (partitioned) " PARTITIONED BY (event_date)" else ""
      def query(t: String, clock: String) = {
        val date = if (partitioned) "event_date" else "event_date AS observed_on"
        s"SELECT id, $date FROM $t WHERE event_date >= date_sub($clock, 90)"
      }
      def at[A](day: LocalDate)(f: => A): A =
        EvaluationClock.withFixedClock(day.atTime(12, 0).toInstant(ZoneOffset.UTC))(f)
      Seq(src, ledger).foreach { t =>
        sql(s"CREATE TABLE $t (id BIGINT, event_date DATE) USING DELTA$parts")
        sql(
          s"INSERT INTO $t SELECT /*+ COALESCE(1) */ id, IF(id = 0, DATE '${start.minusDays(90)}', DATE '$start') FROM range($n)"
        )
      }
      at(start)(
        sql(
          s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $opt", "current_date()")}"
        ).collect()
      )
      val control = reads(src)(spark.table(src).select("id").collect())
      withClue(s"source scan control $src: ") { control._1 shouldBe n.toLong }
      def refresh(day: LocalDate): Unit = {
        val got = reads(src)(at(day)(refreshMv(view)))
        assertMvCorrect(view, query(ledger, s"DATE '$day'"))
        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view)).map(_.stepName).distinct
        LogManager.getLogger(getClass).info(s"SIS_CLOCK $prefix $day reads=$got")
        if (day == start.plusDays(1)) {
          steps should contain("calendar_projection_expiry")
          withClue(s"$prefix source rows read: ") { got._1 should be <= 4L }
          got._2 shouldBe 0L
        }
      }
      Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (42, DATE '$start')"))
      refresh(start.plusDays(1))
      sql(s"DELETE FROM $src WHERE id=42")
      refresh(start.plusDays(2))
      // Moving the clock back admits the previously expired row, even after its physical delete.
      if (!partitioned && n == 256) {
        sql(s"DELETE FROM $src WHERE id = 0")
        refresh(start)
        sql(s"UPDATE $src SET event_date = DATE '${start.minusDays(120)}' WHERE id = 7")
        Seq(src, ledger).foreach(t =>
          sql(s"INSERT INTO $t VALUES (7, DATE '$start'), (99, DATE '${start.minusDays(90)}')")
        )
        refresh(start.plusDays(3))
        Seq(src, ledger).foreach(t => sql(s"INSERT OVERWRITE TABLE $t VALUES (17, DATE '$start'), (17, DATE '$start')"))
        refresh(start.plusDays(4))
      }
    }
  }
}
