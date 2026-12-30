package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SlidingProjectionCdfSpec extends IvmParitySpecBase("sliding-projection") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false"
  )

  it("reads clock-only boundary rows across feeds without rereading the window interior") {
    val sources = Seq("sl506_first", "sl506_second")
    val view    = "sl506_mv"
    val clock   = "current_timestamp()"
    val policy  = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val hash    = "162c7e30e6594d58b81408206e778306"
    def query(opts: String, asOf: String): String = sources
      .map { t =>
        s"""SELECT id FROM $t $opts
         |WHERE ym BETWEEN date_format(date_sub(to_date($asOf),9),'yyyyMM') AND date_format($asOf,'yyyyMM')
         |AND stamp BETWEEN date_trunc('HOUR',$asOf) - INTERVAL 197 HOURS AND $asOf""".stripMargin
      }
      .mkString(" UNION ALL ")
    sources.foreach { t =>
      sql(
        s"CREATE TABLE $t USING DELTA AS SELECT id, TIMESTAMP '2026-03-29 06:00:00' AS stamp, '202603' AS ym FROM range(4096)"
      )
      sql(
        s"INSERT INTO $t VALUES (0,TIMESTAMP '2026-04-01 00:30:00','202604'),(-1,TIMESTAMP '2026-04-01 00:50:00','202604')"
      )
    }
    def at[A](time: String)(f: => A): A = EvaluationClock.withFixedClock(Instant.parse(time + "Z"))(f)
    at("2026-03-31T23:30:00") {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS ${query(policy, clock)}"
      ).collect()
    }
    def advance(time: String): Long = {
      val total = new AtomicLong()
      val listener = new SparkListener {
        override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
          Option(e.taskMetrics).foreach(m => total.addAndGet(m.inputMetrics.recordsRead))
      }
      val sc = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        at(time)(sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect())
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(listener)
      assertMvCorrect(view, query("", s"TIMESTAMP '${time.replace('T', ' ')}'"))
      total.get()
    }
    val reads = Seq("2026-04-01T00:30:00", "2026-04-01T00:45:00").map(advance)
    advance("2026-03-31T23:30:00")
    withClue(s"clock-only task input records (entering duplicate, empty band): $reads") {
      reads.max should be < 1500L
    }
  }

  it("slides an hour horizon with a hidden month key over the accepted log rows") {
    val source = "sl412_hours_src"
    val view   = "sl412_hours_mv"
    val hash   = "4b692b649ba7489c57211529d35ce04c"
    val policy = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val clock  = "current_timestamp()"
    val query = s"""SELECT id, try_cast(stamp AS TIMESTAMP) AS t FROM $source $policy
      |WHERE ym BETWEEN date_format(date_sub(to_date($clock),9),'yyyyMM') AND date_format($clock,'yyyyMM')
      |AND try_cast(stamp AS TIMESTAMP) BETWEEN date_trunc('HOUR',$clock) - INTERVAL 197 HOURS AND $clock""".stripMargin
    sql(s"""CREATE TABLE $source USING DELTA AS
      |SELECT id,'2026-03-29 06:00:00' AS stamp,'202603' AS ym FROM range(8192)""".stripMargin)
    sql(s"""INSERT INTO $source VALUES
      |(-1,'2026-03-23 18:00:00','202603'), (-2,'2026-04-01 00:30:00','202604'),
      |(-3,'2026-03-30 12:00:00','202604'), (-4,NULL,'202604'), (-5,'2026-04-01 01:00:00','202604')""".stripMargin)
    EvaluationClock.withFixedClock(Instant.parse("2026-03-31T23:30:00Z")) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    sql(s"DELETE FROM $source WHERE id=0")
    sql(s"INSERT INTO $source SELECT * FROM $source WHERE id=1")
    val accepted = s"(SELECT * FROM $source UNION ALL SELECT 0L, '2026-03-29 06:00:00','202603') accepted"
    def slide(time: String, images: Int, date: String = "2026-04-01"): Unit = {
      val refresh = EvaluationClock.withFixedClock(Instant.parse(s"${date}T${time}Z")) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
      assertMvCorrect(view, query.replace(s"$source $policy", accepted).replace(clock, s"TIMESTAMP '$date $time'"))
      val steps = RefreshProfileCatalog
        .scanAll(spark)
        .filter(r => r.refreshId == refresh && r.stepName.startsWith("clock_window_"))
        .map(r => r.stepName -> r.detail)
        .toMap
      withClue(steps) { steps.get("clock_window_signed_projection") shouldBe Some(s"signed_rows=$images") }
    }
    slide("00:30:00", 4)
    sql(s"INSERT INTO $source SELECT * FROM $source WHERE id=2")
    slide("01:01:00", 2)
    slide("23:30:00", 4, "2026-03-31")
  }

  for (monthly <- Seq(true, false)) {
    val grain = if (monthly) "month" else "day"
    it(s"keeps interior $grain slices untouched when the horizon moves alongside late inserts and deletes") {
      val source = s"sl412_${grain}_src"
      val view   = s"sl412_${grain}_mv"
      val start  = if (monthly) "2025-03-01" else "2025-03-23"
      val period = if (monthly) "date_format(d, 'yyyyMM')" else "d"
      val step   = if (monthly) "MONTH" else "DAY"
      val clock  = "current_date()"
      val edge   = if (monthly) "to_timestamp(period,'yyyyMM')" else "period"
      val lower  = if (monthly) s"trunc(add_months($clock,-12),'MM')" else s"date_sub($clock,9)"
      val query  = s"SELECT * FROM $source WHERE region='west' AND $edge BETWEEN $lower AND $clock"
      def at[A](date: String)(f: => A): A =
        EvaluationClock.withFixedClock(Instant.parse(s"${date}T12:00:00Z"))(f)
      sql(s"""CREATE TABLE $source USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS
             |SELECT 'west' AS region, $period AS period, id, array(named_struct('v',id)) AS payload
             |FROM (SELECT explode(sequence(DATE '$start', DATE '2026-04-02', INTERVAL 1 $step)) AS d) dates
             |CROSS JOIN range(4)""".stripMargin)
      at("2026-03-31")(sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect())
      val late = if (monthly) "'202512'" else "DATE '2026-03-28'"
      val v0   = mvDataVersion(view)
      sql(s"DELETE FROM $source WHERE period=$late AND id=2")
      sql(s"INSERT INTO $source SELECT * FROM $source WHERE period=$late AND id=1")
      at("2026-04-01")(refreshMv(view))
      assertMvCorrect(view, query.replace(clock, "DATE '2026-04-01'"))
      val cdf = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", v0 + 1)
        .load(mvDataLocation(view))
      val counts = cdf.groupBy("_change_type").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
      counts shouldBe Map("delete" -> 8L, "insert" -> 8L)
    }
  }
}
