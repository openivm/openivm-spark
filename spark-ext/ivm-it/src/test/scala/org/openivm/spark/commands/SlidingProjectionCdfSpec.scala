package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SlidingProjectionCdfSpec extends IvmParitySpecBase("sliding-projection") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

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
    def slide(time: String, expectedStep: (String, String)): Unit = {
      val refresh = EvaluationClock.withFixedClock(Instant.parse(s"2026-04-01T${time}Z")) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
      assertMvCorrect(view, query.replace(s"$source $policy", accepted).replace(clock, s"TIMESTAMP '2026-04-01 $time'"))
      val steps = RefreshProfileCatalog
        .scanAll(spark)
        .filter(r => r.refreshId == refresh && r.stepName.startsWith("clock_window_"))
        .map(r => r.stepName -> r.detail)
        .toMap
      withClue(steps) { steps.get(expectedStep._1) shouldBe Some(expectedStep._2) }
    }
    slide("00:30:00", "clock_window_signed_projection" -> "signed_rows=4")
    sql(s"INSERT INTO $source SELECT * FROM $source WHERE id=2")
    slide("01:01:00", "clock_window_range_expiry" -> "column=`t`;inputs=1")
    slide("02:01:00", "clock_window_range_expiry" -> "column=`t`;inputs=0")
  }

  it("slides unchanged UNION ALL inputs without revisiting their interior") {
    val sources = Seq("sl506_left_src", "sl506_right_src")
    val view    = "sl506_union_mv"
    val hash    = "0b2ff0a335543309ed1f15068e29d537"
    val policy  = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val clock   = "current_timestamp()"
    def branch(source: String): String =
      s"""SELECT id, stamp FROM $source $policy
         |WHERE ym BETWEEN date_format(date_sub(to_date($clock),9),'yyyyMM') AND date_format($clock,'yyyyMM')
         |AND stamp BETWEEN date_trunc('HOUR',$clock) - INTERVAL 197 HOURS AND $clock""".stripMargin
    val query = sources.map(branch).mkString(" UNION ALL ")
    sources.foreach { source =>
      sql(s"""CREATE TABLE $source USING DELTA PARTITIONED BY (ym) AS
             |SELECT id, TIMESTAMP '2026-03-29 06:00:00' AS stamp,'202603' AS ym FROM range(1024)""".stripMargin)
      sql(s"""INSERT INTO $source VALUES
             |(-1,TIMESTAMP '2026-03-23 18:00:00','202603'),
             |(-2,TIMESTAMP '2026-04-01 00:30:00','202604'),
             |(-3,TIMESTAMP '2026-04-02 00:30:00','202604')""".stripMargin)
    }
    def at[A](instant: String)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(instant))(f)
    at("2026-03-31T23:30:00Z") {
      sql(s"""CREATE MATERIALIZED VIEW $view
             |TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
             |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin).collect()
    }
    def slide(instant: String, expectedImages: Long): Unit = {
      val refresh = at(instant) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
      assertMvCorrect(view, query.replace(policy, "").replace(clock, s"TIMESTAMP '$instant'"))
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refresh)
      withClue(steps.map(r => r.stepName -> r.detail)) {
        steps.find(_.stepName == "clock_window_signed_projection").map(_.detail) shouldBe
          Some(s"signed_rows=$expectedImages")
      }
    }
    slide("2026-04-01T00:30:00Z", 4L)
    sources.foreach(source => sql(s"INSERT INTO $source VALUES (5000,TIMESTAMP '2026-03-30 12:00:00','202603')"))
    slide("2026-04-01T01:30:00Z", 2L)
    sources.foreach(source => sql(s"OPTIMIZE $source WHERE ym='202604'").collect())
    slide("2026-04-01T02:30:00Z", 0L)
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.retentionDurationCheck.enabled" -> "false")) {
      sources.foreach(source => sql(s"VACUUM $source RETAIN 0 HOURS").collect())
    }
    slide("2026-04-01T03:30:00Z", 0L)
    val stopped = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("sl506 stopped")) {
        at("2026-04-02T00:30:00Z") {
          sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
        }
      }
    }
    Iterator.iterate[Throwable](stopped)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("sl506 stopped")
    at("2026-04-02T00:30:00Z") {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    }
    assertMvCorrect(view, query.replace(policy, "").replace(clock, "TIMESTAMP '2026-04-02 00:30:00'"))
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
