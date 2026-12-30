package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SlidingProjectionCdfSpec extends IvmParitySpecBase("sliding-projection") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.session.timeZone" -> "UTC")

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
      val cdf = spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",v0+1).load(mvDataLocation(view))
      val counts = cdf.groupBy("_change_type").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
      counts shouldBe Map("delete" -> 8L, "insert" -> 8L)
    }
  }
}
