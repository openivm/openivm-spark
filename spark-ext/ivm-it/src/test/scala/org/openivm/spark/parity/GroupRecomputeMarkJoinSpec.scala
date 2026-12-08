package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class GroupRecomputeMarkJoinScenarios extends IvmParitySpecBase("group-recompute-mark-join") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("refreshes distinct drilldown metrics over a filtered date spine after mixed DML") {
    sql("CREATE TABLE grmj_calendar (day DATE, date_key INT) USING DELTA")
    sql(
      "INSERT INTO grmj_calendar VALUES (DATE '2026-01-31', 1), (DATE '2026-02-28', 2), (DATE '2026-02-27', 3), (NULL, 4)"
    )
    sql("CREATE TABLE grmj_events (id INT, day DATE, product STRING, tier BOOLEAN, customer INT) USING DELTA")
    sql(
      "INSERT INTO grmj_events VALUES (1, DATE '2026-01-31', 'db', NULL, 10), (2, DATE '2026-01-31', 'db', NULL, 10), (3, DATE '2026-02-28', 'db', NULL, 11)"
    )
    val body = """WITH metrics AS (
      |  SELECT day, product, tier, count(DISTINCT CASE WHEN customer > 0 THEN customer END) AS customers
      |  FROM grmj_events GROUP BY day, product, tier
      |), dimensions AS (SELECT DISTINCT product, tier FROM metrics),
      |spine AS (
      |  SELECT day, date_key FROM grmj_calendar WHERE day IN (
      |    SELECT report_day FROM (
      |      SELECT EXPLODE(CASE WHEN DATE '2026-01-01' <= DATE '2026-02-28'
      |        THEN SEQUENCE(DATE '2026-01-01', DATE '2026-02-28', INTERVAL 1 DAY)
      |        ELSE CAST(ARRAY() AS ARRAY<DATE>) END) AS report_day
      |    ) WHERE report_day = LAST_DAY(report_day)
      |  )
      |)
      |SELECT s.day, s.date_key, d.product, d.tier, COALESCE(m.customers, 0) AS customers
      |FROM spine s CROSS JOIN dimensions d LEFT JOIN metrics m
      |ON s.day = m.day AND d.product = m.product AND d.tier <=> m.tier""".stripMargin
    val mv = "grmj_mv"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.GroupRecompute
    assertMvCorrect(mv, body)
    sql("INSERT INTO grmj_events VALUES (4, DATE '2026-01-31', 'new', true, 12)")
    sql("UPDATE grmj_events SET customer = 13 WHERE id = 1")
    sql("DELETE FROM grmj_events WHERE id = 3")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect(mv, body)
  }
}

class GroupRecomputeMarkJoinSpec    extends GroupRecomputeMarkJoinScenarios with InterceptMode
class GroupRecomputeMarkJoinCdfSpec extends GroupRecomputeMarkJoinScenarios with CdfMode
