package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupedWindowKeysCdfSpec extends IvmParitySpecBase("grouped-window-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )
  it("replaces grouped window rows for all changed dates, including old and null keys") {
    sql("CREATE TABLE a_feed(id INT, ts TIMESTAMP, v INT) USING DELTA")
    sql("CREATE TABLE b_feed(id INT, ts TIMESTAMP, v INT) USING DELTA")
    sql("CREATE TABLE price(d DATE, multiplier INT) USING DELTA")
    sql("INSERT INTO a_feed VALUES(1, TIMESTAMP'2025-01-01 10:10:00', 1), (2, NULL, 3)")
    sql("INSERT INTO b_feed VALUES(3, TIMESTAMP'2025-01-02 12:00:00', 2)")
    sql("INSERT INTO price VALUES(DATE'2025-01-01', 2)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val q = """WITH feeds AS (
      | SELECT id, CAST(ts AS DATE) AS d, v FROM a_feed
      | UNION ALL SELECT id, CAST(ts AS DATE) AS d, v FROM b_feed
      |), scored AS (
      | SELECT d, SUM(v) OVER (PARTITION BY id, d) AS s FROM feeds
      |)
      |SELECT a.d, MAX(a.s * COALESCE(b.multiplier, 1)) AS high
      |FROM scored a LEFT JOIN price b ON a.d = b.d
      |GROUP BY a.d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW daily_score $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW totals $policy AS SELECT COUNT(*) AS n FROM daily_score")
    def check(): Unit = {
      refreshMv("daily_score")
      refreshMv("totals")
      assertMvCorrect("daily_score", q)
      assertMvCorrect("totals", s"SELECT COUNT(*) AS n FROM ($q)")
    }
    sql("INSERT INTO b_feed VALUES(1, TIMESTAMP'2025-01-01 11:10:00', 5), (2, NULL, 6)")
    check()
    sql("UPDATE a_feed SET ts=TIMESTAMP'2025-02-01 11:00:00' WHERE id=1")
    sql("DELETE FROM b_feed WHERE id=3")
    check()
    sql("UPDATE price SET multiplier=7")
    check()
    sql("DELETE FROM a_feed WHERE ts IS NULL")
    sql("DELETE FROM b_feed WHERE ts IS NULL")
    check()
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "group_window_affected_keys") shouldBe 4
  }
}
