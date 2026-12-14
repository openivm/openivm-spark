package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class UnionRepairKeysCdfSpec extends IvmParitySpecBase("union-repair-keys") with CdfMode {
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

  it("uses every affected lookup key from a self-join, including the old side of a move") {
    sql("CREATE TABLE child_feed(k INT, d INT, parent INT) USING DELTA")
    sql("CREATE TABLE parent_feed(k INT, d INT, parent INT) USING DELTA")
    sql("INSERT INTO child_feed VALUES(1, 1, 10), (1, 1, 10), (2, NULL, 11)")
    sql("INSERT INTO parent_feed VALUES(10, 1, 20)")
    val q = """WITH feeds AS (
      | SELECT k,d,parent FROM child_feed UNION ALL SELECT k,d,parent FROM parent_feed
      |)
      |SELECT a.k, a.d, b.parent AS ancestor
      |FROM feeds a LEFT JOIN feeds b ON a.parent=b.k AND a.d <=> b.d""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW hierarchy $policy AS $q")
    val counts = "SELECT d, COUNT(ancestor) AS n FROM hierarchy GROUP BY d"
    sql(s"CREATE MATERIALIZED VIEW hierarchy_counts $policy AS $counts")
    def check(): Unit = {
      refreshMv("hierarchy")
      refreshMv("hierarchy_counts")
      assertMvCorrect("hierarchy", q)
      assertMvCorrect("hierarchy_counts", counts)
    }
    sql("INSERT INTO parent_feed VALUES (10, 1, 30), (11, NULL, 40)")
    check()
    sql("UPDATE parent_feed SET d=2 WHERE parent=30")
    check()
    sql("DELETE FROM parent_feed WHERE parent=20")
    check()
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "union_lookup_affected_keys") shouldBe 3
  }

  it("fuses inserts from UNION ALL arms but keeps ordinary grouped repair on retractions") {
    sql("CREATE TABLE a_amounts(k INT, v BIGINT) USING DELTA")
    sql("CREATE TABLE b_amounts(k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO a_amounts VALUES(1, 3), (2, NULL), (NULL, 2)")
    sql("INSERT INTO b_amounts VALUES(1, 2), (2, NULL)")
    val q = """WITH feeds AS (
      | SELECT k,v FROM a_amounts UNION ALL SELECT k,v FROM b_amounts
      |)
      |SELECT k, SUM(v) AS total, CASE WHEN k=1 THEN MAX(v)>=5 ELSE SUM(v)>=5 END AS flag
      |FROM feeds GROUP BY k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW combined REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("combined")
      assertMvCorrect("combined", q)
    }
    sql("INSERT INTO b_amounts VALUES(1, 5), (1, 5), (2, 6), (NULL, 2)")
    sql("INSERT INTO a_amounts VALUES(1, 1), (2, NULL)")
    check()
    sql("INSERT INTO a_amounts VALUES(1, 1), (2, 3)")
    check()
    sql("DELETE FROM b_amounts WHERE v=5")
    sql("INSERT INTO a_amounts VALUES(1, 1)")
    check()
    val inlined = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.stepName == "execute_refresh_sql_stmt" && r.detail.contains("stmt_kind=view_delta_inlined"))
    inlined shouldBe 2
  }
}
