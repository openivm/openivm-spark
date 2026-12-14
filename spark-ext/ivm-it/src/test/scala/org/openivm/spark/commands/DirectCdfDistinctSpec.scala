package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DirectCdfDistinctSpec extends IvmParitySpecBase("direct-cdf-distinct") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    DistinctPresence.SignedProjectionEnabledKey -> "true"
  )
  it("updates hidden UNION counts when copies disappear from either branch") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE east(id INT, k STRING) USING DELTA")
    sql("CREATE TABLE west(id INT, k STRING) USING DELTA")
    sql("INSERT INTO east VALUES (1,'x'),(2,'x'),(3,NULL)")
    sql("INSERT INTO west VALUES (1,'x'),(2,NULL)")
    val q = "SELECT k FROM east UNION SELECT k FROM west"
    sql(s"CREATE MATERIALIZED VIEW issues $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW issue_copy $policy AS SELECT k FROM issues")
    def check(): Unit = {
      refreshMv("issues")
      refreshMv("issue_copy")
      assertMvCorrect("issues", q)
      assertMvCorrect("issue_copy", q)
    }
    sql("DELETE FROM east WHERE id IN (2,3)")
    sql("UPDATE west SET k='y' WHERE id=1")
    check()
    sql("DELETE FROM east WHERE k='x'")
    sql("DELETE FROM west WHERE k IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("issues") && r.stepName == "cdf_distinct_count_merge") shouldBe 2
  }

  it("counts signed projection rows and appends only new UNION members") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE events (id INT, k STRING, x INT) USING DELTA")
    sql("INSERT INTO events VALUES (1, 'a', 1), (2, 'a', 1), (3, NULL, 3)")
    val counted = "SELECT DISTINCT k, x FROM events WHERE x > 0"
    sql(s"CREATE MATERIALIZED VIEW counted_events $policy AS $counted")
    val union = """WITH all_keys AS (
      |  SELECT k, x FROM counted_events
      |  UNION ALL SELECT 'fixed' AS k, x FROM counted_events
      |), combined AS (
      |  SELECT DISTINCT k, x, COALESCE(k, 'unknown') AS value_label FROM all_keys
      |) SELECT * FROM combined""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW combined_keys $policy AS $union")
    sql(s"CREATE MATERIALIZED VIEW key_count $policy AS SELECT COUNT(*) AS n FROM combined_keys")
    def check(): Unit = {
      refreshMv("counted_events")
      refreshMv("combined_keys")
      refreshMv("key_count")
      assertMvCorrect("counted_events", counted)
      assertMvCorrect("combined_keys", union)
      assertMvCorrect("key_count", s"SELECT COUNT(*) AS n FROM ($union)")
    }
    sql("INSERT INTO events VALUES (4, 'b', 1), (5, NULL, 3), (6, 'z', 0)")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet
    steps should contain("cdf_distinct_count_merge")
    steps should contain("cdf_distinct_union_append")
    sql("DELETE FROM events WHERE id IN (2,3)")
    check()
    sql("UPDATE events SET k='moved', x=4 WHERE id=4")
    check()
    sql("DELETE FROM events WHERE id IN (1,5)")
    check()
  }
}
