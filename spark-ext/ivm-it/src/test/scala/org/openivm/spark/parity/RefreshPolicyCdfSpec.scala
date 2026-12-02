package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, GroupedDistinctState, MvCatalog}
import org.openivm.spark.parity.base.CdfMode

class RefreshPolicyCdfSpec extends RefreshPolicyScenarios with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf.updated(FeatureGate.GroupedWindowStateEnabledKey, "true")

  it("never seeds grouped-window state for FULL and retires the prior incremental checkpoint on ALTER") {
    val source = "rp_cdf_rank_src"
    sql(s"CREATE TABLE $source(k BIGINT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,7),(1,8),(2,3)")
    val query = s"WITH g AS (SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM $source GROUP BY k) " +
      "SELECT k,n,d,s,RANK() OVER (ORDER BY n DESC) AS rank FROM g"
    val full     = "rp_cdf_rank_full"
    val switched = "rp_cdf_rank_switch"
    sql(s"CREATE MATERIALIZED VIEW $full REFRESH POLICY FULL AS $query")
    sql(s"CREATE MATERIALIZED VIEW $switched REFRESH POLICY INCREMENTAL AS $query")
    GroupedDistinctState.checkpoint(spark, full) shouldBe empty
    GroupedDistinctState.checkpoint(spark, switched) should not be empty
    sql(s"ALTER MATERIALIZED VIEW $switched SET REFRESH POLICY FULL")
    sql(s"INSERT INTO $source VALUES (2,1),(3,4)")
    for (view <- Seq(full, switched)) {
      refreshMv(view)
      assertMvCorrect(view, query)
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      MvCatalog.lookup(spark, name).get.properties.keys should not contain "_ivm_grouped_window_input_v1"
      GroupedDistinctState.checkpoint(spark, view) shouldBe empty
    }
  }
}
