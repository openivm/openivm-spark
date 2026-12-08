package org.openivm.spark.parity

import org.openivm.spark.common.{ChangeWatermark, FeatureGate, GroupedDistinctState, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.CdfMode

class RefreshPolicyCdfSpec extends RefreshPolicyScenarios with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf.updated(FeatureGate.GroupedWindowStateEnabledKey, "true")

  it("applies AUTO recomputes to a STRICT child and advances its CDF watermark") {
    val source = "rp_cdf_auto_src"
    val parent = "rp_cdf_auto_parent"
    val child  = "rp_cdf_auto_child"
    sql(s"CREATE TABLE $source (id INT, k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1, 20), (2, 1, 3), (3, 2, 7)")
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY AUTO AS " +
        s"SELECT id, k, v, current_timestamp() AS observed_at FROM $source"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total FROM $parent GROUP BY k"
    )
    val parentId = spark.sessionState.sqlParser.parseTableIdentifier(parent)
    val childId  = spark.sessionState.sqlParser.parseTableIdentifier(child)
    MvCatalog.lookup(spark, parentId).get.refreshType shouldBe RefreshTypeCode.FullRefresh
    def childMeta    = MvCatalog.lookup(spark, childId).get
    val parentSource = childMeta.sourceTables.head
    def checkWatermark(): Unit =
      childMeta.changeWatermarks.get(parentSource) shouldBe Some(ChangeWatermark.DeltaVersion(mvDataVersion(parent)))

    checkWatermark()

    def verifyRefresh(): Unit = {
      refreshMv(parent)
      refreshMv(child)
      checkWatermark()
      assertMvCorrect(child, s"SELECT k, SUM(v) AS total FROM $source GROUP BY k")
    }

    sql(s"INSERT INTO $source VALUES (4, 3, 100), (5, 1, 2)")
    verifyRefresh()
    sql(s"UPDATE $source SET k = 2, v = 8 WHERE id = 1")
    sql(s"DELETE FROM $source WHERE id = 4")
    verifyRefresh()
  }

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
