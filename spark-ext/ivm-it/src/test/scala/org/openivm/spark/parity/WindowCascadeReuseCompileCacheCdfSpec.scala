package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.CdfMode

class WindowCascadeReuseCompileCacheCdfSpec
    extends WindowCascadeReuseScenarios(compileCacheEnabled = true)
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    FeatureGate.ProfileRefreshKey             -> "true",
    FeatureGate.WindowSnapshotCacheEnabledKey -> "true"
  )

  it("binds a selective window once when the parent is locked and the target feed supplies the cascade") {
    sql("CREATE TABLE sw_input(k INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO sw_input VALUES (1,1,7),(1,3,8),(2,2,9)")
    sql("CREATE MATERIALIZED VIEW sw_parent AS SELECT * FROM default.sw_input")
    val query = "SELECT k,v FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC,v) rn " +
      "FROM default.sw_parent) ranked WHERE rn=1"
    sql(s"CREATE MATERIALIZED VIEW sw_latest REFRESH POLICY INCREMENTAL STRICT AS $query")
    val child = "SELECT k, v + 1 AS next_v FROM default.sw_latest"
    sql(s"CREATE MATERIALIZED VIEW sw_child REFRESH POLICY INCREMENTAL STRICT AS $child")

    def check(): Unit = {
      refreshMv("sw_parent")
      refreshMv("sw_latest")
      refreshMv("sw_child")
      assertMvCorrect("sw_latest", query)
      assertMvCorrect("sw_child", child)
    }
    sql("INSERT INTO sw_input VALUES (1,4,10),(3,3,5)")
    check()
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name IN ('sw_latest','default.sw_latest')")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    steps should contain("window_snapshot_bound")
    steps should contain("window_single_reader")
    sql("DELETE FROM sw_input WHERE k = 1 AND t = 4")
    check()

    // Beyond the integral literal limit, a single MERGE reads both the
    // materialized keys and the replacement rows from the locked parent.
    sql("DELETE FROM sw_input WHERE k = 2")
    sql("INSERT INTO sw_input SELECT CAST(id AS INT),5,7 FROM range(10001)")
    withoutLocatedReplace(check())
    val merged = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name IN ('sw_latest','default.sw_latest')")
      .select("step_name", "detail")
      .collect()
    merged.count(_.getString(0) == "window_merge_lazy_snapshot") shouldBe 1
    merged.exists(r =>
      r.getString(0) == "execute_refresh_sql_stmt" && r.getString(1).contains("stmt_kind=merge")
    ) shouldBe true
  }

  it("reads a selective window once when the feed pins its direct Delta source") {
    sql("CREATE TABLE sw_delta(k INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO sw_delta VALUES (1,1,7),(1,3,8),(2,2,9)")
    val query = "SELECT k,v FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC,v) rn " +
      "FROM default.sw_delta) ranked WHERE rn=1"
    sql(s"CREATE MATERIALIZED VIEW sw_direct REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("INSERT INTO sw_delta VALUES (1,4,10)")
    refreshMv("sw_direct")
    assertMvCorrect("sw_direct", query)
    sql("DELETE FROM sw_delta WHERE t=4")
    refreshMv("sw_direct")
    assertMvCorrect("sw_direct", query)
    sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name IN ('sw_direct','default.sw_direct') AND step_name='window_single_reader'")
      .count() shouldBe 2L
  }

  it("reuses a signed window program with fresh inputs but recompiles after a constraint change") {
    sql("CREATE TABLE wc_input(id INT,v INT) USING DELTA")
    sql("CREATE TABLE wc_dim(id INT,k INT) USING DELTA TBLPROPERTIES ('spark.openivm.unique_key'='id')")
    sql("INSERT INTO wc_input VALUES (1,8),(2,6)")
    sql("INSERT INTO wc_dim VALUES (1,10),(2,20)")
    sql("CREATE MATERIALIZED VIEW wc_parent AS SELECT * FROM wc_input")
    val query = "SELECT f.id,f.v,d.k,ROW_NUMBER() OVER (ORDER BY f.v,d.k,f.id) AS rn " +
      "FROM default.wc_parent f LEFT JOIN default.wc_dim d ON d.id=f.id"
    sql(s"CREATE MATERIALIZED VIEW wc_rank REFRESH POLICY INCREMENTAL STRICT AS $query")

    def check(hit: Boolean): Unit = {
      refreshMv("wc_rank")
      assertMvCorrect("wc_rank", query)
      val steps = sql("SHOW OPENIVM REFRESH PROFILE")
        .where("view_name IN ('wc_rank','default.wc_rank')")
        .select("step_name", "detail")
        .collect()
      steps.filter(_.getString(0) == "generate_refresh_sql.compile").last.getString(1) should include(
        s"compile_cache_hit=$hit"
      )
      steps.map(_.getString(0)) should contain("window_snapshot_bound")
    }
    sql("INSERT INTO wc_input VALUES (3,7)")
    refreshMv("wc_parent")
    check(hit = true)
    sql("UPDATE wc_dim SET k = 17 WHERE id = 1")
    check(hit = true)
    sql("ALTER TABLE wc_dim UNSET TBLPROPERTIES ('spark.openivm.unique_key')")
    sql("INSERT INTO wc_dim VALUES (3,4),(3,6)")
    check(hit = false)
  }
}
