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
