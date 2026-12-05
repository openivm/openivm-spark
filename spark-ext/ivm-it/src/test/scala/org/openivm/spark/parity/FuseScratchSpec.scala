package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.InterceptMode

/** Intercept-mode entry point for [[FuseScratchScenarios]]. */
class FuseScratchSpec extends FuseScratchScenarios with InterceptMode {
  it("keeps projection scratch in memory only for the terminal view") {
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.FuseScratchEnabledKey                         -> "false",
        FeatureGate.FuseScratchCascadeCacheEnabledKey             -> "false",
        "spark.openivm.refresh.terminalProjectionScratch.enabled" -> "true"
      )
    )
    sql("CREATE TABLE fuse_terminal_source (id INT, name STRING) USING DELTA")
    sql("INSERT INTO fuse_terminal_source VALUES (1, 'old'), (2, 'keep')")
    val query = "SELECT id, lower(name) AS name FROM fuse_terminal_source"
    sql(s"CREATE MATERIALIZED VIEW fuse_only_leaf REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW fuse_has_consumer REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW fuse_dependent REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM fuse_has_consumer")
    sql("UPDATE fuse_terminal_source SET name = 'New' WHERE id = 1")

    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("fuse_only_leaf")
    refreshMv("fuse_has_consumer")
    refreshMv("fuse_dependent")
    val fused = sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .filter(_.getAs[String]("category") == "fused_view_delta_select")
      .map(_.getAs[String]("view_name").split("\\.").last.replace("`", ""))
    fused.toSet shouldBe Set("fuse_only_leaf", "fuse_dependent")
    assertMvCorrect("fuse_only_leaf", query)
    assertMvCorrect("fuse_has_consumer", query)
    assertMvCorrect("fuse_dependent", query)
  }
}
