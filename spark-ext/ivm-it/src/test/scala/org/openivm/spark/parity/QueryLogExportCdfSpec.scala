package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshSqlLogAsyncFlusher}
import org.openivm.spark.parity.base.CdfMode

class QueryLogExportCdfSpec extends QueryLogExportScenarios with CdfMode {
  it("exports the original query when CREATE refuses colliding CDF feeds before initializing a Delta catalog") {
    // An earlier scenario restarts Spark with the logger off; restore the suite's capture gate first.
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L) shouldBe true
    restartSpark(extraSparkConf)
    sql("CREATE DATABASE IF NOT EXISTS qexport_feed_db")
    Seq("qexport_feed_db.qexport_feed", "default.qexport_feed").foreach { table =>
      sql(s"CREATE TABLE $table (id INT) USING DELTA")
    }
    val body     = "SELECT id FROM qexport_feed_db.qexport_feed UNION ALL SELECT id FROM default.qexport_feed"
    val previous = spark.conf.getOption(FeatureGate.CatalogBackendKey)
    spark.conf.set(FeatureGate.CatalogBackendKey, "delta")
    try {
      MvCatalog.mayInitializeDeltaCatalog(spark) shouldBe true
      intercept[AnalysisException] {
        capture("feed-collision", s"CREATE MATERIALIZED VIEW qexport_feed_mv REFRESH POLICY INCREMENTAL AS $body")
      }.getMessage should include("distinct source table names")
      MvCatalog.mayInitializeDeltaCatalog(spark) shouldBe true
    } finally
      previous.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
    val result = terminal("feed-collision", "failed")
    result.path("capture_complete").asBoolean() shouldBe true
    result.path("invocations").get(0).path("outcome").asText() shouldBe "create_failed"
    records(result).find(_.path("category").asText() == "original_query").get.path("sql_text").asText() shouldBe body
  }
}
