package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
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

  it("logs a subscription definition once per incremental, skipped and idle refresh in SHOW and export") {
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L) shouldBe true
    restartSpark(extraSparkConf)
    val source = "qexport_skip_src"
    val view   = "qexport_skip_mv"
    spark.sql(s"CREATE TABLE $source (k INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $source " +
        "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    ).collect()
    val definition = MvCatalog.lookup(spark, TableIdentifier(view)).get.querySql
    def check(outcome: String): Unit = {
      capture(outcome, s"REFRESH MATERIALIZED VIEW $view")
      val result     = terminal(outcome)
      val invocation = result.path("invocations").get(0)
      invocation.path("outcome").asText() shouldBe outcome
      val id       = invocation.path("refresh_id").asText()
      val exported = records(result).filter(_.path("category").asText() == "original_query")
      exported.map(_.path("refresh_id").asText()) shouldBe Vector(id)
      exported.head.path("sql_text").asText() shouldBe definition
      val logged = sql("SHOW OPENIVM QUERY LOG").collect().toVector.filter { row =>
        row.getAs[String]("refresh_id") == id && row.getAs[String]("category") == "original_query"
      }
      logged.map(_.getAs[String]("sql_text")) shouldBe Vector(definition)
      logged.head.getAs[Int]("stmt_order") shouldBe -1
      logged.head.getAs[Long]("duration_ms") shouldBe -1L
    }
    sql(s"INSERT INTO $source VALUES (2), (2)")
    check("incremental_executed")
    sql(s"DELETE FROM $source WHERE k = 1")
    check("noop_fast_exit")
    check("no_pending_deltas")
    assertMvCorrect(view, "SELECT * FROM VALUES (1), (2), (2) AS t(k)")
  }
}
