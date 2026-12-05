package org.openivm.spark.parity

import org.openivm.spark.parity.base.InterceptMode

/** Intercept-mode entry point for [[DistinctUnionScenarios]]. */
class DistinctUnionSpec extends DistinctUnionScenarios with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled" -> "true",
    "spark.openivm.refresh.unionProjectedNetZero.enabled" -> "true",
    "spark.openivm.stateSync.async.enabled"               -> "false"
  )

  it("consumes signed changes that cancel below DISTINCT and propagates later changes") {
    sql("CREATE TABLE issue_left (code STRING, revision INT) USING DELTA")
    sql("CREATE TABLE issue_right (code STRING, revision INT) USING DELTA")
    sql("INSERT INTO issue_left VALUES ('abc', 1), ('abc', 2), (NULL, 1)")
    sql("INSERT INTO issue_right VALUES ('def', 1)")
    val query = """WITH issues AS (SELECT UPPER(code) AS code FROM issue_left UNION
                  |SELECT UPPER(code) AS code FROM issue_right) SELECT code FROM issues""".stripMargin
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW codes $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW code_copies REFRESH POLICY INCREMENTAL STRICT AS SELECT code FROM codes")

    sql("UPDATE issue_left SET revision = 3 WHERE revision = 1")
    sql("DELETE FROM issue_left WHERE revision = 2")
    sql("INSERT INTO issue_right VALUES ('ABC', 2)")
    def outcome = sql(s"REFRESH MATERIALIZED VIEW codes EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")
    outcome shouldBe "runtime_empty_delta_skip"
    outcome shouldBe "no_pending_deltas"
    assertMvCorrect("codes", query)

    sql("UPDATE issue_right SET code = 'ghi' WHERE code = 'def'")
    outcome shouldBe "incremental_executed"
    refreshMv("code_copies")
    assertMvCorrect("codes", query)
    assertMvCorrect("code_copies", query)
  }
}
