package org.openivm.spark.parity

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkExpressionCompositionScenarios extends IvmParitySpecBase("expression-composition") {
  self: IvmParityMode =>

  private def assertIncremental(mv: String, expected: Int): Unit = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe expected
  }

  describe("Composed Spark expression markers") {
    it("incrementally maintains native scalars nested between Spark expressions") {
      sql("CREATE TABLE expr_comp_scalar_source (id INT, s STRING) USING DELTA")
      sql("INSERT INTO expr_comp_scalar_source VALUES (1, 'ÄBC'), (2, NULL), (3, 'ABC')")
      val query = """SELECT id, lower(reverse(s)) AS v, lower(reverse(lower(s))) AS nested
        |FROM expr_comp_scalar_source""".stripMargin
      val mv = "expr_comp_scalar_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql("UPDATE expr_comp_scalar_source SET s = 'ÖXY' WHERE id = 1")
      sql("DELETE FROM expr_comp_scalar_source WHERE id = 3")
      sql("INSERT INTO expr_comp_scalar_source VALUES (4, 'ÅPQ')")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains zero-based subscripts and one-based element_at") {
      sql("CREATE TABLE expr_comp_arrays_source (id INT, s STRING, tag_json STRING) USING DELTA")
      sql("""INSERT INTO expr_comp_arrays_source VALUES
        | (1, 'Tests.Alpha/base-17', '["one","two"]'),
        | (2, 'Suite.Beta/stage-21', '["three"]'), (3, NULL, NULL)""".stripMargin)
      val query = """SELECT id, SPLIT(s, '/')[1] AS file_path, SPLIT(s, '/')[0] AS stage_map,
        | CAST(SPLIT(s, '-')[1] AS INT) AS cve_number, SPLIT(s, '\\.')[0] AS step,
        | CASE WHEN NOT (LOWER(SPLIT(s, '\\.')[0]) = 'tests')
        | THEN SPLIT(s, '\\.')[1] ELSE ELEMENT_AT(SPLIT(s, '\\.'), -1) END AS suite,
        | ELEMENT_AT(SPLIT(REGEXP_REPLACE(s, '^/', ''), '/'), -1) AS table_name,
        | ELEMENT_AT(FROM_JSON(tag_json, 'array<string>'), 1) AS tag
        | FROM expr_comp_arrays_source""".stripMargin
      val mv = "expr_comp_arrays_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql("UPDATE expr_comp_arrays_source SET s = 'Suite.Gamma/other-31' WHERE id = 1")
      sql("DELETE FROM expr_comp_arrays_source WHERE id = 2")
      sql("""INSERT INTO expr_comp_arrays_source VALUES (4, 'Tests.Delta/new-42', '["four"]')""")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains Spark expressions around native aggregates") {
      sql("CREATE TABLE expr_comp_aggregate_source (id INT, g INT, s STRING) USING DELTA")
      sql("INSERT INTO expr_comp_aggregate_source VALUES (1, 1, 'ABC'), (2, 1, 'XYZ'), (3, 2, NULL)")
      val query = """SELECT g, lower(max(s)) AS v, lower(max(reverse(lower(s)))) AS nested
        |FROM expr_comp_aggregate_source GROUP BY g""".stripMargin
      val mv = "expr_comp_aggregate_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
      assertIncremental(mv, RefreshTypeCode.AggregateGroup)
      assertMvCorrect(mv, query)
      sql("DELETE FROM expr_comp_aggregate_source WHERE id = 2")
      sql("UPDATE expr_comp_aggregate_source SET s = 'ÖXY' WHERE id = 3")
      sql("INSERT INTO expr_comp_aggregate_source VALUES (4, 1, 'ÅPQ'), (5, 3, NULL)")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.AggregateGroup)
      assertMvCorrect(mv, query)
      sql("DELETE FROM expr_comp_aggregate_source WHERE g = 1")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.AggregateGroup)
      assertMvCorrect(mv, query)
    }
  }
}

class SparkExpressionCompositionCdfSpec       extends SparkExpressionCompositionScenarios with CdfMode
class SparkExpressionCompositionInterceptSpec extends SparkExpressionCompositionScenarios with InterceptMode
