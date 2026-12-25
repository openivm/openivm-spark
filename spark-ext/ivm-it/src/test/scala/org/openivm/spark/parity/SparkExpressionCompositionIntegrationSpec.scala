package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkExpressionCompositionScenarios extends IvmParitySpecBase("expression-composition") {
  self: IvmParityMode =>

  private def assertIncremental(mv: String, expected: Int): Unit = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe expected
  }

  describe("Composed Spark expression markers") {
    it("allows AUTO to refresh a generator with an unsupported native element type") {
      val source = "expr_comp_ntz_src"
      val mv     = "expr_comp_ntz_mv"
      sql(s"CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, TIMESTAMP '2025-02-03 01:02:03'), (2, NULL)")
      val query = s"SELECT t.id, CAST(x AS DATE) AS d FROM $source t " +
        "LATERAL VIEW EXPLODE(ARRAY(CAST(t.ts AS TIMESTAMP_NTZ))) v AS x"
      intercept[AnalysisException] {
        sql(s"CREATE MATERIALIZED VIEW ${mv}_strict REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      }.getMessage should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY AUTO AS $query").collect()
      assertIncremental(mv, RefreshTypeCode.FullRefresh)
      sql(s"UPDATE $source SET ts = TIMESTAMP '2026-01-01 01:02:03' WHERE id = 1")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("reports the same AUTO fallback for unsupported generator seeds in dry compile") {
      val source = "expr_comp_ntz_dry_src"
      val mv     = "expr_comp_ntz_dry"
      sql(s"CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA")
      val query = s"SELECT t.id, CAST(x AS DATE) AS d FROM $source t " +
        "LATERAL VIEW EXPLODE(ARRAY(CAST(t.ts AS TIMESTAMP_NTZ))) v AS x"
      val explain = sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${mv}_explain AS $query").head().getString(0)
      explain should include("\"refresh_type_name\":\"FULL_REFRESH\"")
      explain should include("\"compile_refresh_type_name\":\"COMPILE_FAILED\"")
      val program = sql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ${mv}_show AS $query").head().getString(0)
      program should startWith("INSERT OVERWRITE TABLE")
      program should include(s"($query)")
    }

    it("preserves backslashes in folded SUBSTRING_INDEX literals") {
      val source = "expr_comp_folded_escape_src"
      val mv     = "expr_comp_folded_escape"
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1)")
      val query = s"SELECT id, SUBSTRING_INDEX(CONCAT(CHR(92), 'q:tail'), ':', 1) AS label FROM $source"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $source VALUES (2)")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("keeps lateral generator rows distinct from an input using the generated alias") {
      val source = "expr_comp_generator_shadow_src"
      val mv     = "expr_comp_generator_shadow"
      sql(s"CREATE TABLE $source (__openivm_gen_row_14 INT, items ARRAY<INT>) USING DELTA")
      sql(s"INSERT INTO $source VALUES (-999, ARRAY(1, 2))")
      val query = s"SELECT x FROM $source LATERAL VIEW EXPLODE(items) g AS x"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $source VALUES (-888, ARRAY(2, 2, 3))")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains COUNT_IF in grouped aggregates and window frames") {
      val source = "expr_comp_count_if_source"
      sql(s"CREATE TABLE $source (id INT, group_id INT, predicate BOOLEAN) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1, TRUE), (2, 1, NULL), (3, 1, FALSE), (4, 2, NULL)")
      val grouped = s"SELECT group_id, COUNT_IF(predicate) AS n FROM $source GROUP BY group_id"
      val windowed = s"""SELECT id, group_id, COUNT_IF(predicate) OVER (PARTITION BY group_id ORDER BY id, predicate
        | ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS n FROM $source""".stripMargin
      val views = Seq(
        ("expr_comp_count_if_grouped", grouped, RefreshTypeCode.AggregateGroup),
        ("expr_comp_count_if_windowed", windowed, RefreshTypeCode.WindowPartition)
      )
      views.foreach { case (mv, query, strategy) =>
        sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
        assertIncremental(mv, strategy)
        assertMvCorrect(mv, query)
      }
      sql(s"UPDATE $source SET predicate = FALSE WHERE id = 1")
      sql(s"DELETE FROM $source WHERE id = 4")
      sql(s"INSERT INTO $source VALUES (5, 1, TRUE), (6, 1, NULL), (7, 3, FALSE)")
      views.foreach { case (mv, query, strategy) =>
        refreshMv(mv)
        assertIncremental(mv, strategy)
        assertMvCorrect(mv, query)
      }
    }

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
      sql("CREATE TABLE expr_comp_arrays_source (id INT, s STRING, tag_json STRING, tags ARRAY<STRING>) USING DELTA")
      sql("""INSERT INTO expr_comp_arrays_source VALUES
        | (1, 'Tests.Alpha/base-17', '["one","two"]', ARRAY('left', 'right')),
        | (2, 'Suite.Beta/stage-21', '["three"]', ARRAY('only')), (3, NULL, NULL, NULL)""".stripMargin)
      val query = """SELECT id, SPLIT(s, '/')[1] AS file_path, SPLIT(s, '/')[0] AS stage_map,
        | CAST(SPLIT(s, '-')[1] AS INT) AS cve_number, SPLIT(s, '\\.')[0] AS step,
        | CASE WHEN NOT (LOWER(SPLIT(s, '\\.')[0]) = 'tests')
        | THEN SPLIT(s, '\\.')[1] ELSE ELEMENT_AT(SPLIT(s, '\\.'), -1) END AS suite,
        | ELEMENT_AT(SPLIT(REGEXP_REPLACE(s, '^/', ''), '/'), -1) AS table_name,
        | ELEMENT_AT(FROM_JSON(tag_json, 'array<string>'), 1) AS tag,
        | tags[0] AS first_tag, ELEMENT_AT(tags, 1) AS first_element
        | FROM expr_comp_arrays_source""".stripMargin
      val mv = "expr_comp_arrays_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql("UPDATE expr_comp_arrays_source SET s = 'Suite.Gamma/other-31', tags = ARRAY('new', 'left') WHERE id = 1")
      sql("DELETE FROM expr_comp_arrays_source WHERE id = 2")
      sql("""INSERT INTO expr_comp_arrays_source VALUES (4, 'Tests.Delta/new-42', '["four"]', ARRAY('four'))""")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains token normalization with scoped Spark lambdas") {
      sql("CREATE TABLE expr_comp_lambda_source (id INT, token STRING, suffix STRING) USING DELTA")
      sql("""INSERT INTO expr_comp_lambda_source VALUES
        | (1, 'API_http--client', '!'), (2, 'a__SLOW_test', '?'), (3, NULL, NULL), (4, '', '')""".stripMargin)
      val query = """SELECT id,
        | CASE WHEN token IS NULL OR TRIM(token) = '' THEN '' ELSE CONCAT_WS(' ',
        | TRANSFORM(FILTER(SPLIT(REGEXP_REPLACE(token, '[_-]+', ' '), '\\s+'), w -> LENGTH(w) > 0),
        | w -> CASE WHEN w RLIKE '^[A-Z]+$' THEN w WHEN LENGTH(w) = 1 THEN UPPER(w)
        | ELSE CONCAT(UPPER(SUBSTR(w, 1, 1)), LOWER(SUBSTR(w, 2))) END)) END AS normalized_token,
        | CONCAT_WS(' ', TRANSFORM(SPLIT(token, '_'), w -> CONCAT(w, suffix))) AS captured_suffix
        | FROM expr_comp_lambda_source""".stripMargin
      val mv = "expr_comp_lambda_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql("UPDATE expr_comp_lambda_source SET suffix = '-', token = 'NEW--a_b' WHERE id = 1")
      sql("DELETE FROM expr_comp_lambda_source WHERE id = 2")
      sql("INSERT INTO expr_comp_lambda_source VALUES (5, 'next_API', '!')")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
    }

    it("maintains a Spark REVERSE lambda under AUTO") {
      val source = "expr_comp_reverse_lambda_source"
      val mv     = "expr_comp_reverse_lambda_mv"
      sql(s"CREATE TABLE $source (id INT, tags ARRAY<STRING>) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, ARRAY('one', 'TWO')), (2, NULL)")
      val query = s"SELECT id, CONCAT_WS(',', TRANSFORM(tags, x -> REVERSE(x))) AS v FROM $source"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY AUTO AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      sql(s"UPDATE $source SET tags = ARRAY('next', 'Tag') WHERE id = 1")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains Spark directional trim and OS normalization") {
      sql("CREATE TABLE expr_comp_trim_source (id INT, os_name STRING, os_sku STRING, chars STRING) USING DELTA")
      sql("""INSERT INTO expr_comp_trim_source VALUES
        | (1, ' _Linux_ ', 'Enterprise!?', '_'), (2, 'xyLinuxxy', '', 'xy'), (3, NULL, NULL, NULL)""".stripMargin)
      val query = """SELECT id, REGEXP_REPLACE(TRIM('_' FROM LOWER(REGEXP_REPLACE(CONCAT(
        | COALESCE(NULLIF(TRIM(os_name), ''), 'unknown'), '_', COALESCE(NULLIF(TRIM(os_sku), ''), 'Unknown')
        | ), '[^a-zA-Z0-9_]', '_'))), '__+', '_') AS os,
        | TRIM(BOTH chars FROM os_name) AS both_ends, TRIM(LEADING FROM os_name) AS leading_space,
        | TRIM(TRAILING chars FROM os_name) AS trailing_ends FROM expr_comp_trim_source""".stripMargin
      val mv = "expr_comp_trim_mv"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql("INSERT INTO expr_comp_trim_source VALUES (5, 'abEdgeba', 'Preview!?', 'ab')")
      sql("UPDATE expr_comp_trim_source SET os_name = 'bbTransientab' WHERE id = 5")
      sql("DELETE FROM expr_comp_trim_source WHERE id = 5")
      sql("UPDATE expr_comp_trim_source SET os_name = 'xxNewyy', chars = 'xy' WHERE id = 1")
      sql("DELETE FROM expr_comp_trim_source WHERE id = 2")
      sql("INSERT INTO expr_comp_trim_source VALUES (4, ' __New__ ', 'RELEASE', '_')")
      refreshMv(mv)
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
    }

    it("keeps INITCAP literals and NULL correct during a strict projection refresh") {
      val source = "expr_comp_initcap_source"
      val mv     = "expr_comp_initcap_mv"
      sql(s"CREATE TABLE $source (id INT, s STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 'mIxEd cAsE'), (2, NULL)")
      val query = s"SELECT id, INITCAP(s) AS v, INITCAP('hello') AS g, INITCAP(NULL) AS h FROM $source"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.SimpleProjection)
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $source VALUES (3, 'fReSh rOw'), (4, NULL)")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("allows AUTO CREATE and REFRESH with window and subquery operands") {
      val source = "expr_comp_marker_input_source"
      val lookup = "expr_comp_marker_input_lookup"
      sql(s"CREATE TABLE $source (id INT, g INT, s STRING, d DATE) USING DELTA")
      sql(s"CREATE TABLE $lookup (s STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1, 'xabcx', DATE '2024-01-01')")
      sql(s"INSERT INTO $lookup VALUES ('xabcx')")
      val queries = Seq(
        s"SELECT g, TRUNC(MAX(d) OVER (PARTITION BY g), 'MM') AS v FROM $source",
        s"SELECT id, (COLLECT_LIST(s) OVER (PARTITION BY g ORDER BY id))[0] AS v FROM $source",
        s"SELECT id, TRIM(BOTH 'x' FROM MAX(s) OVER w) AS v FROM $source WINDOW w AS (PARTITION BY g)",
        s"SELECT id, TRIM(BOTH 'x' FROM (SELECT MAX(s) FROM $lookup)) AS v FROM $source"
      )
      val views = queries.zipWithIndex.map { case (query, index) =>
        val mv      = s"expr_comp_marker_input_$index"
        val explain = sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${mv}_explain AS $query").head().getString(0)
        explain should include("\"eligible\":false")
        explain should include("\"refresh_type_name\":\"FULL_REFRESH\"")
        explain should include("\"compile_refresh_type_name\":\"COMPILE_FAILED\"")
        explain should include("\"reason\":\"compile_failed\"")
        val program = sql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ${mv}_show AS $query").head().getString(0)
        program should startWith("INSERT OVERWRITE TABLE")
        program should include(s"($query)")
        sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY AUTO AS $query")
        assertIncremental(mv, RefreshTypeCode.FullRefresh)
        assertMvCorrect(mv, query)
        mv -> query
      }
      sql(s"INSERT INTO $source VALUES (2, 1, 'xzzzx', DATE '2024-02-01')")
      sql(s"INSERT INTO $lookup VALUES ('xzzzx')")
      views.foreach { case (mv, query) =>
        refreshMv(mv)
        assertMvCorrect(mv, query)
      }
    }

    it("allows AUTO directional trim around a window expression") {
      val source = "expr_comp_trim_window_source"
      val mv     = "expr_comp_trim_window_mv"
      sql(s"CREATE TABLE $source (id INT, g INT, s STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1, 'xabcx'), (2, 1, 'xbbx')")
      val query = s"SELECT id, TRIM(BOTH 'x' FROM MAX(s) OVER (PARTITION BY g)) AS v FROM $source"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY AUTO AS $query")
      assertMvCorrect(mv, query)
    }

    it("shares a directional trim between projection and grouping regardless of keyword case") {
      val source = "expr_comp_trim_group_source"
      val mv     = "expr_comp_trim_group_mv"
      sql(s"CREATE TABLE $source (id INT, s STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 'xax'), (2, 'a'), (3, 'xb')")
      val query = s"SELECT TRIM(BOTH 'x' FROM s) AS k, COUNT(*) AS n FROM $source GROUP BY trim(both 'x' from s)"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.AggregateGroup)
      sql(s"UPDATE $source SET s = 'xbx' WHERE id = 1")
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }

    it("keeps an incremental HAVING-only directional trim out of the backing output") {
      val source = "expr_comp_trim_having_source"
      val mv     = "expr_comp_trim_having_mv"
      sql(s"CREATE TABLE $source (id INT, g INT, s STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1, 'xxx'), (2, 2, 'xax')")
      val query = s"""SELECT g, MAX(s) AS mx, COUNT(*) AS n FROM $source
        |GROUP BY g HAVING TRIM(BOTH 'x' FROM MAX(s)) <> ''""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertIncremental(mv, RefreshTypeCode.AggregateHaving)
      assertMvCorrect(mv, query)
      sql(s"UPDATE $source SET s = CASE WHEN id = 1 THEN 'xzx' ELSE 'xxx' END")
      refreshMv(mv)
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
