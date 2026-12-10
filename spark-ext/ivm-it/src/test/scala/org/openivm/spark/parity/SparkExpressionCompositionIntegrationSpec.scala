package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkExpressionCompositionScenarios extends IvmParitySpecBase("expression-composition") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  private def assertIncremental(mv: String, expected: Int): Unit = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe expected
  }

  describe("Composed Spark expression markers") {
    it("incrementally transforms struct arrays in a max_by payload") {
      val source = "expr_comp_transform_members_src"
      val mv     = "expr_comp_transform_members_mv"
      sql(s"""CREATE TABLE $source
        |(id INT, g INT, items ARRAY<STRUCT<member_id:INT>>) USING DELTA
        |""".stripMargin)
      sql(s"""INSERT INTO $source VALUES
        |(1, 1, ARRAY(NAMED_STRUCT('member_id', 42), NULL, NAMED_STRUCT('member_id', CAST(NULL AS INT)))),
        |(2, 2, NULL), (3, 3, ARRAY())""".stripMargin)
      val query = s"""WITH candidates AS (
        | SELECT g, id, TRANSFORM(items, x -> NAMED_STRUCT('member', CAST(x.member_id AS STRING))) AS members
        | FROM $source
        |) SELECT g, MAX_BY(NAMED_STRUCT('members', members), id) AS winner FROM candidates GROUP BY g
        |""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      val reference = "expr_comp_transform_members_reference"
      sql(s"CREATE TABLE $reference USING DELTA AS $query")
      spark.table(mv).schema("winner") shouldBe spark.table(reference).schema("winner")
      assertMvCorrect(mv, query)
      sql(s"DELETE FROM $source WHERE id = 1")
      sql(s"INSERT INTO $source VALUES (4, 2, ARRAY(NAMED_STRUCT('member_id', 7)))")
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains computed struct ranks and typed null array payloads") {
      val source = "expr_comp_computed_rank_src"
      val mv     = "expr_comp_computed_rank_mv"
      sql(s"""CREATE TABLE $source
        |(id INT, g INT, ts TIMESTAMP, seq STRING, part STRING, items ARRAY<STRUCT<item_name:STRING>>) USING DELTA
        |""".stripMargin)
      sql(s"""INSERT INTO $source VALUES
        |(1, 1, timestamp_micros(-1), 'not a number', NULL, ARRAY(NAMED_STRUCT('item_name', 'old'))),
        |(2, 1, timestamp_micros(-1), '9007199254740993', NULL, ARRAY(NAMED_STRUCT('item_name', 'new'))),
        |(3, 2, timestamp_micros(0), NULL, NULL, ARRAY(NAMED_STRUCT('item_name', 'ignored')))""".stripMargin)
      val query = s"""WITH candidates AS (
        | SELECT g, ts, seq, part, items FROM $source WHERE g = 1
        | UNION ALL
        | SELECT g, ts, seq, part, CAST(NULL AS ARRAY<STRUCT<item_name:STRING>>) AS items FROM $source WHERE g <> 1
        |) SELECT g, WINDOW(ts, '1 day') AS event_day,
        | MAX_BY(NAMED_STRUCT('seq', seq, 'items', items), NAMED_STRUCT(
        |   'time', CAST(ts AS TIMESTAMP),
        |   'position', COALESCE(CAST(part AS STRING), ''),
        |   'sequence', COALESCE(TRY_CAST(seq AS DECIMAL(38, 0)), CAST(-1 AS DECIMAL(38, 0)))
        | )) AS winner
        | FROM candidates GROUP BY g, WINDOW(ts, '1 day')""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      sql(s"DELETE FROM $source WHERE id = 2")
      sql(s"INSERT INTO $source VALUES (4, 2, timestamp_micros(0), '2', 'part', NULL)")
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(mv, query)
    }

    it("incrementally maintains fixed daily window winners at epoch microsecond boundaries") {
      val source       = "expr_comp_daily_window_src"
      val mv           = "expr_comp_daily_window_mv"
      val previousZone = spark.conf.get("spark.sql.session.timeZone")
      spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
      try {
        sql(s"CREATE TABLE $source (id INT, g INT, ts TIMESTAMP, payload STRING) USING DELTA")
        sql(s"""INSERT INTO $source VALUES
          |(1, 1, timestamp_micros(-86400000001L), 'before day'),
          |(2, 1, timestamp_micros(-86400000000L), 'on day'),
          |(3, 1, timestamp_micros(-1), 'before epoch'),
          |(4, 1, timestamp_micros(0), 'epoch'),
          |(5, 2, CAST(NULL AS TIMESTAMP), 'null timestamp'),
          |(6, 3, timestamp_micros(0), 'filtered group'),
          |(10, 1, NULL, 'also ignored')""".stripMargin)
        val query = s"""WITH change_candidates AS (SELECT g, ts, payload, id FROM $source),
          | daily_winners AS (
          |   SELECT g, WINDOW(t.ts, '1 day') AS event_day,
          |     MAX_BY(NAMED_STRUCT('payload', payload), NAMED_STRUCT('ts', ts, 'id', id)) AS winner
          |   FROM change_candidates t WHERE (g = 1) OR (g = 2)
          |   GROUP BY g, window(t.ts, '1 day')
          | )
          | SELECT g, event_day, winner FROM daily_winners""".stripMargin
        sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
        assertIncremental(mv, RefreshTypeCode.AggregateGroup)
        val schema = sql(query).schema("event_day").dataType
        sql(s"SELECT event_day FROM $mv").schema("event_day").dataType shouldBe schema
        assertMvCorrect(mv, query)
        sql(s"UPDATE $source SET ts = timestamp_micros(86400000000L) WHERE id = 3")
        sql(s"DELETE FROM $source WHERE id = 1")
        sql(s"""INSERT INTO $source VALUES
          |(7, 1, timestamp_micros(86399999999L), 'last microsecond'),
          |(8, 2, timestamp_micros(-1), 'new group'),
          |(9, 2, NULL, 'still ignored')""".stripMargin)
        RefreshProfileCatalog.removeAll(spark)
        refreshMv(mv)
        RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
        assertMvCorrect(mv, query)
      } finally {
        spark.conf.set("spark.sql.session.timeZone", previousZone)
      }
    }

    it("keeps fixed daily window null filtering inside its SELECT scope") {
      val source = "expr_comp_scoped_window_src"
      val mv     = "expr_comp_scoped_window_mv"
      sql(s"CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, timestamp_micros(-1)), (2, NULL)")
      val bucket = "WINDOW(ts, '1 day')"
      val query  = s"SELECT id, $bucket AS event_day FROM $source"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      sql(s"UPDATE $source SET ts = timestamp_micros(0) WHERE id = 2")
      sql(s"INSERT INTO $source VALUES (3, NULL)")
      refreshMv(mv)
      assertMvCorrect(mv, query)

      val enclosing = s"""WITH per_day AS ($query)
        | SELECT s.id, per_day.event_day FROM $source s LEFT JOIN per_day ON s.id = per_day.id""".stripMargin
      val expected = sql(enclosing)
      val lowered =
        SparkExpressionPrepass.prepare(
          enclosing,
          caseSensitive = false,
          analyzedPlan = Some(expected.queryExecution.analyzed)
        )
      lowered.nativeSql should not include (bucket)
      val actual = sql(lowered.markers.restore(lowered.nativeSql))
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L

      val nonNullQuery = s"""WITH non_null AS (
        | SELECT id, COALESCE(ts, timestamp_micros(0)) AS ts FROM $source
        |) SELECT id, $bucket AS event_day FROM non_null""".stripMargin
      val nonNullWindow = sql(nonNullQuery)
      val nonNullLowered = SparkExpressionPrepass.prepare(
        nonNullQuery,
        caseSensitive = false,
        analyzedPlan = Some(nonNullWindow.queryExecution.analyzed)
      )
      val nonNullActual = sql(nonNullLowered.markers.restore(nonNullLowered.nativeSql))
      nonNullActual.schema("event_day").dataType shouldBe nonNullWindow.schema("event_day").dataType

      val sliding = query.replace(bucket, "WINDOW(ts, '1 day', '1 hour')")
      val plan    = sql(sliding).queryExecution.analyzed
      SparkExpressionPrepass.prepare(sliding, caseSensitive = false, analyzedPlan = Some(plan)).sql shouldBe sliding
    }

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
      val windowed = s"""SELECT id, group_id, COUNT_IF(predicate) OVER (PARTITION BY group_id ORDER BY id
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

class StrictRollingDateCdfSpec extends IvmParitySpecBase("strict-rolling-date") with CdfMode {
  import java.time.Instant

  import org.openivm.spark.commands.TemporalLifecycle
  import org.openivm.spark.common.{CdfChangePropagation, MvProjectionSource}

  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.session.timeZone" -> "America/Los_Angeles", "spark.openivm.stateSync.async.enabled" -> "false")

  it("refreshes a private clock and helper before the public CDF repair and quarantines interruptions") {
    val mv                           = "default.rolling_date_mv"
    val zoneKey                      = "spark.sql.session.timeZone"
    def run(statement: String): Unit = { sql(statement).collect(); () }
    def at[A](instant: String)(body: => A): A =
      TemporalLifecycle.currentInstant.withValue(() => Instant.parse(instant))(body)
    val before = "2026-02-01T07:30:00Z"
    val after  = "2026-02-01T08:30:00Z"

    Seq("rolling_date_live", "rolling_date_gone").foreach { source =>
      run(s"CREATE TABLE $source (id INT, eventtime TIMESTAMP, ym STRING, payload STRING) USING DELTA")
    }
    run("""INSERT INTO rolling_date_live VALUES
      | (1, TIMESTAMP '2026-01-31 12:00:00', '202601', 'stable'),
      | (2, TIMESTAMP '2026-01-31 12:00:00', '202508', 'expires'),
      | (3, TIMESTAMP '2026-02-01 00:00:00', '202602', 'enters')""".stripMargin)
    run("""INSERT INTO rolling_date_gone VALUES
      | (4, TIMESTAMP '2026-01-30 08:00:00', '202601', 'deleted')""".stripMargin)
    def lower(a: String): String =
      s"(TRUE) AND (CAST($a.ym AS STRING) RLIKE '^[0-9]{6}$$' AND " +
        s"CAST($a.ym AS STRING) >= DATE_FORMAT(ADD_MONTHS(CURRENT_DATE(), -5), 'yyyyMM') AND " +
        s"CAST($a.ym AS STRING) <= DATE_FORMAT(CURRENT_DATE(), 'yyyyMM')) AND " +
        s"($a.ym >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 179), 'yyyyMM') AND " +
        s"$a.eventtime >= CAST(DATE_SUB(CURRENT_DATE(), 179) AS TIMESTAMP) AND " +
        s"$a.eventtime < CAST(DATE_ADD(CURRENT_DATE(), 1) AS TIMESTAMP))"
    val query = s"""WITH source_rows AS (
      |  SELECT s.id, s.eventtime, s.payload
      |  FROM `default`.`rolling_date_live` AS s
      |  WHERE ${lower("s")}
      |), upsert_payload_rows AS (SELECT * FROM source_rows),
      |upsert_candidates AS (SELECT * FROM upsert_payload_rows),
      |change_candidates AS (
      |  SELECT * FROM upsert_candidates
      |  UNION ALL
      |  SELECT d.id, d.eventtime, d.payload
      |  FROM `default`.`rolling_date_gone` AS d
      |  WHERE ${lower("d")}
      |),
      |daily_winners AS (
      |  SELECT id, WINDOW(eventtime, '1 day') AS event_day, MAX_BY(NAMED_STRUCT('payload', payload), STRUCT(CAST(eventtime AS TIMESTAMP) AS ts, CAST(id AS INT) AS id)) AS winner
      |  FROM change_candidates
      |  GROUP BY id, WINDOW(eventtime, '1 day')
      |)
      |SELECT id, event_day, winner FROM daily_winners""".stripMargin
    val queryHash = "dbt.fabricspark.materialized_view.query_hash"
    val hash      = "1" * 32
    def create(): Unit = at(before) {
      run(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('$queryHash'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }
    val oracle = "rolling_date_oracle"
    def parity(day: String): Unit = {
      val fixed = query.replace("CURRENT_DATE()", s"DATE '$day'")
      run(s"DROP TABLE IF EXISTS $oracle")
      run(s"CREATE TABLE $oracle USING DELTA AS $fixed")
      assertParity(mv, oracle)
    }
    def assertParity(actualName: String, expectedName: String): Unit = {
      val actual   = spark.table(actualName)
      val expected = spark.table(expectedName)
      val schema =
        (df: org.apache.spark.sql.DataFrame) => df.schema.fields.toSeq.map(f => (f.name, f.dataType, f.nullable))
      schema(actual) shouldBe schema(expected)
      expected.take(1).nonEmpty shouldBe true
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    val full                                  = "rolling_date_full"
    val strict                                = "rolling_date_strict"
    val chain                                 = "rolling_date_chain"
    def chainQuery(source: String): String    = s"SELECT id, SUM(n) AS total FROM $source GROUP BY id"
    def consumerQuery(source: String): String = s"SELECT id, COUNT(*) AS n FROM $source GROUP BY id"
    def createConsumers(): Unit = {
      run(s"CREATE MATERIALIZED VIEW $full REFRESH POLICY FULL AS ${consumerQuery(mv)}")
      run(s"CREATE MATERIALIZED VIEW $strict REFRESH POLICY INCREMENTAL STRICT AS ${consumerQuery(mv)}")
      run(s"CREATE MATERIALIZED VIEW $chain REFRESH POLICY INCREMENTAL STRICT AS ${chainQuery(strict)}")
    }
    def refreshConsumers(): Unit = Seq(full, strict, chain).foreach { name =>
      run(s"REFRESH MATERIALIZED VIEW $name")
    }
    def consumersParity(): Unit = {
      val expected = "rolling_date_consumer_oracle"
      run(s"DROP TABLE IF EXISTS $expected")
      run(s"CREATE TABLE $expected USING DELTA AS ${consumerQuery(oracle)}")
      assertParity(full, expected)
      assertParity(strict, expected)
      val expectedChain = "rolling_date_chain_oracle"
      run(s"DROP TABLE IF EXISTS $expectedChain")
      run(s"CREATE TABLE $expectedChain USING DELTA AS ${chainQuery(expected)}")
      assertParity(chain, expectedChain)
    }
    def guard(expectedHash: String = hash): org.apache.spark.sql.Row =
      sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $mv EXPECT QUERY HASH '$expectedHash'").collect().head
    def guardedRefresh(tableId: String): String =
      s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' EXPECT TABLE ID '$tableId' IF EXISTS"
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def meta = MvCatalog.lookupForRelation(spark, id).get
    create()
    meta.querySql shouldBe query
    meta.properties(queryHash) shouldBe hash
    parity("2026-01-31")
    val generation = meta.properties(TemporalLifecycle.Marker)
    createConsumers()
    consumersParity()
    val eligible = guard()
    eligible.getString(0) shouldBe "eligible"
    val tableId = eligible.getString(3)
    guard("0" * 32).getString(0) shouldBe "lifecycle_required"
    intercept[Exception](
      at(after) { run(guardedRefresh("00000000-0000-0000-0000-000000000000")) }
    ).getMessage should include("expected table ID mismatch")
    spark.conf.set(zoneKey, "UTC")
    try at(after) { sql(guardedRefresh(tableId)).collect().head.getString(0) shouldBe "refreshed" }
    finally spark.conf.set(zoneKey, "America/Los_Angeles")
    parity("2026-02-01")
    refreshConsumers()
    consumersParity()
    val published = CdfChangePropagation.tableLatestVersion(spark, mv).get
    val wrongRange = Map(
      "readChangeFeed"  -> "true",
      "startingVersion" -> published.toString,
      "endingVersion"   -> (published + 1L).toString
    )
    intercept[Exception](MvProjectionSource.read(spark, mv, wrongRange)).getMessage should include(
      "not bounded by the published version"
    )
    at(after) { sql(guardedRefresh(tableId)).collect().head.getString(5) shouldBe "no_pending_deltas" }
    CdfChangePropagation.tableLatestVersion(spark, mv).get shouldBe published
    meta.querySql shouldBe query
    spark.sessionState.catalog.getTableMetadata(id).properties(queryHash) shouldBe hash
    at(before) { run(s"REFRESH MATERIALIZED VIEW $mv") }
    parity("2026-01-31")
    refreshConsumers()
    consumersParity()
    run("INSERT INTO rolling_date_live VALUES (5, TIMESTAMP '2026-02-01 00:00:00', '202602', 'mixed')")
    at(after) { run(guardedRefresh(tableId)) }
    refreshConsumers()
    parity("2026-02-01")
    consumersParity()
    Seq(chain, strict, full, mv).foreach(name => run(s"DROP MATERIALIZED VIEW $name"))
    spark.catalog.tableExists(s"${TemporalLifecycle.PrivateNamespace}.eligible_$generation") shouldBe false
    spark.catalog.tableExists(s"${TemporalLifecycle.PrivateNamespace}.clock_$generation") shouldBe false

    create()
    createConsumers()
    meta.properties(TemporalLifecycle.Marker) should not be generation
    val persisted = spark.table(mv).cache()
    try intercept[Exception](persisted.collect()).getMessage should include("OPENIVM_TEMPORAL_UNAVAILABLE")
    finally persisted.unpersist()
    val existing = spark.table(mv)
    existing.collect().nonEmpty shouldBe true
    val failure = intercept[Exception] {
      TemporalLifecycle.afterClockPublish.withValue(() => throw new IllegalStateException("injected clock failure")) {
        at(after) { run(s"REFRESH MATERIALIZED VIEW $mv") }
      }
    }
    failure.getMessage should include("injected clock failure")
    intercept[Exception](run(s"SELECT * FROM $mv")).getMessage should include("OPENIVM_TEMPORAL_UNAVAILABLE")
    intercept[Exception](existing.collect()).getMessage should include("OPENIVM_TEMPORAL_UNAVAILABLE")
    Seq(full, strict, chain).foreach { name =>
      withClue(s"$name: ") {
        intercept[Exception](run(s"SELECT * FROM $name")).getMessage should include("OPENIVM_TEMPORAL_UNAVAILABLE")
        intercept[Exception](run(s"REFRESH MATERIALIZED VIEW $name")).getMessage should include(
          "OPENIVM_TEMPORAL_UNAVAILABLE"
        )
        intercept[Exception](CdfChangePropagation.tableLatestVersion(spark, name)).getMessage should include(
          "OPENIVM_TEMPORAL_UNAVAILABLE"
        )
      }
    }
    intercept[Exception](guard()).getMessage should include("OPENIVM_TEMPORAL_UNAVAILABLE")
    intercept[Exception](at(after) { run(s"REFRESH MATERIALIZED VIEW $mv") }).getMessage should include(
      "OPENIVM_TEMPORAL_UNAVAILABLE"
    )
  }
}
