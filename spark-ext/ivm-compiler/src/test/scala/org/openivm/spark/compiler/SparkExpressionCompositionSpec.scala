package org.openivm.spark.compiler

import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.types.StructType
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SparkExpressionCompositionSpec extends AnyFlatSpec with Matchers {
  private def compile(query: String, refreshType: String, fragments: Seq[String] = Seq("lower")): Unit = {
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    prepared.sql should include("__openivm_spark_expression")
    CatalystSqlParser.parsePlan(prepared.sql)
    val compiler = OpenIvmCompiler.build()
    try {
      val compiled = compiler.compile(
        CompileRequest("expression_composition", prepared.sql, Map("src" -> StructType.fromDDL("g INT, s STRING")))
      )
      compiled.refreshTypeName shouldBe refreshType
      val initial = prepared.markers.restore(compiled.initialLoadSql)
      prepared.markers.requireAllSeen()
      CatalystSqlParser.parsePlan(initial)
      prepared.markers.resetSeen()
      val refresh = prepared.markers.restore(compiled.sql)
      prepared.markers.requireAllSeen()
      Seq(initial, refresh).foreach { sql =>
        val lower = sql.toLowerCase(java.util.Locale.ROOT)
        fragments.foreach(fragment => lower should include(fragment))
        lower should not include "__openivm_spark_expression"
        lower should not include "array_extract"
      }
    } finally compiler.close()
  }

  "Spark expression composition" should "preserve native scalar inputs and nested Spark markers" in {
    Seq("lower(reverse(s))", "lower(reverse(lower(s)))").foreach { expression =>
      compile(s"SELECT g, $expression AS v FROM src", "SIMPLE_PROJECTION")
    }
  }

  it should "leave aggregate boundaries visible to native compilation" in {
    Seq("lower(max(s))", "lower(max(reverse(lower(s))))").foreach { expression =>
      compile(s"SELECT g, $expression AS v FROM src GROUP BY g", "AGGREGATE_GROUP")
    }
  }

  it should "restore a marker from the schema-only initial-load archive" in {
    compile(
      "SELECT lower(reverse(lo)) AS label FROM (SELECT min(s) AS lo FROM src) bounds",
      "SIMPLE_AGGREGATE",
      Seq("lower(", "reverse(", "min(")
    )
  }

  it should "restore a bitwise operand of XXHASH64 in initial and refresh SQL" in {
    compile("SELECT XXHASH64(g & 255) AS k FROM src", "SIMPLE_PROJECTION", Seq("xxhash64(", "& 255"))
  }

  it should "restore zero-based brackets and one-based element_at in initial and refresh SQL" in {
    compile(
      """SELECT g, SPLIT(s, '/')[1] AS segment, CAST(SPLIT(s, '-')[1] AS INT) AS n,
        | CASE WHEN NOT (LOWER(SPLIT(s, '\\.')[0]) = 'tests') THEN SPLIT(s, '\\.')[1] END AS suite,
        | ELEMENT_AT(SPLIT(REGEXP_REPLACE(s, '^/', ''), '/'), -1) AS last,
        | ELEMENT_AT(FROM_JSON(s, 'array<string>'), 1) AS tag FROM src""".stripMargin,
      "SIMPLE_PROJECTION",
      Seq("'/')[1]", "'-')[1]", "')[0]", "lower(split(", "element_at(split(regexp_replace(", "element_at(from_json(")
    )
  }

  it should "restore higher-order lambda bodies without treating bound names as native columns" in {
    compile(
      """SELECT g, CONCAT_WS(' ', TRANSFORM(FILTER(SPLIT(REGEXP_REPLACE(s, '[_-]+', ' '), '\\s+'),
        | w -> LENGTH(w) > 0), w -> CASE WHEN w RLIKE '^[A-Z]+$' THEN w
        | WHEN LENGTH(w) = 1 THEN UPPER(w) ELSE CONCAT(UPPER(SUBSTR(w, 1, 1)), LOWER(SUBSTR(w, 2))) END)) AS v
        | FROM src""".stripMargin,
      "SIMPLE_PROJECTION",
      Seq(
        "transform(filter(split(regexp_replace(",
        "w -> length(w) > 0",
        "w -> case when w rlike",
        "lower(substr(w, 2))"
      )
    )
  }

  it should "preserve line endings after comments on DISTINCT tuple arguments" in {
    val rewritten = SparkFunctionShimSql.rewriteMultiArgumentDistinctCount(
      """SELECT COUNT(DISTINCT a -- first
        |, b -- last
        |) FILTER (WHERE keep -- original filter
        |) FROM src""".stripMargin
    )
    rewritten should include("-- first\n) IS NOT NULL")
    rewritten should include("-- last\n) IS NOT NULL")
    rewritten should include("-- first\n),")
    rewritten should include("-- original filter\n) AND")
    rewritten should include("struct_pack(__openivm_distinct_count_arg_1 :=")
    CatalystSqlParser.parsePlan(LptsSparkDialect.translate(rewritten))
  }

  it should "rewrite a composite DISTINCT count followed only by trivia or the end of SQL" in {
    Seq("", "  ", " -- end of query").foreach { tail =>
      val query     = "SELECT g FROM src GROUP BY g HAVING COUNT(*) > COUNT(DISTINCT a, b)" + tail
      val rewritten = SparkFunctionShimSql.rewriteMultiArgumentDistinctCount(query)
      rewritten should include("FILTER (WHERE")
      rewritten should not include "COUNT(DISTINCT a, b)"
      CatalystSqlParser.parsePlan(LptsSparkDialect.translate(rewritten))
    }
  }

  it should "rewrite composite DISTINCT counts inside an aggregate filter" in {
    val query = "SELECT COUNT(DISTINCT a, b) FILTER (WHERE a > (SELECT COUNT(DISTINCT x, y) FROM thresholds)) FROM src"
    val rewritten = SparkFunctionShimSql.rewriteMultiArgumentDistinctCount(query)
    rewritten should not include "COUNT(DISTINCT x, y)"
    rewritten.split("""FILTER \(WHERE""", -1).length shouldBe 3
    CatalystSqlParser.parsePlan(LptsSparkDialect.translate(rewritten))
  }

  it should "restore the composite DISTINCT struct and its null branch from archived SQL" in {
    val native = """SELECT count(DISTINCT CASE WHEN keep
                   |THEN struct_pack("__openivm_distinct_count_arg_1" := (struct_pack("net-total" := a))."net-total",
                   |                 "__openivm_distinct_count_arg_2" := b)
                   |ELSE CAST(NULL AS STRUCT(__openivm_distinct_count_arg_1 VARCHAR, __openivm_distinct_count_arg_2 INTEGER))
                   |END) FROM src""".stripMargin
    val restored = LptsSparkDialect.translate(native)
    restored should include("named_struct(")
    restored should include("CAST(X'6e65742d746f74616c' AS STRING)")
    restored should include(".`net-total`")
    restored should include("ELSE NULL")
    restored should not include "struct_pack("
    CatalystSqlParser.parsePlan(restored)
  }

  it should "retain a typed null struct outside the generated DISTINCT count case" in {
    val cast = "CAST(NULL AS STRUCT(__openivm_distinct_count_arg_99 INTEGER))"
    LptsSparkDialect.translate(s"SELECT $cast AS payload FROM src") should include(cast)
    LptsSparkDialect.translate(s"SELECT count(DISTINCT CASE WHEN keep THEN a ELSE $cast END) FROM src") should
      include(cast)
  }

  it should "restore archived DISTINCT counts nested inside a filter predicate" in {
    val structType = "STRUCT(__openivm_distinct_count_arg_1 INTEGER, __openivm_distinct_count_arg_2 INTEGER)"
    val pack       = "struct_pack(__openivm_distinct_count_arg_1 := a, __openivm_distinct_count_arg_2 := b)"
    val inner =
      s"SELECT count(DISTINCT CASE WHEN `keep(flag` THEN $pack ELSE CAST(NULL AS $structType) END) FROM `inner(src`"
    val native =
      s"SELECT count(DISTINCT CASE WHEN ($inner) > 0 THEN $pack ELSE CAST(NULL AS $structType) END) FROM src"
    val restored = LptsSparkDialect.translate(native)
    restored.split("ELSE NULL", -1).length shouldBe 3
    restored should not include "CAST(NULL AS STRUCT"
    CatalystSqlParser.parsePlan(restored)
  }

  it should "decode only the compiler-marked Spark literals in a mixed SQL statement" in {
    val native = """SELECT /*openivm:spark-literal*/'it\'s', /*openivm:spark-literal*/'a\\b', 'a\\b',
                   |  'a/*openivm:spark-literal*/b', `a/*openivm:spark-literal*/b`
                   |  -- /*openivm:spark-literal*/'leave\'s'""".stripMargin
    val decoded = """SELECT 'it''s', 'a\b', 'a\\b',
                    |  'a/*openivm:spark-literal*/b', `a/*openivm:spark-literal*/b`
                    |  -- /*openivm:spark-literal*/'leave\'s'""".stripMargin
    SparkFunctionShimSql.decodeNativeSparkLiterals(native) shouldBe decoded
  }

  it should "translate native double quotes without editing Spark identifiers, literals, or comments" in {
    val native = """SELECT "payload$id", `price"2026"`, '"quoted"', "2026$amount" FROM src -- "leave_me" """
    val spark  = """SELECT `payload$id`, `price"2026"`, '"quoted"', `2026$amount` FROM src -- "leave_me" """
    LptsSparkDialect.rewriteDoubleQuotedIdentifiers(native) shouldBe spark
    CatalystSqlParser.parsePlan(spark)
  }

  it should "parse punctuation and escaped identifier delimiters from the native initial-load archive" in {
    val compiler = OpenIvmCompiler.build()
    try {
      val compiled = compiler.compile(
        CompileRequest(
          "delimited_initial_load",
          """SELECT `order-item$id` AS id, `with"quote` AS detail, `with``tick` AS tick FROM src""",
          Map("src" -> StructType.fromDDL("""`order-item$id` INT, `with"quote` INT, `with``tick` INT"""))
        )
      )
      compiled.initialLoadSql should include("`order-item$id`")
      compiled.initialLoadSql should include("""`with"quote`""")
      compiled.initialLoadSql should include("`with``tick`")
      CatalystSqlParser.parsePlan(compiled.initialLoadSql)
    } finally compiler.close()
  }

  it should "preserve SQL-like text inside delimited identifiers while lowering real expressions" in {
    val native =
      """SELECT "metric::INT", "count()", `generate_series(1,2)`, "O'Brien;""value", n::INT, count_star() FROM src"""
    val expected =
      """SELECT `metric::INT`, `count()`, `generate_series(1,2)`, `O'Brien;"value`, CAST(n AS INT), COUNT(*) FROM src"""
    val translated = LptsSparkDialect.translate(native)
    translated shouldBe expected
    LptsSparkDialect.translate(translated) shouldBe translated
    CatalystSqlParser.parsePlan(translated)
    val fields =
      LptsSparkDialect.translate("SELECT struct_extract(s, 'metric::INT'), struct_extract(s, 'count()') FROM src")
    fields shouldBe "SELECT s.`metric::INT`, s.`count()` FROM src"
    CatalystSqlParser.parsePlan(fields)
  }

  it should "rewrite SQL functions without changing values or struct field names" in {
    val native =
      """SELECT struct_extract(s, 'regexp_matches(x)'), struct_extract(s, 'now()::TIMESTAMP'),
        | 'generate_series(1,2)', 'count()', 'TIMESTAMP WITH TIME ZONE', regexp_matches(value, 'a+') FROM src""".stripMargin
    val expected =
      """SELECT s.`regexp_matches(x)`, s.`now()::TIMESTAMP`,
        | 'generate_series(1,2)', 'count()', 'TIMESTAMP WITH TIME ZONE', regexp_like(value, 'a+') FROM src""".stripMargin
    LptsSparkDialect.translate(native) shouldBe expected
    CatalystSqlParser.parsePlan(expected)
  }

  it should "give native tuples the same field names in every CASE branch" in {
    val translated = LptsSparkDialect.translate(
      """SELECT COUNT(DISTINCT CASE WHEN keep THEN "system".main."row"(a, b)
        | ELSE CASE WHEN false THEN "system".main."row"(CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))
        | ELSE NULL END END) FROM src""".stripMargin
    )
    translated should include("named_struct('col1', a, 'col2', b)")
    translated should include("named_struct('col1', CAST(NULL AS STRING), 'col2', CAST(NULL AS STRING))")
    CatalystSqlParser.parsePlan(translated)
  }

  it should "reject a native column spelling that would capture a lambda parameter" in {
    val prepared = SparkExpressionPrepass.prepare(
      "SELECT concat_ws(',', transform(src.tags, w -> concat(w, src.w))) FROM src",
      caseSensitive = false
    )
    val emitted = prepared.sql.replace("src.w", "`W`")
    emitted should not include "src.w"
    prepared.markers.restore(prepared.sql) should include("concat(w, src.w)")
    val error = intercept[IllegalStateException] { prepared.markers.restore(emitted) }
    error.getMessage should include("captured by a lambda parameter")
  }

  it should "restore Spark trim directions and the original trim character expressions" in {
    compile(
      """SELECT g, REGEXP_REPLACE(TRIM('_' FROM LOWER(REGEXP_REPLACE(s, '[^a-zA-Z0-9_]', '_'))), '__+', '_') AS os,
        |TRIM(BOTH 'x' FROM s) AS both_ends, TRIM(LEADING FROM s) AS leading_space,
        |TRIM(TRAILING 'xy' FROM s) AS trailing_ends FROM src""".stripMargin,
      "SIMPLE_PROJECTION",
      Seq("trim('_' from lower(", "trim(both 'x' from ", "trim(leading from ", "trim(trailing 'xy' from ")
    )
  }
}
