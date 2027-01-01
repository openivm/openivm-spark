package org.openivm.spark.compiler

import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.types.{DecimalType, StructType}
import org.openivm.spark.common.ExactDecimalAverage
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SparkExpressionPrepassSpec extends AnyFlatSpec with Matchers {
  private val markerId = """'(__openivm_(?:row_local_)?expr_[0-9a-f]+_[0-9]+__)'""".r

  "Spark expression prepass" should "remove only a bare partition-local sort on the result" in {
    val body = "WITH q AS (SELECT id, amount FROM src) SELECT id, 'SORT BY' AS label FROM q"
    val sort = "\nSORT /* only within partitions */ BY\n amount DESC NULLS LAST,\n id ASC"
    val tail = "\n-- keep this comment"
    SparkExpressionPrepass.prepare(body + sort + tail, caseSensitive = false).sql shouldBe (body + "\n" + tail)

    val unchanged = Seq(
      body + sort + " LIMIT 2",
      body + sort + " LIMIT ALL",
      body + sort + " OFFSET 1",
      body + "\nORDER BY id",
      "SELECT id FROM (SELECT id FROM src SORT BY id LIMIT 2)"
    )
    unchanged.foreach { sql =>
      SparkExpressionPrepass.prepare(sql, caseSensitive = false).sql shouldBe sql
    }

    if (org.apache.spark.SPARK_VERSION.startsWith("4.")) {
      val pipe = "FROM src |> /* pipe sorting is not an ordinary result clause */ SORT BY id"
      SparkExpressionPrepass.prepare(pipe, caseSensitive = false).sql shouldBe pipe
    }
  }

  "Spark expression prepass" should "render large STACK padding without expanding the SQL per row" in {
    val spark = SparkSession.builder().master("local[1]").appName("StackPaddingSpec").getOrCreate()
    try {
      val query    = "SELECT g.x FROM (SELECT 1 AS id) t LATERAL VIEW STACK(1000000, t.id) g AS x"
      val analyzed = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(analyzed))
      val restored = prepared.markers.restore(prepared.sql)
      prepared.markers.requireAllSeen()
      restored should include("ARRAY_REPEAT(NAMED_STRUCT('col0', CAST(NULL AS INT)), 999999)")
      restored.length should be < 1000
    } finally spark.stop()
  }

  it should "spell a window's struct sort key as its fields in Spark's struct order" in {
    val spark = SparkSession.builder().master("local[1]").appName("WindowStructOrderSpec").getOrCreate()
    try {
      val query =
        "SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS up, " +
          "ROW_NUMBER() OVER (PARTITION BY k ORDER BY struct(t, v) DESC) AS down, " +
          "LAG(v) OVER (PARTITION BY k ORDER BY t DESC, STRUCT( * )) AS prev " +
          "FROM VALUES (1, 1, 'a'), (1, 1, CAST(NULL AS STRING)) AS s(k, t, v)"
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      prepared.sql.toLowerCase(java.util.Locale.ROOT) should not include "struct("
      prepared.sql should include(
        "ORDER BY t DESC, \"k\" ASC NULLS FIRST, \"t\" ASC NULLS FIRST, \"v\" ASC NULLS FIRST) AS prev"
      )
      prepared.sql should include("ORDER BY \"t\" DESC NULLS LAST, \"v\" DESC NULLS LAST)")
    } finally spark.stop()
  }

  it should "leave out a struct sort key that follows a unique prefix of the window's ordering" in {
    val spark = SparkSession.builder().master("local[1]").appName("WindowStructPrefixSpec").getOrCreate()
    try {
      val query =
        "SELECT ROW_NUMBER() OVER (ORDER BY a.k, STRUCT(*)) rn, a.* FROM " +
          "(SELECT k, MAX(v) m FROM VALUES (1, 10), (1, 20), (2, 30) AS t(k, v) GROUP BY k) a"
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      prepared.sql.toLowerCase(java.util.Locale.ROOT) should not include "struct("
      prepared.sql should include("OVER (ORDER BY a.k) rn")
    } finally spark.stop()
  }

  it should "qualify the struct sort-key fields that two joined relations share by name" in {
    val spark = SparkSession.builder().master("local[1]").appName("WindowStructJoinSpec").getOrCreate()
    try {
      val join     = "FROM VALUES (1, 'a') AS a(k, v) LEFT JOIN VALUES (1, 2) AS b(k, c) ON a.k = b.k"
      val query    = s"SELECT a.k, ROW_NUMBER() OVER (ORDER BY a.k, struct(*)) AS key $join"
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      prepared.sql should not include "struct("
      prepared.sql should include(
        "ORDER BY a.k, \"a\".\"k\" ASC NULLS FIRST, \"v\" ASC NULLS FIRST, \"b\".\"k\" ASC NULLS FIRST, " +
          "\"c\" ASC NULLS FIRST)"
      )

      // The left key still shares its name with the right key when only one side is expanded.
      val narrow = query.replace("struct(*)", "struct(b.*)")
      val joined = spark.sql(narrow).queryExecution.analyzed
      SparkExpressionPrepass.prepare(narrow, caseSensitive = false, analyzedPlan = Some(joined)).sql should include(
        "ORDER BY a.k, \"b\".\"k\" ASC NULLS FIRST, \"b\".\"c\" ASC NULLS FIRST)"
      )

      val agg   = s"SELECT a.k, max_by(a.v, struct(b.*)) $join GROUP BY a.k"
      val input = spark.sql(agg).queryExecution.analyzed
      SparkExpressionPrepass.prepare(agg, caseSensitive = false, analyzedPlan = Some(input)).sql should include(
        "struct(\"b\".\"k\", \"b\".\"c\")"
      )
    } finally spark.stop()
  }

  it should "keep a guarded numeric CASE typed and distinguish error arms with different messages" in {
    val spark = SparkSession.builder().master("local[1]").appName("CaseGuardSpec").getOrCreate()
    try {
      val query =
        """SELECT CASE WHEN k < 0 THEN raise_error('low') ELSE v END AS lo,
          |       CASE WHEN k < 9 THEN v ELSE raise_error('high') END AS hi
          |FROM VALUES (2, CAST(4 AS DOUBLE)), (3, NULL) AS t(k, v)""".stripMargin
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      markerId.findAllIn(prepared.sql).toSet.size shouldBe 2
      prepared.sql should not include "__openivm_row_local_expr"
      prepared.sql should not include "raise_error"
      prepared.sql should include("CAST(NULL AS DOUBLE)")
      val restored = prepared.markers.restore(prepared.sql)
      prepared.markers.requireAllSeen()
      restored should include("raise_error('low')")
      restored should include("raise_error('high')")
      spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq
    } finally spark.stop()
  }

  it should "hand each DECIMAL product and quotient to the native compiler as Spark types it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalArithmeticSpec").getOrCreate()
    try {
      val query =
        """SELECT x * -1 AS m, n * x AS p, x / 2 AS q, 7 % (x * 3) AS r, x + 1 AS s
          |FROM VALUES (2, CAST('1234567890123456789.123456789012345678' AS DECIMAL(38,18))) AS t(n, x)""".stripMargin
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      Seq("DECIMAL(38,16)), x) AS m", "DECIMAL(38,7)), n, x) AS p", "DECIMAL(38,18)), x) AS q").foreach { marker =>
        prepared.sql should include(s"CAST(NULL AS $marker")
      }
      prepared.sql should include("x + 1 AS s")
      // DuckDB prints a marker without the parentheses the definition put around it.
      val native   = prepared.sql.replace("7 % (", "7 % ").replace(", x)) AS r", ", x) AS r")
      val restored = prepared.markers.restore(native)
      prepared.markers.requireAllSeen()
      spark.sql(restored).schema shouldBe spark.sql(query).schema
      spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq

      // A grouping key spelled with other spacing, case or qualification takes the marker of the selected product.
      val grouped =
        "SELECT t.n*X AS p, COUNT(*) AS c FROM VALUES (2, CAST(1.5 AS DECIMAL(38,18))) AS t(n, x) GROUP BY n * x"
      val keyed = SparkExpressionPrepass.prepare(
        grouped,
        caseSensitive = false,
        analyzedPlan = Some(spark.sql(grouped).queryExecution.analyzed)
      )
      markerId.findAllIn(keyed.sql).toSet.size shouldBe 1
      spark.sql(keyed.markers.restore(keyed.sql)).collect().toSeq shouldBe spark.sql(grouped).collect().toSeq
    } finally spark.stop()
  }

  it should "hand arithmetic over aggregates to the native compiler with an exact DECIMAL average" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalAggregateArithmeticSpec").getOrCreate()
    try {
      val (name, info, builder) = ExactDecimalAverage.Function
      spark.sessionState.functionRegistry.registerFunction(name, info, builder)
      val query =
        """SELECT g, AVG(x) * 100 AS a, SUM(x) / COUNT(*) AS r
          |FROM VALUES ('a', CAST('0.123456789012345678' AS DECIMAL(38,18))), ('a', CAST('2' AS DECIMAL(38,18)))
          |AS t(g, x) GROUP BY g""".stripMargin
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      prepared.sql should include(", AVG(x)) AS a")
      prepared.sql should not include "__openivm_row_local_expr"
      // The native compiler derives the average from the sum and count it keeps, in DOUBLE.
      val derived =
        "CASE WHEN (COUNT(x)) > (0) THEN (CAST(SUM(x) AS DOUBLE) / CAST(COUNT(x) AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
      val restored = prepared.markers.restore(prepared.sql.replace(", AVG(x)) AS a", s", $derived) AS a"))
      prepared.markers.requireAllSeen()
      restored should include(s"${ExactDecimalAverage.FunctionName}((SUM(x)), (COUNT(x)), 'DECIMAL(38,18)')")
      spark.sql(restored).schema shouldBe spark.sql(query).schema
      spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq
    } finally spark.stop()
  }

  it should "hand a DECIMAL sum or difference of aggregates with an average to the native compiler as Spark types it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalAggregateSumSpec").getOrCreate()
    try {
      val (name, info, builder) = ExactDecimalAverage.Function
      spark.sessionState.functionRegistry.registerFunction(name, info, builder)
      // SUM(a) + SUM(b) ends in 45 at its 17th and 18th digits, which Spark rounds up before it adds SUM(c). Refresh
      // derives that sum from the aggregates the native compiler keeps, and Spark evaluates it as written.
      val query =
        """SELECT a + b AS k, SUM(a) + SUM(b) + SUM(c) AS s, SUM(a) - AVG(b) AS d, SUM(a) + AVG(b) AS m
          |FROM VALUES (CAST('0.000000000000000025' AS DECIMAL(38,18)), CAST('0.00000000000000002' AS DECIMAL(38,18)),
          |CAST('0' AS DECIMAL(38,18))) AS t(a, b, c) GROUP BY a + b""".stripMargin
      val plan     = spark.sql(query).queryExecution.analyzed
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false, analyzedPlan = Some(plan))
      Seq("d", "m").foreach(c => prepared.sql should include(s"CAST(NULL AS DECIMAL(38,17)), SUM(a), AVG(b)) AS $c"))
      prepared.sql should include("SUM(a) + SUM(b) + SUM(c) AS s")
      prepared.sql should include("a + b AS k")
      // The native compiler derives the average from the sum and count it keeps, in DOUBLE.
      val derived =
        "CASE WHEN (COUNT(b)) > (0) THEN (CAST(SUM(b) AS DOUBLE) / CAST(COUNT(b) AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
      val native =
        Seq("d", "m").foldLeft(prepared.sql)((text, c) => text.replace(s", AVG(b)) AS $c", s", $derived) AS $c"))
      val restored = prepared.markers.restore(native)
      prepared.markers.requireAllSeen()
      restored should include(s"${ExactDecimalAverage.FunctionName}((SUM(b)), (COUNT(b)), 'DECIMAL(38,18)')")
      spark.sql(restored).schema shouldBe spark.sql(query).schema
      spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq
    } finally spark.stop()
  }

  it should "hand a sum or difference the native types would retype to the native compiler as Spark types it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalMixedScaleSpec").getOrCreate()
    try {
      // The native compiler sums e in DECIMAL(38,10) and p in DECIMAL(38,8), and casts p's sum to DECIMAL(38,10), at
      // which Spark subtracts in DECIMAL(38,9). It casts m's sum to DECIMAL(38,4) beside c's, at which Spark adds in
      // DECIMAL(38,4) where the query keeps DECIMAL(31,4) (#427). The sums of e and f meet uncast at Spark's type.
      val grouped =
        """SELECT g, SUM(e) - SUM(p) AS u, SUM(e) - SUM(f) AS s, SUM(m) + SUM(c) AS o
          |FROM VALUES ('a', CAST('0.0000000004' AS DECIMAL(20,10)), CAST('0.0000000003' AS DECIMAL(20,10)),
          |CAST('0.00000004' AS DECIMAL(18,8)), CAST('1.25' AS DECIMAL(18,2)), CAST('1.2345' AS DECIMAL(20,4)))
          |AS t(g, e, f, p, m, c) GROUP BY g""".stripMargin
      // The native compiler casts y to DECIMAL(38,10) beside x, and p to DECIMAL(21,10) beside e, at which Spark
      // subtracts in DECIMAL(22,10) where the query keeps DECIMAL(21,10). A filter stores no value, so it keeps the
      // native arithmetic, as does a HAVING, which Spark evaluates over the output it repeats (#411).
      val rows =
        """SELECT x - y AS d, e - p AS r
          |FROM VALUES (CAST('0.0000000004' AS DECIMAL(37,10)), CAST('0' AS DECIMAL(27,8)),
          |CAST('0.0000000004' AS DECIMAL(20,10)), CAST('0.00000004' AS DECIMAL(18,8))) AS t(x, y, e, p)
          |WHERE e - p < 0""".stripMargin
      val having =
        """SELECT g, MAX(e) - MIN(p) AS d
          |FROM VALUES ('a', CAST('0.0000000004' AS DECIMAL(20,10)), CAST('0.00000004' AS DECIMAL(18,8))) AS t(g, e, p)
          |GROUP BY g HAVING MAX(e) - MIN(p) < 0""".stripMargin
      // A HAVING over other aggregates is evaluated over theirs, so the output keeps its marker.
      val other =
        """SELECT g, MAX(e) - MIN(p) AS d, COUNT(*) AS n
          |FROM VALUES ('a', CAST('0.0000000004' AS DECIMAL(20,10)), CAST('0.00000004' AS DECIMAL(18,8))) AS t(g, e, p)
          |GROUP BY g HAVING COUNT(*) >= 1""".stripMargin
      Seq(
        (grouped, 2, Seq("SUM(e) - SUM(f) AS s")),
        (rows, 2, Seq("e - p < 0")),
        (having, 1, Seq("HAVING MAX(e) - MIN(p) <")),
        (other, 1, Seq("HAVING COUNT(*) >= 1"))
      ).foreach { case (query, markers, kept) =>
        val prepared =
          SparkExpressionPrepass.prepare(
            query,
            caseSensitive = false,
            analyzedPlan = Some(spark.sql(query).queryExecution.analyzed)
          )
        markerId.findAllIn(prepared.sql).size shouldBe markers
        kept.foreach(text => prepared.sql should include(text))
        val restored = prepared.markers.restore(prepared.sql)
        prepared.markers.requireAllSeen()
        spark.sql(restored).schema.map(_.dataType) shouldBe spark.sql(query).schema.map(_.dataType)
        spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq
      }
    } finally spark.stop()
  }

  it should "hand a DECIMAL negation wider than 34 digits to the native compiler as Spark evaluates it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalNegationSpec").getOrCreate()
    try {
      def value(constant: String) = spark.sql(s"SELECT $constant").head().getDecimal(0).toPlainString
      val query =
        """SELECT x, -x AS nx, -(1234567890123456789.123456789012345678) AS c,
          |  abs(-6000000000000000000.000000000000000001) AS a
          |FROM VALUES (CAST('6000000000000000000.000000000000000001' AS DECIMAL(38,18)), CAST(2 AS DECIMAL(10,2)))
          |AS t(x, w)
          |WHERE -x < -6000000000000000000 OR -6000000000000000000 = -x OR -w < -1 OR -x < w""".stripMargin
      val prepared =
        SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(query).queryExecution.analyzed)
        )
      // Spark 4.1 rounds both constants to 34 digits; Spark 3.5 keeps them exact.
      prepared.sql should include(
        s"CAST('${value("-(1234567890123456789.123456789012345678)")}' AS DECIMAL(37,18)) AS c"
      )
      prepared.sql should include(
        s"CAST('${value("abs(-6000000000000000000.000000000000000001)")}' AS DECIMAL(37,18)) AS a"
      )
      // Only the wide negations compared with a constant become markers the native compiler cannot move.
      markerId.findAllIn(prepared.sql).size shouldBe 2
      prepared.sql should include("DECIMAL(38,18)), x) < -6000000000000000000")
      prepared.sql should include("-6000000000000000000 = __openivm_")
      Seq("-x AS nx", "-w < -1", "-x < w").foreach(kept => prepared.sql should include(kept))
      val restored = prepared.markers.restore(prepared.sql)
      prepared.markers.requireAllSeen()
      restored should include("(-(x))")
      // A folded constant reaches Spark as a cast, which Spark types as nullable.
      spark.sql(restored).schema.map(_.dataType) shouldBe spark.sql(query).schema.map(_.dataType)
      spark.sql(restored).collect().toSeq shouldBe spark.sql(query).collect().toSeq

      val having =
        """SELECT g, MIN(x) AS mn FROM VALUES ('a', CAST('-6000000000000000000.000000000000000001' AS DECIMAL(38,18)))
          |AS t(g, x) GROUP BY g HAVING -MIN(x) > 6000000000000000000""".stripMargin
      val grouped =
        SparkExpressionPrepass.prepare(
          having,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(having).queryExecution.analyzed)
        )
      grouped.sql should include("DECIMAL(38,18)), MIN(x)) > 6000000000000000000")
      val regrouped = grouped.markers.restore(grouped.sql)
      grouped.markers.requireAllSeen()
      spark.sql(regrouped).collect().toSeq shouldBe spark.sql(having).collect().toSeq
    } finally spark.stop()
  }

  it should "hand a COALESCE, IFNULL, IF or CASE that rounds a DECIMAL value to the native compiler as Spark types it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalWideningSpec").getOrCreate()
    try {
      val query =
        """SELECT COALESCE(x, 0) AS c, IFNULL(x, 1) AS i, IF(x IS NULL, 0, x) AS f,
          |  CASE WHEN x IS NULL THEN 0 ELSE x END AS k, COALESCE(y, 0) AS n
          |FROM VALUES (CAST('0.111234567890123456789012345678' AS DECIMAL(38,30)), CAST(1.5 AS DECIMAL(10,2)))
          |AS t(x, y)""".stripMargin
      val expected = spark.sql(query)
      val prepared =
        SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(expected.queryExecution.analyzed)
        )
      // Spark 4 rounds `x` to DECIMAL(38,28) to keep the INT's digits; Spark 3.5 keeps DECIMAL(38,30), as DuckDB does.
      val rounds = expected.schema("c").dataType == DecimalType(38, 28)
      markerId.findAllIn(prepared.sql).size shouldBe (if (rounds) 4 else 0)
      prepared.sql should include("COALESCE(y, 0) AS n")
      val restored = prepared.markers.restore(prepared.sql)
      prepared.markers.requireAllSeen()
      if (rounds)
        Seq("(IFNULL(x, 1))", "(IF(x IS NULL, 0, x))", "(CASE WHEN x IS NULL THEN 0 ELSE x END)")
          .foreach(call => restored should include(call))
      spark.sql(restored).schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      spark.sql(restored).collect().toSeq shouldBe expected.collect().toSeq
    } finally spark.stop()
  }

  it should "write out each cast Spark adds to or from a string at Spark's type, and fold a constant one as Spark does" in {
    val spark = SparkSession.builder().master("local[1]").appName("ImplicitStringCastSpec").getOrCreate()
    try {
      def table(name: String, schema: String, rows: Seq[Row]): Unit =
        spark
          .createDataFrame(spark.sparkContext.parallelize(rows, 1), StructType.fromDDL(schema))
          .createOrReplaceTempView(name)
      val valid = Seq(
        Row(1, "1", 1, "2024-01-05"),
        Row(2, " 3 ", 3, "2024-1-7"),
        Row(3, "04", 4, null),
        Row(4, "-2", -2, "2024-03-01"),
        Row(5, null, null, "2023-12-31"),
        Row(6, "99999999999", 7, "2024-02-01 10:00:00")
      )
      val invalid = Seq(Row(7, "1.9", 1, "not a date"), Row(8, "abc", 2, "2024-02-30"))
      table("ics_dim", "id INT, code STRING", Seq(Row(1, "1"), Row(3, "03"), Row(4, "4"), Row(-2, "-2"), Row(7, "7")))
      val queries = Seq(
        "SELECT id, k FROM ics_src WHERE k > 0 OR k IN (4, 7) OR k BETWEEN -3 AND -1 OR n = '7' OR " +
          "ds > DATE '2024-02-15'",
        "SELECT s.id, d.code FROM ics_src s JOIN ics_dim d ON s.k = d.id AND s.n = d.code",
        "SELECT id, k + 1 AS p, k / 2 AS q, COALESCE(k, 0) AS c, CASE WHEN n > 0 THEN k ELSE n END AS w, " +
          "CONCAT(n, '-', k) AS t, k = n AS e FROM ics_src",
        "SELECT n, SUM(k) AS s, COUNT(*) AS c FROM ics_src GROUP BY n HAVING n > '0'"
      )
      def prepared(query: String): String = {
        val bridge = SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(query).queryExecution.analyzed)
        )
        val restored = bridge.markers.restore(bridge.sql)
        bridge.markers.requireAllSeen()
        restored
      }
      Seq(false, true).foreach { ansi =>
        spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
        table("ics_src", "id INT, k STRING, n INT, ds STRING", if (ansi) valid else valid ++ invalid)
        queries.foreach { query =>
          withClue(s"ANSI $ansi, $query: ") {
            val rewritten = prepared(query)
            val expected  = spark.sql(query)
            val actual    = spark.sql(rewritten)
            actual.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
            actual.collect().map(_.toString).sorted shouldBe expected.collect().map(_.toString).sorted
          }
        }
        val integral = if (ansi) "BIGINT" else "INTEGER"
        prepared(queries.head) should include(s"CAST(k AS $integral) > 0")
        prepared(queries.head) should include(if (ansi) "CAST(k AS BIGINT) IN (4, 7)" else "k IN ('4', '7')")
        prepared(queries.head) should include(s"n = CAST(7 AS $integral)")
        prepared(queries.head) should include("CAST(ds AS DATE) > DATE '2024-02-15'")
        prepared(queries(1)) should include(s"ON CAST(s.k AS $integral) = d.id AND s.n = CAST(d.code AS $integral)")
        prepared(queries(2)) should include(
          if (ansi) "CAST(CAST(k AS BIGINT) AS DOUBLE) / 2" else "CAST(k AS DOUBLE) / 2"
        )
        prepared(queries(3)) should include("SUM(CAST(k AS DOUBLE))")
        if (ansi) {
          // An invalid string fails the definition and its written-out casts alike.
          table("ics_src", "id INT, k STRING, n INT, ds STRING", valid ++ invalid)
          queries.foreach { query =>
            withClue(s"$query: ") {
              scala.util.Try(spark.sql(prepared(query)).collect()).isFailure shouldBe
                scala.util.Try(spark.sql(query).collect()).isFailure
            }
          }
        }
      }
    } finally spark.stop()
  }

  it should "back-quote each name the native compiler reads as a keyword, and leave every other name as written" in {
    def prepared(sql: String): String = SparkExpressionPrepass.prepare(sql, caseSensitive = false).sql
    Seq(
      "SELECT x.k, do.owner FROM r.base x LEFT JOIN r.own do ON x.k = do.k" ->
        "SELECT x.k, `do`.owner FROM r.base x LEFT JOIN r.own `do` ON x.k = `do`.k",
      "SELECT do.*, do, k qualify, k + 1 year, v AS pivot, s.do FROM t do" ->
        "SELECT `do`.*, `do`, k `qualify`, k + 1 `year`, v AS pivot, s.do FROM t `do`",
      "WITH do(k, n) AS (SELECT k, v FROM t), x AS (SELECT k FROM do) " +
        "SELECT y.do FROM x JOIN (SELECT k FROM t) AS y(do) ON x.k = y.do" ->
        ("WITH `do`(k, n) AS (SELECT k, v FROM t), x AS (SELECT k FROM `do`) " +
          "SELECT y.do FROM x JOIN (SELECT k FROM t) AS y(`do`) ON x.k = y.do"),
      "SELECT do.k, p.n FROM do JOIN r.pivot p ON do.k = p.k WHERE do.k IN (SELECT k FROM qualify)" ->
        "SELECT `do`.k, p.n FROM `do` JOIN r.pivot p ON `do`.k = p.k WHERE `do`.k IN (SELECT k FROM `qualify`)"
    ).foreach { case (sql, quoted) => withClue(sql)(prepared(sql) shouldBe quoted) }
    Seq(
      "SELECT v, COUNT(*) AS c FROM t GROUP BY ALL",
      "SELECT `do`.k, 'do' AS s /* do */ FROM t `do` -- do",
      "SELECT k AS do, year(ts) AS year, s.pivot FROM t"
    ).foreach(sql => withClue(sql)(prepared(sql) shouldBe sql))
    prepared("SELECT lower(do.owner) AS o FROM own do") should include("`do`.owner) AS o FROM own `do`")
  }

  it should "hand a datetime call that reads its format from each row to Spark, at the type Spark gives it" in {
    val spark = SparkSession.builder().master("local[1]").appName("PerRowFormatSpec").getOrCreate()
    try {
      spark.conf.set("spark.sql.ansi.enabled", "false")
      val rows = Seq(
        Row(1, "2024", "yyyy", 1700000000L),
        Row(2, "2024-02-03", "yyyy-MM-dd", 1700003600L),
        Row(3, "20240405", "yyyyMMdd", null),
        Row(4, null, null, 1L)
      )
      spark
        .createDataFrame(
          spark.sparkContext.parallelize(rows, 1),
          StructType.fromDDL("k INT, v STRING, f STRING, n BIGINT")
        )
        .createOrReplaceTempView("prf_src")
      val query =
        """SELECT k, try_to_timestamp(v, f) AS a, to_timestamp(v, CASE WHEN k = 1 THEN 'yyyy' ELSE f END) AS b,
          |  to_date(v, f) AS c, to_timestamp_ltz(v, f) AS d, to_unix_timestamp(v, f) AS e, from_unixtime(n, f) AS g,
          |  from_unixtime(n) AS h, to_timestamp(v, 'yyyy-MM-dd') AS i, to_timestamp_ntz(v, f) AS j
          |FROM prf_src""".stripMargin
      val expected = spark.sql(query)
      val prepared =
        SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(expected.queryExecution.analyzed)
        )
      "__openivm_row_local_expr_".r.findAllIn(prepared.sql).size shouldBe 7
      markerId.findAllIn(prepared.sql).size shouldBe 7
      prepared.sql should include("to_timestamp(v, 'yyyy-MM-dd') AS i, to_timestamp_ntz(v, f) AS j")
      val restored = prepared.markers.restore(prepared.sql)
      prepared.markers.requireAllSeen()
      spark.sql(restored).schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      spark.sql(restored).collect().toSeq shouldBe expected.collect().toSeq
    } finally spark.stop()
  }

  it should "write out the DECIMAL widening Spark adds where its type rounds or can't hold an operand" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalWideningCastSpec").getOrCreate()
    try {
      spark.conf.set("spark.sql.ansi.enabled", "false")
      def decimal(text: String) = new java.math.BigDecimal(text)
      val rows = Seq(
        Row(1, decimal("0.000000000000000000000000000001"), decimal("0.5"), 0),
        Row(2, decimal("1.000000000000000000000000000001"), decimal("0.25"), 1),
        Row(3, decimal("12345678.999999999999999999999999999999"), null, 12345679),
        Row(4, null, decimal("0.99"), 2147483647)
      )
      spark
        .createDataFrame(
          spark.sparkContext.parallelize(rows, 1),
          StructType.fromDDL("id INT, w DECIMAL(38,30), v DECIMAL(38,38), i INT")
        )
        .createOrReplaceTempView("dw_src")
      val queries = Seq(
        "SELECT id FROM dw_src WHERE w > i OR w IN (0, 1) OR v < i",
        "SELECT id, w AS c FROM dw_src UNION ALL SELECT id, i AS c FROM dw_src",
        "SELECT id FROM dw_src WHERE w > 0"
      )
      def prepared(query: String): String = {
        val bridge = SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(query).queryExecution.analyzed)
        )
        bridge.markers.restore(bridge.sql)
      }
      queries.foreach { query =>
        withClue(s"$query: ") {
          val actual   = spark.sql(prepared(query))
          val expected = spark.sql(query)
          actual.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
          actual.collect().map(_.toString).sorted shouldBe expected.collect().map(_.toString).sorted
        }
      }
      // Spark 4 rounds `w` to DECIMAL(38,28) to keep the INT's digits; Spark 3.5 keeps DECIMAL(38,30), where the INT
      // overflows.
      if (spark.version.startsWith("4.")) {
        prepared(queries.head) should include(
          "CAST(w AS DECIMAL(38,28)) > CAST(CAST(i AS DECIMAL(10,0)) AS DECIMAL(38,28))"
        )
        prepared(queries(1)) shouldBe
          "SELECT id, CAST(w AS DECIMAL(38,28)) AS c FROM dw_src UNION ALL SELECT id, CAST(i AS DECIMAL(38,28)) AS c " +
          "FROM dw_src"
      } else {
        prepared(queries.head) should include("w > CAST(CAST(i AS DECIMAL(10,0)) AS DECIMAL(38,30))")
        prepared(queries(1)) shouldBe
          "SELECT id, w AS c FROM dw_src UNION ALL SELECT id, CAST(i AS DECIMAL(38,30)) AS c FROM dw_src"
      }
      prepared(queries(2)) shouldBe queries(2)
    } finally spark.stop()
  }

  it should "keep a union's DECIMAL widening out of a branch that compares or reads the column, where it changes it" in {
    val spark = SparkSession.builder().master("local[1]").appName("DecimalWideningBranchSpec").getOrCreate()
    try {
      spark.conf.set("spark.sql.ansi.enabled", "false")
      def decimal(text: String) = new java.math.BigDecimal(text)
      // Spark 4 rounds both fractions to 0 at DECIMAL(38,28); Spark 3.5 nulls both large INTs at DECIMAL(38,30).
      val rows = Seq(
        Row(1, decimal("0.000000000000000000000000000001"), 2147483647),
        Row(2, decimal("0.000000000000000000000000000002"), -2147483647),
        Row(3, decimal("0.5"), 7)
      )
      spark
        .createDataFrame(spark.sparkContext.parallelize(rows, 1), StructType.fromDDL("id INT, w DECIMAL(38,30), i INT"))
        .createOrReplaceTempView("dwb_src")
      def prepared(query: String): String = {
        val bridge = SparkExpressionPrepass.prepare(
          query,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(query).queryExecution.analyzed)
        )
        bridge.markers.restore(bridge.sql)
      }
      val third = "FROM dwb_src WHERE id = 3"
      // Each query with its prepared text on Spark 4 and on Spark 3.5. A cast that keeps distinct values distinct stays
      // below a DISTINCT or GROUP BY, and a top-level UNION's casts stay below its own DISTINCT.
      val cases = Seq(
        (
          s"SELECT DISTINCT w AS c FROM dwb_src UNION ALL SELECT i AS c $third",
          s"SELECT DISTINCT w AS c FROM dwb_src UNION ALL SELECT i AS c $third",
          s"SELECT DISTINCT w AS c FROM dwb_src UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT DISTINCT i AS c FROM dwb_src UNION ALL SELECT w AS c $third",
          "SELECT DISTINCT CAST(i AS DECIMAL(38,28)) AS c FROM dwb_src UNION ALL " +
            s"SELECT CAST(w AS DECIMAL(38,28)) AS c $third",
          s"SELECT DISTINCT i AS c FROM dwb_src UNION ALL SELECT w AS c $third"
        ),
        (
          "(SELECT w AS c FROM dwb_src WHERE id = 1 UNION SELECT w AS c FROM dwb_src WHERE id = 2) " +
            s"UNION ALL SELECT i AS c $third",
          "(SELECT CAST(`c` AS DECIMAL(38,28)) AS `c` FROM (SELECT w AS c FROM dwb_src WHERE id = 1 " +
            s"UNION SELECT w AS c FROM dwb_src WHERE id = 2) AS openivm_distinct_arm) UNION ALL SELECT i AS c $third",
          "(SELECT w AS c FROM dwb_src WHERE id = 1 UNION SELECT w AS c FROM dwb_src WHERE id = 2) " +
            s"UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT w AS c FROM dwb_src GROUP BY 1 UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY 1 UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY 1 UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT w AS c FROM dwb_src GROUP BY c UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY c UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY c UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT i AS c FROM dwb_src GROUP BY ALL UNION ALL SELECT w AS c $third",
          "SELECT CAST(i AS DECIMAL(38,28)) AS c FROM dwb_src GROUP BY ALL UNION ALL " +
            s"SELECT CAST(w AS DECIMAL(38,28)) AS c $third",
          s"SELECT i AS c FROM dwb_src GROUP BY ALL UNION ALL SELECT w AS c $third"
        ),
        (
          s"SELECT w AS c FROM dwb_src GROUP BY ALL UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY ALL UNION ALL SELECT i AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY ALL UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT w AS c, c AS d FROM dwb_src UNION ALL SELECT i AS c, w AS d $third",
          s"SELECT w AS c, c AS d FROM dwb_src UNION ALL SELECT i AS c, w AS d $third",
          s"SELECT w AS c, c AS d FROM dwb_src UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c, w AS d $third"
        ),
        (
          s"SELECT w AS c FROM dwb_src GROUP BY w UNION ALL SELECT i AS c $third",
          "SELECT CAST(w AS DECIMAL(38,28)) AS c FROM dwb_src GROUP BY w UNION ALL " +
            s"SELECT CAST(i AS DECIMAL(38,28)) AS c $third",
          s"SELECT w AS c FROM dwb_src GROUP BY w UNION ALL SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        ),
        (
          s"SELECT w AS c FROM dwb_src UNION SELECT i AS c $third",
          s"SELECT CAST(w AS DECIMAL(38,28)) AS c FROM dwb_src UNION SELECT CAST(i AS DECIMAL(38,28)) AS c $third",
          s"SELECT w AS c FROM dwb_src UNION SELECT CAST(i AS DECIMAL(38,30)) AS c $third"
        )
      )
      cases.foreach { case (query, spark4, spark35) =>
        withClue(s"$query: ") {
          val actual   = spark.sql(prepared(query))
          val expected = spark.sql(query)
          actual.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
          actual.collect().map(_.toString).sorted shouldBe expected.collect().map(_.toString).sorted
          prepared(query) shouldBe (if (spark.version.startsWith("4.")) spark4 else spark35)
        }
      }
    } finally spark.stop()
  }

  "Spark expression prepass" should "produce Spark-parseable SQL with pinned sources" in {
    val query    = "SELECT lower(d.label) FROM dim VERSION AS OF 1 d JOIN fact f ON d.id = f.id"
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    prepared.sql should include("__openivm_spark_expression")
    CatalystSqlParser.parsePlan(prepared.sql)
    SparkTimeTravelSql.stripSnapshotPins(prepared.sql).toUpperCase should not include "VERSION AS OF"
  }

  "Spark expression prepass" should "leave non-target map lookups and unreachable expressions unchanged" in {
    val queries = Seq(
      "SELECT element_at(m, 'a') FROM src",
      "SELECT CASE WHEN false THEN lower(s) ELSE 'x' END FROM src",
      "SELECT CASE WHEN true THEN 'x' ELSE lower(s) END FROM src",
      "SELECT IF(false, lower(s), 'x') FROM src"
    )
    queries.foreach { query =>
      SparkExpressionPrepass.prepare(query, caseSensitive = false).sql shouldBe query
    }
  }

  it should "fold literal date cutoffs without evaluating data-dependent date arithmetic" in {
    val query =
      "SELECT date_add(day, 1) FROM src WHERE day >= date_sub(date_add(CAST('2026-01-07' AS DATE), 1), 365)"
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    prepared.sql should include("WHERE day >= DATE '2025-01-08'")
    prepared.sql should include("__openivm_spark_expression")
    prepared.sql should not include "date_sub"
  }

  it should "rewrite marked expressions duplicated by Catalyst only once" in {
    val queries = Seq(
      "SELECT size(split(s, '/')) BETWEEN 1 AND 2 FROM src",
      "SELECT CASE lower(element_at(split(s, '/'), -1)) WHEN 'x' THEN 'a' WHEN 'y' THEN 'b' END FROM src",
      "SELECT s FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.s = lower(t.s))",
      "SELECT s FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.s = element_at(split(t.s, '/'), -1))"
    )
    queries.foreach { query =>
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
      CatalystSqlParser.parsePlan(prepared.sql)
      prepared.sql.split("__openivm_spark_expression", -1).length shouldBe 2
    }
  }

  it should "accept string concatenation inside a marked expression" in {
    val query    = "SELECT lower(regexp_replace(s || '_' || t, '[^A-Za-z0-9_]+', '_')) FROM src"
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    prepared.sql should include("__openivm_spark_expression")
    CatalystSqlParser.parsePlan(prepared.sql)
  }

  it should "fold constant marked expressions with Spark semantics instead of marking them" in {
    // DuckDB folds constant calls at bind time and cannot evaluate a marker.
    val cases = Seq(
      "SELECT lower(regexp_replace('unknown' || '_' || 'Unknown', '[^A-Za-z0-9_]+', '_')) AS n FROM src" ->
        "'unknown_unknown'",
      // Spark replaces every match; DuckDB's default replaces only the first.
      "SELECT regexp_replace('a-b-c', '-', '_') AS n FROM src" -> "'a_b_c'",
      "SELECT lower('It' || chr(39) || 's') AS n FROM src"     -> "'it''s'"
    )
    cases.foreach { case (query, literal) =>
      val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
      prepared.sql should not include "__openivm_spark_expression"
      prepared.sql should include(literal)
    }
  }

  it should "not fold constant expressions that read the clock or the session" in {
    // Spark reports these as foldable, but a folded literal would freeze the MV's definition time.
    Seq(
      "SELECT date_format(current_date(), 'yyyyMMdd') AS n FROM src",
      "SELECT date_format(now(), 'yyyy') AS n FROM src",
      "SELECT lower(current_user()) AS n FROM src",
      "SELECT unix_timestamp() AS n FROM src"
    ).foreach { query =>
      SparkExpressionPrepass.prepare(query, caseSensitive = false).sql should include("__openivm_spark_expression")
    }
  }

  it should "protect projected struct keys used only by max_by" in {
    val query = """SELECT g, max_by(named_struct('value', v), k) FROM
      |(SELECT g, v, named_struct('a', CAST(ts AS TIMESTAMP), 'b', coalesce(v, '')) AS k FROM src) s
      |GROUP BY g""".stripMargin
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    CatalystSqlParser.parsePlan(prepared.sql)
    val id       = markerId.findFirstMatchIn(prepared.sql).get.group(1)
    val restored = prepared.markers.restore(s"__openivm_spark_expression('$id', {'a': NULL, 'b': NULL}, ts, v)")
    restored shouldBe "named_struct('a', CAST(ts AS TIMESTAMP), 'b', coalesce(v, ''))"
    prepared.markers.requireAllSeen()

    val alsoCompared = query.replace("GROUP BY g", "WHERE k > k GROUP BY g")
    SparkExpressionPrepass.prepare(alsoCompared, caseSensitive = false).sql shouldBe alsoCompared
  }

  it should "follow projected struct keys through simple CTE projections without exposing them" in {
    val query = """WITH base AS (SELECT g, v, ts FROM src),
      |keyed AS (SELECT *, named_struct('a', CAST(ts AS TIMESTAMP)) AS k FROM base),
      |projected AS (SELECT g, v, k FROM keyed)
      |SELECT g, max_by(named_struct('v', v), k) FROM projected GROUP BY g""".stripMargin
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    prepared.sql should include("__openivm_spark_expression")
    CatalystSqlParser.parsePlan(prepared.sql)

    val unsafe = Seq(
      query.replace("SELECT g, v, k FROM keyed", "SELECT * FROM keyed"),
      query.replace("SELECT g, max_by", "SELECT g, k, max_by").replace("GROUP BY g", "GROUP BY g, k"),
      query.replace("SELECT g, v, k FROM keyed", "SELECT DISTINCT g, v, k FROM keyed"),
      query.replace("SELECT g, v, k FROM keyed", "SELECT g, v, k FROM keyed UNION SELECT g, v, k FROM keyed"),
      query.replace("SELECT g, v, k FROM keyed", "SELECT *, named_struct('b', v) AS other FROM keyed"),
      query.replace("FROM keyed)", "FROM keyed NATURAL JOIN src)"),
      query.replace("FROM projected GROUP BY g", "FROM projected WHERE k IN (SELECT k FROM keyed) GROUP BY g"),
      query.replace("), k) FROM projected", "), CASE WHEN k > k THEN k ELSE k END) FROM projected"),
      query.replace("SELECT g, v, k FROM keyed", "SELECT g, v, k.a FROM keyed"),
      query.replace("AS k FROM base", "AS k, named_struct('a', ts) AS k FROM base"),
      query.replace(
        "SELECT g, max_by(named_struct('v', v), k) FROM projected GROUP BY g",
        "SELECT g, max_by(named_struct('v', v), k) OVER (PARTITION BY g) FROM projected"
      )
    )
    unsafe.foreach { sql =>
      SparkExpressionPrepass.prepare(sql, caseSensitive = false).sql shouldBe sql
    }
  }

  it should "reuse repeated attribute inputs while restoring each struct field" in {
    val query = """SELECT g, max_by(named_struct('value', v), k) FROM
      |(SELECT g, v, named_struct('a', CAST(ts AS TIMESTAMP), 'b', CAST(ts AS TIMESTAMP),
      |'c', coalesce(v, ''), 'd', coalesce(v, '')) AS k FROM src) s GROUP BY g""".stripMargin
    val prepared = SparkExpressionPrepass.prepare(query, caseSensitive = false)
    val id       = markerId.findFirstMatchIn(prepared.sql).get.group(1)
    val restored = prepared.markers.restore(
      s"__openivm_spark_expression('$id', {'a': NULL, 'b': NULL, 'c': NULL, 'd': NULL}, src.ts, src.v)"
    )
    restored shouldBe
      "named_struct('a', CAST(src.ts AS TIMESTAMP), 'b', CAST(src.ts AS TIMESTAMP),\n" +
      "'c', coalesce(src.v, ''), 'd', coalesce(src.v, ''))"
    prepared.markers.requireAllSeen()
  }

  "Spark expression prepass" should "share marker identity only for equivalent expressions in the same scope" in {
    def ids(sql: String): Seq[String] =
      markerId.findAllMatchIn(SparkExpressionPrepass.prepare(sql, caseSensitive = false).sql).map(_.group(1)).toSeq

    val grouped = ids("SELECT regexp_replace(s, 'a', 'b'), count(*) FROM t GROUP BY regexp_replace(s, 'a', 'b')")
    grouped.size shouldBe 2
    grouped.distinct.size shouldBe 1
    val qualified =
      ids("SELECT regexp_replace(l.s, 'a', 'b'), regexp_replace(r.s, 'a', 'b') FROM l JOIN r ON l.id = r.id")
    qualified.distinct.size shouldBe 2
    val patterns = ids("SELECT regexp_replace(s, 'a', 'b'), regexp_replace(s, 'c', 'b') FROM t")
    patterns.distinct.size shouldBe 2
    val scopes = ids(
      "WITH x AS (SELECT regexp_replace(s, 'a', 'b') AS v FROM t1), " +
        "y AS (SELECT regexp_replace(s, 'a', 'b') AS v FROM t2) SELECT x.v, y.v FROM x JOIN y ON x.v = y.v"
    )
    scopes.size shouldBe 2
    scopes.distinct.size shouldBe 2
  }

  it should "mark row-local expressions without marking calls that can read the clock" in {
    val sql      = "SELECT lower(s), s RLIKE '^p', date_format(ts, 'yyyyMMdd'), unix_timestamp() FROM src"
    val prepared = SparkExpressionPrepass.prepare(sql, caseSensitive = false)
    "__openivm_row_local_expr_".r.findAllIn(prepared.sql).length shouldBe 3
    "__openivm_expr_".r.findAllIn(prepared.sql).length shouldBe 1
  }

  it should "preserve a zoned timestamp cast and reuse its typed literal marker" in {
    val prepared = SparkExpressionPrepass.prepare(
      "SELECT ts < CAST('2026-01-08 01:03:00+01:00' AS TIMESTAMP) AS early, COUNT(*) " +
        "FROM events GROUP BY ts < TIMESTAMP '2026-01-08T00:03:00Z'",
      caseSensitive = false
    )
    val ids = markerId.findAllMatchIn(prepared.sql).map(_.group(1)).toVector
    ids.size shouldBe 2
    ids.distinct.size shouldBe 1
    val local = SparkExpressionPrepass.prepare(
      "SELECT CAST('2026-01-08 01:03:00' AS TIMESTAMP), CAST('2026-01-08 01:03:00+01:00' AS TIMESTAMP_NTZ) FROM events",
      caseSensitive = false
    )
    markerId.findAllIn(local.sql).size shouldBe 0
  }

  it should "share equivalent zoned timestamp markers while keeping HAVING markers in their own scope" in {
    val cutoff    = "TIMESTAMP '2026-01-08T00:03:00Z'"
    val commented = "TIMESTAMP /* UTC /* nested */ */ -- cutoff\n '2026-01-08T01:03:00+01:00'"
    val grouped = SparkExpressionPrepass.prepare(
      s"SELECT ts < $cutoff AS early, COUNT(*) FROM events GROUP BY ts < $commented",
      caseSensitive = false
    )
    val ids = markerId.findAllMatchIn(grouped.sql).map(_.group(1)).toVector
    ids.size shouldBe 2
    ids.distinct.size shouldBe 1

    val publication = SparkExpressionPrepass.prepare(
      s"SELECT k, MAX(ts) FROM events GROUP BY k HAVING MAX(ts) < $cutoff",
      caseSensitive = false
    )
    markerId.findAllIn(publication.sql).size shouldBe 1
    intercept[IllegalStateException](publication.markers.requireAllSeen())
    publication.markers.requireAllSeen(excludePublicationHaving = true)
  }

  "Spark expression prepass" should "reject nondeterministic and unsupported marker expressions" in {
    intercept[IllegalArgumentException] {
      SparkExpressionPrepass.prepare("SELECT sha2(rand(), 256) FROM src", caseSensitive = false)
    }
    intercept[IllegalArgumentException] {
      SparkExpressionPrepass.prepare("SELECT sha2(custom_fn(s), 256) FROM src", caseSensitive = false)
    }
    intercept[IllegalArgumentException] {
      SparkExpressionPrepass.prepare("SELECT (s) RLIKE 'p' FROM src", caseSensitive = false)
    }
  }

  it should "reject unsafe descendants inside native marker inputs" in {
    val inputs = Seq(
      "custom_fn(s)"           -> "Unsupported function",
      "app.custom_fn(s)"       -> "Unsupported function",
      "CAST(rand() AS STRING)" -> "Unsupported function"
    )
    inputs.foreach { case (input, message) =>
      withClue(input) {
        val error = intercept[IllegalArgumentException] {
          SparkExpressionPrepass.prepare(s"SELECT lower(reverse($input)) FROM src", caseSensitive = false)
        }
        error.getMessage should include(message)
      }
    }
  }

  it should "refuse native compilation of a marker wrapping a scalar subquery" in {
    val sql = "SELECT lower(reverse((SELECT max(s) FROM other_src))) FROM src"
    intercept[OpenIvmCompileException] {
      SparkExpressionPrepass.prepare(sql, caseSensitive = false).nativeSql
    }.getMessage should include("window or subquery operand")
  }

  it should "preserve monitoring expression shapes through native initial-load compilation" in {
    val cli       = sys.env("OPENIVM_CLI_PATH")
    val extension = sys.env("OPENIVM_EXTENSION_PATH")
    val wrapper   = Files.createTempFile("openivm-prepass-cli-", ".sh")
    Files.write(
      wrapper,
      s"""#!/bin/sh
         |(echo "LOAD '${extension.replace(
          "'",
          "''"
        )}'; SET GLOBAL openivm_spark_expression_markers=true;"; cat) | '${cli.replace("'", "'\\''")}' "$$@"
         |""".stripMargin.getBytes(StandardCharsets.UTF_8)
    )
    require(wrapper.toFile.setExecutable(true))
    val compiler = OpenIvmCompiler.build(cliPath = wrapper.toString)
    val spark    = SparkSession.builder().master("local[1]").appName("SparkExpressionPrepassSpec").getOrCreate()
    try {
      spark.conf.set("spark.sql.legacy.sizeOfNull", "true")
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      spark
        .sql("""SELECT * FROM VALUES
        |(CAST(NULL AS STRING), 'a', TIMESTAMP '2024-01-01 01:02:03', 1L, false),
        |('Ä', 'b', TIMESTAMP '2024-02-01 01:02:03', 2L, true),
        |('A/B', 'c', CAST(NULL AS TIMESTAMP), CAST(NULL AS BIGINT), CAST(NULL AS BOOLEAN))
        |AS src(s, id, t, n, deleted)""".stripMargin)
        .createOrReplaceTempView("src")
      val original = """SELECT id, CAST(s AS STRING) RLIKE '(?i)ä' AS re,
        |CASE WHEN LOWER(TRIM(s)) RLIKE '^[a-z0-9]+$' THEN 'Good' ELSE 'Bad' END AS status,
        |NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(CAST(s AS STRING))), '/+', '/'), '/$', ''), '') AS canonical,
        |REGEXP_EXTRACT(TRIM(CAST(s AS STRING)), '[A-Z](/.*)', 1) AS capture,
        |ELEMENT_AT(SPLIT(TRIM(s), '/'), -1) AS leaf, SIZE(SPLIT(s, '/')) AS n_parts,
        |SHA2(TO_JSON(STRUCT(id,t,deleted,n), MAP('ignoreNullFields','false','timeZone','UTC')),256) AS h,
        |SHA2(TO_JSON(NAMED_STRUCT('Odd Name',s,'nested',NAMED_STRUCT('Mixed',id)),
        |MAP('ignoreNullFields','false')),256) AS nested_hash
        |FROM src""".stripMargin
      val prepared = SparkExpressionPrepass.prepare(original, caseSensitive = false)
      val compiled = compiler.compile(
        CompileRequest(
          "prepass_probe",
          prepared.sql,
          Map("src" -> StructType.fromDDL("s STRING, id STRING, t TIMESTAMP, n BIGINT, deleted BOOLEAN"))
        )
      )
      compiled.refreshTypeName shouldBe "SIMPLE_PROJECTION"
      val initial = prepared.markers.restore(compiled.initialLoadSql)
      prepared.markers.requireAllSeen()
      prepared.markers.resetSeen()
      prepared.markers.restore(compiled.sql)
      prepared.markers.requireAllSeen()
      Seq(false, true).foreach { ansi =>
        spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
        val actual =
          spark.sql(initial).select("id", "re", "status", "canonical", "capture", "leaf", "n_parts", "h", "nested_hash")
        val expected = spark.sql(original)
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
      Seq(
        """WITH filtered AS (SELECT id, s FROM src WHERE s IS NOT NULL)
          |SELECT f.id, LOWER(f.s) AS lowered FROM filtered f""".stripMargin,
        """SELECT id, TO_JSON(STRUCT(id AS `Camel Name`, LOWER(s) AS value),
          |MAP('ignoreNullFields','false')) AS body FROM src""".stripMargin
      ).foreach { query =>
        val probe = SparkExpressionPrepass.prepare(query, caseSensitive = false)
        val result = compiler.compile(
          CompileRequest(
            "prepass_scope",
            probe.sql,
            Map("src" -> StructType.fromDDL("s STRING, id STRING, t TIMESTAMP, n BIGINT, deleted BOOLEAN"))
          )
        )
        val restored = probe.markers.restore(result.initialLoadSql)
        probe.markers.requireAllSeen()
        val actual   = spark.sql(restored)
        val expected = spark.sql(query)
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
      spark.sql("SELECT id, named_struct('MiXeD Field', s) AS profile FROM src").createOrReplaceTempView("nested_src")
      val nestedQuery = "SELECT n.id, LOWER(n.profile.`MiXeD Field`) AS lowered FROM nested_src n"
      val nestedProbe = SparkExpressionPrepass.prepare(nestedQuery, caseSensitive = false)
      val nestedResult = compiler.compile(
        CompileRequest(
          "prepass_nested",
          nestedProbe.sql,
          Map("nested_src" -> StructType.fromDDL("id STRING, profile STRUCT<`MiXeD Field`: STRING>"))
        )
      )
      val nestedInitial = nestedProbe.markers.restore(nestedResult.initialLoadSql)
      val nestedActual  = spark.sql(nestedInitial)
      nestedProbe.markers.requireAllSeen()
      nestedProbe.markers.resetSeen()
      nestedProbe.markers.restore(nestedResult.sql)
      nestedProbe.markers.requireAllSeen()
      nestedResult.refreshTypeName shouldBe "SIMPLE_PROJECTION"
      val nestedExpected = spark.sql(nestedQuery)
      nestedActual.exceptAll(nestedExpected).count() shouldBe 0L
      nestedExpected.exceptAll(nestedActual).count() shouldBe 0L
    } finally {
      spark.stop()
      compiler.close()
      Files.deleteIfExists(wrapper)
    }
  }

  it should "preserve or reject case-sensitive nested field access" in {
    val cli       = sys.env("OPENIVM_CLI_PATH")
    val extension = sys.env("OPENIVM_EXTENSION_PATH")
    val wrapper   = Files.createTempFile("openivm-nested-cli-", ".sh")
    Files.write(
      wrapper,
      s"""#!/bin/sh
         |(echo "LOAD '${extension.replace(
          "'",
          "''"
        )}'; SET GLOBAL openivm_spark_expression_markers=true;"; cat) | '${cli.replace("'", "'\\''")}' "$$@"
         |""".stripMargin.getBytes(StandardCharsets.UTF_8)
    )
    require(wrapper.toFile.setExecutable(true))
    val compiler = OpenIvmCompiler.build(cliPath = wrapper.toString)
    val spark    = SparkSession.builder().master("local[1]").appName("SparkNestedFieldSpec").getOrCreate()
    try {
      spark.conf.set("spark.sql.caseSensitive", "true")
      spark.sql("SELECT 'id' AS id, named_struct('MiXeD Field', 'S') AS profile").createOrReplaceTempView("nested_src")
      val query = "SELECT n.id, LOWER(n.profile.`MiXeD Field`) AS lowered FROM nested_src n"
      val probe = SparkExpressionPrepass.prepare(query, caseSensitive = true)
      val result = compiler.compile(
        CompileRequest(
          "prepass_nested_case",
          probe.sql,
          Map("nested_src" -> StructType.fromDDL("id STRING, profile STRUCT<`MiXeD Field`: STRING>"))
        )
      )
      val restored =
        try Some(probe.markers.restore(result.initialLoadSql))
        catch {
          case error: IllegalStateException =>
            error.getMessage should include("case-sensitive Spark attribute")
            None
        }
      restored.foreach { sql =>
        probe.markers.requireAllSeen()
        val actual   = spark.sql(sql)
        val expected = spark.sql(query)
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
    } finally {
      spark.stop()
      compiler.close()
      Files.deleteIfExists(wrapper)
    }
  }

  it should "keep a consumed marker required even when an identical CTE projection is pruned" in {
    val spark = SparkSession.builder().master("local[1]").appName("CteProjectionSpec").getOrCreate()
    try {
      val prefix = "WITH p AS (SELECT id, lower(s) AS x, lower(s) AS y FROM VALUES (1, 'A') t(id, s)) "
      def prepare(body: String) = {
        val sql = prefix + body
        SparkExpressionPrepass.prepare(
          sql,
          caseSensitive = false,
          analyzedPlan = Some(spark.sql(sql).queryExecution.analyzed)
        )
      }
      prepare("SELECT id FROM p").markers.requireAllSeen()
      val mixed = prepare("SELECT y FROM p")
      markerId.findAllIn(mixed.sql).toSet.size shouldBe 2
      intercept[IllegalStateException](mixed.markers.requireAllSeen())
      Seq("SELECT * FROM p", "SELECT id FROM p WHERE x = 'a'", "SELECT b.y FROM p a JOIN p b ON a.id = b.id")
        .foreach(body => withClue(body)(intercept[IllegalStateException](prepare(body).markers.requireAllSeen())))
    } finally spark.stop()
  }

  "Spark expression prepass" should "require the markers of each CTE the definition reads, and only those" in {
    val lowered = "a AS (SELECT k, LOWER(s) AS l FROM t)"
    def required(sql: String): Boolean = {
      val prepared = SparkExpressionPrepass.prepare(sql, caseSensitive = false)
      markerId.findFirstIn(prepared.sql) shouldBe defined
      scala.util.Try(prepared.markers.requireAllSeen()).isFailure
    }
    Seq(
      s"WITH $lowered SELECT k, l FROM a",
      s"WITH $lowered, b AS (SELECT k FROM a) SELECT k FROM b",
      s"WITH $lowered SELECT k FROM t WHERE k IN (SELECT k FROM a)",
      // An inner CTE of the same name counts as reading the outer one.
      s"WITH $lowered SELECT k FROM (WITH a AS (SELECT k FROM t) SELECT k FROM a) q"
    ).foreach(sql => withClue(sql)(required(sql) shouldBe true))
    Seq(
      s"WITH $lowered SELECT k FROM t",
      s"WITH $lowered, b AS (SELECT k FROM a) SELECT k FROM t",
      s"WITH b AS (SELECT k FROM t), $lowered SELECT k FROM b"
    ).foreach(sql => withClue(sql)(required(sql) shouldBe false))
  }
}
