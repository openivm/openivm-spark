package org.openivm.spark.compiler

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.InSubquery
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

/** Unit tests for [[LptsSparkDialect]].
  *
  * Each test focuses on one rewrite rule; combined and idempotency tests
  * at the end verify the full [[LptsSparkDialect.translate]] pipeline.
  */
class LptsSparkDialectSpec extends AnyFunSpec with Matchers {

  describe("Spark integer ROWS frame bounds") {
    it("finds the frame after a backtick-quoted ordering key containing parentheses") {
      val sql = "SELECT sum(x) OVER (ORDER BY `key(1` ROWS BETWEEN CAST(6 AS BIGINT) PRECEDING AND CURRENT ROW) FROM t"
      val translated = LptsSparkDialect.translate(sql)
      translated shouldBe sql.replace("CAST(6 AS BIGINT)", "6")
    }
  }

  describe("native CTE materialization hints") {
    it("drops both hints while preserving the CTEs, literals, and comments") {
      val sql =
        """WITH first_cte(n) AS MATERIALIZED (SELECT 1),
          |second_cte(text) AS NOT MATERIALIZED (SELECT 'AS MATERIALIZED ('),
          |third_cte(m) AS MATERIALIZED (WITH inner_cte(k) AS (SELECT 2) SELECT k FROM inner_cte)
          |SELECT n, text, m AS `AS MATERIALIZED (` FROM first_cte CROSS JOIN second_cte CROSS JOIN third_cte
          |-- AS NOT MATERIALIZED (""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("first_cte(n) AS (SELECT 1)")
      translated should include("second_cte(text) AS (SELECT 'AS MATERIALIZED (')")
      translated should include("third_cte(m) AS (WITH inner_cte(k)")
      translated should include("AS `AS MATERIALIZED (`")
      translated should endWith("-- AS NOT MATERIALIZED (")
      LptsSparkDialect.translate(translated) shouldBe translated
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
    }
  }

  it("restores native equality ANY subqueries as Spark membership predicates") {
    val sql = """SELECT (id=ANY(SELECT k FROM matches)) AS ok, '=ANY(SELECT k' AS literal_label,
                |`=ANY(SELECT k` FROM source WHERE NOT (id = ANY (WITH q AS (SELECT k FROM matches) SELECT k FROM q))
                |-- id = ANY(SELECT k FROM matches)""".stripMargin
    val translated = LptsSparkDialect.translate(sql)
    translated should include("(id IN(SELECT k FROM matches)) AS ok")
    translated should include("NOT (id IN (WITH q AS")
    translated should include("'=ANY(SELECT k' AS literal_label")
    translated should include("`=ANY(SELECT k`")
    translated should endWith("-- id = ANY(SELECT k FROM matches)")
    CatalystSqlParser.parsePlan(translated)
    val notMembership = "SELECT id >= ANY(SELECT k FROM matches), id = any(flag) FROM source"
    LptsSparkDialect.translate(notMembership) shouldBe notMembership
  }

  it("restores native equality ANY over set operations and rows as Spark membership predicates") {
    def membership(sql: String): String = {
      val translated = LptsSparkDialect.translate(sql)
      val plan       = CatalystSqlParser.parsePlan(translated)
      plan.flatMap(_.expressions).exists(_.find(_.isInstanceOf[InSubquery]).isDefined) shouldBe true
      translated
    }
    membership(
      "SELECT r FROM s WHERE (s.k = ANY((SELECT a FROM t) UNION (SELECT b FROM u)UNION (SELECT c FROM v)))"
    ) should include("(s.k IN((SELECT a FROM t) UNION (SELECT b FROM u)UNION (SELECT c FROM v)))")
    membership("SELECT r FROM s WHERE (NOT (s.k = ANY((SELECT a FROM t) UNION ALL (SELECT b FROM u))))") should
      include("NOT (s.k IN((SELECT a FROM t) UNION ALL (SELECT b FROM u)))")
    membership("SELECT r FROM s WHERE (s.k = ANY((SELECT a FROM t) UNION (SELECT b FROM u) ORDER BY 1 LIMIT 3))") should
      include("s.k IN((SELECT a FROM t) UNION (SELECT b FROM u) ORDER BY 1 LIMIT 3)")
    membership(
      "SELECT r FROM s WHERE (s.k = ANY((SELECT a FROM t) EXCEPT ((SELECT b FROM u) UNION ALL (SELECT c FROM v))))"
    ) should include("s.k IN((SELECT a FROM t) EXCEPT ((SELECT b FROM u) UNION ALL (SELECT c FROM v)))")
    membership(
      "SELECT r FROM s WHERE (s.k = ANY((SELECT a FROM t WHERE (t.a = ANY((SELECT b FROM u) UNION (SELECT c FROM v)))) " +
        "UNION (SELECT d FROM w)))"
    ) should include("(t.a IN((SELECT b FROM u) UNION (SELECT c FROM v)))")
    membership(
      "SELECT r FROM s WHERE (`row`(s.k, s.r) = ANY((SELECT a, 'x' FROM t) UNION (SELECT b, 'y' FROM u)))"
    ) should include("((s.k, s.r) IN((SELECT a, 'x' FROM t) UNION (SELECT b, 'y' FROM u)))")
    membership("SELECT r FROM s WHERE (row(s.k, s.r) = ANY(SELECT a, b FROM t))") should
      include("((s.k, s.r) IN(SELECT a, b FROM t))")
    LptsSparkDialect.translate("SELECT row(s.k, s.r) = row(1, 2) FROM s") should include("named_struct('col1', s.k")
    membership("SELECT r FROM s WHERE (s.k = ANY(((SELECT a FROM t))))") should include("(s.k IN(SELECT a FROM t))")
    membership(
      "SELECT sum(CASE WHEN ((s.k = ANY((SELECT a FROM t) UNION (SELECT b FROM u)))) THEN (1) ELSE 0 END) FROM s"
    ) should include("WHEN ((s.k IN((SELECT a FROM t) UNION (SELECT b FROM u))))")
    val unchanged = Seq(
      "SELECT id = any((flag)), id = ANY((SELECT a FROM t) + 1), `row`, `row`(1) FROM s",
      "SELECT r FROM s WHERE EXISTS((SELECT 1 FROM t) UNION ALL (SELECT 1 FROM u)) " +
        "AND s.k >= ((SELECT min(a) FROM t) INTERSECT (SELECT min(b) FROM u))"
    )
    unchanged.foreach { sql =>
      LptsSparkDialect.translate(sql) shouldBe sql
      CatalystSqlParser.parsePlan(sql)
    }
  }

  it("keeps qualified calls and processes unqualified calls after long SQL whitespace") {
    val gap = " " * 100000
    val sql = s"SELECT other.$gap add(1, 2), $gap add(3, 4)"
    SparkFunctionShimSql.restoreNativeOperatorCalls(sql) shouldBe
      s"SELECT other.$gap add(1, 2), $gap ((3) + (4))"
    val value = "MAX(NAMED_STRUCT('id', id))"
    SparkFunctionShimSql.rewriteStructAggregateInputs(s"SELECT other.$gap $value, $gap $value") shouldBe
      s"""SELECT other.$gap $value, $gap MAX(struct_pack("id" := id))"""
  }

  it("restores the COUNT_IF carrier without rewriting ordinary conditional counts") {
    val sql = """SELECT "system".main.count(CASE WHEN CASE WHEN p THEN q ELSE r END
     |THEN CAST('__openivm_spark_count_if__' AS VARCHAR) ELSE CAST(NULL AS VARCHAR) END) AS n,
     |count(CASE WHEN p THEN 1 END) AS ordinary FROM t""".stripMargin
    val translated = LptsSparkDialect.translate(sql)
    translated should include("count_if(CASE WHEN p THEN q ELSE r END) AS n")
    translated should include("count(CASE WHEN p THEN 1 END) AS ordinary")
    CatalystSqlParser.parsePlan(translated)
  }

  describe("native extrema argument aliases") {
    it("restores positional arguments without interpreting nested labels or protected text") {
      val sql = """SELECT greatest(l.lo, lo := r.lo), least("end" := l.hi, least(x, y := y)),
                  |greatest(x, size(struct_pack(field := y))),
                  |'least(x, y := y)' /* greatest(a, b := b) */""".stripMargin
      val result = LptsSparkDialect.translate(sql)
      result should include("greatest(l.lo, r.lo), least(l.hi, least(x, y))")
      result should include("struct_pack(field := y)")
      result should include("'least(x, y := y)' /* greatest(a, b := b) */")
      CatalystSqlParser.parsePlan(LptsSparkDialect.translate("SELECT greatest(l.lo, lo := r.lo) FROM t"))
    }
  }

  describe("native scalar equality MARK joins") {
    it("lowers the marker to a Spark IN subquery without touching protected text") {
      val mark       = "__mark_join_marker FROM t0 JOIN BY (TYPE MARK) t1 ON ((t0.`date`) = (`right_date`))"
      val sql        = s"WITH t2 (dt, marked) AS (SELECT t0.`date`, $mark) SELECT * FROM t2 /* $mark */"
      val translated = LptsSparkDialect.translate(sql)
      translated should include("(t0.`date` IN (SELECT `right_date` FROM t1)) AS __mark_join_marker FROM t0)")
      translated should include(s"/* $mark */")
      CatalystSqlParser.parsePlan(translated)
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("lowers side-local casts in scalar MARK membership") {
      val sql = "SELECT __mark_join_marker FROM t2_scan JOIN BY (TYPE MARK) t6_filter_materialized_for_join " +
        "ON ((date) = (CAST(t11_report_as_of_date AS TIMESTAMP)))"
      val translated = LptsSparkDialect.translate(sql)
      translated shouldBe "SELECT (t2_scan.date IN (SELECT CAST(t6_filter_materialized_for_join.t11_report_as_of_date " +
        "AS TIMESTAMP) FROM t6_filter_materialized_for_join)) AS __mark_join_marker FROM t2_scan"
      CatalystSqlParser.parsePlan(translated)

      val lhs = "SELECT __mark_join_marker FROM l JOIN BY (TYPE MARK) r ON ((TRY_CAST(l.k AS DECIMAL(8, 2))) = (r.k))"
      LptsSparkDialect.translate(lhs) shouldBe
        "SELECT (TRY_CAST(l.k AS DECIMAL(8, 2)) IN (SELECT r.k FROM r)) AS __mark_join_marker FROM l"
    }

    it("preserves projected membership with duplicate matches and an unmatched NULL") {
      val spark = SparkSession.builder().master("local[1]").appName("DialectMarkMembershipSpec").getOrCreate()
      try {
        val inputs = "WITH l(k) AS (VALUES (1), (2)), r(value) AS (VALUES ('1'), ('1'), (NULL)), "
        val result = " SELECT k, marked FROM t ORDER BY k"
        val native = inputs + "t(k, marked) AS (SELECT l.k, __mark_join_marker FROM l JOIN BY (TYPE MARK) r " +
          "ON ((l.k) = (CAST(value AS INT))))" + result
        val reference = inputs + "t(k, marked) AS (SELECT k, k IN (SELECT CAST(value AS INT) FROM r) FROM l)" + result
        val rows      = spark.sql(LptsSparkDialect.translate(native)).collect().toSeq
        rows.map(_.getInt(0)) shouldBe Seq(1, 2)
        rows.head.getBoolean(1) shouldBe true
        rows shouldBe spark.sql(reference).collect().toSeq
      } finally spark.stop()
    }

    it("does not lower MARK casts that reference the opposite side or combine both sides") {
      Seq("CAST(l.k AS TIMESTAMP)", "CAST(coalesce(r.k, l.k) AS TIMESTAMP)").foreach { rhs =>
        val sql = s"SELECT __mark_join_marker FROM l JOIN BY (TYPE MARK) r ON ((l.k) = ($rhs))"
        LptsSparkDialect.translate(sql) shouldBe sql
      }
    }

    it("does not lower a correlated multi-condition MARK join as scalar membership") {
      val sql = "SELECT l.k, __mark_join_marker FROM l JOIN BY (TYPE MARK) r ON ((l.k) = (r.k)) AND (l.g = r.g)"
      LptsSparkDialect.translate(sql) shouldBe sql
    }
  }

  describe("boolean WHERE predicates") {
    it("protects a parenthesized column from being parsed as a table alias") {
      val sql = """SELECT * FROM t WHERE (active);
        |SELECT * FROM t WHERE (`enabled`);
        |SELECT * FROM t WHERE ("quoted");
        |SELECT 'WHERE (active)' -- WHERE (active)
        |/* WHERE (active) */ FROM t WHERE ((active))""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("FROM t WHERE ((active))")
      translated should include("FROM t WHERE ((`enabled`))")
      translated should include("FROM t WHERE ((`quoted`))")
      translated should include("'WHERE (active)' -- WHERE (active)")
      translated should include("/* WHERE (active) */")
      LptsSparkDialect.translate(translated) shouldBe translated
    }
  }

  describe("parenthesized boolean scan filters") {
    it("removes redundant parentheses that Spark misanalyzes in generated CTEs") {
      val sql        = "WITH r(flag) AS (SELECT flag FROM source WHERE   (flag)) SELECT * FROM r"
      val translated = LptsSparkDialect.translate(sql)
      translated shouldBe "WITH r(flag) AS (SELECT flag FROM source WHERE ((flag))) SELECT * FROM r"
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("does not rewrite strings, comments, identifiers, or compound predicates") {
      val sql = "SELECT 'WHERE (flag)', `WHERE (flag)` FROM t WHERE (a AND b) -- WHERE (flag)\n" +
        "/* WHERE (flag) */ SELECT * FROM t WHERE (flag)"
      LptsSparkDialect.rewriteParenthesizedBareWhere(sql) shouldBe
        sql.replace("SELECT * FROM t WHERE (flag)", "SELECT * FROM t WHERE flag")
    }
  }

  describe("DuckDB 2.0 qualified interval functions") {
    it("preserves both timestamp addition and bare microsecond precision") {
      val interval = """system.main.add(system.main.add(system.main.to_months(0),system.main.to_days(0)),
        |system.main.to_microseconds(-216000000001))""".stripMargin
      val sql = s"SELECT system.main.add(CAST(t AS TIMESTAMP_US), $interval) AS TIMESTAMP_US FROM source"
      LptsSparkDialect.translate(sql) shouldBe
        "SELECT ((CAST(t AS TIMESTAMP)) + (INTERVAL '-216000.000001' SECOND)) AS TIMESTAMP_US FROM source"
    }
    it("translates the initial-load interval expression without catalog-qualified functions") {
      val sql = """SELECT ts - "system".main."add"("system".main."add"(
        |"system".main.to_months(0), "system".main.to_days(0)),
        |"system".main.to_microseconds(CAST(1000 AS BIGINT))) AS shifted FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("INTERVAL '0.001000' SECOND")
      translated should not include "to_microseconds"
      translated should not include "system"
      translated should not include "add("
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("translates nonzero qualified interval arithmetic without changing other catalogs") {
      val sql = """SELECT "system".main."add"("system".main.to_months(2), "system".main.to_days(3)),
        |other. "system".main.add(1, 2), `system.main.add`(1, 2)""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("make_interval(0, 2, 0, 0, 0, 0, 0)")
      translated should include("make_interval(0, 0, 0, 3, 0, 0, 0)")
      translated should include("other. `system`.main.add(1, 2)")
      translated should include("`system.main.add`(1, 2)")
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("restores unqualified native interval add calls as infix arithmetic") {
      val sql =
        """SELECT * FROM t WHERE ((event_time) >= ((CAST('2002-12-31' AS DATE) + "add"("add"(to_months(0),
          |to_days(-365)), to_microseconds(CAST(0 AS BIGINT))))))
          |AND 'add(1, 2)' <> x.add(1, 2)""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should not include "`add`"
      translated should not include " add("
      translated should include("make_interval(0, 0, 0, -365, 0, 0, 0)")
      translated should include("'add(1, 2)'")
      translated should include("x.add(1, 2)")
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("leaves function-like text inside identifiers, strings, and comments intact") {
      val sql = """SELECT 'system.main.add(1, 2)', "system.main.add", x
        |-- system.main.add(1, 2)
        |/* system.main.to_days(1) */ FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("'system.main.add(1, 2)'")
      translated should include("/* system.main.to_days(1) */")
      translated should include("`system.main.add`")
    }

    it("dequalifies other built-in calls before translating nested struct fields") {
      val sql = """SELECT "system"."main"."struct_extract"(
        |  "system"."main"."struct_extract"(Customer, 'Name'), 'C_F_NAME') AS first_name FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("Customer.Name.C_F_NAME")
      translated should not include "system"
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
    }

    it("removes DuckDB's unused LAG and LEAD frames accepted by Spark") {
      val sql = """SELECT lag(th_dts) OVER (PARTITION BY t_id ORDER BY th_dts DESC
        |  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        |lead(th_dts, 1) OVER (PARTITION BY t_id ORDER BY th_dts
        |  RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
        |sum(amount) OVER (PARTITION BY t_id ORDER BY th_dts
        |  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated.toUpperCase(java.util.Locale.ROOT).split("ROWS BETWEEN", -1).length shouldBe 2
      translated.toUpperCase(java.util.Locale.ROOT) should not include "RANGE BETWEEN"
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("keeps an ORDER BY column named rows while removing a real frame") {
      val sql        = "SELECT lag(x) OVER (ORDER BY rows ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t"
      val translated = LptsSparkDialect.translate(sql)
      translated should include("ORDER BY rows)")
      translated.toUpperCase(java.util.Locale.ROOT) should not include "ROWS BETWEEN"
      LptsSparkDialect.translate("SELECT lag(x) OVER (ORDER BY rows) FROM t") shouldBe
        "SELECT lag(x) OVER (ORDER BY rows) FROM t"
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)
    }

    it("leaves qualified window functions and their frames alone") {
      val sql = "SELECT other.lead(x, CAST(1 AS BIGINT)) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    it("uses bare literal offsets for Spark LAG and LEAD analysis") {
      val sql = """SELECT lag(ts, CAST(1 AS BIGINT), CAST(NULL AS TIMESTAMP)) OVER (ORDER BY ts),
        |lead(ts, CAST(2 AS INTEGER)) OVER (ORDER BY ts),
        |lag(ts, CAST(n AS BIGINT)) OVER (ORDER BY ts),
        |'lag(ts, CAST(1 AS BIGINT))' FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("lag(ts, 1, CAST(NULL AS TIMESTAMP))")
      translated should include("lead(ts, 2)")
      translated should include("lag(ts, CAST(n AS BIGINT))")
      translated should include("'lag(ts, CAST(1 AS BIGINT))'")
      LptsSparkDialect.translate(translated) shouldBe translated
    }
  }

  describe("DuckDB system builtin qualification") {
    it("restores qualified unary minus in initial-load and ranked refresh SQL") {
      val sql = """SELECT "system".main."-"(grp), `system`.`main`.`-`(coalesce("a-b", 0) + 1),
        |sum("system".main."-"(grp)) OVER () FROM t WHERE "system".main."-"(grp) < 0""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated shouldBe """SELECT negative(grp), negative(coalesce(`a-b`, 0) + 1),
        |sum(negative(grp)) OVER () FROM t WHERE negative(grp) < 0""".stripMargin
      LptsSparkDialect.translate(translated) shouldBe translated
      CatalystSqlParser.parsePlan(translated)
    }

    it("keeps minus identifiers, other callees, binary arithmetic and protected text intact") {
      val sql = """SELECT `-`, `-`(x), `a-b`, system.main.`-`, system.main.`a-b`(x),
        |other./* catalog */`system`.`main`.`-`(x), `system`.`main`.`-`(x, y), system.main.`-`(),
        |0 - x, x * -1, -1, -(x), '"system".main."-"(x)' FROM t
        |-- `system`.`main`.`-`(x)
        |/* "system".main."-"(x) */""".stripMargin
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    it("unqualifies native Spark-dialect builtins while preserving other quoted identifiers") {
      val query = """SELECT `system`.`main`.`max`(x) OVER (), `system`.`main`.`count_star`(),
        |`system`.main.`__openivm_spark_expression`('id', NULL, x),
        |other.`system`.`main`.`max`(x), `contains system.main.sum(x)`,
        |other./* catalog comment */`system`.`main`.`max`(x),
        |'`system`.`main`.`max`(x)' FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(query)
      translated should include("SELECT max(x) OVER (), COUNT(*)")
      translated should include("__openivm_spark_expression('id', NULL, x)")
      translated should include("other.`system`.`main`.`max`(x), `contains system.main.sum(x)`")
      translated should include("other./* catalog comment */`system`.`main`.`max`(x)")
      translated should include("'`system`.`main`.`max`(x)'")
      LptsSparkDialect.translate(translated) shouldBe translated

      val marker     = new SparkExpressionMarker(opaque = true)
      val expression = marker.encode(Seq("x"), SparkExpressionMarker.Text)(args => s"upper(${args.head})")
      val qualified  = expression.replace("__openivm_spark_expression", "`system`.`main`.`__openivm_spark_expression`")
      marker.restore(LptsSparkDialect.translate(qualified)) shouldBe "upper(x)"
    }

    it("unqualifies function calls without changing literals, comments, columns, or other catalogs") {
      val sql = """SELECT "system".main.sum(x), system."main".count_star(),
        |"system".main.__openivm_spark_expression('id', NULL, x),
        |"system".main.col, other.system.main.sum(x), 'system.main.sum(x)',
        |`system.main.sum`(x) -- system.main.sum(x)
        |/* "system".main.sum(x) */ FROM t""".stripMargin
      val unqualified = LptsSparkDialect.stripNativeBuiltinQualification(sql)
      unqualified should include("SELECT sum(x), count_star()")
      unqualified should include("__openivm_spark_expression('id', NULL, x)")
      unqualified should include("\"system\".main.col, other.system.main.sum(x), 'system.main.sum(x)'")
      unqualified should include("`system.main.sum`(x) -- system.main.sum(x)")
      unqualified should include("/* \"system\".main.sum(x) */")
      LptsSparkDialect.stripNativeBuiltinQualification(unqualified) shouldBe unqualified
      LptsSparkDialect.translate(sql) should include("SELECT sum(x), COUNT(*)")
    }
  }

  describe("native infinity and trim restoration") {
    it("restores infinity literals without rewriting identifiers or protected text") {
      val sql = """SELECT abs(q) != 1e1000, -1E1000, 1e10001, x1e1000, `1e1000`,
        |'1e1000', 'main.trim(x)' -- 1e1000
        |/* 1e1000 */ FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("abs(q) != CAST('Infinity' AS DOUBLE)")
      translated should include("-CAST('Infinity' AS DOUBLE)")
      translated should include("1e10001, x1e1000, `1e1000`")
      translated should include("'1e1000', 'main.trim(x)' -- 1e1000")
      translated should include("/* 1e1000 */")
      LptsSparkDialect.translate(translated) shouldBe translated
    }

    it("unqualifies native main trim calls only") {
      val sql = """SELECT nullif(main."trim"(x), ''), main.trim(y), other.trim(z),
        |catalog.main.trim(z), `main.trim`(z), 'main.trim(z)' -- main.trim(z)
        |/* main.trim(z) */ FROM t""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("nullif(`trim`(x), '')")
      translated should include("trim(y)")
      translated should include("other.trim(z)")
      translated should include("catalog.main.trim(z)")
      translated should include("`main.trim`(z), 'main.trim(z)' -- main.trim(z)")
      translated should include("/* main.trim(z) */")
      LptsSparkDialect.translate(translated) shouldBe translated
    }
  }

  describe("window offset restoration") {
    it("restores only int-range literal offsets of unqualified LEAD and LAG windows") {
      val sql = """SELECT lead(coalesce(a, b), CAST(2 AS BIGINT), 0) OVER (ORDER BY a),
        |lag(a, CAST(-3 AS BIGINT)) OVER (ORDER BY a),
        |lead(a, CAST(2147483648 AS BIGINT)) OVER (ORDER BY a),
        |lead(a, CAST(x AS BIGINT)) OVER (ORDER BY a),
        |other.lead(a, CAST(2 AS BIGINT)) OVER (ORDER BY a),
        |'lead(a, CAST(2 AS BIGINT)) OVER (ORDER BY a)' FROM t""".stripMargin
      val restored = LptsSparkDialect.translate(sql)
      restored should include("lead(coalesce(a, b), 2, 0) OVER")
      restored should include("lag(a, -3) OVER")
      restored should include("lead(a, CAST(2147483648 AS BIGINT)) OVER")
      restored should include("lead(a, CAST(x AS BIGINT)) OVER")
      restored should include("other.lead(a, CAST(2 AS BIGINT)) OVER")
      restored should include("'lead(a, CAST(2 AS BIGINT)) OVER (ORDER BY a)'")
      LptsSparkDialect.translate(restored) shouldBe restored
    }

    it("restores only int-range literal NTILE bucket counts and NTH_VALUE offsets of unqualified windows") {
      val sql = """SELECT ntile(CAST(2 AS BIGINT)) OVER (PARTITION BY g ORDER BY a),
        |nth_value(a, CAST(3 AS BIGINT)) OVER (ORDER BY a),
        |ntile(CAST(2147483648 AS BIGINT)) OVER (ORDER BY a),
        |ntile(CAST(n AS BIGINT)) OVER (ORDER BY a),
        |other.ntile(CAST(2 AS BIGINT)) OVER (ORDER BY a),
        |'ntile(CAST(2 AS BIGINT)) OVER (ORDER BY a)' FROM t""".stripMargin
      val restored = LptsSparkDialect.translate(sql)
      restored should include("ntile(2) OVER (PARTITION BY g ORDER BY a)")
      restored should include("nth_value(a, 3) OVER")
      restored should include("ntile(CAST(2147483648 AS BIGINT)) OVER")
      restored should include("ntile(CAST(n AS BIGINT)) OVER")
      restored should include("other.ntile(CAST(2 AS BIGINT)) OVER")
      restored should include("'ntile(CAST(2 AS BIGINT)) OVER (ORDER BY a)'")
      LptsSparkDialect.translate(restored) shouldBe restored
    }
  }

  it("restores int-range literals in ROWS frames without rewriting other BIGINT expressions") {
    val sql =
      """SELECT sum(x) OVER (ORDER BY CAST(x AS BIGINT) ROWS BETWEEN CAST(6 AS BIGINT) PRECEDING AND CURRENT ROW),
      |min(x) OVER (ORDER BY x ROWS BETWEEN CAST(1 AS BIGINT) FOLLOWING AND UNBOUNDED FOLLOWING),
      |sum(x) OVER (ORDER BY x ROWS CAST(27 AS BIGINT) PRECEDING),
      |sum(x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND CAST(2147483648 AS BIGINT) FOLLOWING),
      |sum(x) OVER (ORDER BY x RANGE BETWEEN CAST(6 AS BIGINT) PRECEDING AND CURRENT ROW),
      |'OVER (ROWS CAST(6 AS BIGINT) PRECEDING)' FROM t""".stripMargin
    LptsSparkDialect.translate(sql) shouldBe sql
      .replace("ROWS BETWEEN CAST(6 AS BIGINT)", "ROWS BETWEEN 6")
      .replace("ROWS BETWEEN CAST(1 AS BIGINT)", "ROWS BETWEEN 1")
      .replace("ROWS CAST(27 AS BIGINT)", "ROWS 27")
  }

  describe("arg extrema native translation") {
    it("restores the original Spark scalar and window function names") {
      val sql = """SELECT `system`.`main`.`arg_max`(payload, score) OVER (PARTITION BY k),
                  |arg_min(payload, other_score), arg_max(payload, score, 3),
                  |'arg_max(payload, score)', custom.arg_max(payload, score),
                  |custom./* comment /* nested */ */arg_max(payload, score),
                  |custom.-- preserve the qualification across a newline
                  |arg_min(payload, score), /* not a qualifier */ arg_min(payload, score) FROM t""".stripMargin
      val restored = LptsSparkDialect.translate(sql)
      restored should include("max_by(payload, score) OVER (PARTITION BY k)")
      restored should include("min_by(payload, other_score)")
      restored should include("arg_max(payload, score, 3)")
      restored should include("'arg_max(payload, score)'")
      restored should include("custom.arg_max(payload, score)")
      restored should include("custom./* comment /* nested */ */arg_max(payload, score)")
      restored should include("custom.-- preserve the qualification across a newline\narg_min(payload, score)")
      restored should include("/* not a qualifier */ min_by(payload, score)")
    }
  }

  describe("struct max_by native translation") {
    it("round-trips explicit field names without touching strings or unrelated structs") {
      val sql = """SELECT max_by(struct(t.a AS f1, t.b AS "Mixed Name"), struct(t.k AS f1)),
        |'max_by(struct(x AS f), struct(y AS f))', struct(other) FROM t""".stripMargin
      val native = SparkFunctionShimSql.rewriteStructMaxBy(sql)
      native should include("""arg_max(struct_pack(f1 := t.a, "Mixed Name" := t.b), struct_pack(f1 := t.k))""")
      native should include("'max_by(struct(x AS f), struct(y AS f))'")
      native should include("struct(other)")
      val restored = LptsSparkDialect.translate(native)
      restored should include("max_by(named_struct(CAST(X'6631' AS STRING), t.a,")
      restored should include("CAST(X'4d69786564204e616d65' AS STRING), t.b)")
      restored should include("'max_by(struct(x AS f), struct(y AS f))'")
      restored should include("struct(other)")
    }

    it("leaves unsupported struct field shapes unchanged") {
      val sql = "SELECT max_by(struct(a + 1), struct(k AS f1)) FROM t"
      SparkFunctionShimSql.rewriteStructMaxBy(sql) shouldBe sql
    }

    it("preserves inferred field names in bare-column struct aggregates") {
      val sql    = """SELECT max_by(struct(t.id, t.name), struct(t.ts)) FROM t"""
      val native = SparkFunctionShimSql.rewriteStructMaxBy(sql)
      native shouldBe "SELECT arg_max(struct_pack(id := t.id, name := t.name), struct_pack(ts := t.ts)) FROM t"
      val restored = LptsSparkDialect.translate(native)
      restored should include("max_by(named_struct(CAST(X'6964' AS STRING), t.id,")
      restored should include("named_struct(CAST(X'7473' AS STRING), t.ts)")
      val least = SparkFunctionShimSql.rewriteStructMaxBy(sql.replace("max_by", "min_by"))
      least shouldBe native.replace("arg_max", "arg_min")
      LptsSparkDialect.translate(least) should include("min_by(named_struct(CAST(X'6964' AS STRING), t.id,")
    }

    it("round-trips nested named structs with scalar and structured ordering keys") {
      val sql = """SELECT named_struct('Mixed "name"', named_struct('inner''s', x)) AS k,
        |max_by(named_struct('Mixed "name"', x), score),
        |max_by(named_struct('value', x), named_struct('outer', named_struct('timestamp', ts)))
        |FROM t""".stripMargin
      val native = SparkFunctionShimSql.rewriteStructMaxBy(sql)
      native should include("""named_struct('Mixed "name"', named_struct('inner''s', x))""")
      native should include("arg_max(struct_pack(\"Mixed \"\"name\"\"\" := x), score)")
      native should include(
        """arg_max(struct_pack("value" := x), struct_pack("outer" := struct_pack("timestamp" := ts)))"""
      )
      val restored = LptsSparkDialect.translate(native)
      restored should include("max_by(named_struct(CAST(X'4d6978656420226e616d6522' AS STRING), x), score)")
      restored should include(
        "named_struct(CAST(X'6f75746572' AS STRING), named_struct(CAST(X'74696d657374616d70' AS STRING), ts))"
      )
      restored should include("""named_struct('Mixed "name"', named_struct(concat('inner', chr(39), 's'), x))""")
    }

    it("does not translate named structs inside unrelated scalar expressions") {
      val sql = """SELECT max_by(named_struct('value', x),
        |CASE WHEN named_struct('k', NULL) > named_struct('k', 1) THEN 1 ELSE 0 END) FROM t""".stripMargin
      val native = SparkFunctionShimSql.rewriteStructMaxBy(sql)
      native should include("CASE WHEN named_struct('k', NULL) > named_struct('k', 1)")
      val comparison = "SELECT named_struct('k', NULL) > named_struct('k', 1) FROM t"
      SparkFunctionShimSql.rewriteStructMaxBy(comparison) shouldBe comparison
    }
  }

  describe("quoted null cast types in native fallback queries") {
    it("unquotes type names while preserving literals and quoted column aliases") {
      val query    = "SELECT CAST(NULL AS \"DATE\"), CAST(NULL AS `TIMESTAMP`), 'CAST(NULL AS \"DATE\")' AS \"DATE\""
      val expected = "SELECT CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), 'CAST(NULL AS \"DATE\")' AS `DATE`"
      LptsSparkDialect.translate(query) shouldBe expected
      LptsSparkDialect.translate(expected) shouldBe expected
    }
  }

  describe("null-on-error timestamp parser shim") {
    it("renames the safe parser without changing literals or comments") {
      val sql = "SELECT try_to_timestamp(d, 'yyyyMMdd'), 'try_to_timestamp(d, f)' -- try_to_timestamp(d, f)"
      SparkFunctionShimSql.renameSparkFunctionShimCalls(sql) shouldBe
        sql.replace("SELECT try_to_timestamp", "SELECT __sparkfn_try_to_timestamp")
    }

    it("restores safe timestamp parsing after native macro expansion") {
      val sql = "SELECT try_strptime(d, 'yyyyMMdd'), 'try_strptime(d, f)'"
      LptsSparkDialect.translate(sql) shouldBe "SELECT try_to_timestamp(d, 'yyyyMMdd'), 'try_strptime(d, f)'"
    }
  }

  describe("integer casts around DuckDB numeric truncation") {
    it("uses Spark's truncating integer cast for native interval constructors") {
      val input    = "SELECT to_months(CAST(trunc(CAST(-12 AS DOUBLE)) AS INTEGER))"
      val expected = "SELECT make_interval(0, CAST(CAST(-12 AS DOUBLE) AS INTEGER), 0, 0, 0, 0, 0)"
      LptsSparkDialect.translate(input) shouldBe expected
      LptsSparkDialect.translate(expected) shouldBe expected
    }

    it("preserves date truncation, decimal truncation and protected text") {
      val input = "SELECT trunc(d, 'month'), trunc(x), CAST(trunc(x, 2) AS INT), " +
        """CAST(trunc(x) AS DOUBLE), 'CAST(trunc(x) AS INT)', `CAST(trunc(x) AS INT)`, "CAST(trunc(x) AS INT)" /* CAST(trunc(x) AS INT) */"""
      LptsSparkDialect.translate(input) shouldBe input.replace(""""CAST(trunc(x) AS INT)"""", "`CAST(trunc(x) AS INT)`")
    }

    it("keeps nested arguments and truncates signed fractions before narrowing") {
      LptsSparkDialect.translate("SELECT CAST(trunc(coalesce(x, -1.9)) AS BIGINT)") shouldBe
        "SELECT CAST(coalesce(x, -1.9) AS BIGINT)"
    }
  }

  describe("rewriteQuotedCastTypes") {
    it("normalizes quoted CAST and TRY_CAST types through nested expressions") {
      val sql = """SELECT CAST(coalesce(TRY_CAST(x AS "DATE"), CAST(NULL AS `DATE`)) AS "DATE"),
        |CAST(x AS "VARCHAR"), CAST(x AS "DECIMAL"(12, 2))""".stripMargin
      LptsSparkDialect.rewriteQuotedCastTypes(sql) shouldBe
        """SELECT CAST(coalesce(TRY_CAST(x AS DATE), CAST(NULL AS DATE)) AS DATE),
          |CAST(x AS STRING), CAST(x AS DECIMAL(12, 2))""".stripMargin
    }

    it("preserves aliases, literals, quoted identifiers, and comments containing cast syntax") {
      val sql = """SELECT CAST((SELECT x AS "DATE") AS "DATE"),
        |'CAST(NULL AS "DATE")', "CAST(NULL AS ""DATE"")", `CAST(NULL AS "DATE")`,
        |CAST(')' AS "DATE") /* CAST(NULL AS "DATE") */ -- CAST(NULL AS "DATE")
        |""".stripMargin
      LptsSparkDialect.rewriteQuotedCastTypes(sql) shouldBe
        sql
          .replace("(SELECT x AS \"DATE\") AS \"DATE\"", "(SELECT x AS \"DATE\") AS DATE")
          .replace("CAST(')' AS \"DATE\")", "CAST(')' AS DATE)")
    }

    it("keeps DATE column aliases quoted and is idempotent through the full dialect pipeline") {
      val sql      = """SELECT CAST(CASE WHEN x > 0 THEN d ELSE CAST(NULL AS "DATE") END AS "DATE") AS "DATE" FROM t"""
      val expected = "SELECT CAST(CASE WHEN x > 0 THEN d ELSE CAST(NULL AS DATE) END AS DATE) AS `DATE` FROM t"
      LptsSparkDialect.translate(sql) shouldBe expected
      LptsSparkDialect.translate(expected) shouldBe expected
    }
  }

  // ── 1. generate_series (2-arg) ───────────────────────────────────────────────
  describe("rewriteGenerateSeries") {
    it("rewrites generate_series(1, 10) to sequence(1, 10)") {
      LptsSparkDialect.rewriteGenerateSeries("generate_series(1, 10)") shouldBe "sequence(1, 10)"
    }

    it("rewrites generate_series(1, 10, 2) to sequence(1, 10, 2)") {
      LptsSparkDialect.rewriteGenerateSeries("generate_series(1, 10, 2)") shouldBe "sequence(1, 10, 2)"
    }

    it("is case-insensitive") {
      LptsSparkDialect.rewriteGenerateSeries("GENERATE_SERIES(0, n)") shouldBe "sequence(0, n)"
    }

    it("does not replace a partial match like my_generate_series(") {
      val sql = "SELECT my_generate_series(1, 5) AS x"
      LptsSparkDialect.rewriteGenerateSeries(sql) shouldBe sql
    }

    it("is idempotent") {
      val input = "SELECT generate_series(1, 10) AS pos"
      val once  = LptsSparkDialect.rewriteGenerateSeries(input)
      val twice = LptsSparkDialect.rewriteGenerateSeries(once)
      once shouldBe twice
    }
  }

  // ── 2. now()::timestamp ──────────────────────────────────────────────────────
  describe("rewriteNowTimestamp") {
    it("rewrites now()::timestamp to current_timestamp()") {
      LptsSparkDialect.rewriteNowTimestamp("now()::timestamp") shouldBe "current_timestamp()"
    }

    it("is case-insensitive for NOW and TIMESTAMP") {
      LptsSparkDialect.rewriteNowTimestamp("NOW()::TIMESTAMP") shouldBe "current_timestamp()"
    }

    it("tolerates whitespace between now(), ::, and timestamp") {
      LptsSparkDialect.rewriteNowTimestamp("now() :: timestamp") shouldBe "current_timestamp()"
    }

    it("is idempotent") {
      val once  = LptsSparkDialect.rewriteNowTimestamp("now()::timestamp")
      val twice = LptsSparkDialect.rewriteNowTimestamp(once)
      once shouldBe twice
    }
  }

  // ── 3. Postfix casts ─────────────────────────────────────────────────────────
  describe("rewritePostfixCasts") {
    it("rewrites '2024-01-01'::TIMESTAMP to CAST('2024-01-01' AS TIMESTAMP)") {
      LptsSparkDialect.rewritePostfixCasts("'2024-01-01'::TIMESTAMP") shouldBe
        "CAST('2024-01-01' AS TIMESTAMP)"
    }

    it("rewrites mv.openivm_timestamp::DATE to CAST(mv.openivm_timestamp AS DATE)") {
      LptsSparkDialect.rewritePostfixCasts("mv.openivm_timestamp::DATE") shouldBe
        "CAST(mv.openivm_timestamp AS DATE)"
    }

    it("rewrites 123::BIGINT to CAST(123 AS BIGINT)") {
      LptsSparkDialect.rewritePostfixCasts("123::BIGINT") shouldBe "CAST(123 AS BIGINT)"
    }

    it("normalises HUGEINT/UHUGEINT postfix casts to BIGINT") {
      LptsSparkDialect.rewritePostfixCasts("123::HUGEINT, 456::UHUGEINT") shouldBe
        "CAST(123 AS BIGINT), CAST(456 AS BIGINT)"
    }

    it("rewrites DECIMAL type with precision/scale: col::DECIMAL(10,2)") {
      LptsSparkDialect.rewritePostfixCasts("amount::DECIMAL(10,2)") shouldBe
        "CAST(amount AS DECIMAL(10,2))"
    }

    it("does NOT rewrite ::TYPE that appears inside a single-quoted string literal") {
      val sql = "SELECT 'foo::bar'"
      LptsSparkDialect.rewritePostfixCasts(sql) shouldBe sql
    }

    it("does NOT rewrite ::TIMESTAMP inside a single-quoted string literal") {
      val sql = "SELECT 'foo::TIMESTAMP'"
      LptsSparkDialect.rewritePostfixCasts(sql) shouldBe sql
    }

    it("rewrites ::TIMESTAMP that follows a string literal (outside quotes)") {
      LptsSparkDialect.rewritePostfixCasts("SELECT '2024-01-01'::TIMESTAMP") shouldBe
        "SELECT CAST('2024-01-01' AS TIMESTAMP)"
    }

    it("handles a string literal with escaped '' inside it") {
      // 'it''s ok'::VARCHAR — the '' inside is an escaped single quote; the
      // ::VARCHAR is outside and must be rewritten; VARCHAR is normalised to STRING.
      LptsSparkDialect.rewritePostfixCasts("'it''s ok'::VARCHAR") shouldBe
        "CAST('it''s ok' AS STRING)"
    }

    it("leaves existing CAST(...) unchanged") {
      val sql = "SELECT CAST('2024-01-01' AS TIMESTAMP)"
      LptsSparkDialect.rewritePostfixCasts(sql) shouldBe sql
    }

    it("is idempotent") {
      val input = "SELECT '2024-01-01'::TIMESTAMP, mv.openivm_timestamp::DATE, 123::BIGINT"
      val once  = LptsSparkDialect.rewritePostfixCasts(input)
      val twice = LptsSparkDialect.rewritePostfixCasts(once)
      once shouldBe twice
    }

    it("normalises NULL::VARCHAR to CAST(NULL AS STRING)") {
      LptsSparkDialect.rewritePostfixCasts("NULL::VARCHAR") shouldBe "CAST(NULL AS STRING)"
    }

    it("normalises NULL::CHAR to CAST(NULL AS STRING)") {
      LptsSparkDialect.rewritePostfixCasts("NULL::CHAR") shouldBe "CAST(NULL AS STRING)"
    }

    it("normalises NULL::TEXT to CAST(NULL AS STRING)") {
      LptsSparkDialect.rewritePostfixCasts("NULL::TEXT") shouldBe "CAST(NULL AS STRING)"
    }

    it("preserves CAST(NULL AS INTEGER) untouched (non-string type)") {
      LptsSparkDialect.rewritePostfixCasts("NULL::INTEGER") shouldBe "CAST(NULL AS INTEGER)"
    }

    it("rewrites a deeply-qualified identifier a.b.c.d::BIGINT (dotted token)") {
      LptsSparkDialect.rewritePostfixCasts("a.b.c.d::BIGINT") shouldBe
        "CAST(a.b.c.d AS BIGINT)"
    }

    it("does NOT hang on a long identifier-class token that is not a cast (ReDoS guard)") {
      // Regression: the group-1 char class includes '.', so before the
      // token-boundary lookbehind was added, Matcher.find restarted inside a
      // long run and re-scanned to its end from every offset — O(L^2). A single
      // large LPTS SQL token drove one translate() call to 30+ minutes. This
      // must now complete effectively instantly (linear scan).
      val huge          = "a" * 500000 + " , x::INT"
      val deadlineNanos = System.nanoTime() + 5000000000L // 5s ceiling
      val out           = LptsSparkDialect.rewritePostfixCasts(huge)
      assert(System.nanoTime() < deadlineNanos, "rewritePostfixCasts took too long — O(n^2) regression")
      out should endWith("CAST(x AS INT)")
      out should startWith("aaaa")
    }
  }

  // ── 3b. Parenthesised postfix casts (func(...)::TYPE) ───────────────────────
  describe("rewriteParenthesisedCasts") {
    it("rewrites COALESCE(a, b)::DOUBLE to CAST(COALESCE(a, b) AS DOUBLE)") {
      LptsSparkDialect.rewriteParenthesisedCasts("COALESCE(a, b)::DOUBLE") shouldBe
        "CAST(COALESCE(a, b) AS DOUBLE)"
    }

    it("rewrites NULLIF(x, 0)::BIGINT to CAST(NULLIF(x, 0) AS BIGINT)") {
      LptsSparkDialect.rewriteParenthesisedCasts("NULLIF(x, 0)::BIGINT") shouldBe
        "CAST(NULLIF(x, 0) AS BIGINT)"
    }

    it("rewrites AVG-style pattern from openivm MERGE: COALESCE(v.sum + d.sum, v.sum, d.sum)::DOUBLE") {
      val input =
        "COALESCE(v.openivm_sum_avg_x + d.openivm_sum_avg_x, v.openivm_sum_avg_x, d.openivm_sum_avg_x)::DOUBLE"
      val expected =
        "CAST(COALESCE(v.openivm_sum_avg_x + d.openivm_sum_avg_x, v.openivm_sum_avg_x, d.openivm_sum_avg_x) AS DOUBLE)"
      LptsSparkDialect.rewriteParenthesisedCasts(input) shouldBe expected
    }

    it("rewrites GREATEST(expr, 0)::DOUBLE to CAST(GREATEST(expr, 0) AS DOUBLE)") {
      LptsSparkDialect.rewriteParenthesisedCasts("GREATEST(x - y, 0)::DOUBLE") shouldBe
        "CAST(GREATEST(x - y, 0) AS DOUBLE)"
    }

    it("handles nested function calls: SQRT(GREATEST(sum_sq - sum * sum, 0))::DOUBLE") {
      val input    = "SQRT(GREATEST(sum_sq - sum * sum, 0))::DOUBLE"
      val expected = "CAST(SQRT(GREATEST(sum_sq - sum * sum, 0)) AS DOUBLE)"
      LptsSparkDialect.rewriteParenthesisedCasts(input) shouldBe expected
    }

    it("normalises VARCHAR to STRING: func(x)::VARCHAR") {
      LptsSparkDialect.rewriteParenthesisedCasts("TRIM(x)::VARCHAR") shouldBe
        "CAST(TRIM(x) AS STRING)"
    }

    it("normalises HUGEINT/UHUGEINT parenthesised casts to BIGINT") {
      LptsSparkDialect.rewriteParenthesisedCasts("COALESCE(x, 0)::HUGEINT + NULLIF(y, 0)::UHUGEINT") shouldBe
        "CAST(COALESCE(x, 0) AS BIGINT) + CAST(NULLIF(y, 0) AS BIGINT)"
    }

    it("rewrites multiple func(...)::TYPE occurrences in one pass") {
      val input  = "COALESCE(a, b)::DOUBLE / NULLIF(COALESCE(c, d), 0)::DOUBLE"
      val result = LptsSparkDialect.rewriteParenthesisedCasts(input)
      result should include("CAST(COALESCE(a, b) AS DOUBLE)")
      result should include("CAST(NULLIF(COALESCE(c, d), 0) AS DOUBLE)")
    }

    it("does not modify expressions without ::TYPE after closing paren") {
      val sql = "COALESCE(a, b) + NULLIF(c, 0)"
      LptsSparkDialect.rewriteParenthesisedCasts(sql) shouldBe sql
    }

    it("is idempotent") {
      val input = "COALESCE(v.sum + d.sum, v.sum, d.sum)::DOUBLE"
      val once  = LptsSparkDialect.rewriteParenthesisedCasts(input)
      val twice = LptsSparkDialect.rewriteParenthesisedCasts(once)
      once shouldBe twice
    }
  }

  // In the postfix casts section, also verify the parenthesised-cast path via rewritePostfixCasts:
  describe("rewritePostfixCasts (parenthesised expressions)") {
    it("rewrites COALESCE(a, b)::DOUBLE via rewritePostfixCasts") {
      LptsSparkDialect.rewritePostfixCasts("COALESCE(a, b)::DOUBLE") shouldBe
        "CAST(COALESCE(a, b) AS DOUBLE)"
    }

    it("rewrites a realistic AVG MERGE SET clause from openivm") {
      val input =
        "avg_x = COALESCE(v.openivm_sum_avg_x + d.openivm_sum_avg_x, v.openivm_sum_avg_x, d.openivm_sum_avg_x)::DOUBLE / NULLIF(COALESCE(v.openivm_count_avg_x + d.openivm_count_avg_x, v.openivm_count_avg_x, d.openivm_count_avg_x), 0)"
      val result = LptsSparkDialect.rewritePostfixCasts(input)
      result should include("CAST(COALESCE(")
      result should not include "::DOUBLE"
    }

    it("does not rewrite ::DOUBLE inside a single-quoted string even with paren handling active") {
      val sql = "SELECT 'func()::DOUBLE'"
      LptsSparkDialect.rewritePostfixCasts(sql) shouldBe sql
    }
  }

  // ── 4. Interval literals ─────────────────────────────────────────────────────
  describe("rewriteIntervalLiterals") {
    it("rewrites INTERVAL '1 microsecond' to INTERVAL 1 MICROSECOND") {
      LptsSparkDialect.rewriteIntervalLiterals("INTERVAL '1 microsecond'") shouldBe
        "INTERVAL 1 MICROSECOND"
    }

    it("rewrites INTERVAL '1 hour' to INTERVAL 1 HOUR") {
      LptsSparkDialect.rewriteIntervalLiterals("INTERVAL '1 hour'") shouldBe "INTERVAL 1 HOUR"
    }

    it("rewrites INTERVAL '30 days' to INTERVAL 30 DAYS") {
      LptsSparkDialect.rewriteIntervalLiterals("INTERVAL '30 days'") shouldBe "INTERVAL 30 DAYS"
    }

    it("is case-insensitive on the INTERVAL keyword") {
      LptsSparkDialect.rewriteIntervalLiterals("interval '5 minutes'") shouldBe "INTERVAL 5 MINUTES"
    }

    it("leaves already-rewritten INTERVAL N UNIT unchanged") {
      val sql = "INTERVAL 1 HOUR"
      LptsSparkDialect.rewriteIntervalLiterals(sql) shouldBe sql
    }

    it("is idempotent") {
      val input = "WHERE ts > now() - INTERVAL '1 hour'"
      val once  = LptsSparkDialect.rewriteIntervalLiterals(input)
      val twice = LptsSparkDialect.rewriteIntervalLiterals(once)
      once shouldBe twice
    }
  }

  // ── 4b. count_star() ─────────────────────────────────────────────────────────
  describe("rewriteCountStar") {
    it("rewrites count_star() to COUNT(*)") {
      LptsSparkDialect.rewriteCountStar("count_star()") shouldBe "COUNT(*)"
    }

    it("is case-insensitive") {
      LptsSparkDialect.rewriteCountStar("COUNT_STAR()") shouldBe "COUNT(*)"
    }

    it("tolerates whitespace inside the parentheses") {
      LptsSparkDialect.rewriteCountStar("count_star( )") shouldBe "COUNT(*)"
    }

    it("does not match my_count_star()") {
      val sql = "SELECT my_count_star() FROM t"
      LptsSparkDialect.rewriteCountStar(sql) shouldBe sql
    }

    it("is idempotent") {
      val once  = LptsSparkDialect.rewriteCountStar("count_star()")
      val twice = LptsSparkDialect.rewriteCountStar(once)
      once shouldBe twice
    }

    it("rewrites a bare count() (windowed COUNT(*) OVER serialization) to COUNT(*)") {
      LptsSparkDialect.rewriteCountStar("count() OVER (PARTITION BY x)") shouldBe "COUNT(*) OVER (PARTITION BY x)"
    }

    it("rewrites bare count() case-insensitively and with inner whitespace") {
      LptsSparkDialect.rewriteCountStar("COUNT(  )") shouldBe "COUNT(*)"
    }

    it("does not touch count(<expr>) with an argument") {
      val sql = "SELECT count(x) FROM t"
      LptsSparkDialect.rewriteCountStar(sql) shouldBe sql
    }

    it("does not match approx_count_distinct() or bit_count(x)") {
      val sql = "SELECT approx_count_distinct(x), bit_count(y) FROM t"
      LptsSparkDialect.rewriteCountStar(sql) shouldBe sql
    }
  }

  // ── 4b. struct_extract → dot-notation field access ────────────────────────
  describe("rewriteStructExtract") {
    it("rewrites single-level struct_extract(s, 'k') to s.k") {
      LptsSparkDialect.rewriteStructExtract("struct_extract(s, 'a')") shouldBe "s.a"
    }

    it("does NOT backtick fields with a leading underscore (Spark allows them as identifiers)") {
      LptsSparkDialect.rewriteStructExtract("struct_extract(t4_Customer, '_c_id')") shouldBe
        "t4_Customer._c_id"
    }

    it("backticks fields with special characters") {
      LptsSparkDialect.rewriteStructExtract("struct_extract(s, 'a b')") shouldBe
        "s.`a b`"
    }

    it("rewrites nested struct_extract bottom-up") {
      LptsSparkDialect.rewriteStructExtract(
        "struct_extract(struct_extract(t4_Customer, 'name'), 'c_l_name')"
      ) shouldBe "t4_Customer.name.c_l_name"
    }

    it("extracts fields from nested aggregate expressions and escaped identifiers") {
      LptsSparkDialect.rewriteStructExtract(
        "struct_extract(max_by(named_struct('a', `x,)`), named_struct('b', y)), 'odd`name')"
      ) shouldBe "(max_by(named_struct('a', `x,)`), named_struct('b', y))).`odd``name`"
      LptsSparkDialect.rewriteStructExtract("struct_extract(s, 'it''s')") shouldBe "s.`it's`"
      LptsSparkDialect.rewriteStructExtract("struct_extract(NULL, 'key')") shouldBe "(NULL).key"
      LptsSparkDialect.rewriteStructExtract("struct_extract(coalesce(s, t) -- comment\n, 'k')") shouldBe
        "(coalesce(s, t) -- comment\n).k"
    }

    it("leaves qualified calls and protected text alone") {
      val sql = """other.struct_extract(s, 'a'), other. /* comment */ struct_extract(s, 'a'),
        |other. -- comment
        |struct_extract(s, 'a'), 'struct_extract(s, ''a'')',
        |`struct_extract(s, 'a')` -- struct_extract(s, 'a')
        |/* struct_extract(s, 'a') */ struct_extract(s, dynamic_field)""".stripMargin
      LptsSparkDialect.rewriteStructExtract(sql) shouldBe sql
    }

    it("rewrites triple-nested struct_extract") {
      LptsSparkDialect.rewriteStructExtract(
        "struct_extract(struct_extract(struct_extract(c, 'contactinfo'), 'c_phone_1'), 'c_local')"
      ) shouldBe "c.contactinfo.c_phone_1.c_local"
    }

    describe("native microsecond interval") {
      it("restores only the native zero-month zero-day interval constructor") {
        val native   = """add(add(to_months(0), to_days(0)), to_microseconds(CAST(1000 AS BIGINT)))"""
        val second   = native.replace("1000", "1000000")
        val negative = native.replace("1000", "-1")
        LptsSparkDialect.rewriteNativeMicrosecondInterval(native) shouldBe "INTERVAL '0.001000' SECOND"
        LptsSparkDialect.rewriteNativeMicrosecondInterval(second) shouldBe "INTERVAL '1.000000' SECOND"
        LptsSparkDialect.rewriteNativeMicrosecondInterval(negative) shouldBe "INTERVAL '-0.000001' SECOND"
        val qualified =
          """"system".main."add"("system".main."add"("system".main.to_months(0), "system".main.to_days(0)), "system".main.to_microseconds(CAST(1000 AS BIGINT)))"""
        LptsSparkDialect.translate(qualified) shouldBe "INTERVAL '0.001000' SECOND"
      }

      describe("translated expression execution") {
        it("preserves microsecond precision, interval type, and struct field values") {
          val spark = SparkSession.builder().master("local[1]").appName("DialectExpressionSpec").getOrCreate()
          try {
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            val intervalType = spark.sql("SELECT INTERVAL '1' SECOND").schema.head.dataType
            Seq(Long.MinValue, -1L, 0L, 1000L, 1000000L, 1000001L, Long.MaxValue).foreach { micros =>
              val native   = s"add(add(to_months(0), to_days(0)), to_microseconds(CAST($micros AS BIGINT)))"
              val interval = LptsSparkDialect.translate(native)
              spark.sql(s"SELECT $interval").schema.head.dataType shouldBe intervalType
              spark
                .sql(s"SELECT unix_micros(TIMESTAMP '1970-01-01 00:00:00' + $interval)")
                .head()
                .getLong(0) shouldBe micros
            }
            val extract = LptsSparkDialect.rewriteStructExtract(
              "struct_extract(named_struct('odd`name', CAST(NULL AS INT)), 'odd`name')"
            )
            val actual   = spark.sql(s"SELECT $extract AS field")
            val expected = spark.sql("SELECT CAST(NULL AS INT) AS field")
            actual.schema.head.dataType shouldBe expected.schema.head.dataType
            actual.collect().toSeq shouldBe expected.collect().toSeq
            val nested = LptsSparkDialect.rewriteStructExtract(
              "struct_extract(coalesce(CAST(NULL AS STRUCT<k: INT>), named_struct('k', 7)), 'k')"
            )
            spark.sql(s"SELECT $nested").head().getInt(0) shouldBe 7
          } finally spark.stop()
        }
      }

      it("does not rewrite dynamic, null, nonzero-month, overflow, or qualified constructors") {
        val base = "add(add(to_months(0), to_days(0)), to_microseconds(CAST(1000 AS BIGINT)))"
        val inputs = Seq(
          base.replace("1000", "x"),
          base.replace("1000", "NULL"),
          base.replace("to_months(0)", "to_months(1)"),
          base.replace("1000", "9223372036854775808"),
          "custom." + base,
          "custom. /* comment */ " + base,
          "custom. -- comment\n" + base,
          s"'$base' -- $base\n/* $base */"
        )
        inputs.foreach(sql => LptsSparkDialect.rewriteNativeMicrosecondInterval(sql) shouldBe sql)
      }
    }

    it("rewrites struct_extract embedded inside a CAST expression") {
      LptsSparkDialect.rewriteStructExtract(
        "CAST(struct_extract(s, 'k') AS STRING)"
      ) shouldBe "CAST(s.k AS STRING)"
    }

    it("is case-insensitive on the function name") {
      LptsSparkDialect.rewriteStructExtract("STRUCT_EXTRACT(s, 'k')") shouldBe "s.k"
    }

    it("is idempotent") {
      val once  = LptsSparkDialect.rewriteStructExtract("struct_extract(s, 'k')")
      val twice = LptsSparkDialect.rewriteStructExtract(once)
      once shouldBe twice
    }

    it("does not touch SQL that lacks struct_extract") {
      val sql = "SELECT s.k FROM t"
      LptsSparkDialect.rewriteStructExtract(sql) shouldBe sql
    }
  }

  // ── 4c. TIMESTAMP WITH TIME ZONE → TIMESTAMP ──────────────────────────────
  describe("rewriteTimestampWithTimeZone") {
    it("rewrites WITH TIME ZONE form") {
      LptsSparkDialect.rewriteTimestampWithTimeZone(
        "CAST(x AS TIMESTAMP WITH TIME ZONE)"
      ) shouldBe "CAST(x AS TIMESTAMP)"
    }

    it("rewrites WITHOUT TIME ZONE form") {
      LptsSparkDialect.rewriteTimestampWithTimeZone(
        "CAST(x AS TIMESTAMP WITHOUT TIME ZONE)"
      ) shouldBe "CAST(x AS TIMESTAMP)"
    }

    it("is case-insensitive and tolerates extra whitespace") {
      LptsSparkDialect.rewriteTimestampWithTimeZone(
        "CAST(x AS timestamp   with   time   zone)"
      ) shouldBe "CAST(x AS TIMESTAMP)"
    }

    it("leaves bare TIMESTAMP unchanged") {
      LptsSparkDialect.rewriteTimestampWithTimeZone(
        "CAST(x AS TIMESTAMP)"
      ) shouldBe "CAST(x AS TIMESTAMP)"
    }

    it("is idempotent") {
      val sql  = "CAST(x AS TIMESTAMP WITH TIME ZONE)"
      val once = LptsSparkDialect.rewriteTimestampWithTimeZone(sql)
      LptsSparkDialect.rewriteTimestampWithTimeZone(once) shouldBe once
    }
  }

  describe("rewriteToTimestampDoubleCast") {
    it("strips the spurious CAST('<literal>' AS DOUBLE) wrapper") {
      val sql      = "to_timestamp(CAST('9999-12-31 23:59:59.999' AS DOUBLE))"
      val expected = "to_timestamp('9999-12-31 23:59:59.999')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe expected
    }

    it("is case-insensitive (to_timestamp, CAST, AS, DOUBLE)") {
      val sql      = "TO_TIMESTAMP(cast('2024-01-01' as Double))"
      val expected = "to_timestamp('2024-01-01')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe expected
    }

    it("tolerates extra whitespace") {
      val sql      = "to_timestamp(  CAST(  '2024-01-01 00:00:00'   AS   DOUBLE  )  )"
      val expected = "to_timestamp('2024-01-01 00:00:00')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe expected
    }

    it("does NOT rewrite to_timestamp(<numeric-expr>) (real UNIX epoch)") {
      val sql = "to_timestamp(CAST(epoch_sec AS DOUBLE))"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe sql
    }

    it("does NOT rewrite to_timestamp('<literal>') (already correct)") {
      val sql = "to_timestamp('2024-01-01')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe sql
    }

    it("rewrites multiple occurrences in one SQL") {
      val sql =
        "SELECT to_timestamp(CAST('a' AS DOUBLE)), to_timestamp(CAST('b' AS DOUBLE))"
      val expected =
        "SELECT to_timestamp('a'), to_timestamp('b')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe expected
    }

    it("preserves embedded single-quote escapes in the literal") {
      // openivm/DuckDB doubles a single quote inside a string literal:
      // 'O''Brien' is the SQL form of O'Brien.
      val sql      = "to_timestamp(CAST('O''Brien' AS DOUBLE))"
      val expected = "to_timestamp('O''Brien')"
      LptsSparkDialect.rewriteToTimestampDoubleCast(sql) shouldBe expected
    }

    it("is idempotent") {
      val input = "to_timestamp(CAST('9999-12-31 23:59:59.999' AS DOUBLE))"
      val once  = LptsSparkDialect.rewriteToTimestampDoubleCast(input)
      val twice = LptsSparkDialect.rewriteToTimestampDoubleCast(once)
      once shouldBe twice
    }

    it("translate pipeline applies it") {
      val input    = "to_timestamp(CAST('2024-01-01' AS DOUBLE))"
      val expected = "to_timestamp('2024-01-01')"
      LptsSparkDialect.translate(input) shouldBe expected
    }
  }

  describe("rewriteBareHugeIntCast") {
    it("rewrites CAST(... AS HUGEINT/UHUGEINT) to BIGINT") {
      val sql = "CAST(0 AS HUGEINT), CAST(NULL AS UHUGEINT)"
      LptsSparkDialect.rewriteBareHugeIntCast(sql) shouldBe
        "CAST(0 AS BIGINT), CAST(NULL AS BIGINT)"
    }

    it("is case-insensitive and idempotent") {
      val sql  = "CAST(v AS hugeint)"
      val once = LptsSparkDialect.rewriteBareHugeIntCast(sql)
      once shouldBe "CAST(v AS BIGINT)"
      LptsSparkDialect.rewriteBareHugeIntCast(once) shouldBe once
    }
  }

  describe("rewriteSparkFunctionInlinings") {
    it("rewrites CAST(strptime(..., '%Y-%m-%d') AS DATE) to 1-arg to_date(...)") {
      val sql = "CAST(strptime(raw, '%Y-%m-%d') AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_date(raw)"
    }

    it("rewrites the polymorphic CASE-based DATE shim to 1-arg to_date(...)") {
      val sql =
        "CAST(CASE WHEN raw_ts IS NOT NULL THEN NULL WHEN raw_ts IS NULL THEN NULL ELSE NULL END AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_date(raw_ts)"
    }

    it("rewrites the parenthesized serializer form of the CASE-based DATE shim") {
      val sql =
        "CAST(CASE WHEN (raw_ts) IS NOT NULL THEN NULL WHEN (raw_ts) IS NULL THEN NULL ELSE NULL END AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_date((raw_ts))"
    }

    it("rewrites CAST(strptime(... ) AS DATE) to to_date(..., fmt)") {
      val sql = "CAST(strptime(raw, 'yyyyMMdd') AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_date(raw, 'yyyyMMdd')"
    }

    it("rewrites bare strptime(..., '%Y-%m-%d %H:%M:%S') to 1-arg to_timestamp(...)") {
      val sql = "strptime(raw, '%Y-%m-%d %H:%M:%S')"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_timestamp(raw)"
    }

    it("rewrites the polymorphic CASE-based TIMESTAMP shim to 1-arg to_timestamp(...)") {
      val sql =
        "CAST(CASE WHEN epoch_s IS NOT NULL THEN NULL WHEN epoch_s IS NULL THEN NULL ELSE NULL END AS TIMESTAMP)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_timestamp(epoch_s)"
    }

    it("rewrites the parenthesized serializer form of the CASE-based TIMESTAMP shim") {
      val sql =
        "CAST(CASE WHEN (epoch_s) IS NOT NULL THEN NULL WHEN (epoch_s) IS NULL THEN NULL ELSE NULL END AS TIMESTAMP)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_timestamp((epoch_s))"
    }

    it("rewrites bare strptime(... ) to to_timestamp(..., fmt)") {
      val sql = "strptime(raw, 'yyyy-MM-dd HH:mm:ss')"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_timestamp(raw, 'yyyy-MM-dd HH:mm:ss')"
    }

    it("rewrites bare strftime(... ) to date_format(...)") {
      val sql = "strftime(ts, 'yyyyMMdd')"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "date_format(ts, 'yyyyMMdd')"
    }

    it("rewrites the exact refresh-time make_interval marker expansion from the local-openivm canary") {
      val sql =
        "COALESCE(to_seconds(TRY_CAST(concat('__openivm_spark_make_interval__', '0', '|', '0', '|', '0', '|', '0', '|', '0', '|', '0', '|', CAST(dim_time AS STRING)) AS DOUBLE)), (INTERVAL '0' SECOND + to_seconds(CAST(dim_time AS DOUBLE))))"

      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "make_interval(0, 0, 0, 0, 0, 0, dim_time)"
    }

    it("rewrites the initial-load make_interval marker expansion with DuckDB VARCHAR casts") {
      val sql =
        "COALESCE(to_seconds(TRY_CAST(concat('__openivm_spark_make_interval__', CAST(0 AS VARCHAR), '|', CAST(0 AS VARCHAR), '|', CAST(0 AS VARCHAR), '|', CAST(0 AS VARCHAR), '|', CAST(0 AS VARCHAR), '|', CAST(0 AS VARCHAR), '|', CAST(dim_time AS VARCHAR)) AS DOUBLE)), (INTERVAL '0' SECOND + to_seconds(CAST(dim_time AS DOUBLE))))"

      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "make_interval(0, 0, 0, 0, 0, 0, dim_time)"
    }

    it("rewrites get_json_object marker expansions without touching the JSONPath literals") {
      val sql =
        "LOWER(concat('__openivm_spark_get_json_object__', additionalinfo, '|', '$.ArcMachineResourceUri')), TRY_CAST(concat('__openivm_spark_get_json_object__', additionalinfo, '|', '$.NumberOfCores') AS INT)"

      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "LOWER(get_json_object(additionalinfo, '$.ArcMachineResourceUri')), TRY_CAST(get_json_object(additionalinfo, '$.NumberOfCores') AS INT)"
    }

    it("rewrites last(expr) OVER (...) to last_value(expr) OVER (...)") {
      val sql = "last(name) OVER (PARTITION BY grp ORDER BY ts)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "last_value(name) OVER (PARTITION BY grp ORDER BY ts)"
    }

    it("rewrites last_value(expr IGNORE NULLS) OVER (...) to Spark's two-arg spelling") {
      val sql = "last_value(coalesce(name, alt_name) IGNORE NULLS) OVER (PARTITION BY grp ORDER BY ts)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "last_value(coalesce(name, alt_name), true) OVER (PARTITION BY grp ORDER BY ts)"
    }

    it("is case-insensitive for the date/time shim bodies") {
      val sql =
        "CAST(STRPTIME(raw, '%Y-%m-%d') AS DATE), Strptime(raw, 'yyyy-MM-dd HH:mm:ss'), STRPTIME(raw2, '%Y-%m-%d %H:%M:%S'), STRFTIME(ts, 'yyyyMMdd'), LAST(name) OVER (PARTITION BY grp ORDER BY ts)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "to_date(raw), to_timestamp(raw, 'yyyy-MM-dd HH:mm:ss'), to_timestamp(raw2), date_format(ts, 'yyyyMMdd'), last_value(name) OVER (PARTITION BY grp ORDER BY ts)"
    }

    it("does not touch shim names inside string literals or comments") {
      val sql =
        """SELECT 'strptime(raw, ''%Y-%m-%d %H:%M:%S'')' AS raw_txt,
          |       -- strftime(ts, 'yyyyMMdd')
          |       strftime(ts, 'yyyyMMdd') AS fmt,
          |       concat('__openivm_spark_get_json_object__', info, '|', '$.a') AS parsed
          |FROM src /* CAST(strptime(raw, '%Y-%m-%d') AS DATE), concat('__openivm_spark_get_json_object__', x, '|', '$.x') */""".stripMargin
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        """SELECT 'strptime(raw, ''%Y-%m-%d %H:%M:%S'')' AS raw_txt,
          |       -- strftime(ts, 'yyyyMMdd')
          |       date_format(ts, 'yyyyMMdd') AS fmt,
          |       get_json_object(info, '$.a') AS parsed
          |FROM src /* CAST(strptime(raw, '%Y-%m-%d') AS DATE), concat('__openivm_spark_get_json_object__', x, '|', '$.x') */""".stripMargin
    }

    it("does not rewrite the polymorphic CASE shim when the branch expressions differ") {
      val sql = "CAST(CASE WHEN left_expr IS NOT NULL THEN NULL WHEN right_expr IS NULL THEN NULL END AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe sql
    }

    it("rewrites nested shim expansions recursively") {
      val sql = "strftime(CAST(strptime(coalesce(a, b), '%Y-%m-%d') AS DATE), 'yyyy-MM')"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "date_format(to_date(coalesce(a, b)), 'yyyy-MM')"
    }

    it("rewrites first(expr) OVER (...) to first_value(expr) OVER (...)") {
      val sql = "first(name) OVER (PARTITION BY grp ORDER BY ts)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "first_value(name) OVER (PARTITION BY grp ORDER BY ts)"
    }

    it("rewrites first_value(expr IGNORE NULLS) OVER (...) to Spark's two-arg spelling") {
      val sql = "first_value(coalesce(name, alt_name) IGNORE NULLS) OVER (PARTITION BY grp ORDER BY ts)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        "first_value(coalesce(name, alt_name), true) OVER (PARTITION BY grp ORDER BY ts)"
    }

    it("rewrites the inlined current_timestamp() shim body back to current_timestamp()") {
      val sql = "CAST(get_current_timestamp() AS TIMESTAMP)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe "current_timestamp()"
    }

    it("rewrites the direct current_timestamp() cast form back to current_timestamp()") {
      val sql = "CAST(current_timestamp() AS TIMESTAMP)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe "current_timestamp()"
    }

    it("rewrites the inlined current_date() shim body back to current_date()") {
      val sql = "CAST(CAST(get_current_timestamp() AS TIMESTAMP) AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe "current_date()"
    }

    it("rewrites the direct current_timestamp()-nested date cast back to current_date()") {
      val sql = "CAST(CAST(current_timestamp() AS TIMESTAMP) AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe "current_date()"
    }

    it("does not misfire current_date()'s shim detection on an unrelated nested CAST") {
      val sql = "CAST(CAST(some_col AS TIMESTAMP) AS DATE)"
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe sql
    }

    it("does not touch first_value/current_date/current_timestamp inside string literals or comments") {
      val sql =
        """SELECT 'CAST(get_current_timestamp() AS TIMESTAMP)' AS raw_txt,
          |       -- first(name) OVER (PARTITION BY grp ORDER BY ts)
          |       CAST(get_current_timestamp() AS TIMESTAMP) AS now_ts
          |FROM src""".stripMargin
      LptsSparkDialect.rewriteSparkFunctionInlinings(sql) shouldBe
        """SELECT 'CAST(get_current_timestamp() AS TIMESTAMP)' AS raw_txt,
          |       -- first(name) OVER (PARTITION BY grp ORDER BY ts)
          |       current_timestamp() AS now_ts
          |FROM src""".stripMargin
    }

    it("is idempotent for the date/time shim translations") {
      val sql =
        "CAST(CASE WHEN coalesce(a, b) IS NOT NULL THEN NULL WHEN coalesce(a, b) IS NULL THEN NULL ELSE NULL END AS DATE), CAST(strptime(raw, 'yyyyMMdd') AS DATE), CAST(CASE WHEN epoch_s IS NOT NULL THEN NULL WHEN epoch_s IS NULL THEN NULL ELSE NULL END AS TIMESTAMP), strptime(raw3, 'yyyy-MM-dd HH:mm:ss'), strftime(ts, 'yyyyMMdd'), last(name) OVER (PARTITION BY grp ORDER BY ts), first(name) OVER (PARTITION BY grp ORDER BY ts), CAST(get_current_timestamp() AS TIMESTAMP), CAST(CAST(get_current_timestamp() AS TIMESTAMP) AS DATE)"
      val once  = LptsSparkDialect.translate(sql)
      val twice = LptsSparkDialect.translate(once)
      twice shouldBe once
    }
  }

  describe("rewriteTrimTwoArg") {
    it("swaps DuckDB's positional 2-arg trim(str, chars) to Spark's ANSI TRIM(chars FROM str)") {
      val sql = "trim(os_name, '_')"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe "TRIM('_' FROM os_name)"
    }

    it("recognizes the backtick-quoted spelling left by rewriteDoubleQuotedIdentifiers") {
      val sql = "`trim`(os_name, '_')"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe "TRIM('_' FROM os_name)"
    }

    it("is case-insensitive") {
      val sql = "TRIM(os_name, '_')"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe "TRIM('_' FROM os_name)"
    }

    it("splits at the correct top-level comma when the source expression itself contains commas") {
      // The real normalize_os_name shape: the first (source) argument is a
      // deeply nested REPLACE(...) call whose OWN commas must not be
      // confused with the trim call's own argument separator.
      val sql = "`trim`(replace(replace(os_name, ' ', '_'), '-', '_'), '_')"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe
        "TRIM('_' FROM replace(replace(os_name, ' ', '_'), '-', '_'))"
    }

    it("leaves 1-arg trim(s) (whitespace trim) unchanged") {
      val sql = "trim(os_name)"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe sql
    }

    it("leaves the native ANSI TRIM(chars FROM str) spelling unchanged (no top-level comma)") {
      val sql = "TRIM('_' FROM os_name)"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe sql
    }

    it("does not misfire on identifiers that merely contain trim as a substring") {
      val sql = "my_trim(os_name, '_'), trimmed_col"
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe sql
    }

    it("does not touch trim(...) inside string literals or comments") {
      val sql =
        """SELECT 'trim(a, b)' AS raw_txt,
          |       -- trim(x, y)
          |       trim(os_name, '_') AS cleaned
          |FROM src""".stripMargin
      LptsSparkDialect.rewriteTrimTwoArg(sql) shouldBe
        """SELECT 'trim(a, b)' AS raw_txt,
          |       -- trim(x, y)
          |       TRIM('_' FROM os_name) AS cleaned
          |FROM src""".stripMargin
    }

    it("is idempotent: the rewritten ANSI form is not itself re-matched") {
      val sql   = "`trim`(replace(os_name, ' ', '_'), '_')"
      val once  = LptsSparkDialect.rewriteTrimTwoArg(sql)
      val twice = LptsSparkDialect.rewriteTrimTwoArg(once)
      twice shouldBe once
    }
  }

  describe("rewriteBareBackslashLiterals") {
    it("preserves quoted identifiers and comments while rewriting actual literals") {
      val sql = """SELECT struct_pack("O'Brien\Name" := txt), `it's\name`, '\' -- 'comment\text'
                  |/* 'comment\text' */ FROM src""".stripMargin
      val expected = """SELECT struct_pack("O'Brien\Name" := txt), `it's\name`, concat(chr(92)) -- 'comment\text'
                       |/* 'comment\text' */ FROM src""".stripMargin
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe expected
      LptsSparkDialect.translate(sql) shouldBe expected.replace(""""O'Brien\Name"""", """`O'Brien\Name`""")
    }

    it("rewrites a bare backslash literal to a concat(chr(92)) expression") {
      val sql = "REPLACE(s, '\\', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(s, concat(chr(92)), '_')"
    }

    it("leaves literals without backslashes or quotes unchanged") {
      val sql = "REPLACE(REPLACE(s, ' ', '_'), '-', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe sql
    }

    it("rewrites a doubled single-quote escape to a concat(chr(39)) expression") {
      // DuckDB's native `''''` (a lone `'` character) is NOT reliably
      // decoded as an escaped quote by this Spark build, so it is lifted
      // out of literal syntax entirely rather than re-escaped in place.
      val sql = "REPLACE(s, '''', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(s, concat(chr(39)), '_')"
    }

    it("rewrites multiple backslashes within the same literal to repeated chr(92) args") {
      val sql = "REPLACE(s, '\\\\', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(s, concat(chr(92), chr(92)), '_')"
    }

    it("rewrites a literal containing both a raw backslash and an escaped quote") {
      val sql = "REPLACE(s, '\\''', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(s, concat(chr(92), chr(39)), '_')"
    }

    it("deduplicates an anti-join projection used only as its RHS") {
      val sql =
        """WITH t8_projection_materialized_for_join (scalar_0, sk_broker_id) AS (
          |    SELECT 1, sk_broker_id FROM trades
          |)
          |SELECT b.sk_broker_id FROM brokers b ANTI JOIN t8_projection_materialized_for_join
          |ON b.sk_broker_id <=> t8_projection_materialized_for_join.sk_broker_id""".stripMargin
      val translated = LptsSparkDialect.translate(sql)
      translated should include("SELECT DISTINCT 1, sk_broker_id FROM trades")
      LptsSparkDialect.translate(translated) shouldBe translated
      noException should be thrownBy CatalystSqlParser.parsePlan(translated)

      val reused = sql + " UNION ALL SELECT sk_broker_id FROM t8_projection_materialized_for_join"
      LptsSparkDialect.translate(reused) shouldBe reused
    }

    it("preserves surrounding plain-text segments around an embedded quote") {
      val sql = "REPLACE(s, 'it''s', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(s, concat('it', chr(39), 's'), '_')"
    }

    it("is idempotent: applying it a second time to its own output is a no-op") {
      val sql   = "REPLACE(REPLACE(s, '\\', '_'), '''', '_')"
      val once  = LptsSparkDialect.rewriteBareBackslashLiterals(sql)
      val twice = LptsSparkDialect.rewriteBareBackslashLiterals(once)
      twice shouldBe once
    }

    it("round-trips the full normalize_os_name fragment to a Spark-safe form") {
      // This is the emitted-refresh-SQL counterpart of the normalize_os_name
      // fragment: DuckDB has already re-serialized the decoded '\\' Spark
      // literal (one backslash character) as a single raw backslash '\',
      // and the decoded '\'' Spark literal as DuckDB's native doubled quote
      // ''''. Both are lifted out of literal syntax into concat(chr(...))
      // expressions Spark can re-parse unambiguously.
      val sql =
        "REPLACE(REPLACE(os_name, '\\', '_'), '''', '_')"
      LptsSparkDialect.rewriteBareBackslashLiterals(sql) shouldBe
        "REPLACE(REPLACE(os_name, concat(chr(92)), '_'), concat(chr(39)), '_')"
    }
  }

  // ── 5. translate pipeline ────────────────────────────────────────────────────
  describe("translate") {
    it("passes through SQL with no DuckDB-isms unchanged") {
      val sql =
        """MERGE INTO mv_region AS t
          |USING delta_src AS s ON t.region = s.region
          |WHEN MATCHED THEN UPDATE SET t.total = t.total + s.delta
          |WHEN NOT MATCHED THEN INSERT (region, total) VALUES (s.region, s.delta)""".stripMargin
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    it("rewrites multiple DuckDB-isms in a single SQL (test 10)") {
      val input =
        "INSERT INTO t SELECT generate_series(1,10), 'x'::TIMESTAMP, INTERVAL '1 hour'"
      val expected =
        "INSERT INTO t SELECT sequence(1,10), CAST('x' AS TIMESTAMP), INTERVAL 1 HOUR"
      LptsSparkDialect.translate(input) shouldBe expected
    }

    it("translates now()::timestamp before rewriting generic ::TYPE casts (test 3)") {
      LptsSparkDialect.translate("now()::timestamp") shouldBe "current_timestamp()"
    }

    it("rewrites count_star() to COUNT(*) as part of the pipeline") {
      LptsSparkDialect.translate("SELECT count_star() FROM t") shouldBe
        "SELECT COUNT(*) FROM t"
    }

    it("normalises DuckDB HUGEINT casts that leak through compiled SQL") {
      val input =
        "CAST(CASE WHEN vol = CAST(0 AS HUGEINT) THEN CAST(NULL AS UHUGEINT) ELSE vol END AS DOUBLE)"
      LptsSparkDialect.translate(input) shouldBe
        "CAST(CASE WHEN vol = CAST(0 AS BIGINT) THEN CAST(NULL AS BIGINT) ELSE vol END AS DOUBLE)"
    }

    it("leaves IS NOT DISTINCT FROM unchanged") {
      val sql = "SELECT a, b FROM t WHERE a IS NOT DISTINCT FROM b"
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    it("leaves existing sequence() unchanged (test 12 — Spark syntax passthrough)") {
      val sql = "SELECT sequence(1, 10) AS pos"
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    it("leaves existing CAST(...) unchanged (test 12 — Spark syntax passthrough)") {
      val sql = "SELECT CAST('2024-01-01' AS TIMESTAMP) AS ts"
      LptsSparkDialect.translate(sql) shouldBe sql
    }

    // ── Idempotency (test 9) ─────────────────────────────────────────────────
    it("is idempotent: translate(translate(s)) == translate(s) for a simple cast") {
      val s = "'2024-01-01'::TIMESTAMP"
      LptsSparkDialect.translate(LptsSparkDialect.translate(s)) shouldBe
        LptsSparkDialect.translate(s)
    }

    it("is idempotent for a combined DuckDB SQL fragment") {
      val s =
        """WITH d AS (SELECT generate_series(1, cnt) AS pos FROM delta)
          |SELECT pos, now()::timestamp AS ts, amount::BIGINT AS amt,
          |       INTERVAL '1 microsecond' AS gap
          |FROM d""".stripMargin
      LptsSparkDialect.translate(LptsSparkDialect.translate(s)) shouldBe
        LptsSparkDialect.translate(s)
    }

    it("is idempotent for a literal-heavy SQL") {
      val s = "SELECT '2024-01-01'::TIMESTAMP, 'foo::bar' AS raw, generate_series(0, 5)"
      LptsSparkDialect.translate(LptsSparkDialect.translate(s)) shouldBe
        LptsSparkDialect.translate(s)
    }

    it("is idempotent for SQL containing backslash/quote literals") {
      val s =
        "SELECT id, REPLACE(REPLACE(os_name, '\\', '_'), '''', '_') AS cleaned FROM t"
      LptsSparkDialect.translate(LptsSparkDialect.translate(s)) shouldBe
        LptsSparkDialect.translate(s)
    }

    it("swaps the trim argument order to ANSI form as part of the full pipeline") {
      val s = """SELECT id, `trim`(replace(os_name, ' ', '_'), '_') AS cleaned FROM t"""
      LptsSparkDialect.translate(s) shouldBe
        """SELECT id, TRIM('_' FROM replace(os_name, ' ', '_')) AS cleaned FROM t"""
    }

    it(
      "is idempotent for the full normalize_os_name fragment (trim reorder + literal escaping, double translate)"
    ) {
      val s =
        """SELECT id, `trim`(replace(replace(os_name, '\', '_'), '''', '_'), '_') AS cleaned FROM t"""
      LptsSparkDialect.translate(LptsSparkDialect.translate(s)) shouldBe
        LptsSparkDialect.translate(s)
    }

    // ── Real-world refresh SQL shape (test 13) ───────────────────────────────
    // Represents the shape of SQL emitted by openivm for an AGGREGATE_GROUP
    // (RefreshType 0) view.  The raw SQL contains DuckDB-specific tokens that
    // the lpts pipeline did NOT translate (assembled as raw strings in
    // refresh_compiler.cpp):  ::TIMESTAMP casts, generate_series, and
    // INTERVAL literals.  After translate() the result must be valid Spark SQL.
    it("translates a realistic openivm AGGREGATE_GROUP refresh SQL to Spark") {
      val raw =
        """WITH delta_insert AS (
          |  SELECT region, amount, 1 AS openivm_sign,
          |         now()::timestamp AS openivm_ts
          |  FROM memory.main.openivm_delta_insert_mv_region
          |),
          |delta_delete AS (
          |  SELECT region, amount, -1 AS openivm_sign,
          |         now()::timestamp AS openivm_ts
          |  FROM memory.main.openivm_delta_delete_mv_region
          |),
          |delta_all AS (
          |  SELECT * FROM delta_insert
          |  UNION ALL
          |  SELECT * FROM delta_delete
          |),
          |seq_guard AS (
          |  SELECT generate_series(1, 10) AS pos
          |),
          |delta_agg AS (
          |  SELECT region,
          |         SUM(amount * openivm_sign) AS total,
          |         SUM(openivm_sign)          AS cnt
          |  FROM delta_all
          |  GROUP BY region
          |)
          |MERGE INTO memory.main.mv_region AS target
          |USING delta_agg AS source
          |  ON target.region = source.region
          |WHEN MATCHED AND source.cnt + target.cnt = 0 THEN DELETE
          |WHEN MATCHED THEN UPDATE SET
          |  target.total = target.total + source.total,
          |  target.cnt   = target.cnt   + source.cnt
          |WHEN NOT MATCHED THEN INSERT (region, total, cnt)
          |  VALUES (source.region, source.total, source.cnt);
          |DELETE FROM memory.main.openivm_delta_insert_mv_region
          |  WHERE openivm_ts < '2024-01-01'::TIMESTAMP
          |     OR openivm_ts < INTERVAL '1 microsecond'""".stripMargin

      val translated = LptsSparkDialect.translate(raw)

      // DuckDB-specific tokens must be gone
      translated should not include "generate_series"
      translated should not include "::TIMESTAMP"
      translated should not include "::timestamp"
      translated should not include "now()::"
      translated should not include "INTERVAL '"

      // Spark replacements must be present
      translated should include("sequence(1, 10)")
      translated should include("current_timestamp()")
      translated should include("CAST('2024-01-01' AS TIMESTAMP)")
      translated should include("INTERVAL 1 MICROSECOND")

      // MERGE and DELETE syntax must be preserved (Spark + Delta support)
      translated should include("MERGE INTO")
      translated should include("WHEN MATCHED")
      translated should include("WHEN NOT MATCHED")
      translated should include("DELETE FROM")
    }
  }
}
