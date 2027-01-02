package org.openivm.spark.commands

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Each dimension shape below is unique on its join key in a way the engine now proves: a UNION ALL whose Unknown
  * member a filter keeps apart, a date spine exploded from one row of bounds, a DISTINCT over a keyed view and a GROUP
  * BY whose columns a keyed join fixes. A fact that numbers its latest rows over a join to it is then accepted under
  * INCREMENTAL STRICT and refreshes incrementally to its query. Over the unproven shape, the same fact keeps the fields
  * of its STRUCT(*) tiebreak as hidden sort keys and refreshes the same way (#374), unless a join below its ordinal has
  * no equality to trace it by. A key proof reads through upstream views of any depth, and stays fast over wide unions.
  * A GROUP BY of a DOUBLE and its text is unique only on both, since grouping ties 0.0 with -0.0 (#561).
  */
class StrictKeyProofsCdfSpec extends IvmParitySpecBase("strict-key-proofs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def writtenFindings(query: String): Seq[Finding] =
    TieOrder.findings(spark, sql(query).queryExecution.analyzed)

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // After each change, the upstream views refresh, then every view refreshes incrementally and matches its query.
  private def maintains(views: Seq[(String, String)], changes: Seq[String], upstream: Seq[String] = Nil): Unit = {
    views.foreach { case (view, query) => create(view, query) }
    views.foreach { case (view, query) => assertMvCorrect(view, query) }
    changes.foreach { change =>
      sql(change)
      upstream.foreach(refreshMv)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  private def refused(view: String, query: String): Unit = {
    val error = intercept[AnalysisException](create(view, query))
    error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
    spark.catalog.tableExists(view) shouldBe false
  }

  // The latest row per k, numbered by k with an appended struct(*), joined to a dimension on d.
  private def numbered(source: String, dim: String): String =
    s"""WITH latest AS (
       | SELECT k, d, v FROM (
       |  SELECT k, d, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM $source
       | ) WHERE rn = 1
       |)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k, STRUCT(*)) AS INT) AS fk, l.k, l.d, l.v, x.attr
       |FROM latest l LEFT JOIN $dim x ON l.d = x.d""".stripMargin

  it("numbers a fact over a dimension whose Unknown member a filter keeps apart, and by hidden keys one it doesn't") {
    sql("CREATE TABLE skp_u_fact (k INT, d STRING, v INT) USING DELTA")
    sql("CREATE TABLE skp_u_dim (d STRING, attr STRING) USING DELTA")
    sql("INSERT INTO skp_u_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'zz', 1)")
    sql("INSERT INTO skp_u_dim VALUES ('a', 'x'), ('b', 'y'), ('b', 'z')")
    def member(filter: String) =
      s"SELECT d, MAX(attr) AS attr FROM skp_u_dim $filter GROUP BY d " +
        "UNION ALL SELECT 'Unknown' AS d, 'Unknown' AS attr"
    create("skp_u_apart", member("WHERE d <> 'Unknown'"))
    create("skp_u_shared", member(""), policy = "AUTO")
    maintains(
      Seq(
        "skp_u_numbered"    -> numbered("skp_u_fact", "skp_u_apart"),
        "skp_u_fact_shared" -> numbered("skp_u_fact", "skp_u_shared")
      ),
      Seq(
        "INSERT INTO skp_u_fact VALUES (4, 'Unknown', 1), (2, 'a', 9)",
        "INSERT INTO skp_u_dim VALUES ('zz', 'w'), ('Unknown', 'u')",
        "UPDATE skp_u_dim SET attr = 'q' WHERE d = 'a'",
        "DELETE FROM skp_u_fact WHERE k = 1"
      ),
      upstream = Seq("skp_u_apart", "skp_u_shared")
    )
  }

  it("numbers a fact over a date spine exploded from one row of bounds, and by hidden keys one over several rows") {
    sql("CREATE TABLE skp_s_fact (k INT, d DATE, v INT) USING DELTA")
    sql("CREATE TABLE skp_s_days (k INT, d DATE) USING DELTA")
    sql("INSERT INTO skp_s_fact VALUES (1, DATE'2026-12-01', 1), (1, DATE'2026-12-03', 2), (2, DATE'2026-12-02', 5)")
    sql("INSERT INTO skp_s_days VALUES (1, DATE'2026-11-30'), (1, DATE'2026-12-02'), (2, DATE'2026-12-01')")
    def spine(bounds: String) =
      "SELECT d, DAYOFMONTH(d) AS attr FROM " +
        s"(SELECT EXPLODE(SEQUENCE(lo, hi, INTERVAL 1 DAY)) AS d FROM ($bounds))"
    create("skp_s_spine", spine("SELECT MIN(d) AS lo, MAX(d) AS hi FROM skp_s_days"))
    create("skp_s_spines", spine("SELECT k, MIN(d) AS lo, MAX(d) AS hi FROM skp_s_days GROUP BY k"), policy = "AUTO")
    maintains(
      Seq(
        "skp_s_numbered"    -> numbered("skp_s_fact", "skp_s_spine"),
        "skp_s_fact_spines" -> numbered("skp_s_fact", "skp_s_spines")
      ),
      Seq(
        "INSERT INTO skp_s_fact VALUES (3, DATE'2026-12-05', 1), (2, DATE'2026-11-30', 9)",
        "INSERT INTO skp_s_days VALUES (3, DATE'2026-12-06')",
        "UPDATE skp_s_fact SET d = DATE'2026-12-06' WHERE k = 1",
        "DELETE FROM skp_s_days WHERE d = DATE'2026-11-30'"
      ),
      upstream = Seq("skp_s_spine", "skp_s_spines")
    )
  }

  it("numbers a fact over a DISTINCT of a keyed view, and by hidden keys one whose input isn't keyed") {
    sql("CREATE TABLE skp_d_fact (k INT, d STRING, v INT) USING DELTA")
    sql("CREATE TABLE skp_d_dim (d STRING, attr STRING) USING DELTA")
    sql("INSERT INTO skp_d_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5)")
    sql("INSERT INTO skp_d_dim VALUES ('a', 'x'), ('b', 'y'), ('b', 'z')")
    create("skp_d_grouped", "SELECT d, MAX(attr) AS attr, COUNT(*) AS n FROM skp_d_dim GROUP BY d")
    maintains(
      Seq(
        "skp_d_numbered" -> numbered("skp_d_fact", "(SELECT DISTINCT d, attr, n FROM skp_d_grouped)"),
        "skp_d_fact_raw" -> numbered("skp_d_fact", "(SELECT DISTINCT d, attr FROM skp_d_dim)")
      ),
      Seq(
        "INSERT INTO skp_d_fact VALUES (3, 'c', 1), (2, 'a', 9)",
        "INSERT INTO skp_d_dim VALUES ('c', 'w'), ('a', 'v')",
        "DELETE FROM skp_d_dim WHERE attr = 'z'",
        "DELETE FROM skp_d_fact WHERE k = 1"
      ),
      upstream = Seq("skp_d_grouped")
    )
  }

  it("numbers test outcomes grouped with columns a keyed join fixes, and by hidden keys ones it doesn't") {
    sql("CREATE TABLE skp_t_runs (build INT, pipeline INT, seq INT, finish DATE, fetched INT) USING DELTA")
    sql("CREATE TABLE skp_t_results (build INT, suite STRING, test STRING, outcome STRING) USING DELTA")
    sql(
      "INSERT INTO skp_t_runs VALUES (10, 1, 1, DATE'2026-12-01', 1), (11, 1, 2, DATE'2026-12-02', 1), " +
        "(12, 1, 3, DATE'2026-12-03', 1), (12, 1, 3, DATE'2026-12-03', 2), (20, 2, 1, DATE'2026-12-01', 1)"
    )
    sql(
      "INSERT INTO skp_t_results VALUES (10, 's', 't1', 'Failed'), (10, 's', 't1', 'Passed'), " +
        "(11, 's', 't1', 'Failed'), (12, 's', 't1', 'Passed'), (11, 's', 't2', 'Failed'), (20, 'r', 't1', 'Failed')"
    )
    // The latest row per build, as a staging view keeps it: unique on build.
    create(
      "skp_t_builds",
      "SELECT build, pipeline, seq, finish FROM (SELECT build, pipeline, seq, finish, ROW_NUMBER() OVER " +
        "(PARTITION BY build ORDER BY fetched DESC, STRUCT(*)) AS rn FROM skp_t_runs) WHERE rn = 1"
    )
    def outcomes(builds: String) =
      s"""WITH test_results AS (
         | SELECT r.build, p.pipeline, p.seq, r.suite, r.test, p.finish AS outcome_date,
         |  CAST(COUNT(*) AS INT) AS total, CAST(SUM(CASE WHEN r.outcome = 'Failed' THEN 1 ELSE 0 END) AS INT) AS failed
         | FROM skp_t_results r INNER JOIN $builds p ON r.build = p.build
         | GROUP BY r.build, p.pipeline, p.seq, r.suite, r.test, p.finish
         |), test_runs AS (
         | SELECT tr.*, CASE WHEN tr.failed > 0 THEN 'FAIL' ELSE 'PASS' END AS outcome FROM test_results tr
         |), failed_runs AS (
         | SELECT tr.*, tr.seq - ROW_NUMBER() OVER (PARTITION BY tr.pipeline, tr.suite, tr.test
         |  ORDER BY tr.seq, STRUCT(*)) AS grp
         | FROM test_runs tr WHERE tr.outcome = 'FAIL'
         |), failure_streaks AS (
         | SELECT pipeline, suite, test, build, CAST(COUNT(*) OVER (PARTITION BY pipeline, suite, test, grp
         |  ORDER BY seq, STRUCT(*) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS INT) AS streak
         | FROM failed_runs
         |)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY tr.build, tr.suite, tr.test, STRUCT(*)) AS INT) AS fact_key,
         | tr.build, tr.suite, tr.test, tr.seq, tr.outcome_date, tr.outcome, CAST(COALESCE(fs.streak, 0) AS INT) AS streak
         |FROM test_runs tr LEFT JOIN failure_streaks fs
         | ON tr.pipeline = fs.pipeline AND tr.suite = fs.suite AND tr.test = fs.test AND tr.build = fs.build""".stripMargin
    maintains(
      Seq("skp_t_outcome" -> outcomes("skp_t_builds"), "skp_t_outcome_raw" -> outcomes("skp_t_runs")),
      Seq(
        "INSERT INTO skp_t_results VALUES (12, 's', 't2', 'Failed'), (20, 'r', 't2', 'Passed')",
        "INSERT INTO skp_t_runs VALUES (13, 1, 4, DATE'2026-12-04', 1)",
        "INSERT INTO skp_t_results VALUES (13, 's', 't1', 'Failed')",
        "UPDATE skp_t_results SET outcome = 'Passed' WHERE build = 11 AND test = 't1'",
        "DELETE FROM skp_t_results WHERE build = 10"
      ),
      upstream = Seq("skp_t_builds")
    )
  }

  it("keeps the complete group key projected from a winning struct") {
    sql("CREATE TABLE skp_packed(k INT, region STRING, seq INT, v STRING, optional INT) USING DELTA")
    sql("INSERT INTO skp_packed VALUES (1,'a',1,'old',NULL),(1,'a',2,'new',NULL),(2,'a',3,'other',NULL)")
    def ranked(picker: String) =
      s"""WITH grouped AS (
         | SELECT $picker AS w, MAX(seq) AS observed FROM skp_packed GROUP BY k,region
         |), unpacked AS (
         | SELECT w.k AS k,w.region AS region,w.v AS v,observed FROM grouped
         |), ranked AS (
         | SELECT *,ROW_NUMBER() OVER (PARTITION BY k,region ORDER BY v) AS n FROM unpacked
         |)
         |SELECT a.k,a.region,a.v,a.observed,a.n FROM ranked a
         |LEFT ANTI JOIN (SELECT k FROM ranked WHERE n>1) b ON a.k=b.k""".stripMargin
    val value = "struct(k,region,seq,v)"
    val order = "struct(seq,k,region,v)"
    Seq("max_by", "min_by").foreach { fn =>
      writtenFindings(ranked(s"$fn($value,$order)")).filter(_.code == TieOrder.WindowCode) shouldBe empty
    }
    val query = ranked(s"max_by($value,$order)")
    maintains(
      Seq("skp_packed_mv" -> query),
      Seq("INSERT INTO skp_packed VALUES (1,'a',4,'latest',NULL)", "DELETE FROM skp_packed WHERE k=2")
    )
    Seq(
      s"max_by($value,optional)",
      s"min_by($value,$order) FILTER (WHERE optional IS NOT NULL)",
      s"max_by(named_struct('k',0,'region',region,'seq',seq,'v',v),$order)"
    ).foreach { picker =>
      withClue(picker) { writtenFindings(ranked(picker)).map(_.code) should contain(TieOrder.WindowCode) }
    }
  }

  it("orders a window by a non-inlined CTE's key and completes the order when the CTE has no key (#371)") {
    sql("CREATE TABLE skp_c_src (k INT, p STRING, v INT) USING DELTA")
    sql("INSERT INTO skp_c_src VALUES (1, 'x', 1), (1, 'x', 2), (2, 'x', 3), (3, 'y', 4)")
    def ranked(g: String) =
      s"WITH g AS ($g) SELECT g.k, g.p, g.v, ROW_NUMBER() OVER (PARTITION BY g.p ORDER BY g.k) AS rn FROM g"
    // Past the inline limit, the CTE stays a reference, so only its definition's key orders the window.
    TieOrder.withInlineLimit(1) {
      val raw   = ranked("SELECT k, p, v FROM skp_c_src")
      val keyed = ranked("SELECT k, p, MAX(v) AS v FROM skp_c_src GROUP BY k, p")
      writtenFindings(raw).map(_.code) shouldBe Seq(TieOrder.WindowCode)
      writtenFindings(keyed) shouldBe empty
      create("skp_c_raw", raw)
      assertMvCorrect("skp_c_raw", raw.replace("ORDER BY g.k)", "ORDER BY g.k, STRUCT(*))"))
      maintains(
        Seq("skp_c_ranked" -> keyed),
        Seq(
          "INSERT INTO skp_c_src VALUES (4, 'x', 5), (2, 'y', 6)",
          "UPDATE skp_c_src SET v = 9 WHERE k = 1",
          "DELETE FROM skp_c_src WHERE k = 3"
        )
      )
    }
  }

  it("numbers a fact joined to a VALUES dimension and one row of bounds, and refuses repeats on either side") {
    sql("CREATE TABLE skp_v_fact (k INT, d STRING, v INT) USING DELTA")
    sql("INSERT INTO skp_v_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'c', 4)")
    // The bounds cross the latest rows below the dimension join, where a refresh traces their changes to every row.
    def fact(values: String, bounds: String = "SELECT MAX(v) AS top FROM skp_v_fact") =
      s"""WITH latest AS (
         | SELECT k, d, v FROM (
         |  SELECT k, d, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM skp_v_fact
         | ) WHERE rn = 1
         |), dim (d, attr) AS (VALUES $values), bounds AS ($bounds),
         |bounded AS (SELECT l.k, l.d, l.v, b.top FROM latest l CROSS JOIN bounds b)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k, STRUCT(*)) AS INT) AS fk, l.k, l.d, l.v, l.top, x.attr
         |FROM bounded l LEFT JOIN dim x ON l.d = x.d""".stripMargin
    refused("skp_v_repeated", fact("('a', 'x'), ('a', 'y'), ('b', 'y')"))
    refused("skp_v_rows", fact("('a', 'x'), ('b', 'y')", "SELECT DISTINCT v AS top FROM skp_v_fact"))
    maintains(
      Seq("skp_v_numbered" -> fact("('a', 'x'), ('b', 'y')")),
      Seq(
        "INSERT INTO skp_v_fact VALUES (4, 'a', 9), (2, 'a', 7)",
        "UPDATE skp_v_fact SET d = 'b' WHERE k = 3",
        "DELETE FROM skp_v_fact WHERE k = 1"
      )
    )
  }

  it("keeps a DOUBLE's text in the key of a GROUP BY of both, at CREATE, EXPLAIN and ALTER (#561)") {
    sql("CREATE TABLE skp_f_src (g STRING, d DOUBLE, n INT) USING DELTA")
    sql(
      "INSERT INTO skp_f_src VALUES ('a', CAST('-0.0' AS DOUBLE), 1), ('a', CAST('0.0' AS DOUBLE), 2), " +
        "('a', 1.5, 3), ('b', CAST('0.0' AS DOUBLE), 4)"
    )
    // Grouping puts 0.0 and -0.0 together on d but apart on its text, so two rows hold d = 0.0.
    val texts = "(SELECT d, CAST(d AS STRING) AS s FROM skp_f_src GROUP BY d, CAST(d AS STRING))"
    spark.sql(s"SELECT * FROM $texts WHERE d = 0").count() shouldBe 2
    val tied    = s"SELECT ROW_NUMBER() OVER (ORDER BY d) AS rn, d, s FROM $texts"
    val finding = "NONDETERMINISTIC_WINDOW_ORDER"
    val written = writtenFindings(tied)
    written.map(_.code) shouldBe Seq(finding)
    written.head.message should include("ORDER BY d, s.")
    val explained =
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW skp_f_tied REFRESH POLICY INCREMENTAL STRICT AS $tied").head()
    new ObjectMapper().readTree(explained.getAs[String]("explain")).get("eligible").asBoolean() shouldBe true
    create("skp_f_tied", tied)
    assertMvCorrect("skp_f_tied", tied.replace("ORDER BY d)", "ORDER BY d, s)"))
    create("skp_f_full", tied, policy = "FULL")
    intercept[AnalysisException](
      sql("ALTER MATERIALIZED VIEW skp_f_full SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage should include(s"Cannot set REFRESH POLICY INCREMENTAL STRICT on `skp_f_full`: $finding")
    // The order the finding names is total, and the view stays incremental and exact.
    val grouped = "SELECT g, d, CAST(d AS STRING) AS s, SUM(n) AS n FROM skp_f_src GROUP BY g, d, CAST(d AS STRING)"
    maintains(
      Seq(
        "skp_f_ranked" -> s"SELECT g, d, s, n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY d, s) AS rn FROM ($grouped)"
      ),
      Seq(
        "INSERT INTO skp_f_src VALUES ('b', CAST('-0.0' AS DOUBLE), 5), ('a', 2.5, 6)",
        "UPDATE skp_f_src SET d = CAST('-0.0' AS DOUBLE) WHERE n = 3",
        "DELETE FROM skp_f_src WHERE n = 2"
      )
    )
  }

  private def numbered(source: String): String =
    s"SELECT kind, n, v, ROW_NUMBER() OVER (ORDER BY kind) AS rk, SUM(v) OVER (PARTITION BY n) AS by_n FROM $source"

  // Both the written key proof and the completed EXPLAIN must finish on wide and deep view definitions.
  private def assertNumberedWithin(view: String, query: String, expectedFindings: Seq[String] = Nil): Unit = {
    val (findings, explained) = Await.result(
      Future {
        val codes = writtenFindings(query).map(_.code)
        codes -> sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").head()
      }(ExecutionContext.global),
      2.minutes
    )
    findings shouldBe expectedFindings
    new ObjectMapper().readTree(explained.getAs[String]("explain")).get("eligible").asBoolean() shouldBe true
  }

  private def assertCompleted(view: String, source: String): Unit = {
    val query = numbered(source)
    assertNumberedWithin(view, query, Seq(TieOrder.WindowCode))
    create(view, query)
    assertMvCorrect(view, query.replace("ORDER BY kind)", "ORDER BY kind, n, v)"))
  }

  // A UNION ALL of 56 one-row aggregates of `source`, one for each `kind`.
  private def kinds(source: String): String =
    (1 to 56).map(kind => s"SELECT $kind AS kind, COUNT(*) AS n, SUM(v) AS v FROM $source").mkString(" UNION ALL ")

  it("proves the key of a view six levels above UNION ALLs of 56 single-row branches each, in bounded time") {
    sql("CREATE TABLE skp_w_src (g INT, v INT) USING DELTA")
    sql("INSERT INTO skp_w_src VALUES (1, 10), (2, 20), (2, 5)")
    // Each view unions one-row aggregates of the view below, so each view a key proof reads is such a union, whose
    // row bound Spark 3.5 reads in time exponential in its branches.
    val top = (1 to 6).foldLeft("skp_w_src") { (source, level) =>
      create(s"skp_w_l$level", kinds(source), policy = "FULL")
      s"skp_w_l$level"
    }
    assertNumberedWithin("skp_w_numbered", numbered(top))
  }

  it("proves a UNION ALL's key through ten views that pass it through, in bounded time") {
    sql("CREATE TABLE skp_p_src (g INT, v INT) USING DELTA")
    sql("INSERT INTO skp_p_src VALUES (1, 10), (2, 20), (2, 5)")
    create("skp_p_l0", kinds("skp_p_src"), policy = "FULL")
    val top = (1 to 10).foldLeft("skp_p_l0") { (source, level) =>
      create(s"skp_p_l$level", s"SELECT kind, n, v FROM $source", policy = "FULL")
      s"skp_p_l$level"
    }
    assertNumberedWithin("skp_p_numbered", numbered(top))
  }

  it("proves no key through a view's bare name that resolves to another database's keyed view") {
    sql("CREATE DATABASE skp_ba")
    sql("CREATE DATABASE skp_bb")
    try {
      sql("USE skp_ba")
      // `facts` repeats kind 1, and six levels of views pass it through.
      sql("CREATE TABLE skp_ba.facts (kind INT, n INT, v INT) USING DELTA")
      sql("INSERT INTO skp_ba.facts VALUES (1, 1, 10), (1, 2, 20), (2, 1, 5)")
      create("skp_ba.m0", "SELECT kind, n, v FROM facts", policy = "FULL")
      val top = (1 to 5).foldLeft("skp_ba.m0") { (source, level) =>
        create(s"skp_ba.m$level", s"SELECT kind, n, v FROM $source", policy = "FULL")
        s"skp_ba.m$level"
      }
      // `skp_bb.facts` has one row per kind, so reading m0's bare `facts` there would prove kind unique.
      sql("CREATE TABLE skp_bb.seed (kind INT, n INT, v INT) USING DELTA")
      sql("INSERT INTO skp_bb.seed VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)")
      create("skp_bb.facts", "SELECT kind, MAX(n) AS n, SUM(v) AS v FROM skp_bb.seed GROUP BY kind", policy = "FULL")
      Seq("skp_ba", "skp_bb").foreach { db =>
        withClue(s"USE $db: ") {
          sql(s"USE $db")
          assertCompleted(s"skp_ba.tied_$db", top)
        }
      }
    } finally sql("USE default")
  }

  it("proves no key through a bare name that shares its name with another relation the view reads") {
    sql("CREATE DATABASE skp_ja")
    sql("CREATE DATABASE skp_jb")
    try {
      sql("USE skp_ja")
      sql("CREATE TABLE skp_ja.facts (kind INT, n INT, v INT) USING DELTA")
      sql("INSERT INTO skp_ja.facts VALUES (1, 1, 10), (1, 2, 20), (2, 1, 5)")
      sql("CREATE TABLE skp_jb.seed (kind INT, n INT, v INT) USING DELTA")
      sql("INSERT INTO skp_jb.seed VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)")
      create("skp_jb.facts", "SELECT kind, MAX(n) AS n, SUM(v) AS v FROM skp_jb.seed GROUP BY kind", policy = "FULL")
      // Each definition reads `skp_jb.facts` by name, so under `USE skp_jb` its bare `facts` resolves to a recorded view.
      Seq(
        "joined" -> "SELECT x.kind, x.n, x.v FROM facts x LEFT JOIN skp_jb.facts y ON x.kind = y.kind",
        "anchored" -> ("SELECT x.kind, x.n, x.v FROM facts x LEFT JOIN skp_jb.facts y ON x.kind = y.kind " +
          "JOIN (SELECT DISTINCT kind FROM skp_ja.facts) z ON x.kind = z.kind")
      ).foreach { case (label, definition) =>
        sql("USE skp_ja")
        create(s"skp_ja.${label}_m0", definition, policy = "FULL")
        val top = (1 to 5).foldLeft(s"skp_ja.${label}_m0") { (source, level) =>
          create(s"skp_ja.${label}_m$level", s"SELECT kind, n, v FROM $source", policy = "FULL")
          s"skp_ja.${label}_m$level"
        }
        Seq("skp_ja", "skp_jb").foreach { db =>
          withClue(s"$label under USE $db: ") {
            sql(s"USE $db")
            assertCompleted(s"skp_ja.${label}_tied_$db", top)
          }
        }
      }
    } finally sql("USE default")
  }
}
