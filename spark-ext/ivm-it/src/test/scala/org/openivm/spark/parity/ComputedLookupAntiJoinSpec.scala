package org.openivm.spark.parity

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** Anti-joins to a DISTINCT lookup that computes the column they compare, such as `lower(k)` or a CAST (#443). Every
  * refresh runs the compiled program, and every view is compared with its query after every refresh. In intercept
  * mode a refresh traces a change to the lookup through the computed column to the rows it moves, under AUTO and
  * INCREMENTAL STRICT. In CDF mode INCREMENTAL STRICT reads its committed cut, and AUTO recomputes after a lookup
  * change.
  */
abstract class ComputedLookupAntiJoinScenarios extends IvmParitySpecBase("computed-lookup-anti-join") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  override protected def compiledProgramOnly: Boolean        = true

  private val hash = "0123456789abcdef0123456789abcdef"
  private val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row = {
    IvmParitySpecBase.keepCompiledProgram(spark, view)
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
  }

  private def tables(prefix: String, facts: String, codes: String): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_facts (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_codes (k STRING, k2 INT, w INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_facts VALUES $facts")
    sql(s"INSERT INTO ${prefix}_codes VALUES $codes")
    (s"${prefix}_facts", s"${prefix}_codes")
  }

  /** Applies each step, refreshes every view in order and compares it with its query. A refresh stays incremental
    * except under AUTO in CDF mode after the lookup `codes` changed, and every view refreshes incrementally at least
    * once.
    */
  private def maintained(views: Seq[(String, String, String)], codes: String, steps: Seq[Seq[String]]): Unit = {
    views.foreach { case (view, policy, query) => create(view, policy, query) }
    val outcomes = steps.flatMap { step =>
      step.foreach(sql)
      views.map { case (view, policy, query) =>
        val outcome = refresh(view).getAs[String]("outcome")
        withClue(s"$view after ${step.mkString("; ")}: ") {
          if (modeLabel != "cdf" || policy != "AUTO" || !step.exists(_.contains(codes)))
            incremental should contain(outcome)
          assertMvCorrect(view, query)
        }
        view -> outcome
      }
    }
    views.foreach { case (view, _, _) => outcomes should contain(view -> "incremental_executed") }
  }

  it("keeps the reported anti-joins on a computed lookup column exact as the lookup and the facts change") {
    val (facts, codes) = tables(
      "clj_report",
      "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r'), ('2', 9, 'n')",
      "('x', 2, 1), ('a', 7, 5), ('y', 2, 2)"
    )
    val queries = Seq(
      "ne" -> s"SELECT x.k, x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y WHERE lower(y.k) = x.k)",
      "cast" ->
        (s"SELECT x.k, x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y " +
          "WHERE CAST(y.k2 AS STRING) = x.k)"),
      "lj" ->
        (s"SELECT x.k, x.k2, x.v FROM $facts x LEFT JOIN (SELECT DISTINCT lower(k) AS k0 FROM $codes) z " +
          "ON x.k = z.k0 WHERE z.k0 IS NULL"),
      "plain" -> s"SELECT x.k, x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y WHERE y.k = x.k)"
    )
    val views = for {
      (shape, query) <- queries
      policy         <- Seq("AUTO", "INCREMENTAL STRICT")
    } yield (s"clj_report_${shape}_${policy.split(' ').last.toLowerCase}", policy, query)
    maintained(
      views,
      codes,
      Seq(
        s"INSERT INTO $codes VALUES ('B', 1, 1)",
        s"DELETE FROM $codes WHERE k = 'a'",
        s"INSERT INTO $facts VALUES ('d', 2, 's')",
        s"DELETE FROM $codes WHERE k = 'x'",
        s"DELETE FROM $codes WHERE k2 = 2",
        s"INSERT INTO $codes VALUES ('C', 2, 9), ('c', 2, 9), ('2', 3, 1)",
        s"UPDATE $codes SET k = 'D' WHERE k = 'B'",
        s"UPDATE $facts SET k = 'e' WHERE k = 'a'"
      ).map(Seq(_))
    )
  }

  it("keeps filtered, arithmetic and repeated computed keys exact as both inputs change in one refresh") {
    val (facts, codes) = tables(
      "clj_edge",
      "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r'), ('d', 4, 's'), (NULL, 5, 'n')",
      "('x', 2, 1), ('y', 3, 2), ('B', 9, 5)"
    )
    val filtered =
      s"SELECT x.k, x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y WHERE lower(y.k) = x.k AND y.w > 1)"
    val arithmetic =
      (s"SELECT x.k, x.k2, x.v FROM $facts x LEFT JOIN (SELECT DISTINCT k2 * 2 AS k0 FROM $codes) z " +
        "ON x.k2 = z.k0 WHERE z.k0 IS NULL")
    // A reader of the filtered view consumes the signed rows its refresh stages.
    val reader = "SELECT k2 % 2 AS parity, COUNT(*) AS n FROM clj_edge_filtered_strict GROUP BY k2 % 2"
    maintained(
      Seq(
        ("clj_edge_filtered_strict", "INCREMENTAL STRICT", filtered),
        ("clj_edge_filtered_auto", "AUTO", filtered),
        ("clj_edge_arith_strict", "INCREMENTAL STRICT", arithmetic),
        ("clj_edge_reader", "INCREMENTAL STRICT", reader)
      ),
      codes,
      Seq(
        Seq(s"INSERT INTO $codes VALUES ('A', 1, 2)"),
        Seq(s"INSERT INTO $codes VALUES ('a', 1, 3)"),
        Seq(s"DELETE FROM $codes WHERE k = 'A'"),
        Seq(s"INSERT INTO $facts VALUES ('g', 8, 'v'), ('A', 1, 'w')"),
        Seq(s"INSERT INTO $facts VALUES ('f', 6, 't'), (NULL, 7, 'u')", s"INSERT INTO $codes VALUES ('F', 3, 5)"),
        Seq(s"INSERT INTO $codes VALUES (NULL, 2, 9)"),
        Seq(s"UPDATE $codes SET w = 0 WHERE k = 'a'"),
        Seq(s"DELETE FROM $facts WHERE k = 'c'", s"UPDATE $codes SET k = 'C', k2 = 4 WHERE k = 'y'"),
        Seq(s"DELETE FROM $codes WHERE w > 1"),
        Seq(s"DELETE FROM $codes")
      )
    )
  }

  itIntercept("refuses a computed lookup it can't trace under INCREMENTAL STRICT and recomputes it under AUTO") {
    val (facts, codes) = tables(
      "clj_untraced",
      "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r')",
      "('x', 2, 1), ('a', 7, 5)"
    )
    val untraced = Seq(
      // The lookup is on the left of a RIGHT JOIN.
      "clj_untraced_mirror" ->
        (s"SELECT x.k, x.k2, x.v FROM (SELECT DISTINCT lower(k) AS k0 FROM $codes) z RIGHT JOIN $facts x " +
          "ON x.k = z.k0 WHERE z.k0 IS NULL"),
      // The view doesn't output the column the lookup is compared with.
      "clj_untraced_hidden" ->
        s"SELECT x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y WHERE lower(y.k) = x.k)"
    )
    untraced.foreach { case (view, query) =>
      val error = intercept[AnalysisException](create(s"${view}_strict", "INCREMENTAL STRICT", query))
      error.getMessage should include("computed_lookup_null_test")
      error.getMessage should include(s"the distinct values of lower(k) from `$codes`")
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${view}_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
        .head()
        .getString(1) should include("computed_lookup_null_test")
      create(view, "AUTO", query)
    }
    // A traced view created under AUTO takes INCREMENTAL STRICT.
    val traced = s"SELECT x.k, x.k2, x.v FROM $facts x WHERE NOT EXISTS (SELECT 1 FROM $codes y WHERE lower(y.k) = x.k)"
    create("clj_untraced_traced", "AUTO", traced)
    sql("ALTER MATERIALIZED VIEW clj_untraced_traced SET REFRESH POLICY INCREMENTAL STRICT")
    Seq(
      s"INSERT INTO $codes VALUES ('B', 1, 1)",
      s"INSERT INTO $facts VALUES ('d', 4, 's')",
      s"DELETE FROM $codes WHERE k = 'a'"
    ).foreach { change =>
      sql(change)
      untraced.foreach { case (view, query) =>
        val row = refresh(view)
        withClue(s"$view after $change: ") {
          if (change.contains(codes))
            (row.getAs[String]("outcome"), row.getAs[String]("reason")) shouldBe
              (("full_refresh_executed", "computed_lookup_null_test"))
          else row.getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
      withClue(s"clj_untraced_traced after $change: ") {
        refresh("clj_untraced_traced").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("clj_untraced_traced", traced)
      }
    }
  }
}

class ComputedLookupAntiJoinSpec    extends ComputedLookupAntiJoinScenarios with InterceptMode
class ComputedLookupAntiJoinCdfSpec extends ComputedLookupAntiJoinScenarios with CdfMode
