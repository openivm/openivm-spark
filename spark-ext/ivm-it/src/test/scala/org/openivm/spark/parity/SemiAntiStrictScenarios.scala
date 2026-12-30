package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** INCREMENTAL STRICT views with semi- and anti-joins, maintained as joins to their subqueries' distinct keys. Each
  * view reads Delta tables through STRICT materialized views, as views over Delta sources commonly do.
  */
abstract class SemiAntiStrictScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  protected val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")

  protected def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  protected def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  protected def strategy(view: String): String =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshTypeName).getOrElse(fail(s"$view is missing"))

  /** Tables `<prefix>_a (k, k2, v)` and `<prefix>_b (k, k2, w)`, each read through a materialized view. */
  protected def inputs(prefix: String, a: String, b: String): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_a (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_b (k STRING, k2 INT, w INT) USING DELTA")
    if (a.nonEmpty) sql(s"INSERT INTO ${prefix}_a VALUES $a")
    if (b.nonEmpty) sql(s"INSERT INTO ${prefix}_b VALUES $b")
    create(s"${prefix}_a_mv", s"SELECT * FROM ${prefix}_a")
    create(s"${prefix}_b_mv", s"SELECT * FROM ${prefix}_b")
    (s"${prefix}_a_mv", s"${prefix}_b_mv")
  }

  /** Creates each view, then applies each change and refreshes the inputs and the views: every view refresh stays
    * incremental, runs at least once, and leaves the view equal to its query.
    */
  protected def maintained(inputs: (String, String), views: Seq[(String, String)], changes: Seq[String]): Unit = {
    views.foreach { case (view, query) =>
      create(view, query)
      strategy(view) should not be RefreshTypeCode.FullRefreshName
      assertMvCorrect(view, query)
    }
    val outcomes = changes.flatMap { change =>
      sql(change)
      refresh(inputs._1)
      refresh(inputs._2)
      views.map { case (view, query) =>
        val outcome = refresh(view)
        withClue(s"$view after $change: ") {
          incremental should contain(outcome)
          assertMvCorrect(view, query)
        }
        view -> outcome
      }
    }
    views.foreach { case (view, _) => outcomes should contain(view -> "incremental_executed") }
  }
}

abstract class SemiJoinStrictScenarios extends SemiAntiStrictScenarios("semi-join-strict") {
  self: IvmParityMode =>

  it("keeps IN and LEFT SEMI JOIN rows once however many subquery rows match") {
    val (a, b) = inputs(
      "sas_semi",
      "('a', 1, 'x'), ('a', 1, 'y'), ('b', 2, 'x'), ('c', 3, 'z'), (NULL, 4, 'n')",
      "('a', 1, 5), ('a', 1, 6), ('b', 9, 1), (NULL, 4, 1)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_semi_in"   -> s"SELECT * FROM $a WHERE k IN (SELECT k FROM $b)",
        "sas_semi_join" -> s"SELECT x.* FROM $a x LEFT SEMI JOIN $b y ON x.k = y.k AND x.k2 = y.k2 AND y.w > 0"
      ),
      Seq(
        "INSERT INTO sas_semi_b VALUES ('c', 3, 1), ('c', 3, 2)",
        "DELETE FROM sas_semi_b WHERE k = 'a' AND w = 5",
        "UPDATE sas_semi_b SET w = -1 WHERE k = 'a'",
        "INSERT INTO sas_semi_a VALUES ('c', 3, 'w'), ('d', 4, 'q')",
        "UPDATE sas_semi_a SET k = 'b', k2 = 9 WHERE v = 'z'",
        "DELETE FROM sas_semi_b WHERE k = 'b'",
        "DELETE FROM sas_semi_a WHERE k = 'a'"
      )
    )
  }

  it("maintains EXISTS correlated by equalities, with conditions on either side of the subquery") {
    val (a, b) = inputs(
      "sas_exists",
      "('a', 1, 'x'), ('B', 2, 'y'), ('c', 3, NULL), ('d', 4, 'skip')",
      "('a', 1, 1), ('b', 2, 1), ('c', 3, 1), ('d', 4, 1), ('d', 4, 2)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_exists_keys" ->
          (s"SELECT x.k, x.v FROM $a x WHERE x.v <> 'skip' AND EXISTS (SELECT 1 FROM $b y " +
            "WHERE y.k = x.k AND y.k2 = x.k2 + 0 AND y.w > 0 AND x.v IS NOT NULL)"),
        "sas_exists_expr" -> s"SELECT x.k, x.v FROM $a x WHERE EXISTS (SELECT 1 FROM $b y WHERE y.k = lower(x.k))"
      ),
      Seq(
        "INSERT INTO sas_exists_b VALUES ('e', 5, 1)",
        "INSERT INTO sas_exists_a VALUES ('e', 5, 'z'), ('E', 5, 'z')",
        "UPDATE sas_exists_b SET w = 0 WHERE k = 'a'",
        "UPDATE sas_exists_a SET v = 'x' WHERE k = 'c'",
        "DELETE FROM sas_exists_b WHERE k = 'b'",
        "DELETE FROM sas_exists_a WHERE k = 'e'"
      )
    )
  }

  it("maintains an uncorrelated EXISTS over a table, alone and under GROUP BY") {
    val (a, b) = inputs("sas_any", "('a', 1, 'x'), ('b', 2, 'y'), (NULL, 3, 'n')", "('a', 1, 1)")
    maintained(
      (a, b),
      Seq(
        "sas_any_rows"  -> s"SELECT k, v FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE w > 5)",
        "sas_any_group" -> s"SELECT k, COUNT(*) AS n FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE w > 5) GROUP BY k"
      ),
      Seq(
        "INSERT INTO sas_any_b VALUES ('q', 9, 9)",
        "INSERT INTO sas_any_a VALUES ('c', 4, 'z'), ('a', 5, 'w')",
        "UPDATE sas_any_b SET w = 1 WHERE k = 'q'",
        "INSERT INTO sas_any_b VALUES (NULL, 6, 7)",
        "DELETE FROM sas_any_a WHERE k = 'a'",
        "DELETE FROM sas_any_b"
      )
    )
  }

  it("maintains EXISTS, NOT EXISTS and IN of a query without FROM") {
    val (a, b) = inputs("sas_scalar", "('a', 1, 'x')", "('y', 1, 1)")
    maintained(
      (a, b),
      Seq(
        "sas_scalar_absent"  -> s"SELECT 'x' AS k WHERE NOT EXISTS (SELECT 1 FROM $a WHERE k = 'x')",
        "sas_scalar_present" -> s"SELECT 'x' AS k, 1 AS n WHERE EXISTS (SELECT 1 FROM $a WHERE k = 'x')",
        "sas_scalar_in"      -> s"SELECT 'y' AS k WHERE 'y' IN (SELECT k FROM $b)"
      ),
      Seq(
        "INSERT INTO sas_scalar_a VALUES ('x', 2, 'p'), ('x', 3, 'q')",
        "DELETE FROM sas_scalar_b WHERE k = 'y'",
        "DELETE FROM sas_scalar_a WHERE k2 = 2",
        "DELETE FROM sas_scalar_a WHERE k = 'x'",
        "INSERT INTO sas_scalar_b VALUES ('y', 2, 2)"
      )
    )
  }

  it("refreshes an IN over a UNION under GROUP BY, with and without a join") {
    val (a, b) = inputs(
      "sas_union",
      "('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'x'), ('c', 4, 'y')",
      "('a', 1, 1), ('z', 2, 1), ('c', 3, 1)"
    )
    val union = s"(SELECT k FROM $b UNION SELECT k FROM $a WHERE v = 'x')"
    maintained(
      (a, b),
      Seq(
        "sas_union_group" -> s"SELECT k, COUNT(*) AS n FROM $a WHERE k IN $union GROUP BY k",
        "sas_union_join" ->
          s"SELECT s.k, COUNT(*) AS n FROM $a s JOIN $b t ON s.k = t.k WHERE s.k IN $union GROUP BY s.k"
      ),
      Seq(
        "INSERT INTO sas_union_b VALUES ('b', 5, 1), ('x', 6, 1)",
        "INSERT INTO sas_union_a VALUES ('x', 7, 'x'), ('y', 8, 'x')",
        "DELETE FROM sas_union_b WHERE k = 'a'",
        "UPDATE sas_union_a SET v = 'q' WHERE k = 'c'",
        "DELETE FROM sas_union_a WHERE k = 'x'"
      )
    )
  }

  it("maintains EXISTS, IN and LEFT SEMI JOIN that compare an expression of the outer row") {
    val (a, b) = inputs(
      "sas_sexpr",
      "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r'), ('A', 1, 's'), (NULL, 4, 'n'), ('1', 1, 't')",
      "('A', 1, 5), ('b', 2, 6), ('2', 3, 7), ('c', 4, 1), ('B', 2, 1), ('2', 2, 9)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_sexpr_fn"    -> s"SELECT x.* FROM $a x WHERE EXISTS (SELECT 1 FROM $b y WHERE y.k = upper(x.k))",
        "sas_sexpr_cast"  -> s"SELECT x.* FROM $a x WHERE CAST(x.k2 AS STRING) IN (SELECT y.k FROM $b y)",
        "sas_sexpr_arith" -> s"SELECT x.* FROM $a x LEFT SEMI JOIN $b y ON y.k2 = x.k2 + 1",
        "sas_sexpr_case" ->
          (s"SELECT x.* FROM $a x WHERE EXISTS (SELECT 1 FROM $b y " +
            "WHERE y.k2 = CASE WHEN x.k2 > 2 THEN x.k2 ELSE 0 END AND y.k = x.k)")
      ),
      Seq(
        "INSERT INTO sas_sexpr_b VALUES ('C', 3, 8), ('3', 1, 1), ('d', 2, 2), ('1', 1, 4)",
        "DELETE FROM sas_sexpr_b WHERE k IN ('A', '2')",
        "UPDATE sas_sexpr_b SET k2 = k2 + 1 WHERE k IN ('b', 'B', 'c')",
        "INSERT INTO sas_sexpr_a VALUES ('e', 5, 'u'), ('C', 3, 'w'), ('2', 2, 'z'), ('b', 1, 'v')",
        "UPDATE sas_sexpr_a SET k = upper(k) WHERE k IN ('a', 'b')",
        "DELETE FROM sas_sexpr_a WHERE k2 = 3"
      )
    )
  }
}

abstract class AntiJoinStrictScenarios extends SemiAntiStrictScenarios("anti-join-strict") {
  self: IvmParityMode =>

  it("maintains NOT EXISTS and LEFT ANTI JOIN on one column, row by row and deduplicated") {
    val (a, b) = inputs(
      "sas_anti",
      "('a', 1, 'x'), ('a', 2, 'y'), ('b', 2, 'x'), ('c', 3, 'z'), (NULL, 4, 'n')",
      "('a', 1, 5), ('a', 1, 6), (NULL, 4, 1)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_anti_not_exists" ->
          s"SELECT DISTINCT x.k FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k)",
        "sas_anti_join" -> s"SELECT DISTINCT x.k FROM $a x LEFT ANTI JOIN $b y ON x.k = y.k",
        "sas_anti_rows" -> s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k)"
      ),
      Seq(
        "INSERT INTO sas_anti_b VALUES ('b', 2, 1)",
        "DELETE FROM sas_anti_b WHERE k = 'a' AND w = 5",
        "UPDATE sas_anti_b SET w = w + 1 WHERE k = 'a'",
        "DELETE FROM sas_anti_b WHERE k IS NULL",
        "INSERT INTO sas_anti_a VALUES ('d', 5, 'q'), (NULL, 4, 'm')",
        "UPDATE sas_anti_b SET k = 'c', k2 = 3 WHERE k = 'b'",
        "INSERT INTO sas_anti_b VALUES (NULL, 4, 2)",
        "UPDATE sas_anti_a SET k = 'e' WHERE k = 'c'",
        "DELETE FROM sas_anti_b"
      )
    )
  }

  it("maintains an uncorrelated NOT EXISTS over a table, alone and under DISTINCT") {
    val (a, b) = inputs("sas_none", "('a', 1, 'x'), ('b', 2, 'y'), (NULL, 3, 'n')", "('a', 1, 1)")
    maintained(
      (a, b),
      Seq(
        "sas_none_rows"     -> s"SELECT k, v FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b WHERE w > 5)",
        "sas_none_distinct" -> s"SELECT DISTINCT k FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b WHERE w > 5)"
      ),
      Seq(
        "INSERT INTO sas_none_b VALUES ('q', 9, 9)",
        "INSERT INTO sas_none_a VALUES ('c', 4, 'z'), ('a', 5, 'w')",
        "UPDATE sas_none_b SET w = 1 WHERE k = 'q'",
        "INSERT INTO sas_none_b VALUES (NULL, 6, 7)",
        "DELETE FROM sas_none_a WHERE k = 'a'",
        "DELETE FROM sas_none_b"
      )
    )
  }

  it("keeps NOT IN exact as NULLs enter and leave the subquery and outer keys are NULL") {
    val (a, b) = inputs(
      "sas_not_in",
      "('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z'), (NULL, 4, 'n')",
      "('a', 1, 1), ('z', 9, 1)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_not_in_guarded" -> s"SELECT DISTINCT k FROM $a WHERE k IS NOT NULL AND k NOT IN (SELECT k FROM $b)",
        "sas_not_in_rows"    -> s"SELECT k, v FROM $a WHERE k NOT IN (SELECT k FROM $b WHERE w > 0)"
      ),
      Seq(
        "INSERT INTO sas_not_in_b VALUES (NULL, 5, 1)",
        "INSERT INTO sas_not_in_a VALUES ('d', 6, 'w')",
        "DELETE FROM sas_not_in_b WHERE k IS NULL",
        "UPDATE sas_not_in_b SET w = 0 WHERE k = 'a'",
        "DELETE FROM sas_not_in_b",
        "INSERT INTO sas_not_in_b VALUES ('b', 2, 1)",
        "UPDATE sas_not_in_b SET k = NULL WHERE k = 'b'",
        "UPDATE sas_not_in_a SET k = NULL WHERE k = 'c'",
        "INSERT INTO sas_not_in_b VALUES ('q', 3, 1)"
      )
    )
  }

  it("maintains NOT EXISTS, LEFT ANTI JOIN and NOT IN that compare two columns, with NULL keys on both sides") {
    val (a, b) = inputs(
      "sas_pair",
      "('a', 1, 'x'), ('a', 2, 'y'), ('b', 2, 'x'), ('c', 3, 'z'), (NULL, 4, 'n'), ('d', NULL, 'm')",
      "('a', 1, 5), ('a', 1, 6), (NULL, 4, 1), ('d', NULL, 1), ('b', 9, 1)"
    )
    val absent = s"NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k AND y.k2 = x.k2)"
    maintained(
      (a, b),
      Seq(
        "sas_pair_rows"     -> s"SELECT x.* FROM $a x WHERE $absent",
        "sas_pair_distinct" -> s"SELECT DISTINCT x.k FROM $a x WHERE $absent",
        "sas_pair_anti"     -> s"SELECT x.k, x.k2 FROM $a x LEFT ANTI JOIN $b y ON x.k = y.k AND x.k2 = y.k2",
        "sas_pair_not_in" ->
          (s"SELECT x.k, x.v FROM $a x WHERE x.k IS NOT NULL AND x.k NOT IN " +
            s"(SELECT y.k FROM $b y WHERE y.k2 = x.k2 AND y.k IS NOT NULL)"),
        "sas_pair_tuple" ->
          (s"SELECT k, k2, v FROM $a WHERE k IS NOT NULL AND k2 IS NOT NULL AND (k, k2) NOT IN " +
            s"(SELECT k, k2 FROM $b WHERE k IS NOT NULL AND k2 IS NOT NULL)")
      ),
      Seq(
        "DELETE FROM sas_pair_b WHERE k = 'a' AND w = 5",
        "DELETE FROM sas_pair_b WHERE k = 'a'",
        "INSERT INTO sas_pair_b VALUES ('c', 3, 1), (NULL, 3, 1), ('c', NULL, 1)",
        "INSERT INTO sas_pair_a VALUES ('e', 5, 'q'), (NULL, NULL, 'u'), ('b', 9, 'r')",
        "UPDATE sas_pair_b SET k = 'b', k2 = 2 WHERE k = 'c' AND k2 = 3",
        "UPDATE sas_pair_a SET k2 = 7 WHERE k = 'b' AND v = 'x'",
        "UPDATE sas_pair_b SET k2 = NULL WHERE k = 'b'",
        "UPDATE sas_pair_a SET k = NULL WHERE k = 'e'",
        "DELETE FROM sas_pair_b"
      )
    )
  }

  it("maintains NOT EXISTS, LEFT ANTI JOIN and NOT IN that compare an expression where a refresh traces its keys") {
    val (a, b) = inputs(
      "sas_aexpr",
      "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r'), ('A', 1, 's'), (NULL, 4, 'n'), ('1', 1, 't')",
      "('A', 1, 5), ('b', 2, 6), ('2', 3, 7), ('c', 4, 1), ('B', 2, 1), ('2', 2, 9)"
    )
    maintained(
      (a, b),
      Seq(
        "sas_aexpr_fn"   -> s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = upper(x.k))",
        "sas_aexpr_cast" -> s"SELECT x.* FROM $a x LEFT ANTI JOIN $b y ON y.k = CAST(x.k2 AS STRING)",
        "sas_aexpr_arith" ->
          (s"SELECT x.* FROM $a x WHERE x.k IS NOT NULL AND x.k2 IS NOT NULL AND x.k2 + 1 NOT IN " +
            s"(SELECT y.k2 FROM $b y WHERE y.k IS NOT NULL AND y.k2 IS NOT NULL)"),
        "sas_aexpr_case" ->
          (s"SELECT DISTINCT x.k FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y " +
            "WHERE y.k2 = CASE WHEN x.k2 > 2 THEN x.k2 ELSE 0 END AND y.k = x.k)"),
        "sas_aexpr_inner" ->
          s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE lower(y.k) = x.k AND y.k2 = x.k2)"
      ),
      Seq(
        "INSERT INTO sas_aexpr_b VALUES ('C', 3, 8), ('3', 1, 1), ('d', 2, 2), ('1', 1, 4)",
        "DELETE FROM sas_aexpr_b WHERE k IN ('A', '2')",
        "UPDATE sas_aexpr_b SET k2 = k2 + 1 WHERE k IN ('b', 'B', 'c')",
        "INSERT INTO sas_aexpr_a VALUES ('e', 5, 'u'), ('C', 3, 'w'), ('2', 2, 'z'), ('b', 1, 'v')",
        "UPDATE sas_aexpr_a SET k = upper(k) WHERE k IN ('a', 'b')",
        "DELETE FROM sas_aexpr_a WHERE k2 = 3"
      )
    )
  }

  it("refuses an anti-join that compares an expression on several columns at EXPLAIN and CREATE, not at REFRESH") {
    val (a, b) = inputs("sas_untraced", "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r')", "('A', 1, 5), ('b', 2, 6)")
    val queries = Seq(
      "upper(x.k)" ->
        s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = upper(x.k) AND y.k2 = x.k2)",
      "CAST(x.k2 AS STRING)" ->
        s"SELECT x.* FROM $a x LEFT ANTI JOIN $b y ON y.k = CAST(x.k2 AS STRING) AND y.k2 = x.k2",
      "(x.k2 + 1)" -> s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k2 = x.k2 + 1 AND y.k = x.k)",
      "CASE WHEN" ->
        s"SELECT x.* FROM $a x LEFT ANTI JOIN $b y ON y.k2 = CASE WHEN x.k2 > 2 THEN x.k2 ELSE 0 END AND y.k = x.k"
    )
    queries.foreach { case (key, query) =>
      withClue(query) {
        val error = intercept[AnalysisException](create("sas_untraced_view", query))
        error.getMessage should include(key)
        error.getMessage should include("which isn't a column")
        error.getMessage should include("grouped_lookup_null_test")
        error.getMessage should include("or use REFRESH POLICY AUTO or FULL")
        MvCatalog.lookupReadOnly(spark, TableIdentifier("sas_untraced_view")) shouldBe None
        sql(s"EXPLAIN CREATE MATERIALIZED VIEW sas_untraced_view REFRESH POLICY INCREMENTAL STRICT AS $query")
          .head()
          .getString(1) should include("which isn't a column")
      }
    }
    // AUTO keeps the definition and recomputes it when a refresh can't trace a change to the subquery's rows.
    val auto = queries.head._2
    create("sas_untraced_auto", auto, "AUTO")
    Seq(
      "INSERT INTO sas_untraced_b VALUES ('C', 3, 1)",
      "DELETE FROM sas_untraced_b WHERE k = 'A'",
      "INSERT INTO sas_untraced_a VALUES ('d', 4, 's'), ('c', 3, 'u')"
    ).foreach { change =>
      sql(change)
      refresh(a)
      refresh(b)
      refresh("sas_untraced_auto")
      withClue(change)(assertMvCorrect("sas_untraced_auto", auto))
    }
  }

  it("refuses LEFT JOIN NULL tests the row-level program misses, and recomputes them under AUTO") {
    val (a, b) = inputs(
      "sas_tested",
      "('a', 1, 'x'), ('b', 2, NULL), ('c', 3, 'z'), ('d', 4, 'w')",
      "('a', 1, 1), (NULL, 2, 1), ('z', 9, 1)"
    )
    val refused = Seq(
      "sas_tested_tables" ->
        (s"SELECT x.k, x.v FROM $a x LEFT JOIN $b y ON x.k = y.k LEFT JOIN $b z ON x.v = z.k " +
          "WHERE y.k IS NULL AND z.k IS NULL", "tests the right sides of 2 LEFT JOINs for NULL")
    )
    refused.foreach { case (view, (query, reason)) =>
      withClue(query) {
        val error = intercept[AnalysisException](create(view, query))
        error.getMessage should include(reason)
        error.getMessage should include("openivm-spark/issues/383")
        create(view, query, "AUTO")
        strategy(view) shouldBe RefreshTypeCode.FullRefreshName
        assertMvCorrect(view, query)
      }
    }
    val key = s"SELECT x.k, x.k2 FROM $a x LEFT JOIN (SELECT DISTINCT k FROM $b) y ON x.k = y.k WHERE y.k IS NULL"
    create("sas_tested_key", key)
    strategy("sas_tested_key") should not be RefreshTypeCode.FullRefreshName
    Seq(
      "UPDATE sas_tested_b SET k = 'd' WHERE k = 'z'",
      "DELETE FROM sas_tested_b WHERE k IS NULL",
      "INSERT INTO sas_tested_b VALUES ('c', 3, 1), ('x', 4, 1)",
      "DELETE FROM sas_tested_b"
    ).foreach { change =>
      sql(change)
      refresh(a)
      refresh(b)
      refused.foreach { case (view, (query, _)) =>
        refresh(view)
        withClue(s"$view after $change: ")(assertMvCorrect(view, query))
      }
      withClue(s"sas_tested_key after $change: ") {
        incremental should contain(refresh("sas_tested_key"))
        assertMvCorrect("sas_tested_key", key)
      }
    }
  }

  itCdf("maintains a non-key NULL test over a deduplicated lookup by refreshing affected rows") {
    val (a, b) = inputs(
      "sas_marker",
      "('a', 10, 'one'), ('b', 20, 'two'), ('c', 30, 'three'), ('d', 40, 'four'), ('e', NULL, 'null')",
      "('r', 99, 1), ('null', NULL, 2)"
    )
    val query =
      s"SELECT x.k, x.v FROM $a x LEFT JOIN " +
        s"(SELECT DISTINCT k2 AS lookup_key, 1 AS matched FROM $b) d ON x.k2 = d.lookup_key " +
        "WHERE d.matched IS NULL"
    val nonKeyMarker =
      s"SELECT x.k, x.k2 FROM $a x LEFT JOIN (SELECT DISTINCT k AS key, 1 AS seen FROM $b) y ON x.k = y.key " +
        "WHERE y.seen IS NULL"
    val multiMarker =
      s"SELECT x.k, x.v FROM $a x LEFT JOIN (SELECT DISTINCT k FROM $b) y ON x.k = y.k " +
        s"LEFT JOIN (SELECT DISTINCT k FROM $b) z ON x.v = z.k WHERE y.k IS NULL AND z.k IS NULL"
    maintained(
      (a, b),
      Seq(
        "sas_marker_view"   -> query,
        "sas_tested_column" -> nonKeyMarker,
        "sas_tested_twice"  -> multiMarker
      ),
      Seq(
        "UPDATE sas_marker_b SET k2 = 40 WHERE k = 'r'",
        "UPDATE sas_marker_b SET k2 = 99 WHERE k = 'r'",
        "INSERT INTO sas_marker_b VALUES ('s', 20, 1), ('t', 20, 2)",
        "DELETE FROM sas_marker_b WHERE k = 's'",
        "DELETE FROM sas_marker_b WHERE k = 't'",
        "DELETE FROM sas_marker_b WHERE k = 'r'"
      )
    )
  }

  itIntercept("keeps refusing a non-key NULL test without proven affected-key maintenance") {
    val (a, b) = inputs("sas_marker_intercept", "('a', 10, 'one')", "('r', 99, 1)")
    val query =
      s"SELECT x.k, x.v FROM $a x LEFT JOIN " +
        s"(SELECT DISTINCT k2 AS lookup_key, 1 AS matched FROM $b) d ON x.k2 = d.lookup_key " +
        "WHERE d.matched IS NULL"
    val error = intercept[AnalysisException](create("sas_marker_intercept_view", query))
    error.getMessage should include("tests a column that the LEFT JOIN")
  }

  it("maintains DISTINCT and GROUP BY over two anti-joins by recomputing each group a change reaches") {
    val (a, b) = inputs(
      "sas_two",
      "('a', 1, 'x'), ('a', 2, 'y'), ('b', 3, 'z'), ('c', 4, 'w'), ('d', NULL, 'n'), ('e', 5, 'q')",
      "('q', 9, 1)"
    )
    val absent =
      s"NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k) AND NOT EXISTS (SELECT 1 FROM $b z WHERE z.k2 = x.k2)"
    maintained(
      (a, b),
      Seq(
        "sas_two_distinct" -> s"SELECT DISTINCT x.k FROM $a x WHERE $absent",
        "sas_two_grouped"  -> s"SELECT x.k, COUNT(*) AS n FROM $a x WHERE $absent GROUP BY x.k"
      ),
      Seq(
        "INSERT INTO sas_two_b VALUES ('zz', 1, 1)",
        "INSERT INTO sas_two_b VALUES ('zz', 2, 1)",
        "UPDATE sas_two_b SET k2 = 3 WHERE k2 = 1",
        "INSERT INTO sas_two_b VALUES ('c', 7, 1)",
        "INSERT INTO sas_two_a VALUES ('f', 9, 'p'), ('g', 8, 'r')",
        "UPDATE sas_two_a SET k2 = 6 WHERE k = 'b'",
        "INSERT INTO sas_two_b VALUES (NULL, NULL, 1)",
        "INSERT INTO sas_two_a VALUES ('h', NULL, 's'), ('i', 2, 't')",
        "DELETE FROM sas_two_b WHERE k = 'zz'",
        "DELETE FROM sas_two_a WHERE k = 'a' AND k2 = 1",
        "UPDATE sas_two_b SET k2 = 5 WHERE k = 'q'",
        "DELETE FROM sas_two_b"
      )
    )
  }

  itCdf("maintains several row-level anti-joins against deduplicated lookups") {
    val (a, b) = inputs(
      "sas_multi_cdf",
      "('a', 1, 'x'), ('a', 2, 'y'), ('b', 3, 'z'), ('c', 4, 'w'), ('d', NULL, 'n'), ('e', 5, 'q')",
      "('q', 9, 1)"
    )
    val markerQuery =
      s"SELECT x.k, x.k2, x.v FROM $a x " +
        s"LEFT JOIN (SELECT DISTINCT k AS j FROM $b) y ON x.k = y.j " +
        s"LEFT JOIN (SELECT DISTINCT k2 AS c FROM $b) z ON x.k2 = z.c " +
        "WHERE y.j IS NULL AND z.c IS NULL"
    val existsQuery =
      s"SELECT x.k, x.k2, x.v FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k) " +
        s"AND NOT EXISTS (SELECT 1 FROM $b z WHERE z.k2 = x.k2)"
    maintained(
      (a, b),
      Seq("sas_multi_markers" -> markerQuery, "sas_multi_exists" -> existsQuery),
      Seq(
        "INSERT INTO sas_multi_cdf_b VALUES ('zz', 1, 1), ('zz', 1, 2)",
        "INSERT INTO sas_multi_cdf_b VALUES ('zz', 2, 1)",
        "UPDATE sas_multi_cdf_b SET k2 = 3 WHERE k2 = 1",
        "INSERT INTO sas_multi_cdf_b VALUES ('c', 7, 1)",
        "INSERT INTO sas_multi_cdf_a VALUES ('f', 9, 'p'), ('g', 8, 'r')",
        "UPDATE sas_multi_cdf_a SET k2 = 6 WHERE k = 'b'",
        "INSERT INTO sas_multi_cdf_b VALUES (NULL, NULL, 1)",
        "INSERT INTO sas_multi_cdf_a VALUES ('h', NULL, 's'), ('i', 2, 't')",
        "DELETE FROM sas_multi_cdf_b WHERE k = 'zz' AND k2 = 1",
        "DELETE FROM sas_multi_cdf_a WHERE k = 'a' AND k2 = 1",
        "UPDATE sas_multi_cdf_b SET k2 = 5 WHERE k = 'q'",
        "DELETE FROM sas_multi_cdf_b"
      )
    )
  }

  itIntercept("keeps refusing multiple row-level anti-joins without CDF maintenance") {
    val (a, b) = inputs("sas_multi_intercept", "('a', 1, 'x'), ('b', 2, 'y')", "('a', 1, 1)")
    val query =
      s"SELECT x.k, x.k2, x.v FROM $a x " +
        s"LEFT JOIN (SELECT DISTINCT k AS j FROM $b) y ON x.k = y.j " +
        s"LEFT JOIN (SELECT DISTINCT k2 AS c FROM $b) z ON x.k2 = z.c " +
        "WHERE y.j IS NULL AND z.c IS NULL"
    val error = intercept[AnalysisException](create("sas_multi_intercept_view", query))
    error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
    error.getMessage should include("openivm-spark/issues/383")
  }

  itIntercept("keeps refusing multiple NOT EXISTS anti-joins without CDF maintenance") {
    val (a, b) = inputs("sas_multi_exists_intercept", "('a', 1, 'x')", "('a', 1, 1)")
    val query =
      s"SELECT x.k FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE y.k = x.k) AND " +
        s"NOT EXISTS (SELECT 1 FROM $b z WHERE z.k2 = x.k2)"
    val error = intercept[AnalysisException](create("sas_multi_exists_intercept_view", query))
    error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
    error.getMessage should include("more than one anti-join or NOT IN")
  }

  it("refuses semi-joins it can't keep exact, naming the reason and a fix") {
    val (a, b) = inputs("sas_refused", "('a', 1, 'x')", "('a', 1, 1)")
    Seq(
      s"SELECT x.k FROM $a x WHERE EXISTS (SELECT 1 FROM $b y WHERE y.k2 > x.k2)" -> "which is not an equality",
      s"SELECT x.k FROM $a x LEFT ANTI JOIN $b y ON x.k = y.k OR x.k2 = y.k2"     -> "which is not an equality",
      s"SELECT x.k FROM $a x WHERE x.v = 'q' OR x.k IN (SELECT k FROM $b)"        -> "through OR, NOT or CASE",
      s"SELECT x.k FROM $a x JOIN $b y ON x.k = y.k WHERE EXISTS (SELECT 1 FROM $b z WHERE z.k = x.k AND z.w = y.w)" ->
        "while it can filter only one table",
      s"SELECT x.v FROM $a x WHERE (x.k, x.k2) NOT IN (SELECT k, k2 FROM $b)" -> "openivm-spark/issues/423",
      s"SELECT x.k FROM $a x WHERE CAST(x.k2 AS DOUBLE) IN (SELECT CAST(w AS BIGINT) FROM $b)" ->
        "which can make two of them equal",
      s"SELECT x.k FROM $a x LEFT ANTI JOIN $b y ON x.k2 <=> y.k" -> "matches NULL to NULL with <=>",
      s"SELECT x.k FROM $a x WHERE x.k NOT IN (SELECT y.k FROM $b y WHERE y.k2 = x.k2)" ->
        "so each correlation's NULLs decide its result",
      s"SELECT x.* FROM $a x LEFT ANTI JOIN $b y ON x.k IS NOT DISTINCT FROM y.k" -> "matches NULL to NULL with <=>"
    ).foreach { case (query, reason) =>
      withClue(query) {
        val error = intercept[AnalysisException](create("sas_refused_view", query))
        error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
        error.getMessage should include(reason)
        error.getMessage should include("or use REFRESH POLICY AUTO or FULL")
        MvCatalog.lookupReadOnly(spark, TableIdentifier("sas_refused_view")) shouldBe None
        val explained =
          sql(s"EXPLAIN CREATE MATERIALIZED VIEW sas_refused_view REFRESH POLICY INCREMENTAL STRICT AS $query")
            .head()
            .getString(1)
        explained should include(reason)
      }
    }
    // Spark 3.5 casts the value to STRING and Spark 4.1 the subquery's column to BIGINT.
    val cast  = s"SELECT x.k FROM $a x WHERE x.k2 IN (SELECT k FROM $b)"
    val error = intercept[AnalysisException](create("sas_refused_view", cast))
    error.getMessage should (include("through an implicit cast") or include("which can make two of them equal"))
  }
}

class SemiJoinStrictSpec    extends SemiJoinStrictScenarios with InterceptMode
class SemiJoinStrictCdfSpec extends SemiJoinStrictScenarios with CdfMode
class AntiJoinStrictSpec    extends AntiJoinStrictScenarios with InterceptMode
class AntiJoinStrictCdfSpec extends AntiJoinStrictScenarios with CdfMode {
  it("removes duplicate projected rows when a right coordinate becomes a wildcard") {
    sql("CREATE TABLE sas_wild_l (a STRING, b INT, payload STRING) USING DELTA")
    sql("CREATE TABLE sas_wild_r (i STRING, j INT, w INT) USING DELTA")
    sql(
      """INSERT INTO sas_wild_l VALUES ('a',NULL,'blocked'),('a',1,'same-owner-untouched'),
        |('a',4,'same-owner-other'),('b',NULL,'duplicate'),('b',NULL,'duplicate'),
        |(NULL,2,'null-left'),(NULL,NULL,'all-null'),('z',9,'untouched')""".stripMargin
    )
    sql("INSERT INTO sas_wild_r VALUES ('a',2,1),('a',2,2)")
    val query =
      """SELECT x.a AS owner,x.payload AS p FROM sas_wild_l x
        |WHERE (x.a,x.b) NOT IN (SELECT y.i AS m,y.j AS n FROM sas_wild_r y)""".stripMargin
    val view = "sas_wild_projected"
    create(view, query)
    assertMvCorrect(view, query)
    Seq("DELETE FROM sas_wild_r WHERE w=1", "UPDATE sas_wild_r SET i=NULL WHERE w=2").foreach { change =>
      sql(change)
      val result = refresh(view)
      withClue(s"after $change ($result): ") {
        incremental should contain(result)
        assertMvCorrect(view, query)
      }
    }
    val before = mvDataVersion(view)
    sql("UPDATE sas_wild_r SET j=4 WHERE w=2")
    incremental should contain(refresh(view))
    assertMvCorrect(view, query)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1L)
      .option("endingVersion", mvDataVersion(view))
      .load(mvDataLocation(view))
      .selectExpr("owner", "p", "_change_type")
    val expected = spark.sql(
      """SELECT * FROM VALUES ('a','same-owner-other','delete'),(CAST(NULL AS STRING),'null-left','insert')
        |AS cd(owner,p,_change_type)""".stripMargin
    )
    changes.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(changes).count() shouldBe 0L
  }

  it("repairs nullable NOT IN tuples by coordinate without losing duplicate left rows") {
    val (a, b) = inputs(
      "sas_tuple",
      "('a',NULL,'p'),('b',NULL,'q'),('b',NULL,'q'),(NULL,2,'n'),('z',9,'keep')",
      "('a',1,1),('a',1,2)"
    )
    val query = s"SELECT k,k2,v FROM $a WHERE (k,k2) NOT IN (SELECT k,k2 FROM $b)"
    maintained(
      (a, b),
      Seq("sas_tuple_mv" -> query, "sas_tuple_owner" -> query.replace("SELECT k,k2,v", "SELECT k AS owner")),
      Seq(
        "DELETE FROM sas_tuple_b WHERE w = 1",
        "UPDATE sas_tuple_b SET k = NULL WHERE w = 2",
        "INSERT INTO sas_tuple_a VALUES ('c',2,'new')",
        "UPDATE sas_tuple_a SET k2 = 1 WHERE k = 'c'",
        "INSERT INTO sas_tuple_b VALUES (NULL,NULL,3)",
        "DELETE FROM sas_tuple_b",
        "INSERT INTO sas_tuple_b VALUES ('a',NULL,4)"
      )
    )
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", mvDataVersion("sas_tuple_mv"))
      .load(mvDataLocation("sas_tuple_mv"))
    feed.where("k = 'z'").count() shouldBe 0L
  }
}
