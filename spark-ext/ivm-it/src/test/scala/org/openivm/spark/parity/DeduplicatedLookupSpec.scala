package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

/** Views over joins to deduplicated lookups. The refresh counts the membership of a DISTINCT lookup that reads one
  * table or view row by row (#444), so a count over a join to it stays incremental under INCREMENTAL STRICT, and
  * ADVANCE SOURCE VERSIONS maintains it at the new versions. An anti-join that compares a column its lookup computes
  * misses rows (#443): AUTO recomputes it after its lookup changes, and INCREMENTAL STRICT refuses it at EXPLAIN and
  * CREATE in intercept mode and keeps it exact in CDF mode. ADVANCE SOURCE VERSIONS refuses a change to a pinned lookup
  * that a refresh would recompute.
  */
abstract class DeduplicatedLookupScenarios extends SemiAntiStrictScenarios("deduplicated-lookup") {
  self: IvmParityMode =>

  private val facts = "('a', 1, 'p'), ('b', 2, 'q'), ('c', 3, 'r'), ('d', 9, 's'), ('e', 7, '9')"
  private val codes = "('x', 2, 1), ('y', 2, 2), ('2', 9, 3), ('2', 8, 4), ('a', 7, 5)"

  /** Tables `<prefix>_a (k, k2, v)` of facts and `<prefix>_b (k, k2, w)` of codes that repeat the keys 2 and '2'. */
  private def tables(prefix: String): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_a (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_b (k STRING, k2 INT, w INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_a VALUES $facts")
    sql(s"INSERT INTO ${prefix}_b VALUES $codes")
    (s"${prefix}_a", s"${prefix}_b")
  }

  /** Deletes one and then the other row of a repeated key, restores them, changes the facts alone, deletes every row
    * of the repeated keys at once and adds a new repeated key.
    */
  private def changes(prefix: String): Seq[String] = Seq(
    s"DELETE FROM ${prefix}_b WHERE k = 'x'",
    s"DELETE FROM ${prefix}_b WHERE k = '2' AND k2 = 9",
    s"DELETE FROM ${prefix}_b WHERE k2 = 2",
    s"INSERT INTO ${prefix}_b VALUES ('x', 2, 1), ('y', 2, 2), ('2', 9, 3)",
    s"UPDATE ${prefix}_a SET k2 = 2 WHERE k = 'c'",
    s"DELETE FROM ${prefix}_b WHERE k2 = 2 OR k = '2'",
    s"INSERT INTO ${prefix}_b VALUES ('z', 2, 9), ('w', 2, 8)"
  )

  private def refused(view: String, query: String, reason: String, named: String): Unit = {
    val error = intercept[AnalysisException](create(view, query))
    error.getMessage should include(reason)
    error.getMessage should include(named)
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe None
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getString(1) should include(reason)
  }

  /** Applies each change, refreshes `inputs` and then each view, and checks each view against its query. Its refresh
    * stays incremental unless `recomputes` accepts the view and the change.
    */
  private def refreshed(
      views: Seq[(String, String)],
      changes: Seq[String],
      inputs: Seq[String] = Nil,
      recomputes: (String, String) => Boolean = (_, _) => false
  ): Unit =
    changes.foreach { change =>
      sql(change)
      inputs.foreach(refresh)
      views.foreach { case (view, query) =>
        val outcome = refresh(view)
        withClue(s"$view after $change: ") {
          if (!recomputes(view, change)) incremental should contain(outcome)
          assertMvCorrect(view, query)
        }
      }
    }

  it("maintains SELECT DISTINCT over a join to a DISTINCT lookup under INCREMENTAL STRICT") {
    val (a, b) = tables("dlk_count")
    val views = Seq(
      "dlk_count_plain" -> s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s ON x.k2 = s.s0",
      "dlk_count_cast" ->
        s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k AS s0 FROM $b) s ON CAST(x.k2 AS STRING) = s.s0",
      "dlk_count_arith" ->
        s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s ON x.k2 + 1 = s.s0 + 1",
      "dlk_count_case" ->
        (s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s " +
          "ON CASE WHEN x.k2 > 0 THEN x.k2 ELSE 0 END = s.s0"),
      "dlk_count_in" -> s"SELECT DISTINCT x.k FROM $a x WHERE x.k2 IN (SELECT k2 FROM $b)",
      "dlk_count_exists" ->
        s"SELECT DISTINCT x.k FROM $a x WHERE EXISTS (SELECT 1 FROM $b y WHERE y.k = CAST(x.k2 AS STRING))"
    )
    val twins = views.map { case (view, query) => s"${view}_auto" -> query }
    views.foreach { case (view, query) => create(view, query) }
    twins.foreach { case (view, query) => create(view, query, "AUTO") }
    (views ++ twins).foreach { case (view, _) => strategy(view) shouldBe "AGGREGATE_GROUP" }
    refreshed(views ++ twins, changes("dlk_count"))
    sql("ALTER MATERIALIZED VIEW dlk_count_plain_auto SET REFRESH POLICY INCREMENTAL STRICT")
    refreshed(twins.take(1), Seq(s"DELETE FROM $b WHERE k = 'z'", s"DELETE FROM $b WHERE k = 'w'"))
  }

  it("keeps the views over DISTINCT lookups it maintains exactly incremental under INCREMENTAL STRICT") {
    val (a, b) = tables("dlk_exact")
    // The remedy the refusal names: the lookup deduplicated in a materialized view of its own.
    create("dlk_exact_lookup", s"SELECT DISTINCT k2 FROM $b")
    val views = Seq(
      "dlk_exact_viewed" -> s"SELECT DISTINCT x.k FROM $a x JOIN dlk_exact_lookup s ON x.k2 = s.k2",
      "dlk_exact_grouped" ->
        s"SELECT x.k, COUNT(*) AS n FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s ON x.k2 = s.s0 GROUP BY x.k",
      "dlk_exact_rows"  -> s"SELECT x.k, x.k2 FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s ON x.k2 = s.s0",
      "dlk_exact_plain" -> s"SELECT DISTINCT x.k FROM $a x JOIN $b y ON x.k2 = y.k2",
      // A ranking recomputes the partitions the changes reach from the current rows.
      "dlk_exact_ranked" ->
        (s"WITH reach AS (SELECT DISTINCT x.k, s.s0 FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s " +
          "ON x.k2 = s.s0) SELECT k, s0, ROW_NUMBER() OVER (PARTITION BY k ORDER BY s0) AS rn FROM reach")
    )
    views.foreach { case (view, query) =>
      create(view, query)
      strategy(view) should not be RefreshTypeCode.FullRefreshName
    }
    strategy("dlk_exact_ranked") shouldBe "WINDOW_PARTITION"
    refreshed(views, changes("dlk_exact"), inputs = Seq("dlk_exact_lookup"))
  }

  it("keeps SELECT DISTINCT over materialized views joined to their DISTINCT rows incremental") {
    val (a, b) = inputs("dlk_viewed", facts, codes)
    val views = Seq(
      "dlk_viewed_join" -> s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b) s ON x.k2 = s.s0",
      "dlk_viewed_in"   -> s"SELECT DISTINCT x.k FROM $a x WHERE x.k2 IN (SELECT k2 FROM $b)",
      "dlk_viewed_cast" ->
        s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k AS s0 FROM $b) s ON CAST(x.k2 AS STRING) = s.s0"
    )
    val twins = views.map { case (view, query) => s"${view}_auto" -> query }
    views.foreach { case (view, query) => create(view, query) }
    twins.foreach { case (view, query) => create(view, query, "AUTO") }
    refreshed(views ++ twins, changes("dlk_viewed"), inputs = Seq(a, b))
  }

  it("recomputes an anti-join that compares a column its lookup computes, refusing it in intercept mode only") {
    val (a, b) = tables("dlk_computed")
    create("dlk_computed_lower", s"SELECT lower(k) AS lk, k2, w FROM $b")
    val views = Seq(
      "dlk_computed_exists" ->
        s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE lower(y.k) = x.k)",
      "dlk_computed_cast" ->
        s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b y WHERE CAST(y.k2 AS STRING) = x.v)",
      "dlk_computed_join" ->
        (s"SELECT x.* FROM $a x LEFT JOIN (SELECT DISTINCT CAST(k2 AS STRING) AS k0 FROM $b) z ON x.v = z.k0 " +
          "WHERE z.k0 IS NULL")
    )
    // The remedy the refusal names: the computed column read from a materialized view.
    val viewed = Seq(
      "dlk_computed_viewed" ->
        s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM dlk_computed_lower y WHERE y.lk = x.k)"
    )
    val changes = Seq(
      s"INSERT INTO $b VALUES ('B', 1, 1), ('9', 9, 9)",
      s"DELETE FROM $b WHERE k = 'B'",
      s"UPDATE $b SET k = 'C' WHERE k = 'x'",
      s"INSERT INTO $a VALUES ('f', 9, '2'), ('c', 4, 'w')",
      s"DELETE FROM $b WHERE k2 = 9",
      // 'c' collides with 'C' under lower(), and 'C' shares its k2 with 'y'.
      s"INSERT INTO $b VALUES ('c', 3, 6)",
      s"DELETE FROM $b WHERE k = 'C'",
      s"DELETE FROM $b WHERE lower(k) = 'c'"
    )
    viewed.foreach { case (view, query) => create(view, query) }
    if (modeLabel == "cdf") {
      // INCREMENTAL STRICT stays incremental in CDF mode, and AUTO recomputes after the lookup changes.
      val auto = views.map { case (view, query) => s"${view}_auto" -> query }
      views.foreach { case (view, query) => create(view, query) }
      auto.foreach { case (view, query) => create(view, query, "AUTO") }
      refreshed(
        views ++ auto ++ viewed,
        changes,
        inputs = Seq("dlk_computed_lower"),
        recomputes = (view, change) => auto.exists(_._1 == view) && change.contains(b)
      )
    } else {
      Seq("lower(k)", "CAST(k2 AS STRING)", "CAST(k2 AS STRING)").zip(views).foreach { case (column, (view, query)) =>
        refused(s"${view}_strict", query, "computed_lookup_null_test", s"the distinct values of $column from `$b`")
        create(view, query, "AUTO")
      }
      val auto = views.map(_._1).toSet
      refreshed(
        views ++ viewed,
        changes,
        inputs = Seq("dlk_computed_lower"),
        recomputes = (view, change) => auto(view) && change.contains(b)
      )
    }
  }

  it("refuses ADVANCE SOURCE VERSIONS that changes a pinned lookup a refresh would recompute") {
    val (a, b)                       = tables("dlk_pinned")
    def version(table: String): Long = sql(s"DESCRIBE HISTORY $table").selectExpr("max(version)").head().getLong(0)
    val (a0, b0)                     = (version(a), version(b))
    val grouped = (v: Long) =>
      s"SELECT x.* FROM $a x LEFT JOIN (SELECT DISTINCT k AS s0, k2 AS s1 FROM $b VERSION AS OF $v) s " +
        "ON x.k = s.s0 AND x.k2 = s.s1 WHERE s.s0 IS NULL"
    val computed = (v: Long) =>
      s"SELECT x.* FROM $a x LEFT JOIN (SELECT DISTINCT CAST(k2 AS STRING) AS s0 FROM $b VERSION AS OF $v) s " +
        "ON x.v = s.s0 WHERE s.s0 IS NULL"
    val excluded = (v: Long) =>
      s"SELECT x.* FROM $a x WHERE NOT EXISTS (SELECT 1 FROM $b VERSION AS OF $v y WHERE CAST(y.k2 AS STRING) = x.v)"
    // A refresh can't count the membership of a DISTINCT over another DISTINCT.
    val nested = (v: Long) =>
      s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM (SELECT DISTINCT k, k2 FROM $b " +
        s"VERSION AS OF $v) d) s ON x.k2 = s.s0"
    val counted = (v: Long) =>
      s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k2 AS s0 FROM $b VERSION AS OF $v) s ON x.k2 = s.s0"
    val views = (if (modeLabel == "cdf")
                   Seq(("dlk_pinned_excluded", "INCREMENTAL STRICT", "computed_lookup_null_test", excluded))
                 else Nil) ++ Seq(
      ("dlk_pinned_count", "AUTO", "deduplicated_lookup_count", nested),
      ("dlk_pinned_grouped", "AUTO", "grouped_lookup_null_test", grouped),
      ("dlk_pinned_grouped_strict", "INCREMENTAL STRICT", "grouped_lookup_null_test", grouped),
      ("dlk_pinned_computed", "AUTO", "computed_lookup_null_test", computed)
    )
    val factsAt = (v: Long) =>
      s"SELECT DISTINCT x.k FROM $a VERSION AS OF $v x JOIN (SELECT DISTINCT k2 AS s0 FROM $b VERSION AS OF $b0) s " +
        "ON x.k2 = s.s0"
    views.foreach { case (view, policy, _, query) => create(view, query(b0), policy) }
    create("dlk_pinned_counted", counted(b0))
    create("dlk_pinned_facts", factsAt(a0), "AUTO")
    Seq(s"DELETE FROM $b WHERE k = 'x'", s"DELETE FROM $b WHERE k2 = 9", s"INSERT INTO $b VALUES ('a', 1, 6)")
      .foreach(sql)
    val b1 = version(b)
    // The refresh counts the membership of a DISTINCT over one table, so the advance maintains it at the new version.
    sql(s"ALTER MATERIALIZED VIEW dlk_pinned_counted ADVANCE SOURCE VERSIONS ($b = $b1)")
    assertMvCorrect("dlk_pinned_counted", counted(b1))
    views.foreach { case (view, policy, reason, query) =>
      withClue(s"$view: ") {
        val error = intercept[AnalysisException](
          sql(s"ALTER MATERIALIZED VIEW $view ADVANCE SOURCE VERSIONS ($b = $b1)")
        )
        error.getMessage should include("ADVANCE_SOURCE_VERSIONS_NOT_INCREMENTALIZABLE")
        error.getMessage should include(reason)
        assertMvCorrect(view, query(b0))
        sql(s"DROP MATERIALIZED VIEW $view")
        create(view, query(b1), policy)
        assertMvCorrect(view, query(b1))
      }
    }
    Seq(s"DELETE FROM $a WHERE k = 'b'", s"INSERT INTO $a VALUES ('f', 8, 't')").foreach(sql)
    val a1 = version(a)
    sql(s"ALTER MATERIALIZED VIEW dlk_pinned_facts ADVANCE SOURCE VERSIONS ($a = $a1, $b = $b0)")
    assertMvCorrect("dlk_pinned_facts", factsAt(a1))
  }

  it("keeps anti-joins on a computed lookup key exact as rows sharing a key come and go") {
    sql("CREATE TABLE dlk_dup_f (k STRING, s STRING) USING DELTA")
    sql("CREATE TABLE dlk_dup_c (k STRING, n INT) USING DELTA")
    sql("INSERT INTO dlk_dup_f VALUES ('a', '1'), ('b', '2'), ('c', '3'), ('d', '4')")
    sql("INSERT INTO dlk_dup_c VALUES ('A', 1), ('b', 2), ('x', 2)")
    val views = Seq(
      "dlk_dup_lower" ->
        "SELECT x.* FROM dlk_dup_f x WHERE NOT EXISTS (SELECT 1 FROM dlk_dup_c y WHERE lower(y.k) = x.k)",
      "dlk_dup_cast" ->
        "SELECT x.* FROM dlk_dup_f x WHERE NOT EXISTS (SELECT 1 FROM dlk_dup_c y WHERE CAST(y.n AS STRING) = x.s)"
    )
    // INCREMENTAL STRICT refuses these in intercept mode; in CDF mode it refreshes them beside AUTO.
    val twins = views.flatMap { case (view, query) =>
      Seq((s"${view}_auto", query, "AUTO")) ++
        (if (modeLabel == "cdf") Seq((s"${view}_strict", query, "INCREMENTAL STRICT")) else Nil)
    }
    twins.foreach { case (view, query, policy) => create(view, query, policy) }
    refreshed(
      twins.map { case (view, query, _) => view -> query },
      Seq(
        "INSERT INTO dlk_dup_c VALUES ('C', 4)",
        "INSERT INTO dlk_dup_c VALUES ('c', 4)",
        "DELETE FROM dlk_dup_c WHERE k = 'C'",
        "DELETE FROM dlk_dup_c WHERE k = 'c'",
        "UPDATE dlk_dup_c SET k = 'D' WHERE k = 'x'",
        "INSERT INTO dlk_dup_f VALUES ('e', '6'), ('a', '7')",
        "INSERT INTO dlk_dup_c VALUES ('a', 2)",
        "DELETE FROM dlk_dup_c WHERE lower(k) = 'a'"
      ),
      recomputes = (view, change) => view.endsWith("_auto") && change.contains("dlk_dup_c")
    )
  }
}

class DeduplicatedLookupCdfSpec extends DeduplicatedLookupScenarios with CdfMode
class DeduplicatedLookupSpec    extends DeduplicatedLookupScenarios with InterceptMode
