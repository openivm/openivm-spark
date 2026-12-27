package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** INCREMENTAL STRICT views that join a DISTINCT lookup, the deduplicated subquery a semi-join is also maintained as.
  * A change to the lookup's duplicates moves the view only when a value gains its first row or loses its last.
  */
abstract class DistinctLookupMembershipScenarios extends IvmParitySpecBase("distinct-lookup-membership") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def strategy(view: String): String =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshTypeName).getOrElse(fail(s"$view is missing"))

  private def refreshType(view: String): Int =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshType).getOrElse(fail(s"$view is missing"))

  /** Tables `<prefix>_a (k, k2, v)` and `<prefix>_b (k, k2, w, big, s)`. */
  private def tables(prefix: String, a: String, b: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_a (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_b (k STRING, k2 INT, w INT, big BIGINT, s STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_a VALUES $a")
    sql(s"INSERT INTO ${prefix}_b VALUES $b")
  }

  /** Creates each view, then applies each change and refreshes `inputs` and the views in order: every view refresh
    * stays incremental and leaves the view equal to its query. A step reports every view it leaves wrong.
    */
  private def maintained(views: Seq[(String, String)], changes: Seq[Seq[String]], inputs: Seq[String] = Nil): Unit = {
    views.foreach { case (view, query) =>
      create(view, query)
      refreshType(view) shouldBe RefreshTypeCode.AggregateGroup
      assertMvCorrect(view, query)
    }
    changes.foreach { change =>
      change.foreach(sql)
      inputs.foreach(input => incremental should contain(refresh(input)))
      val wrong = views.flatMap { case (view, query) =>
        val outcome = refresh(view)
        if (!incremental(outcome)) Some(s"$view refreshed $outcome")
        else Try(assertMvCorrect(view, query)).failed.toOption.map(e => s"$view: ${e.getMessage}")
      }
      withClue(s"after ${change.mkString("; ")}: ")(wrong shouldBe empty)
    }
  }

  it("keeps a lookup value while any duplicate holds it, and drops it with the last") {
    tables(
      "dlm_dup",
      "('a', 1, 'x'), ('b', 2, 'y'), ('b', 3, 'p'), ('c', 3, 'z'), ('d', 4, 'w'), ('e', 2, 'q')",
      "('x', 2, 1, 2, 'x'), ('y', 2, 2, 2, 'y'), ('z', 3, 3, 3, 'z'), ('q', 5, 4, 5, 'q')"
    )
    maintained(
      Seq(
        "dlm_dup_view" ->
          "SELECT DISTINCT x.k FROM dlm_dup_a x JOIN (SELECT DISTINCT k2 AS s0 FROM dlm_dup_b) s ON x.k2 = s.s0"
      ),
      Seq(
        Seq("DELETE FROM dlm_dup_b WHERE w = 1"),
        Seq("DELETE FROM dlm_dup_b WHERE k2 = 2"),
        Seq("INSERT INTO dlm_dup_b VALUES ('r', 2, 5, 2, 'r'), ('s', 2, 6, 2, 's')"),
        Seq("UPDATE dlm_dup_b SET k2 = 4 WHERE w = 5"),
        Seq("UPDATE dlm_dup_b SET k2 = 3 WHERE k2 = 4"),
        Seq("INSERT INTO dlm_dup_a VALUES ('f', 3, 'n'), ('g', 2, 'm')", "DELETE FROM dlm_dup_b WHERE w = 3"),
        Seq("DELETE FROM dlm_dup_a WHERE k = 'b'", "DELETE FROM dlm_dup_b WHERE k2 = 2")
      )
    )
  }

  it("maintains a lookup however the join computes its key") {
    tables(
      "dlm_key",
      "('a', 2, '2'), ('b', 3, '3'), ('c', 7, NULL), ('d', 8, '8')",
      "('p', 2, 1, 2, '2'), ('q', 2, 2, 2, '2'), ('r', 3, 3, 3, '3'), ('t', 3, 4, 3, '3'), ('u', 8, 5, 8, '8')"
    )
    def lookup(column: String) = s"(SELECT DISTINCT $column AS s0 FROM dlm_key_b) s"
    maintained(
      Seq(
        "dlm_key_cast"  -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("big")} ON CAST(x.k2 AS BIGINT) = s.s0",
        "dlm_key_widen" -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("big")} ON x.k2 = s.s0",
        "dlm_key_string" -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("s")} ON CAST(x.k2 AS STRING) = s.s0",
        "dlm_key_upper"  -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("s")} ON upper(x.v) = s.s0",
        "dlm_key_concat" -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("s")} ON concat(x.k2, '') = s.s0",
        "dlm_key_vint"   -> s"SELECT DISTINCT x.k FROM dlm_key_a x JOIN ${lookup("k2")} ON CAST(x.v AS INT) = s.s0",
        "dlm_key_self" -> s"SELECT DISTINCT x.k2 FROM dlm_key_a x JOIN ${lookup("big")} ON CAST(x.k2 AS BIGINT) = s.s0"
      ),
      Seq(
        Seq("DELETE FROM dlm_key_b WHERE w = 1"),
        Seq("UPDATE dlm_key_b SET k2 = 3, big = 3, s = '3' WHERE w = 2"),
        Seq("INSERT INTO dlm_key_b VALUES ('v', 2, 6, 2, '2'), ('w', 2, 7, 2, '2')"),
        Seq("DELETE FROM dlm_key_b WHERE k2 = 3")
      )
    )
  }

  it("maintains a lookup that reads a materialized view") {
    tables(
      "dlm_mv",
      "('a', 2, '2'), ('b', 3, 'y'), ('c', 8, '8')",
      "('p', 2, 1, 2, '2'), ('q', 2, 2, 2, '2'), ('r', 3, 3, 3, 'y'), ('t', 8, 4, 8, '8')"
    )
    create("dlm_mv_b_mv", "SELECT * FROM dlm_mv_b")
    def lookup(column: String) = s"(SELECT DISTINCT $column AS s0 FROM dlm_mv_b_mv) s"
    maintained(
      Seq(
        "dlm_mv_plain" -> s"SELECT DISTINCT x.k FROM dlm_mv_a x JOIN ${lookup("k2")} ON x.k2 = s.s0",
        "dlm_mv_cast"  -> s"SELECT DISTINCT x.k FROM dlm_mv_a x JOIN ${lookup("big")} ON CAST(x.k2 AS BIGINT) = s.s0"
      ),
      Seq(
        Seq("DELETE FROM dlm_mv_b WHERE w = 1"),
        Seq("DELETE FROM dlm_mv_b WHERE k2 = 2"),
        Seq("INSERT INTO dlm_mv_b VALUES ('v', 3, 5, 3, 'y'), ('w', 2, 6, 2, '2')"),
        Seq("UPDATE dlm_mv_b SET k2 = 8, big = 8 WHERE w = 3"),
        Seq("DELETE FROM dlm_mv_b WHERE k2 = 8")
      ),
      Seq("dlm_mv_b_mv")
    )
  }

  it("maintains IN over a duplicated subquery under DISTINCT") {
    tables(
      "dlm_in",
      "('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z'), ('d', 2, 'w')",
      "('x', 2, 1, 2, 'x'), ('y', 2, 2, 2, 'y'), ('z', 3, 3, 3, 'z')"
    )
    maintained(
      Seq("dlm_in_view" -> "SELECT DISTINCT x.k FROM dlm_in_a x WHERE x.k2 IN (SELECT k2 FROM dlm_in_b)"),
      Seq(
        Seq("DELETE FROM dlm_in_b WHERE w = 1"),
        Seq("DELETE FROM dlm_in_b WHERE k2 = 2"),
        Seq("INSERT INTO dlm_in_b VALUES ('p', 1, 4, 1, 'p'), ('q', 1, 5, 1, 'q')"),
        Seq("UPDATE dlm_in_b SET k2 = 2 WHERE w = 4")
      )
    )
  }

  it("keeps aggregates, rows and plain joins over the same inputs exact") {
    tables(
      "dlm_ctl",
      "('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z'), ('d', 2, 'w')",
      "('x', 2, 1, 2, 'x'), ('y', 2, 2, 2, 'y'), ('z', 3, 3, 3, 'z')"
    )
    val lookup = "JOIN (SELECT DISTINCT k2 AS s0 FROM dlm_ctl_b) s ON x.k2 = s.s0"
    val views = Seq(
      "dlm_ctl_count" -> s"SELECT x.k, COUNT(*) AS n FROM dlm_ctl_a x $lookup GROUP BY x.k",
      "dlm_ctl_sum"   -> s"SELECT x.k, SUM(x.k2) AS n FROM dlm_ctl_a x $lookup GROUP BY x.k",
      "dlm_ctl_rows"  -> s"SELECT x.k, x.k2 FROM dlm_ctl_a x $lookup",
      "dlm_ctl_join"  -> "SELECT DISTINCT x.k FROM dlm_ctl_a x JOIN dlm_ctl_b y ON x.k2 = y.k2"
    )
    views.foreach { case (view, query) =>
      create(view, query)
      strategy(view) should not be RefreshTypeCode.FullRefreshName
    }
    Seq(
      "DELETE FROM dlm_ctl_b WHERE w = 1",
      "DELETE FROM dlm_ctl_b WHERE k2 = 2",
      "INSERT INTO dlm_ctl_b VALUES ('p', 2, 4, 2, 'p'), ('q', 2, 5, 2, 'q')",
      "UPDATE dlm_ctl_b SET k2 = 1 WHERE w = 4"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          incremental should contain(refresh(view))
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it(
    "refuses a lookup over a join, a union or another DISTINCT, and recomputes it under AUTO when the lookup changes"
  ) {
    tables("dlm_join", "('a', 2, 'x'), ('b', 3, 'y')", "('x', 2, 1, 2, 'x'), ('y', 2, 2, 2, 'y'), ('z', 3, 3, 3, 'z')")
    sql("CREATE TABLE dlm_join_c (k STRING, n INT) USING DELTA")
    sql("INSERT INTO dlm_join_c VALUES ('x', 1), ('y', 1), ('z', 1)")
    def over(lookup: String) = s"SELECT DISTINCT x.k FROM dlm_join_a x JOIN ($lookup) s ON x.k2 = s.s0"
    val views = Seq(
      "dlm_join_view" -> over("SELECT DISTINCT y.k2 AS s0 FROM dlm_join_b y JOIN dlm_join_c z ON y.k = z.k"),
      "dlm_join_union" ->
        over("SELECT DISTINCT k2 AS s0 FROM (SELECT k2 FROM dlm_join_b UNION ALL SELECT n AS k2 FROM dlm_join_c) u"),
      "dlm_join_nested" -> over("SELECT DISTINCT k2 AS s0 FROM (SELECT DISTINCT k, k2 FROM dlm_join_b) d")
    )
    views.foreach { case (view, query) =>
      val error = intercept[AnalysisException](create(view, query))
      withClue(s"$view: ") {
        error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
        error.getMessage should include("deduplicated_lookup_count")
      }
      create(view, query, "AUTO")
      refreshType(view) shouldBe RefreshTypeCode.AggregateGroup
    }
    val changes = Seq(
      "INSERT INTO dlm_join_a VALUES ('c', 2, 'w'), ('d', 1, 'v')",
      "DELETE FROM dlm_join_b WHERE w = 1",
      "DELETE FROM dlm_join_c WHERE k = 'y'",
      "DELETE FROM dlm_join_b WHERE k2 = 2"
    )
    changes.foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        val outcome = refresh(view)
        withClue(s"$view after $change: ") {
          // A change to the outer table alone leaves every lookup as it was, so the refresh stays incremental.
          if (change.contains("dlm_join_a")) incremental should contain(outcome)
          assertMvCorrect(view, query)
        }
      }
    }
  }
}
