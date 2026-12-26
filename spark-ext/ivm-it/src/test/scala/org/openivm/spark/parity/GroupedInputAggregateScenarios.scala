package org.openivm.spark.parity

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** Views that aggregate the groups of another aggregate, such as a COUNT(*) over a grouped subquery (#495). A change
  * that touches a group without adding or removing it leaves the number of groups as it was.
  */
abstract class GroupedInputAggregateScenarios extends IvmParitySpecBase("grouped-input-aggregate") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")

  private def create(view: String, query: String, policy: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def strategy(view: String): String =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshTypeName).getOrElse(fail(s"$view is missing"))

  /** `<prefix>_src (id, g, k, i)`: groups x and y of one row, z of two, and w of one. */
  private def source(prefix: String): String = {
    val src = s"${prefix}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, k INT, i INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'x', 1, 1), (2, 'y', 1, 3), (3, 'z', 2, 5), (4, 'z', 2, 2), (5, 'w', 3, 4)")
    src
  }

  /** A row inserted into a group and one into a new group; a value changed in place and a row moved between groups; a
    * whole group deleted and one row of another.
    */
  private def changes(src: String): Seq[Seq[String]] = Seq(
    Seq(s"INSERT INTO $src VALUES (6, 'x', 1, 7), (7, 'v', 4, 2)"),
    Seq(s"UPDATE $src SET i = i + 10 WHERE id = 2", s"UPDATE $src SET g = 'y' WHERE id = 4"),
    Seq(s"DELETE FROM $src WHERE g = 'w'", s"DELETE FROM $src WHERE id = 6")
  )

  /** Creates each view under AUTO and INCREMENTAL STRICT, then applies each change: every refresh stays incremental and
    * leaves every view equal to its query. A step reports every view it leaves wrong. A view refreshes as SIMPLE_AGGREGATE
    * unless `kinds` names another type for it.
    */
  private def maintained(views: Seq[(String, String)], src: String, kinds: Map[String, String] = Map.empty): Unit = {
    val created = views.flatMap { case (view, query) =>
      Seq("AUTO" -> view, "INCREMENTAL STRICT" -> s"${view}_s").map { case (policy, name) =>
        create(name, query, policy)
        strategy(name) shouldBe kinds.getOrElse(view, "SIMPLE_AGGREGATE")
        assertMvCorrect(name, query)
        name -> query
      }
    }
    changes(src).foreach { change =>
      change.foreach(sql)
      val wrong = created.flatMap { case (view, query) =>
        val outcome = refresh(view).getAs[String]("outcome")
        if (!incremental(outcome)) Some(s"$view refreshed $outcome")
        else Try(assertMvCorrect(view, query)).failed.toOption.map(e => s"$view: ${e.getMessage}")
      }
      withClue(s"after ${change.mkString("; ")}: ")(wrong shouldBe empty)
    }
  }

  /** INCREMENTAL STRICT refuses each view at CREATE, and under AUTO each refresh after a change recomputes the view,
    * which stays equal to its query.
    */
  private def recomputed(views: Seq[(String, String)], src: String): Unit = {
    views.foreach { case (view, query) =>
      intercept[AnalysisException](create(s"${view}_s", query, "INCREMENTAL STRICT")).getMessage should include(
        "nested_group_change"
      )
      create(view, query, "AUTO")
      assertMvCorrect(view, query)
    }
    changes(src).foreach { change =>
      change.foreach(sql)
      val wrong = views.flatMap { case (view, query) =>
        val row    = refresh(view)
        val reason = row.getAs[String]("reason")
        if (reason != "nested_group_change") Some(s"$view refreshed ${row.getAs[String]("outcome")} ($reason)")
        else Try(assertMvCorrect(view, query)).failed.toOption.map(e => s"$view: ${e.getMessage}")
      }
      withClue(s"after ${change.mkString("; ")}: ")(wrong shouldBe empty)
    }
  }

  it("counts the groups of a grouped subquery after inserts, moves and deletes") {
    val src   = source("gia_count")
    val inner = s"(SELECT g, SUM(i) AS u FROM $src GROUP BY g) s"
    maintained(
      Seq(
        "gia_count_sum"  -> s"SELECT COUNT(*) AS n FROM $inner",
        "gia_count_bare" -> s"SELECT COUNT(*) AS n FROM (SELECT g FROM $src GROUP BY g) s",
        "gia_count_both" -> s"SELECT SUM(u) AS su, COUNT(*) AS n, COUNT(u) AS cu FROM $inner"
      ),
      src
    )
  }

  it("counts the groups of a CTE grouped by two keys") {
    val src = source("gia_cte")
    maintained(
      Seq(
        "gia_cte_view" ->
          s"WITH h AS (SELECT g, k, SUM(i) AS u FROM $src GROUP BY g, k) SELECT COUNT(*) AS n, SUM(u) AS su FROM h"
      ),
      src
    )
  }

  it("keeps a count of groups exact beside an average of them or over a maximum of each") {
    val src = source("gia_mixed")
    maintained(
      Seq(
        "gia_mixed_avg" ->
          s"SELECT SUM(u) AS su, COUNT(*) AS n, AVG(u) AS au FROM (SELECT g, SUM(i) AS u FROM $src GROUP BY g) s",
        "gia_mixed_max" -> s"SELECT SUM(m) AS sm, COUNT(*) AS n FROM (SELECT g, MAX(i) AS m FROM $src GROUP BY g) s"
      ),
      src
    )
  }

  it("counts the groups a COUNT_IF selects, and those of a grouped subquery joined to a lookup") {
    val src = source("gia_more")
    sql("CREATE TABLE gia_more_dim (g STRING, label STRING) USING DELTA")
    sql("INSERT INTO gia_more_dim VALUES ('x', 'a'), ('y', 'b'), ('z', 'c'), ('v', 'd')")
    maintained(
      Seq(
        "gia_more_if" -> s"SELECT COUNT_IF(n > 1) AS over FROM (SELECT g, COUNT(*) AS n FROM $src GROUP BY g) s",
        "gia_more_join" ->
          (s"SELECT COUNT(*) AS n, COALESCE(SUM(s.u), 0) AS su, COUNT(d.label) AS labelled FROM (SELECT g, SUM(i) " +
            s"AS u FROM $src GROUP BY g) s LEFT JOIN gia_more_dim d ON s.g = d.g")
      ),
      src,
      Map("gia_more_join" -> "GROUP_RECOMPUTE")
    )
  }

  it("counts the rows of a DISTINCT and of a UNION DISTINCT") {
    val src = source("gia_set")
    sql("CREATE TABLE gia_set_other (g STRING) USING DELTA")
    sql("INSERT INTO gia_set_other VALUES ('x'), ('q')")
    maintained(
      Seq(
        "gia_set_distinct" -> s"SELECT COUNT(*) AS n FROM (SELECT DISTINCT g FROM $src) s",
        "gia_set_union" -> s"SELECT COUNT(*) AS n FROM (SELECT g FROM $src UNION SELECT DISTINCT g FROM gia_set_other) u"
      ),
      src,
      Map("gia_set_distinct" -> "GROUP_RECOMPUTE", "gia_set_union" -> "GROUP_RECOMPUTE")
    )
  }

  it("keeps a check over a count of grains and a COUNT_IF of scopes exact, and raises when a grain repeats") {
    val src = source("gia_check")
    val query =
      s"WITH grains AS (SELECT g, k, i, COUNT(*) AS row_count FROM $src GROUP BY g, k, i), " +
        "summary AS (SELECT COALESCE(SUM(row_count), 0) AS row_count, COUNT(*) AS grain_count FROM grains), " +
        "scopes AS (SELECT COUNT_IF(scope_rows > 2) AS over_cap FROM (SELECT COUNT(*) AS scope_rows " +
        s"FROM $src GROUP BY g, k) s) SELECT o.row_count, o.grain_count, s.over_cap, CASE WHEN o.row_count <> " +
        "o.grain_count OR s.over_cap > 0 THEN RAISE_ERROR('grain check refused') ELSE 'passed' END AS status " +
        "FROM summary o CROSS JOIN scopes s"
    val views = Seq("AUTO" -> "gia_check_view", "INCREMENTAL STRICT" -> "gia_check_view_s").map { case (policy, view) =>
      create(view, query, policy)
      strategy(view) shouldBe "GROUP_RECOMPUTE"
      assertMvCorrect(view, query)
      view
    }
    def exact(change: String): Unit = {
      sql(change)
      val wrong = views.flatMap { view =>
        val outcome = refresh(view).getAs[String]("outcome")
        if (!incremental(outcome)) Some(s"$view refreshed $outcome")
        else Try(assertMvCorrect(view, query)).failed.toOption.map(e => s"$view: ${e.getMessage}")
      }
      withClue(s"after $change: ")(wrong shouldBe empty)
    }
    exact(s"INSERT INTO $src VALUES (6, 'x', 1, 7), (7, 'v', 4, 2)")
    // A row that repeats a grain, and makes its scope hold three rows, fails the check as the query does.
    sql(s"INSERT INTO $src VALUES (8, 'z', 2, 5)")
    views.foreach { view =>
      val checked = Try { refresh(view); spark.table(view).collect() }
      withClue(s"$view after a repeated grain: ")(
        checked.failed.map(_.getMessage).getOrElse("") should include(
          "grain check refused"
        )
      )
    }
    exact(s"DELETE FROM $src WHERE id = 8")
  }

  it("recomputes, and INCREMENTAL STRICT refuses, a count of the groups a HAVING or a filter keeps") {
    val src = source("gia_kept")
    recomputed(
      Seq(
        "gia_kept_having" ->
          (s"SELECT COUNT(*) AS n, SUM(c) AS sc FROM (SELECT g, COUNT(*) AS c FROM $src GROUP BY g " +
            "HAVING COUNT(*) > 1) s"),
        "gia_kept_where" -> s"SELECT COUNT(*) AS n FROM (SELECT g, SUM(i) AS u FROM $src GROUP BY g) s WHERE u > 2"
      ),
      src
    )
  }

  it("recomputes, and INCREMENTAL STRICT refuses, a count over two levels of groups") {
    val src = source("gia_deep")
    recomputed(
      Seq(
        "gia_deep_view" ->
          (s"SELECT COUNT(*) AS n, SUM(t) AS st FROM (SELECT g, SUM(u) AS t FROM (SELECT g, k, SUM(i) AS u " +
            s"FROM $src GROUP BY g, k) a GROUP BY g) b")
      ),
      src
    )
  }

  it("recomputes, and INCREMENTAL STRICT refuses, a count of the groups of a union") {
    val src = source("gia_union")
    sql("CREATE TABLE gia_union_other (g STRING, i INT) USING DELTA")
    sql("INSERT INTO gia_union_other VALUES ('x', 4), ('q', 6)")
    recomputed(
      Seq(
        "gia_union_view" ->
          (s"SELECT COUNT(*) AS n, SUM(u) AS su FROM (SELECT g, SUM(i) AS u FROM (SELECT g, i FROM $src UNION ALL " +
            "SELECT g, i FROM gia_union_other) x GROUP BY g) s")
      ),
      src
    )
  }
}
