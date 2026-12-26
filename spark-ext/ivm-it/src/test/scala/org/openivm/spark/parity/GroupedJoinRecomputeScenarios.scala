package org.openivm.spark.parity

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** Views over the groups of a grouped join, which INCREMENTAL STRICT refreshes in CDF mode by the groups a change
  * reaches (#498). A view of one row has no group to key that refresh by, so its row is replaced whole. A view whose
  * groups that refresh can't key is refused at EXPLAIN, CREATE and ALTER.
  */
abstract class GroupedJoinRecomputeScenarios extends IvmParitySpecBase("grouped-join-recompute") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")
  private def cdf: Boolean = changeFeedMode == ChangeFeedMode.Cdf

  private def create(view: String, query: String, policy: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def strategy(view: String): String =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshTypeName).getOrElse(fail(s"$view is missing"))

  private def explained(view: String, query: String): String =
    spark
      .sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${view}_x REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getString(0)

  /** `<p>_a (id, g, i)` joined to `<p>_b (g, w)` and grouped by `g`, beside a third table `<p>_c (id, v)`. */
  private def grouped(p: String): String = {
    sql(s"CREATE TABLE ${p}_a (id INT, g STRING, i INT) USING DELTA")
    sql(s"INSERT INTO ${p}_a VALUES (1, 'x', 1), (2, 'y', 3), (3, 'z', 5), (4, 'z', 2)")
    sql(s"CREATE TABLE ${p}_b (g STRING, w INT) USING DELTA")
    sql(s"INSERT INTO ${p}_b VALUES ('x', 10), ('y', 20), ('z', 30)")
    sql(s"CREATE TABLE ${p}_c (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${p}_c VALUES (1, 5), (2, 7)")
    s"(SELECT ${p}_a.g, SUM(${p}_a.i * ${p}_b.w) AS u, COUNT(*) AS c FROM ${p}_a JOIN ${p}_b " +
      s"ON ${p}_a.g = ${p}_b.g GROUP BY ${p}_a.g)"
  }

  /** Inserts into a group that exists and into a new one, a lookup row added and one changed, a row of the third
    * table, and a delete from each table.
    */
  private def changes(p: String): Seq[Seq[String]] = Seq(
    Seq(s"INSERT INTO ${p}_a VALUES (5, 'x', 1), (6, 'q', 9)"),
    Seq(s"INSERT INTO ${p}_b VALUES ('q', 40)", s"UPDATE ${p}_b SET w = w + 1 WHERE g = 'y'"),
    Seq(s"INSERT INTO ${p}_c VALUES (3, 9)"),
    Seq(s"DELETE FROM ${p}_a WHERE g = 'z'", s"DELETE FROM ${p}_b WHERE g = 'x'", s"DELETE FROM ${p}_c WHERE id = 1")
  )

  /** Applies each change, then refreshes every view: each refresh stays incremental and leaves its view equal to its
    * query. A step reports every view it leaves wrong.
    */
  private def exact(created: Seq[(String, String)], p: String): Unit =
    changes(p).foreach { change =>
      change.foreach(sql)
      val wrong = created.flatMap { case (view, query) =>
        Try(refresh(view).getAs[String]("outcome")) match {
          case Failure(e)                                => Some(s"$view: ${e.getMessage}")
          case Success(outcome) if !incremental(outcome) => Some(s"$view refreshed $outcome")
          case Success(_) => Try(assertMvCorrect(view, query)).failed.toOption.map(e => s"$view: ${e.getMessage}")
        }
      }
      withClue(s"after ${change.mkString("; ")}: ")(wrong shouldBe empty)
    }

  /** Creates each view under AUTO and INCREMENTAL STRICT as GROUP_RECOMPUTE, then keeps both exact through every
    * change.
    */
  private def maintained(views: Seq[(String, String)], p: String): Unit = {
    val created = views.flatMap { case (view, query) =>
      explained(view, query) should include("\"eligible\":true")
      Seq("AUTO" -> view, "INCREMENTAL STRICT" -> s"${view}_s").map { case (policy, name) =>
        create(name, query, policy)
        strategy(name) shouldBe "GROUP_RECOMPUTE"
        assertMvCorrect(name, query)
        name -> query
      }
    }
    exact(created, p)
  }

  /** In CDF mode, EXPLAIN and CREATE refuse each view under INCREMENTAL STRICT, and ALTER refuses to switch its AUTO
    * twin to it. AUTO, and INCREMENTAL STRICT in intercept mode, keep it exact through every change.
    */
  private def refusedUnderStrictCdf(views: Seq[(String, String)], p: String): Unit = {
    val created = views.flatMap { case (view, query) =>
      create(view, query, "AUTO")
      if (cdf) {
        explained(view, query) should include("\"eligible\":false")
        intercept[AnalysisException](create(s"${view}_s", query, "INCREMENTAL STRICT")).getMessage should include(
          "groups of its join"
        )
        intercept[AnalysisException](
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
        ).getMessage should include("groups of its join")
        Seq(view -> query)
      } else {
        create(s"${view}_s", query, "INCREMENTAL STRICT")
        Seq(view -> query, s"${view}_s" -> query)
      }
    }
    created.foreach { case (view, query) => assertMvCorrect(view, query) }
    exact(created, p)
  }

  it("replaces a one-row aggregate of a grouped join's groups whole under INCREMENTAL STRICT") {
    val g = grouped("gjr_one")
    maintained(
      Seq(
        "gjr_one_count"   -> s"SELECT COUNT(*) AS n, SUM(u) AS su, AVG(u) AS au, COUNT_IF(c > 1) AS many FROM $g s",
        "gjr_one_extrema" -> s"SELECT MAX(u) AS mu, MIN(c) AS mc FROM $g s"
      ),
      "gjr_one"
    )
  }

  it("keeps one-row summaries cross joined over a grouped join exact") {
    val g = grouped("gjr_sum")
    maintained(
      Seq(
        "gjr_sum_view" ->
          (s"WITH s AS (SELECT COUNT(*) AS n, SUM(u) AS su FROM $g j), t AS (SELECT COUNT(*) AS m, SUM(v) AS sv " +
            "FROM gjr_sum_c) SELECT s.n, s.su, t.m, t.sv FROM s CROSS JOIN t")
      ),
      "gjr_sum"
    )
  }

  it("keeps a grouped join's groups grouped again, or filtered, exact") {
    val g = grouped("gjr_keyed")
    maintained(
      Seq(
        "gjr_keyed_regrouped" -> s"SELECT c, COUNT(*) AS n FROM $g s GROUP BY c",
        "gjr_keyed_filtered"  -> s"SELECT g, u FROM $g s WHERE s.u > 10"
      ),
      "gjr_keyed"
    )
  }

  it("refuses under INCREMENTAL STRICT in CDF mode a HAVING over a grouped join's groups") {
    val g = grouped("gjr_having")
    refusedUnderStrictCdf(
      Seq(
        "gjr_having_row"    -> s"SELECT COUNT(*) AS n, AVG(u) AS au FROM $g s HAVING COUNT(*) > 0",
        "gjr_having_groups" -> s"SELECT c, COUNT(*) AS n FROM $g s GROUP BY c HAVING COUNT(*) > 1"
      ),
      "gjr_having"
    )
  }

  it("refuses under INCREMENTAL STRICT in CDF mode a one-row COUNT cross joined into a grouped join's rows") {
    val g = grouped("gjr_param")
    refusedUnderStrictCdf(
      Seq(
        "gjr_param_right" ->
          s"SELECT s.g, s.u, t.total FROM $g s CROSS JOIN (SELECT COUNT(*) AS total FROM gjr_param_c) t",
        "gjr_param_left" ->
          s"SELECT s.g, s.u, t.total FROM (SELECT COUNT(*) AS total FROM gjr_param_c) t CROSS JOIN $g s"
      ),
      "gjr_param"
    )
  }
}
