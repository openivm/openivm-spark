package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, MvMetadata, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A CREATE MATERIALIZED VIEW IF NOT EXISTS that restates a view with Delta input options, as each dbt run does before
  * its REFRESH, checks the view's subscription without its locks, on the analysis and input snapshots the statement
  * already read, and returns without the discovery and locks of a CREATE that writes (#545). Commits to the inputs and
  * refreshes of the view leave the check light. A restatement the check refuses is refused by the full check under the
  * locks, as before.
  */
class RestatementCheckCdfSpec extends IvmParitySpecBase("restatement-check") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "rck_src"
  )

  private val Cdf       = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
  private val check     = "create_guard_subscription"
  private val discovery = "create_guard_discovery"
  private val locks     = "acquire_locks"

  private def table(name: String)(rows: String): Unit = {
    name.split('.').dropRight(1).foreach(db => spark.sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    spark.sql(s"CREATE TABLE $name (id INT, v INT) USING DELTA $Cdf")
    spark.sql(s"INSERT INTO $name VALUES $rows")
    ()
  }

  private def restate(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def registered(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  /** The profile rows that `view`'s statements in `body` recorded. */
  private def profiled(view: String)(body: => Unit): Seq[Row] = {
    RefreshProfileCatalog.removeAll(spark)
    body
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.filter(_.getAs[String]("view_name").endsWith(view))
  }

  /** The steps of the one CREATE in `rows`, its outcome and how it checked the view. */
  private def created(rows: Seq[Row]): (Set[String], String, String) = {
    val statement = rows.filter(_.getAs[String]("refresh_id").contains("_create_mv_"))
    statement.map(_.getAs[String]("refresh_id")).distinct should have size 1
    def field(step: String, key: String): String =
      statement
        .filter(_.getAs[String]("step_name") == step)
        .flatMap(row => Option(row.getAs[String]("detail")).toSeq.flatMap(_.split(';')))
        .find(_.startsWith(s"$key="))
        .fold("")(_.stripPrefix(s"$key="))
    (
      statement.map(_.getAs[String]("step_name")).toSet,
      field("query_span", "outcome"),
      field(check, "restatement_check")
    )
  }

  private def light(view: String, query: String): Unit = {
    val (steps, outcome, how) = created(profiled(view)(restate(view, query)))
    outcome shouldBe "create_already_exists"
    how shouldBe "light"
    steps should contain noneOf (discovery, locks)
  }

  /** The steps and how it checked the view of a restatement of `view` with `query` that fails with `refusal`. */
  private def refused(view: String, query: String, refusal: String): (Set[String], String) = {
    val before = registered(view)
    val (steps, _, how) = created(profiled(view) {
      messages(intercept[Exception](restate(view, query))) should include(refusal)
    })
    registered(view) shouldBe before
    steps -> how
  }

  it("returns an unchanged restatement without discovery or locks, and the view keeps refreshing exactly") {
    table("rck_src.rck_a_src")("(1, 10), (2, 20)")
    val query = "SELECT id, v FROM rck_src.rck_a_src"
    restate("rck_a", query)
    registered("rck_a").properties should contain key DeltaSourcePolicy.Property
    light("rck_a", query)
    spark.sql("UPDATE rck_src.rck_a_src SET v = 11 WHERE id = 1")
    spark.sql("INSERT INTO rck_src.rck_a_src VALUES (3, 30)")
    refreshMv("rck_a")
    assertMvCorrect("rck_a", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(id, v)")
  }

  it("stays light after the inputs commit and the view refreshes, as each dbt run finds it") {
    table("rck_src.rck_b_src")("(1, 10)")
    val query = "SELECT id, v FROM rck_src.rck_b_src"
    restate("rck_b", query)
    (2 to 3).foreach { run =>
      spark.sql(s"INSERT INTO rck_src.rck_b_src VALUES ($run, ${run * 10})")
      light("rck_b", query)
      refreshMv("rck_b")
    }
    light("rck_b", query)
    assertMvCorrect("rck_b", query)
  }

  it("checks written Delta input options the same way, and refuses other options from the full check") {
    table("rck_src.rck_c_src")("(1, 10), (2, 20)")
    val written = "SELECT id, v FROM rck_src.rck_c_src WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true')"
    restate("rck_c", written)
    light("rck_c", written)
    val (steps, how) = refused("rck_c", written.replace("'cdf'", "'log'"), "no longer matches it")
    how shouldBe "full:refused"
    steps should contain(discovery)
  }

  it("leaves a view without Delta input options of its own to the full check, which refuses options it lacks") {
    table("rck_ref.rck_d_src")("(1, 10)")
    val query = "SELECT id, v FROM rck_ref.rck_d_src"
    restate("rck_d", query)
    registered("rck_d").properties should not contain key(DeltaSourcePolicy.Property)
    val written = s"$query WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true')"
    val (steps, how) =
      refused("rck_d", written, "Existing Delta input policy differs from CREATE IF NOT EXISTS")
    how shouldBe "full:registration"
    steps should contain(discovery)
  }
}
