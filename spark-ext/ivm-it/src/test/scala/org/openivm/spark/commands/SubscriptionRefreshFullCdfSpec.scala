package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** REFRESH ... FULL can't recompute a Delta subscription, a view whose input a log-mode read, or a database listed in
  * spark.openivm.deltaInputs.skipChangeCommits.databases, makes relation-local: a recompute reads that input's
  * snapshots without its changes. It refuses typed and names DROP and CREATE, as the view's other refusals do, not a
  * policy change, so no refusal of such a view names a statement that refuses it.
  */
class SubscriptionRefreshFullCdfSpec extends IvmParitySpecBase("subscription-refresh-full") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
  private val Log    = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def sums(src: String, input: String = ""): String =
    s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src $input GROUP BY g"

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, x INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 3)")
  }

  /** REFRESH ... FULL of the subscription `view` refuses typed, names `remedy` and no policy change, and changes
    * nothing.
    */
  private def refusesFull(view: String, remedy: String): Unit = {
    meta(view).properties should contain key DeltaSourcePolicy.Property
    def state   = (meta(view).refreshPolicy, mvDataVersion(view), spark.table(view).collect().toSet)
    val before  = state
    val refused = intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $view FULL")).getMessage
    withClue(s"$refused: ") {
      Seq(
        RefreshPolicyTransition.SubscriptionErrorClass,
        s"$view` FULL cannot recompute",
        "DROP MATERIALIZED VIEW",
        remedy
      ).foreach(text => refused should include(text))
      refused should not include "SET REFRESH POLICY"
    }
    state shouldBe before
  }

  /** DROP and CREATE rebuild the subscription `view`, which then follows inserts incrementally and exactly. */
  private def rebuilt(view: String, src: String, query: String): Unit = {
    sql(s"DROP MATERIALIZED VIEW $view")
    create(view, query)
    meta(view).properties should contain key DeltaSourcePolicy.Property
    assertMvCorrect(view, sums(src))
    sql(s"INSERT INTO $src VALUES (10, 'c', 10), (11, 'a', 11)")
    refresh(view) shouldBe "incremental_executed"
    assertMvCorrect(view, sums(src))
  }

  it("refreshes an equivalent declaration but refuses one-shot FULL on a retained input") {
    val (src, mv) = ("srfx_decl_src", "srfx_decl_mv")
    source(src)
    val input     = sums(src, Log)
    val statement = s"CREATE OR REFRESH MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT"
    sql(s"$statement AS $input")
    sql(s"INSERT INTO $src VALUES (42, 'a', 42)")
    sql(s"$statement AS $input")
    assertMvCorrect(mv, sums(src))
    val before = meta(mv) -> mvDataVersion(mv)
    intercept[AnalysisException](sql(s"$statement FULL AS $input")).getMessage should include(
      RefreshPolicyTransition.SubscriptionErrorClass
    )
    (meta(mv) -> mvDataVersion(mv)) shouldBe before
  }

  it("refuses REFRESH ... FULL of a subscription over a log-mode input and names DROP and CREATE, which rebuild it") {
    val (src, mv) = ("srfx_log_src", "srfx_log_mv")
    source(src)
    create(mv, sums(src, Log))
    refusesFull(mv, s"$mv` and CREATE it again")
    rebuilt(mv, src, sums(src, Log))
  }

  it("refuses REFRESH ... FULL of a subscription over a CDF input in a listed database and names DROP and CREATE") {
    spark.sql("CREATE DATABASE IF NOT EXISTS srfx_landing")
    val (src, mv) = ("srfx_landing.srfx_feed", "srfx_feed_mv")
    spark.conf.set(Listed, "srfx_landing")
    try {
      source(src)
      create(mv, sums(src))
      refusesFull(mv, s"$mv` and CREATE it again")
      rebuilt(mv, src, sums(src))
    } finally spark.conf.unset(Listed)
  }

  it("names the views its DROP also drops, and DROP and CREATE rebuild the subscription and its reader") {
    val (src, mv, reader) = ("srfx_rd_src", "srfx_rd_mv", "srfx_rd_reader")
    val reads             = s"SELECT g, s FROM $mv WHERE n > 1"
    source(src)
    create(mv, sums(src, Log))
    create(reader, reads, "AUTO")
    refusesFull(
      mv,
      s"$mv` CASCADE, which also drops the views and streaming tables that read it, and CREATE them again"
    )
    sql(s"DROP MATERIALIZED VIEW $mv CASCADE")
    spark.catalog.tableExists(reader) shouldBe false
    create(mv, sums(src, Log))
    create(reader, reads, "AUTO")
    sql(s"INSERT INTO $src VALUES (12, 'b', 12)")
    refresh(mv) shouldBe "incremental_executed"
    refresh(reader)
    assertMvCorrect(mv, sums(src))
    assertMvCorrect(reader, s"SELECT g, s FROM (${sums(src)}) WHERE n > 1")
  }

  it("refuses REFRESH and REFRESH ... FULL after a replacement retyped its input column, until DROP and CREATE") {
    val (src, mv) = ("srfx_rt_src", "srfx_rt_mv")
    source(src)
    create(mv, sums(src, Log))
    sql(s"CREATE OR REPLACE TABLE $src (id INT, g STRING, x BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 1), (2, 'b', 20000000000)")
    val before    = meta(mv) -> mvDataVersion(mv)
    val refreshed = intercept[Exception](refresh(mv)).getMessage
    withClue(s"$refreshed: ") {
      refreshed should include(s"DROP MATERIALIZED VIEW")
      refreshed should include("CREATE it again")
      refreshed should not include "RESUME INPUTS"
      refreshed should include("changed from INT to BIGINT")
    }
    (meta(mv) -> mvDataVersion(mv)) shouldBe before
    refusesFull(mv, s"$mv` and CREATE it again")
    rebuilt(mv, src, sums(src, Log))
  }
}
