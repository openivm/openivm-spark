package org.openivm.spark.parity

import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, MvMetadata, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

abstract class RefreshPolicyNoopScenarios extends IvmParitySpecBase("refresh-policy-noop") { self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "c3e97ab4070c4c018aff2d0fc3a78f2a"
  private def metadata(name: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name))
      .getOrElse(fail(s"Missing MV $name"))

  private def create(name: String, body: String, policy: String): Unit = {
    val properties = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash')"
    sql(s"CREATE MATERIALIZED VIEW $name $properties REFRESH POLICY $policy AS $body").collect()
  }

  private def changePolicy(name: String, policy: String): Unit =
    sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY $policy").collect()

  private def refresh(name: String, outcome: String): Unit = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("status") shouldBe "refreshed"
    receipt.getAs[String]("outcome") shouldBe outcome
    if (metadata(name).refreshPolicy == RefreshPolicy.Full) receipt.getAs[String]("reason") shouldBe "policy_full"
  }

  private def skip(name: String): Unit = {
    val before  = metadata(name)
    val version = mvDataVersion(name)
    refresh(name, "no_pending_deltas")
    metadata(name) shouldBe before
    mvDataVersion(name) shouldBe version
  }

  private def recompute(name: String): Unit = {
    val version = mvDataVersion(name)
    refresh(name, "full_refresh_executed")
    // Under CDF a recompute commits only the rows that differ.
    if (changeFeedMode == ChangeFeedMode.Cdf) mvDataVersion(name) should be >= version
    else mvDataVersion(name) should be > version
  }

  private def table(name: String, rows: String): Unit = {
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES $rows")
  }

  it("skips FULL refreshes until a source commits, then recomputes") {
    val source = s"rpn_${modeLabel}_dml_src"
    val view   = s"rpn_${modeLabel}_dml"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4), (1, 7), (2, 9)")
    create(view, body, "FULL")
    skip(view)
    skip(view)
    sql(s"INSERT INTO $source VALUES (3, 5)")
    recompute(view)
    assertMvCorrect(view, body)
    skip(view)
    sql(s"UPDATE $source SET v = v + 1 WHERE k = 1")
    sql(s"DELETE FROM $source WHERE k = 2")
    recompute(view)
    assertMvCorrect(view, body)
    skip(view)
  }

  it("recomputes after a source is recreated with the same rows and version") {
    val source = s"rpn_${modeLabel}_recreate_src"
    val view   = s"rpn_${modeLabel}_recreate"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4), (2, 9)")
    create(view, body, "FULL")
    sql(s"DROP TABLE $source")
    table(source, "(1, 4), (2, 9)")
    recompute(view)
    assertMvCorrect(view, body)
    skip(view)
  }

  it("recomputes a FULL query that reads the clock or the session on every refresh") {
    val source  = s"rpn_${modeLabel}_clock_src"
    val view    = s"rpn_${modeLabel}_clock"
    val session = s"rpn_${modeLabel}_session"
    val body    = s"SELECT k, v, current_database() AS db FROM $source"
    table(source, "(1, 4), (2, 9)")
    create(view, s"SELECT k, v, current_timestamp() AS observed_at FROM $source", "FULL")
    recompute(view)
    recompute(view)
    assertMvCorrect(view, s"SELECT k, v FROM $source")
    create(session, body, "FULL")
    recompute(session)
    recompute(session)
    assertMvCorrect(session, body)
  }

  it("leaves a downstream view with no pending deltas when its FULL upstream skips") {
    val source = s"rpn_${modeLabel}_cascade_src"
    val groups = s"rpn_${modeLabel}_cascade_groups"
    val total  = s"rpn_${modeLabel}_cascade_total"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    val grand  = s"SELECT SUM(total) AS grand FROM ($body) g"
    table(source, "(1, 4), (2, 9)")
    create(groups, body, "FULL")
    create(total, s"SELECT SUM(total) AS grand FROM $groups", "INCREMENTAL")
    skip(groups)
    skip(total)
    sql(s"INSERT INTO $source VALUES (3, 5)")
    recompute(groups)
    refresh(total, "incremental_executed")
    assertMvCorrect(total, grand)
    skip(groups)
    skip(total)
    assertMvCorrect(groups, body)
    assertMvCorrect(total, grand)
  }

  it("recomputes a FULL view over an incremental view only after the upstream publishes") {
    val source = s"rpn_${modeLabel}_chain_src"
    val events = s"rpn_${modeLabel}_chain_events"
    val view   = s"rpn_${modeLabel}_chain_groups"
    val body   = s"SELECT k, v FROM $source WHERE v > 0"
    table(source, "(1, 4), (2, 9)")
    create(events, body, "INCREMENTAL")
    create(view, s"SELECT k, SUM(v) AS total FROM $events GROUP BY k", "FULL")
    skip(view)
    sql(s"INSERT INTO $source VALUES (3, 5), (3, -1)")
    skip(view)
    refresh(events, "incremental_executed")
    recompute(view)
    assertMvCorrect(view, s"SELECT k, SUM(v) AS total FROM ($body) e GROUP BY k")
    skip(view)
  }

  it("commits every policy transition, then skips an unchanged refresh after it") {
    val source = s"rpn_${modeLabel}_alter_src"
    val view   = s"rpn_${modeLabel}_alter"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4), (2, 9)")
    create(view, body, "INCREMENTAL")
    sql(s"INSERT INTO $source VALUES (1, 3)")
    for (policy <- Seq("FULL", "INCREMENTAL", "FULL")) {
      val version = mvDataVersion(view)
      changePolicy(view, policy)
      mvDataVersion(view) should be > version
      assertMvCorrect(view, body)
      skip(view)
    }
  }

  it("recomputes a FULL view over a SQL view after the view is redefined") {
    val source = s"rpn_${modeLabel}_sqlview_src"
    val logic  = s"rpn_${modeLabel}_sqlview_logic"
    val view   = s"rpn_${modeLabel}_sqlview"
    table(source, "(1, 4), (2, 9)")
    sql(s"CREATE VIEW $logic AS SELECT k, v FROM $source WHERE v > 5")
    create(view, s"SELECT k, SUM(v) AS total FROM $logic GROUP BY k", "FULL")
    sql(s"CREATE OR REPLACE VIEW $logic AS SELECT k, v FROM $source")
    recompute(view)
    assertMvCorrect(view, s"SELECT k, SUM(v) AS total FROM $source GROUP BY k")
  }

  it("recomputes a FULL view after a SQL session setting its rows depend on changes") {
    val source   = s"rpn_${modeLabel}_tz_src"
    val view     = s"rpn_${modeLabel}_tz"
    val body     = s"SELECT k, CAST('2024-01-01 00:00:00' AS TIMESTAMP) AS observed_at FROM $source"
    val key      = "spark.sql.session.timeZone"
    val original = spark.conf.get(key)
    table(source, "(1, 4), (2, 9)")
    create(view, body, "FULL")
    skip(view)
    try {
      spark.conf.set(key, if (spark.sessionState.conf.sessionLocalTimeZone == "Asia/Tokyo") "UTC" else "Asia/Tokyo")
      recompute(view)
      assertMvCorrect(view, body)
      skip(view)
    } finally spark.conf.set(key, original)
  }
  it("skips a FULL view pinned to a source version while the live source changes") {
    val source = s"rpn_${modeLabel}_pinned_src"
    val view   = s"rpn_${modeLabel}_pinned"
    table(source, "(1, 4), (2, 9)")
    val pinned = sql(s"DESCRIBE HISTORY $source").selectExpr("max(version)").head().getLong(0)
    val body   = s"SELECT k, SUM(v) AS total FROM $source VERSION AS OF $pinned GROUP BY k"
    create(view, body, "FULL")
    sql(s"INSERT INTO $source VALUES (3, 5)")
    skip(view)
    assertMvCorrect(view, body)
  }

  it("keeps recomputing an AUTO view classified FULL_REFRESH") {
    val source = s"rpn_${modeLabel}_auto_src"
    val view   = s"rpn_${modeLabel}_auto"
    val body   = s"SELECT k, v FROM $source WHERE v > 5 INTERSECT ALL SELECT k, v FROM $source"
    table(source, "(1, 4), (2, 9)")
    create(view, body, "AUTO")
    metadata(view).refreshPolicy shouldBe RefreshPolicy.Auto
    metadata(view).refreshType shouldBe RefreshTypeCode.FullRefresh
    recompute(view)
    recompute(view)
    assertMvCorrect(view, body)
  }
}
