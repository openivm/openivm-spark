package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.{Executors, TimeoutException}

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** A clock-window view reads a dimension whole at each refresh, but when only the dimension's rows matching keys of a
  * clock-bounded side, or constant keys, reach the result, the dimension is a probe with a limit of its own. The lookup
  * limit here is one byte, so each view is created only if every dimension it reads is a probe.
  */
class ClockWindowProbeSpec extends IvmParitySpecBase("clock-window-probe") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "7b2d4f6a8c0e1a3b5d7f9e1c3a5b7d9f"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Long): Instant = T0.plusSeconds(n * 3600L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def short(name: String) = name.split('.').last
  private def none                = Set.empty[String]

  /** The inputs admitting `query` bounds, reads whole, and probes with their keys, by short name. */
  private def admitted(query: String): (Set[String], Set[String], Map[String, Seq[String]]) = {
    val analyzed = spark.sql(query).queryExecution.analyzed
    ClockWindow.admit(
      spark,
      analyzed,
      MvCommandHelper.collectSourceSchemas(analyzed)._1,
      refuseOversized = false
    ) match {
      case Right(admission) =>
        (
          admission.bounds.map(b => short(b.input)).toSet,
          admission.lookups.map(l => short(l.input)).toSet,
          admission.probes.map(p => short(p.input) -> p.keys).toMap
        )
      case Left(refusal) => fail(s"CLOCK_WINDOW_RECOMPUTE does not admit the query: ${refusal.message}")
    }
  }

  private def create(view: String, query: String, properties: Map[String, String] = Map.empty): Unit =
    EvaluationClock.withFixedClock(T0) {
      val extra = properties.map { case (key, value) => s", '$key'='$value'" }.mkString
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$extra) " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def created(view: String, query: String, properties: Map[String, String] = Map.empty): Unit = {
    create(view, query, properties)
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** Refreshes `view` at `at`: it equals its query at `at`, reads no input whole and probes `probed`. */
  private def refreshAndCheck(view: String, query: String, at: Instant, probed: String): Unit = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    evidence.get("evaluation_clock").get("micros").asLong() shouldBe DateTimeUtils.instantToMicros(at)
    val window = evidence.get("clock_window")
    window.get("lookups").size() shouldBe 0
    short(window.get("probes").get(0).get("input").asText()) shouldBe probed
    window.get("probes").get(0).get("oversized").asBoolean() shouldBe false
  }

  private def accounts(table: String): Unit = {
    sql(s"CREATE TABLE $table (account_key BIGINT, account_id BIGINT, name STRING) USING DELTA")
    sql(
      s"""INSERT INTO $table VALUES
           |  (1, 100, 'contoso'), (2, 200, 'fabrikam'), (3, 300, 'northwind'), (9, -1, 'unknown')""".stripMargin
    )
  }

  // An access list: the grants active now, bounded by their end, joined to the accounts dimension by key.
  private def access(grants: String, dim: String): String =
    s"""WITH members AS (
       |  SELECT DISTINCT CAST(a.account_ref AS BIGINT) AS account_id, LOWER(TRIM(a.member)) AS alias
       |  FROM $grants a
       |  WHERE a.granted_from <= CURRENT_TIMESTAMP() AND a.granted_until >= CURRENT_TIMESTAMP()
       |)
       |SELECT c.account_key, s.alias
       |FROM members s
       |INNER JOIN $dim c ON s.account_id = c.account_id""".stripMargin

  private def grants(table: String): Unit = {
    sql(
      s"CREATE TABLE $table (account_ref STRING, member STRING, granted_from TIMESTAMP, " +
        "granted_until TIMESTAMP) USING DELTA"
    )
    sql(s"""INSERT INTO $table VALUES
           |  ('100', 'A@x.com', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-03-10 12:00:00'),
           |  ('200', 'b@x.com', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-12-31 00:00:00'),
           |  ('300', 'c@x.com', TIMESTAMP '2026-03-11 00:00:00', TIMESTAMP '2026-12-31 00:00:00'),
           |  ('400', 'd@x.com', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-12-31 00:00:00')""".stripMargin)
  }

  it("reads a dimension joined by key to a clock-bounded side as a probe") {
    grants("cwp_grants")
    accounts("cwp_accounts")
    val query = access("cwp_grants", "cwp_accounts")
    admitted(query) shouldBe ((Set("cwp_grants"), none, Map("cwp_accounts" -> Seq("account_id"))))
    created("cwp_access", query)
    // The first grant ends, the third starts, and the dimension changes rows the window does and doesn't use.
    refreshAndCheck("cwp_access", query, hours(2), "cwp_accounts")
    sql("UPDATE cwp_accounts SET account_key = 22 WHERE account_id = 200")
    sql("INSERT INTO cwp_accounts VALUES (5, 500, 'litware')")
    sql(
      "INSERT INTO cwp_grants VALUES ('500', 'e@x.com', TIMESTAMP '2026-03-10 00:00:00', " +
        "TIMESTAMP '2026-04-01 00:00:00')"
    )
    refreshAndCheck("cwp_access", query, hours(14), "cwp_accounts")
    sql("DELETE FROM cwp_accounts WHERE account_id = 300")
    refreshAndCheck("cwp_access", query, hours(30), "cwp_accounts")
  }

  it("reads a dimension filtered to a constant key, alone or behind ON 1 = 1, as a probe") {
    accounts("cwp_dim")
    sql("CREATE TABLE cwp_usage (k INT, account_id BIGINT, t TIMESTAMP) USING DELTA")
    sql("""INSERT INTO cwp_usage VALUES
          |  (1, 100, TIMESTAMP '2026-03-10 09:00:00'), (2, 700, TIMESTAMP '2026-03-10 08:00:00'),
          |  (3, 200, TIMESTAMP '2026-03-07 08:00:00')""".stripMargin)
    // Usage by day: an optional account by key, else the unknown account joined to every row.
    val query =
      """WITH unknown_account AS (SELECT account_key FROM cwp_dim WHERE account_id = -1)
        |SELECT r.k, r.t, COALESCE(c.account_key, u.account_key) AS account_key,
        |  CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(r.t)) / 3600 AS BIGINT) AS age_hours
        |FROM cwp_usage r
        |LEFT JOIN cwp_dim c ON r.account_id = c.account_id
        |LEFT JOIN unknown_account u ON 1 = 1
        |WHERE r.t >= CURRENT_TIMESTAMP() - INTERVAL 48 HOURS""".stripMargin
    admitted(query) shouldBe ((Set("cwp_usage"), none, Map("cwp_dim" -> Seq("account_id"))))
    created("cwp_resolved", query)
    sql("UPDATE cwp_dim SET account_key = 99 WHERE account_id = -1")
    sql("INSERT INTO cwp_usage VALUES (4, 300, TIMESTAMP '2026-03-10 11:00:00')")
    refreshAndCheck("cwp_resolved", query, hours(3), "cwp_dim")
    sql("INSERT INTO cwp_dim VALUES (7, 700, 'adatum')")
    refreshAndCheck("cwp_resolved", query, hours(40), "cwp_dim")
  }

  it("keeps an input that any read takes whole a lookup, and probes through keyed aggregates only") {
    accounts("cwp_kept")
    sql("CREATE TABLE cwp_events (k INT, account_id BIGINT, t TIMESTAMP) USING DELTA")
    val bounded = "SELECT k, account_id, t FROM cwp_events WHERE t >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS"
    // The preserved side of an outer join and a count over the whole dimension need every row.
    admitted(s"SELECT d.account_id, e.k FROM cwp_kept d LEFT JOIN ($bounded) e ON d.account_id = e.account_id") shouldBe
      ((Set("cwp_events"), Set("cwp_kept"), Map.empty[String, Seq[String]]))
    admitted(s"SELECT e.k, x.n FROM ($bounded) e CROSS JOIN (SELECT COUNT(*) AS n FROM cwp_kept) x") shouldBe
      ((Set("cwp_events"), Set("cwp_kept"), Map.empty[String, Seq[String]]))
    // A read whole elsewhere makes the keyed read a lookup too.
    admitted(
      s"SELECT e.k, d.name, x.n FROM ($bounded) e JOIN cwp_kept d ON e.account_id = d.account_id " +
        "CROSS JOIN (SELECT COUNT(*) AS n FROM cwp_kept) x"
    ) shouldBe ((Set("cwp_events"), Set("cwp_kept"), Map.empty[String, Seq[String]]))
    // Keys pass a GROUP BY and a window partitioned by them, but not a window over every row.
    admitted(
      s"SELECT e.k, d.n FROM ($bounded) e JOIN (SELECT account_id, COUNT(*) AS n FROM cwp_kept GROUP BY account_id) d " +
        "ON e.account_id = d.account_id"
    ) shouldBe ((Set("cwp_events"), none, Map("cwp_kept" -> Seq("account_id"))))
    admitted(
      s"SELECT e.k, d.r FROM ($bounded) e JOIN (SELECT account_id, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY " +
        "account_key) AS r FROM cwp_kept) d ON e.account_id = d.account_id"
    ) shouldBe ((Set("cwp_events"), none, Map("cwp_kept" -> Seq("account_id"))))
    admitted(
      s"SELECT e.k, d.r FROM ($bounded) e JOIN (SELECT account_id, ROW_NUMBER() OVER (ORDER BY account_key) AS r " +
        "FROM cwp_kept) d ON e.account_id = d.account_id"
    ) shouldBe ((Set("cwp_events"), Set("cwp_kept"), Map.empty[String, Seq[String]]))
  }

  it("probes a dimension keyed to a side a clock window bounds, though that side reads another input whole") {
    accounts("cwp_tier_dim")
    sql("CREATE TABLE cwp_tier_usage (k INT, account_id BIGINT, units INT, t TIMESTAMP) USING DELTA")
    sql(
      """INSERT INTO cwp_tier_usage VALUES
          |  (1, 100, 5, TIMESTAMP '2026-03-10 09:00:00'), (2, 200, 50, TIMESTAMP '2026-03-09 20:00:00'),
          |  (3, 300, 500, TIMESTAMP '2026-03-01 08:00:00'), (4, 900, 7, TIMESTAMP '2026-03-10 10:00:00')""".stripMargin
    )
    sql("CREATE TABLE cwp_tiers (lo INT, hi INT, tier STRING) USING DELTA")
    sql("INSERT INTO cwp_tiers VALUES (0, 10, 'small'), (10, 100, 'medium'), (100, 1000, 'large')")
    // Each usage row takes the tier its units fall in, so every refresh reads the tiers whole.
    def usage(window: String) =
      s"""WITH tiered AS (
         |  SELECT u.k, u.account_id, u.t, tr.tier FROM cwp_tier_usage u
         |  LEFT JOIN cwp_tiers tr ON u.units >= tr.lo AND u.units < tr.hi
         |  $window
         |)
         |SELECT x.k, x.tier, c.account_key,
         |  CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(x.t)) / 3600 AS BIGINT) AS age_hours
         |FROM tiered x LEFT JOIN cwp_tier_dim c ON x.account_id = c.account_id""".stripMargin
    val query = usage("WHERE u.t >= CURRENT_TIMESTAMP() - INTERVAL 48 HOURS")
    // A window bounds every usage row, so the accounts they join are bounded too.
    admitted(query) shouldBe
      ((Set("cwp_tier_usage"), Set("cwp_tiers"), Map("cwp_tier_dim" -> Seq("account_id"))))
    // Without it every account can match, so the dimension stays a lookup.
    admitted(usage("")) shouldBe
      ((none, Set("cwp_tier_usage", "cwp_tiers", "cwp_tier_dim"), Map.empty[String, Seq[String]]))
    created("cwp_tiered", query, Map(ClockWindow.LookupLimitProperty -> "1m"))
    sql("UPDATE cwp_tier_dim SET account_key = 22 WHERE account_id = 200")
    sql("INSERT INTO cwp_tier_usage VALUES (5, 300, 70, TIMESTAMP '2026-03-10 12:00:00')")
    val window = EvaluationClock.withFixedClock(hours(3)) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW cwp_tiered EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, "cwp_tiered", receipt.getString(4))).get("clock_window")
    }
    assertMvCorrect("cwp_tiered", frozen(query, hours(3)))
    window.get("lookups").elements().asScala.map(l => short(l.get("input").asText())).toSet shouldBe Set("cwp_tiers")
    window.get("probes").elements().asScala.map(p => short(p.get("input").asText())).toSet shouldBe
      Set("cwp_tier_dim")
  }

  it("refuses a probe over both limits, naming the input and its keys, unless the view raises one") {
    grants("cwp_limited_grants")
    accounts("cwp_limited")
    val query = access("cwp_limited_grants", "cwp_limited")
    spark.conf.set(FeatureGate.ClockWindowMaxProbeBytesKey, "1")
    try {
      val refused = intercept[AnalysisException](create("cwp_limited_access", query))
      refused.getMessage should include(ClockWindow.ProbeTooLarge)
      refused.getMessage should include("cwp_limited")
      refused.getMessage should include("account_id")
      refused.getMessage should include(FeatureGate.ClockWindowMaxProbeBytesKey)
      create("cwp_limited_access", query, Map(ClockWindow.ProbeLimitProperty -> "1g"))
      assertMvCorrect("cwp_limited_access", frozen(query, T0))
      // A view that reads larger inputs whole on purpose is not refused for a probe its lookup limit covers.
      created("cwp_limited_wide", query, Map(ClockWindow.LookupLimitProperty -> "1g"))
    } finally spark.conf.unset(FeatureGate.ClockWindowMaxProbeBytesKey)
    val invalid = intercept[IllegalArgumentException](
      create("cwp_limited_typo", query, Map(ClockWindow.ProbeLimitProperty -> "lots"))
    )
    invalid.getMessage should include(s"${ClockWindow.ProbeLimitProperty} must be a size in bytes")
  }

  it("stops a refresh of change-feed reads before it scans a probe that outgrew the view's limit") {
    grants("cwp_feed_grants")
    accounts("cwp_feed_dim")
    val log            = "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"
    val plain          = access("cwp_feed_grants", "cwp_feed_dim")
    val query          = access(s"cwp_feed_grants $log", s"cwp_feed_dim $log")
    def dimBytes: Long = DeltaLog.forTable(spark, TableIdentifier("cwp_feed_dim")).update().sizeInBytes
    create("cwp_feed_access", query, Map(ClockWindow.ProbeLimitProperty -> dimBytes.toString))
    MvCatalog
      .lookup(spark, TableIdentifier("cwp_feed_access"))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect("cwp_feed_access", frozen(plain, T0))
    sql("INSERT INTO cwp_feed_dim VALUES (5, 500, 'litware')")
    val refused = EvaluationClock.withFixedClock(hours(2)) {
      intercept[AnalysisException] {
        sql(s"REFRESH MATERIALIZED VIEW cwp_feed_access EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      }.getMessage
    }
    refused should include(ClockWindow.ProbeTooLarge)
    refused should include("cwp_feed_access")
    refused should include("cwp_feed_dim")
    refused should include(s"($dimBytes bytes)")
    refused should include(ClockWindow.ProbeLimitProperty)
    assertMvCorrect("cwp_feed_access", frozen(plain, T0))
    spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "16m")
    try refreshAndCheck("cwp_feed_access", plain, hours(2), "cwp_feed_dim")
    finally spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "1")
  }

  it("probes every dimension of a 28-join key chain without proving each join's side again") {
    val joins = 28
    sql("CREATE TABLE cwp_chain_t0 (k BIGINT, t TIMESTAMP, v BIGINT) USING DELTA")
    (1 to joins).foreach(i => sql(s"CREATE TABLE cwp_chain_t$i (k BIGINT, v BIGINT) USING DELTA"))
    val query =
      s"""WITH parameters AS (SELECT CURRENT_TIMESTAMP() - INTERVAL 28 DAYS AS start_ts, CURRENT_TIMESTAMP() AS end_ts)
         |SELECT t0.k, t0.t, ${(1 to joins).map(i => s"t$i.v").mkString(" + ")} AS total
         |FROM cwp_chain_t0 t0
         |CROSS JOIN parameters p
         |${(1 to joins).map(i => s"JOIN cwp_chain_t$i t$i ON t$i.k = t${i - 1}.k").mkString("\n")}
         |WHERE t0.t BETWEEN p.start_ts AND p.end_ts""".stripMargin
    // Each join once asked again whether the side below it reads an input whole, so the proof doubled with every join
    // and such a CREATE ran for hours. A daemon thread keeps a regression from holding up the suite.
    val prover = Executors.newSingleThreadExecutor { (task: Runnable) =>
      val thread = new Thread(task, "cwp-chain-explain")
      thread.setDaemon(true)
      thread
    }
    val explained =
      try {
        val explaining = Future(
          spark.sql(s"EXPLAIN CREATE MATERIALIZED VIEW cwp_chain REFRESH POLICY INCREMENTAL STRICT AS $query").head()
        )(ExecutionContext.fromExecutor(prover))
        try json.readTree(Await.result(explaining, 2.minutes).getString(0))
        catch { case _: TimeoutException => fail(s"EXPLAIN of $joins chained key joins ran for over two minutes") }
      } finally prover.shutdownNow()
    explained.get("refresh_type_name").asText() shouldBe RefreshTypeCode.ClockWindowRecomputeName
    val window = explained.get("clock_window")
    window.get("lookups").size() shouldBe 0
    window.get("probes").elements().asScala.map(p => short(p.get("input").asText())).toSet shouldBe
      (1 to joins).map(i => s"cwp_chain_t$i").toSet
  }
}
