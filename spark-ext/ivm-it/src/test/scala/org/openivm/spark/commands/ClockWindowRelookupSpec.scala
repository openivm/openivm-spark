package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window refresh takes a change to a lookup that a LEFT JOIN only extends the view's rows with from the stored
  * rows of the keys that changed, reading that lookup's columns again, when the view's columns take the lookup's values
  * alone and it holds one row a key (#506). Such a refresh reads no other input of the view. Anything else keeps the
  * recompute of those keys' rows. Every refresh must equal the query at its instant.
  */
class ClockWindowRelookupSpec extends IvmParitySpecBase("clock-window-relookup") with CdfMode {
  import DailyPresence.{daily, keyed}

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "7a1b2c3d4e5f60718293a4b5c6d7e8f9"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val day   = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))
  private def ts(at: Instant): String                       = s"TIMESTAMP '${clock.format(at)}'"

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", ts(at))
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${day.format(at)}'")

  private def created(view: String, query: String, at: Instant = T0): Unit = {
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, at))
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns the refresh's profile steps. */
  private def refreshed(view: String, query: String, at: Instant): Map[String, String] = {
    val refreshId = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    assertMvCorrect(view, frozen(query, at))
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(r => r.stepName -> r.detail).toMap
  }

  private def regional(steps: Map[String, String]): Unit =
    withClue(steps.getOrElse("clock_window_region_skipped", "")) {
      steps.keySet should contain("clock_window_region")
    }

  private val Relookup = "clock_window_region_relookup"

  private def seed(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_ev (id STRING, sub STRING, region STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${p}_ev VALUES
           |  ('e1', 'a', 'r1', ${ts(hours(-30))}), ('e2', 'a', 'r2', ${ts(hours(-5))}),
           |  ('e3', 'b', 'r1', ${ts(hours(-20))}), ('e4', 'c', 'r2', ${ts(hours(-10))}),
           |  ('e5', NULL, 'r1', ${ts(hours(-3))}), ('e6', 'd', 'r3', ${ts(hours(2))})""".stripMargin)
    sql(s"CREATE TABLE ${p}_subs (sub STRING, tier STRING, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_subs VALUES ('a', 'gold', 'ann'), ('b', 'silver', 'bob'), ('d', 'bronze', 'dee')")
  }

  private val window =
    "e.event_time >= current_timestamp() - INTERVAL 48 HOURS AND e.event_time <= current_timestamp()"

  private def lookup(p: String): String =
    s"""SELECT e.id, e.sub, e.event_time, COALESCE(s.tier, 'none') AS tier, UPPER(s.owner) AS owner
       |FROM ${p}_ev AS e LEFT JOIN ${p}_subs AS s ON e.sub = s.sub
       |WHERE $window""".stripMargin

  it("takes a lookup's changed columns from the stored rows of its changed keys alone") {
    val p = "cwrl_one"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    sql(s"UPDATE ${p}_subs SET tier = 'platinum' WHERE sub = 'a'")
    // A key that matched no row now matches one, a key with no rows appears, and a matched key goes.
    sql(s"INSERT INTO ${p}_subs VALUES ('c', 'gold', 'cat'), ('z', 'gold', 'zed')")
    sql(s"DELETE FROM ${p}_subs WHERE sub = 'b'")
    val steps = refreshed(s"${p}_v", query, T0)
    regional(steps)
    steps(Relookup) shouldBe "lookups=1"
    steps("clock_window_region") should include("recomputed_ranges=0")
    steps("clock_window_merged") shouldBe "removed_rows=4;appended_rows=4"
    val unchanged = mvDataVersion(s"${p}_v")
    sql(s"UPDATE ${p}_subs SET owner = 'zack' WHERE sub = 'z'")
    regional(refreshed(s"${p}_v", query, T0))
    mvDataVersion(s"${p}_v") shouldBe unchanged
  }

  it("takes a lookup's change with the clock's move and the spine's changes in one refresh") {
    val p = "cwrl_mix"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    sql(s"UPDATE ${p}_subs SET owner = 'anna' WHERE sub = 'a'")
    sql(s"INSERT INTO ${p}_ev VALUES ('e7', 'b', 'r2', ${ts(hours(1))}), ('e8', 'a', 'r1', ${ts(hours(-1))})")
    sql(s"DELETE FROM ${p}_ev WHERE id = 'e3'")
    sql(s"UPDATE ${p}_ev SET sub = 'd' WHERE id = 'e4'")
    val steps = refreshed(s"${p}_v", query, hours(3))
    regional(steps)
    steps(Relookup) shouldBe "lookups=1"
    // The rows the floor drops include a relooked key's.
    sql(s"UPDATE ${p}_subs SET tier = NULL WHERE sub IN ('a', 'd')")
    val later = refreshed(s"${p}_v", query, hours(20))
    regional(later)
    later(Relookup) shouldBe "lookups=1"
  }

  it("takes a lookup's change above a window partitioned by day") {
    val p = "cwrl_day"
    sql(
      s"CREATE TABLE ${p}_events (arm_id STRING, event_id STRING, version_id BIGINT, event_time TIMESTAMP, " +
        "event_year_date STRING, is_delete_event BOOLEAN, region STRING, subscription_id STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_subscriptions (subscription_id STRING, selected_event_time TIMESTAMP, " +
        "subscription_key STRING, is_current BOOLEAN) USING DELTA"
    )
    sql(s"""INSERT INTO ${p}_events VALUES
           |  ('R1', 'x1', 1, ${ts(hours(-50))}, NULL, FALSE, 'r1', 's0'),
           |  ('R1', 'x2', 1, ${ts(hours(-20))}, NULL, FALSE, 'r1', 's0'),
           |  ('R2', 'x3', 1, ${ts(hours(-30))}, NULL, FALSE, 'r2', 's1'),
           |  ('R3', 'x4', 1, ${ts(hours(-6))}, NULL, FALSE, 'r1', 's2'),
           |  ('R3', 'x5', 1, ${ts(hours(-2))}, NULL, TRUE, 'r1', 's2')""".stripMargin)
    sql(s"""INSERT INTO ${p}_subscriptions VALUES
           |  ('s0', TIMESTAMP '2026-01-01 00:00:00', 'k0', TRUE),
           |  ('s1', TIMESTAMP '2026-01-01 00:00:00', 'k1', TRUE)""".stripMargin)
    val query = keyed(daily(p, ranked = true))
    created(s"${p}_v", query)
    // A newer key for one subscription, and a subscription the events named before it had a key.
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s0', TIMESTAMP '2026-02-01 00:00:00', 'k0b', TRUE)")
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s2', TIMESTAMP '2026-02-01 00:00:00', 'k2', TRUE)")
    val steps = refreshed(s"${p}_v", query, hours(1))
    regional(steps)
    steps(Relookup) shouldBe "lookups=1"
    sql(s"UPDATE ${p}_subscriptions SET is_current = FALSE WHERE subscription_id = 's1'")
    sql(s"INSERT INTO ${p}_events VALUES ('R2', 'x6', 1, ${ts(hours(15))}, NULL, FALSE, 'r2', 's1')")
    val next = refreshed(s"${p}_v", query, hours(16))
    regional(next)
    next(Relookup) shouldBe "lookups=1"
    assertMvCorrect(s"${p}_v", frozen(keyed(daily(p, ranked = false)), hours(16)))
  }

  it("recomputes the changed keys' rows when a lookup repeats a key or its columns mix with others") {
    val p = "cwrl_fb"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    sql(s"INSERT INTO ${p}_subs VALUES ('a', 'gold', 'amy')")
    val repeated = refreshed(s"${p}_v", query, hours(1))
    regional(repeated)
    repeated.keySet should not contain Relookup
    sql(s"DELETE FROM ${p}_subs WHERE owner = 'amy'")
    val repeatedBefore = refreshed(s"${p}_v", query, hours(2))
    regional(repeatedBefore)
    repeatedBefore.keySet should not contain Relookup

    val mixed = query.replace("COALESCE(s.tier, 'none') AS tier", "COALESCE(s.tier, e.id) AS tier")
    created(s"${p}_mixed", mixed, hours(2))
    val filtered = s"$query AND COALESCE(s.tier, '') <> 'blocked'"
    created(s"${p}_filtered", filtered, hours(2))
    sql(s"UPDATE ${p}_subs SET tier = 'blocked' WHERE sub = 'b'")
    Seq(s"${p}_mixed" -> mixed, s"${p}_filtered" -> filtered).foreach { case (view, q) =>
      val steps = refreshed(view, q, hours(3))
      regional(steps)
      steps.keySet should not contain Relookup
    }

    spark.conf.set(FeatureGate.ClockWindowRelookupEnabledKey, "false")
    try {
      val gated = refreshed(s"${p}_v", query, hours(3))
      regional(gated)
      gated.keySet should not contain Relookup
    } finally spark.conf.unset(FeatureGate.ClockWindowRelookupEnabledKey)
  }

  it("takes two stacked lookups' changes in one refresh") {
    val p = "cwrl_two"
    seed(p)
    sql(s"CREATE TABLE ${p}_regions (region STRING, geo STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_regions VALUES ('r1', 'us'), ('r2', 'eu')")
    val query =
      s"""SELECT e.id, e.sub, e.region, e.event_time, COALESCE(s.tier, 'none') AS tier, r.geo
         |FROM ${p}_ev AS e
         |LEFT JOIN ${p}_subs AS s ON e.sub = s.sub
         |LEFT JOIN ${p}_regions AS r ON e.region = r.region
         |WHERE $window""".stripMargin
    created(s"${p}_v", query)
    sql(s"UPDATE ${p}_subs SET tier = 'iron' WHERE sub = 'a'")
    sql(s"INSERT INTO ${p}_regions VALUES ('r3', 'apac')")
    sql(s"UPDATE ${p}_regions SET geo = 'emea' WHERE region = 'r2'")
    val steps = refreshed(s"${p}_v", query, hours(3))
    regional(steps)
    steps(Relookup) shouldBe "lookups=2"
  }
}
