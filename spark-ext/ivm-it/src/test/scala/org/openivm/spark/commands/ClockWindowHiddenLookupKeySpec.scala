package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view whose LEFT JOIN extends its rows with a lookup by a key it does not output keeps that key as a
  * hidden column of its table, so a refresh takes the lookup's change from the stored rows of the keys that changed
  * (#506). Readers see only the view's own columns. A row another writer leaves without the hidden keys is written
  * again with them before the view relooks again. Every refresh must equal the query at its instant.
  */
class ClockWindowHiddenLookupKeySpec extends IvmParitySpecBase("clock-window-hidden-lookup-key") with CdfMode {
  import DailyPresence.daily

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "9d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))
  private def ts(at: Instant): String                       = s"TIMESTAMP '${clock.format(at)}'"

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", ts(at))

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
  private val Hidden   = Seq("openivm_lookup_key_0", "openivm_lookup_keyed")

  private def location(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location

  private def stored(view: String): Seq[String] =
    spark.read.format("delta").load(location(view)).columns.toSeq

  private def seed(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_ev (id STRING, sub STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${p}_ev VALUES
           |  ('e1', 'a', ${ts(hours(-30))}), ('e2', 'a', ${ts(hours(-5))}), ('e3', 'b', ${ts(hours(-20))}),
           |  ('e4', 'c', ${ts(hours(-10))}), ('e5', NULL, ${ts(hours(-3))}), ('e6', 'd', ${ts(
            hours(2)
          )})""".stripMargin)
    sql(s"CREATE TABLE ${p}_subs (sub STRING, tier STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_subs VALUES ('a', 'gold'), ('b', 'silver'), ('d', 'bronze')")
  }

  private def lookup(p: String): String =
    s"""SELECT e.id, e.event_time, COALESCE(s.tier, 'none') AS tier
       |FROM ${p}_ev AS e LEFT JOIN ${p}_subs AS s ON e.sub = s.sub
       |WHERE e.event_time >= current_timestamp() - INTERVAL 48 HOURS AND e.event_time <= current_timestamp()""".stripMargin

  it("keeps a lookup's join key hidden and takes the lookup's change from the stored rows of the changed keys") {
    val p = "cwhk_one"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    stored(s"${p}_v") shouldBe Seq("id", "event_time", "tier") ++ Hidden
    spark.table(s"${p}_v").columns.toSeq shouldBe Seq("id", "event_time", "tier")
    sql(s"UPDATE ${p}_subs SET tier = 'platinum' WHERE sub = 'a'")
    sql(s"INSERT INTO ${p}_subs VALUES ('c', 'gold')")
    sql(s"DELETE FROM ${p}_subs WHERE sub = 'b'")
    val steps = refreshed(s"${p}_v", query, T0)
    regional(steps)
    steps(Relookup) shouldBe "lookups=1"
    steps("clock_window_merged") shouldBe "removed_rows=4;appended_rows=4"
    sql(s"INSERT INTO ${p}_ev VALUES ('e7', 'c', ${ts(hours(1))}), ('e8', 'b', ${ts(hours(-2))})")
    sql(s"UPDATE ${p}_ev SET sub = 'a' WHERE id = 'e4'")
    sql(s"UPDATE ${p}_subs SET tier = 'tin' WHERE sub = 'c'")
    val mixed = refreshed(s"${p}_v", query, hours(20))
    regional(mixed)
    mixed(Relookup) shouldBe "lookups=1"
  }

  it("takes a subscription's change to a daily presence view from the stored rows alone") {
    val p = "cwhk_day"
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
           |  ('R3', 'x4', 1, ${ts(hours(-6))}, NULL, FALSE, 'r1', 's2')""".stripMargin)
    sql(s"""INSERT INTO ${p}_subscriptions VALUES
           |  ('s0', TIMESTAMP '2026-01-01 00:00:00', 'k0', TRUE),
           |  ('s1', TIMESTAMP '2026-01-01 00:00:00', 'k1', TRUE)""".stripMargin)
    val query = daily(p, ranked = true)
    created(s"${p}_v", query)
    stored(s"${p}_v").takeRight(2) shouldBe Hidden
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s0', TIMESTAMP '2026-02-01 00:00:00', 'k0b', TRUE)")
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s2', TIMESTAMP '2026-02-01 00:00:00', 'k2', TRUE)")
    val steps = refreshed(s"${p}_v", query, hours(1))
    regional(steps)
    steps(Relookup) shouldBe "lookups=1"
    steps("clock_window_region") should include("recomputed_ranges=0")
    sql(s"UPDATE ${p}_subscriptions SET is_current = FALSE WHERE subscription_id = 's1'")
    sql(s"INSERT INTO ${p}_events VALUES ('R2', 'x5', 1, ${ts(hours(15))}, NULL, FALSE, 'r2', 's1')")
    val next = refreshed(s"${p}_v", query, hours(16))
    regional(next)
    next(Relookup) shouldBe "lookups=1"
    assertMvCorrect(s"${p}_v", frozen(daily(p, ranked = false), hours(16)))
  }

  it("marks every row again after another writer leaves one without its hidden keys, then relooks again") {
    val p = "cwhk_mark"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    sql(s"UPDATE delta.`${location(s"${p}_v")}` SET openivm_lookup_keyed = NULL WHERE id = 'e1'")
    sql(s"UPDATE ${p}_subs SET tier = 'iron' WHERE sub = 'a'")
    val healed = refreshed(s"${p}_v", query, hours(1))
    healed.keySet should not contain Relookup
    spark.read.format("delta").load(location(s"${p}_v")).where("openivm_lookup_keyed IS NULL").count() shouldBe 0L
    sql(s"UPDATE ${p}_subs SET tier = 'gold' WHERE sub = 'a'")
    val again = refreshed(s"${p}_v", query, hours(2))
    regional(again)
    again(Relookup) shouldBe "lookups=1"
  }

  it("carries the keys through a FULL refresh, and keeps none when relooking is off or the view outputs the key") {
    val p = "cwhk_full"
    seed(p)
    val query = lookup(p)
    created(s"${p}_v", query)
    EvaluationClock.withFixedClock(hours(1))(sql(s"REFRESH MATERIALIZED VIEW ${p}_v FULL").collect())
    assertMvCorrect(s"${p}_v", frozen(query, hours(1)))
    stored(s"${p}_v").takeRight(2) shouldBe Hidden
    sql(s"UPDATE ${p}_subs SET tier = 'iron' WHERE sub = 'd'")
    val after = refreshed(s"${p}_v", query, hours(3))
    regional(after)
    after(Relookup) shouldBe "lookups=1"

    spark.conf.set(FeatureGate.ClockWindowRelookupEnabledKey, "false")
    try created(s"${p}_off", query, hours(3))
    finally spark.conf.unset(FeatureGate.ClockWindowRelookupEnabledKey)
    stored(s"${p}_off") shouldBe Seq("id", "event_time", "tier")
    val keyed = query.replace("SELECT e.id,", "SELECT e.id, e.sub,")
    created(s"${p}_keyed", keyed, hours(3))
    stored(s"${p}_keyed") shouldBe Seq("id", "sub", "event_time", "tier")
    // Without the key, a lookup's change leaves the refresh to recompute the whole view.
    sql(s"UPDATE ${p}_subs SET tier = 'zinc' WHERE sub = 'a'")
    val off = refreshed(s"${p}_off", query, hours(4))
    off.keySet should not contain "clock_window_region"
    off("clock_window_region_skipped") should include("lookup")
  }
}
