package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** Views that read the clock, refreshed as CLOCK_WINDOW_RECOMPUTE under INCREMENTAL STRICT at controlled instants.
  * Each refresh must equal the query with every clock call replaced by the instant that refresh recorded.
  */
abstract class ClockWindowScenarios(slug: String, p: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "5f0c1a6e6b2b4f3d9a8e7c6b5a493827"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Long): Instant = T0.plusSeconds(n * 3600L)

  /** `query` as one statement at `at` reads it: every clock call replaced by its value, for an independent oracle. */
  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)|now\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def create(view: String, query: String, at: Instant, properties: Map[String, String] = Map.empty): Unit =
    EvaluationClock.withFixedClock(at) {
      val extra = properties.map { case (key, value) => s", '$key'='$value'" }.mkString
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$extra) " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  /** Refreshes `view` at `at` and returns its evidence. */
  private def refresh(view: String, at: Instant): JsonNode = EvaluationClock.withFixedClock(at) {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  /** The view equals its query at `at`, the refresh recorded `at` and VERIFY replays it from the evidence. */
  private def check(view: String, query: String, at: Instant, evidence: JsonNode): Unit = {
    assertMvCorrect(view, frozen(query, at))
    evidence.get("evaluation_clock").get("micros").asLong() shouldBe DateTimeUtils.instantToMicros(at)
    evidence.get("clock_binding").asText() shouldBe "bound"
    val refreshId = evidence.get("refresh_id").asText()
    val actual    = RefreshEvidence.actual(spark, view, refreshId)
    val columns   = actual.columns.toSeq
    val replayed  = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
    replayed.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(replayed).count() shouldBe 0L
  }

  private def strategy(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.refreshTypeName

  it("binds every clock call of a refresh to one recorded instant for an hour-exact lookback") {
    val src   = s"${p}events"
    val view  = s"${p}recent"
    val query = s"SELECT k, t, v FROM $src WHERE t >= current_timestamp() - INTERVAL 12 HOURS AND t <= now()"
    sql(s"CREATE TABLE $src (k INT, t TIMESTAMP, v STRING) USING DELTA")
    sql(s"""INSERT INTO $src VALUES
           |  (1, TIMESTAMP '2026-03-09 21:00:00', 'expires_first'),
           |  (2, TIMESTAMP '2026-03-10 01:30:00', 'expires_later'),
           |  (3, TIMESTAMP '2026-03-10 10:00:00', 'recent'),
           |  (4, TIMESTAMP '2026-03-10 12:00:00', 'future')""".stripMargin)
    create(view, query, T0)
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))

    check(view, query, hours(1), refresh(view, hours(1)))
    sql(s"INSERT INTO $src VALUES (5, TIMESTAMP '2026-03-10 11:45:00', 'new')")
    sql(s"DELETE FROM $src WHERE k = 2")
    check(view, query, hours(2), refresh(view, hours(2)))
    // A replaced input leaves no signed changes to apply; STRICT still recomputes the bounded window.
    sql(s"INSERT OVERWRITE TABLE $src VALUES (6, TIMESTAMP '2026-03-10 12:10:00', 'replaced')")
    check(view, query, hours(3), refresh(view, hours(3)))
    check(view, query, hours(48), refresh(view, hours(48)))
    // Turning clock windows off stops only new views from choosing them; this one keeps refreshing exactly.
    spark.conf.set(FeatureGate.ClockWindowEnabledKey, "false")
    try check(view, query, hours(72), refresh(view, hours(72)))
    finally spark.conf.unset(FeatureGate.ClockWindowEnabledKey)
  }

  it("evaluates clock projections, joins and aggregates at each refresh's instant across days") {
    val src  = s"${p}samples"
    val dim  = s"${p}owners"
    val view = s"${p}hourly"
    val query =
      s"""WITH params AS (
         |  SELECT DATE_TRUNC('HOUR', now()) - INTERVAL 47 HOURS AS first_start,
         |         current_timestamp() AS as_of, current_date() AS today
         |), windowed AS (
         |  SELECT s.k, s.t, p.first_start, p.as_of, p.today FROM $src s CROSS JOIN params p
         |  WHERE s.t >= p.first_start
         |)
         |SELECT w.k, o.owner,
         |       CAST(FLOOR((UNIX_SECONDS(w.t) - UNIX_SECONDS(w.first_start)) / 3600) AS INT) AS hour_index,
         |       COUNT(*) AS n,
         |       CASE WHEN MAX(w.t) < MAX(w.as_of) - INTERVAL 6 HOURS THEN 'stale' ELSE 'fresh' END AS status,
         |       MAX(w.today) AS as_of_date
         |FROM windowed w LEFT JOIN $dim o ON o.k = w.k
         |GROUP BY w.k, o.owner, CAST(FLOOR((UNIX_SECONDS(w.t) - UNIX_SECONDS(w.first_start)) / 3600) AS INT)""".stripMargin
    sql(s"CREATE TABLE $src (k INT, t TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE $dim (k INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES (1, 'alpha'), (2, 'beta')")
    sql(s"""INSERT INTO $src VALUES
           |  (1, TIMESTAMP '2026-03-08 09:10:00'), (1, TIMESTAMP '2026-03-08 12:00:00'),
           |  (1, TIMESTAMP '2026-03-10 09:59:00'), (2, TIMESTAMP '2026-03-10 03:00:00'),
           |  (3, TIMESTAMP '2026-03-09 23:30:00')""".stripMargin)
    create(view, query, T0)
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
    check(view, query, hours(5), refresh(view, hours(5)))
    sql(s"INSERT INTO $src VALUES (2, TIMESTAMP '2026-03-10 15:00:00')")
    sql(s"UPDATE $dim SET owner = 'gamma' WHERE k = 2")
    check(view, query, hours(14), refresh(view, hours(14)))
    check(view, query, hours(30), refresh(view, hours(30)))
  }

  it("maintains a snapshot interval shape: dedup, LEAD, range-joined deletes and a per-type horizon") {
    val events  = s"${p}res_events"
    val deletes = s"${p}res_deletes"
    val horizon = s"${p}res_horizon"
    val view    = s"${p}res_intervals"
    val query =
      s"""WITH parameters AS (
         |  SELECT DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 23 HOURS AS first_start_utc,
         |         DATE_TRUNC('HOUR', current_timestamp()) AS last_start_utc,
         |         current_timestamp() AS data_horizon_utc, 6 AS alert_hours
         |), deduplicated AS (
         |  SELECT resource_type, resource_key, event_time, COUNT(*) AS occurrences
         |  FROM $events GROUP BY resource_type, resource_key, event_time
         |), ordered_events AS (
         |  SELECT *, LEAD(event_time) OVER (PARTITION BY resource_type, resource_key ORDER BY event_time) AS next_event_time
         |  FROM deduplicated
         |), intervals AS (
         |  SELECT e.*, p.first_start_utc,
         |         COALESCE(LEAST(h.data_horizon_utc, p.data_horizon_utc), p.data_horizon_utc) AS data_horizon_utc,
         |         p.alert_hours
         |  FROM ordered_events e CROSS JOIN parameters p
         |  LEFT JOIN $horizon h ON e.resource_type = h.resource_type
         |  WHERE e.event_time >= p.first_start_utc - INTERVAL 6 HOURS AND e.event_time <= p.last_start_utc
         |), with_deletes AS (
         |  SELECT i.resource_type, i.resource_key, i.event_time, i.next_event_time, i.occurrences, i.first_start_utc,
         |         i.data_horizon_utc, i.alert_hours, MIN(d.deleted_at) AS deleted_at
         |  FROM intervals i LEFT JOIN $deletes d
         |    ON i.resource_type = d.resource_type AND i.resource_key = d.resource_key AND i.event_time <= d.deleted_at
         |   AND (i.next_event_time IS NULL OR i.next_event_time > d.deleted_at)
         |  GROUP BY i.resource_type, i.resource_key, i.event_time, i.next_event_time, i.occurrences, i.first_start_utc,
         |           i.data_horizon_utc, i.alert_hours
         |)
         |SELECT resource_type, resource_key, event_time, next_event_time, occurrences, deleted_at,
         |       CAST(CEIL((UNIX_MICROS(event_time) - UNIX_MICROS(first_start_utc)) / 3600000000.0) AS INT) AS start_index,
         |       CAST(FLOOR((UNIX_MICROS(data_horizon_utc) - UNIX_MICROS(first_start_utc)) / 3600000000.0) AS INT)
         |         - alert_hours + 1 AS pending_start_index,
         |       CASE WHEN deleted_at IS NOT NULL THEN 'deleted'
         |            WHEN next_event_time IS NULL AND event_time < data_horizon_utc - INTERVAL 6 HOURS THEN 'stale'
         |            ELSE 'tracked' END AS status
         |FROM with_deletes""".stripMargin
    sql(s"CREATE TABLE $events (resource_type STRING, resource_key STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE $deletes (resource_type STRING, resource_key STRING, deleted_at TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE $horizon (resource_type STRING, data_horizon_utc TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $events VALUES
           |  ('vm', 'a', TIMESTAMP '2026-03-08 10:00:00'), ('vm', 'a', TIMESTAMP '2026-03-09 08:00:00'),
           |  ('vm', 'a', TIMESTAMP '2026-03-09 08:00:00'), ('vm', 'a', TIMESTAMP '2026-03-10 02:00:00'),
           |  ('vm', 'b', TIMESTAMP '2026-03-09 13:00:00'), ('db', 'c', TIMESTAMP '2026-03-09 20:15:00'),
           |  ('db', 'c', TIMESTAMP '2026-03-10 09:00:00')""".stripMargin)
    sql(s"""INSERT INTO $deletes VALUES
           |  ('vm', 'b', TIMESTAMP '2026-03-09 18:00:00'), ('vm', 'a', TIMESTAMP '2026-03-01 00:00:00')""".stripMargin)
    sql(s"INSERT INTO $horizon VALUES ('vm', TIMESTAMP '2026-03-10 08:00:00')")
    create(view, query, T0)
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    val window =
      ClockWindow
        .recorded(MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.properties)
        .get
    val bounded = (0 until window.get("bounds").size()).map(i => window.get("bounds").get(i).get("input").asText())
    bounded.map(_.split('.').last).toSet shouldBe Set(events, deletes)
    // The horizon reaches the result only through the resource types of bounded events.
    window.get("lookups").size() shouldBe 0
    window.get("probes").get(0).get("input").asText().split('.').last shouldBe horizon
    window.get("probes").get(0).get("keys").get(0).asText() shouldBe "resource_type"
    assertMvCorrect(view, frozen(query, T0))

    check(view, query, hours(3), refresh(view, hours(3)))
    sql(
      s"INSERT INTO $events VALUES ('vm', 'b', TIMESTAMP '2026-03-10 12:30:00'), ('db', 'd', TIMESTAMP '2026-03-10 13:00:00')"
    )
    sql(s"INSERT INTO $deletes VALUES ('db', 'c', TIMESTAMP '2026-03-10 10:00:00')")
    sql(s"UPDATE $horizon SET data_horizon_utc = TIMESTAMP '2026-03-10 13:30:00' WHERE resource_type = 'vm'")
    check(view, query, hours(4), refresh(view, hours(4)))
    check(view, query, hours(26), refresh(view, hours(26)))
  }

  it("keeps clock labels over a small state view STRICT and lets a downstream view consume their changes") {
    val publications = s"${p}publications"
    val state        = s"${p}publication_state"
    val labels       = s"${p}publication_status"
    val ready        = s"${p}ready_publishers"
    sql(
      s"CREATE TABLE $publications (publisher STRING, registry_started_at TIMESTAMP, observation_started_at TIMESTAMP, rows BIGINT) USING DELTA"
    )
    sql(s"""INSERT INTO $publications VALUES
           |  ('loader', TIMESTAMP '2026-03-10 05:00:00', TIMESTAMP '2026-03-10 06:00:00', 10),
           |  ('loader', TIMESTAMP '2026-03-09 05:00:00', TIMESTAMP '2026-03-09 06:00:00', 4),
           |  ('reporter', TIMESTAMP '2026-03-09 18:00:00', TIMESTAMP '2026-03-09 19:00:00', 7)""".stripMargin)
    sql(
      s"CREATE MATERIALIZED VIEW $state REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT publisher, MAX(registry_started_at) AS registry_started_at, " +
        s"MAX(observation_started_at) AS observation_started_at, SUM(rows) AS rows FROM $publications GROUP BY publisher"
    ).collect()
    val labelQuery =
      s"""SELECT publisher, rows,
         |       CASE WHEN GREATEST(registry_started_at, observation_started_at)
         |                 BETWEEN current_timestamp() - INTERVAL 12 HOURS AND current_timestamp()
         |            THEN 'publication_in_progress' ELSE 'ready' END AS publication_status
         |FROM $state""".stripMargin
    create(labels, labelQuery, T0)
    strategy(labels) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    val readyQuery = s"SELECT publisher, rows FROM $labels WHERE publication_status = 'ready'"
    sql(s"CREATE MATERIALIZED VIEW $ready REFRESH POLICY INCREMENTAL STRICT AS $readyQuery").collect()
    strategy(ready) should not be RefreshTypeCode.FullRefreshName
    assertMvCorrect(labels, frozen(labelQuery, T0))
    assertMvCorrect(ready, frozen(readyQuery, T0))

    // Twelve hours after its last start, the loader's publication stops being in progress without any input change.
    check(labels, labelQuery, hours(8), refresh(labels, hours(8)))
    refreshMv(ready)
    assertMvCorrect(ready, readyQuery)
    sql(
      s"INSERT INTO $publications VALUES ('reporter', TIMESTAMP '2026-03-10 18:00:00', TIMESTAMP '2026-03-10 18:30:00', 3)"
    )
    refreshMv(state)
    check(labels, labelQuery, hours(9), refresh(labels, hours(9)))
    refreshMv(ready)
    assertMvCorrect(ready, readyQuery)
  }

  it("evaluates the latest snapshot at the refresh instant over an integer date-key lookback") {
    val daily = s"${p}partition_daily"
    val view  = s"${p}sla_verdict"
    val query =
      s"""WITH evaluation_clock AS (SELECT current_timestamp() AS evaluation_at_utc),
         |snapshots AS (
         |  SELECT table_id, date_key, MAX(observed_at) AS observed_at FROM $daily
         |  WHERE date_key >= CAST(DATE_FORMAT(DATE_SUB(current_date(), 3), 'yyyyMMdd') AS INT)
         |  GROUP BY table_id, date_key
         |), bounds AS (
         |  SELECT s.table_id, s.date_key, s.observed_at,
         |         CASE WHEN s.date_key = MAX(s.date_key) OVER () THEN e.evaluation_at_utc ELSE s.observed_at END
         |           AS evaluation_at_utc
         |  FROM snapshots s CROSS JOIN evaluation_clock e
         |)
         |SELECT table_id, date_key, evaluation_at_utc,
         |       CASE WHEN evaluation_at_utc > observed_at + INTERVAL 1 DAY THEN 'breached' ELSE 'met' END AS verdict
         |FROM bounds""".stripMargin
    sql(s"CREATE TABLE $daily (table_id STRING, date_key INT, observed_at TIMESTAMP) USING DELTA")
    sql(
      s"""INSERT INTO $daily VALUES
           |  ('t1', 20260305, TIMESTAMP '2026-03-05 01:00:00'), ('t1', 20260308, TIMESTAMP '2026-03-08 01:00:00'),
           |  ('t1', 20260310, TIMESTAMP '2026-03-10 01:00:00'), ('t2', 20260310, TIMESTAMP '2026-03-09 20:00:00')""".stripMargin
    )
    create(view, query, T0)
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
    check(view, query, hours(12), refresh(view, hours(12)))
    sql(s"INSERT INTO $daily VALUES ('t1', 20260311, TIMESTAMP '2026-03-11 02:00:00')")
    check(view, query, hours(20), refresh(view, hours(20)))
    check(view, query, hours(70), refresh(view, hours(70)))
  }

  it("binds CURRENT_DATE across a CROSS JOIN to a global aggregate") {
    val base = s"${p}base"
    val view = s"${p}crossed"
    val query =
      s"""SELECT b.k, b.d FROM $base b CROSS JOIN (SELECT MAX(ts) AS m FROM $base) w
         |WHERE b.d >= DATE_SUB(current_date(), 7) AND b.ts <= w.m""".stripMargin
    sql(s"CREATE TABLE $base (k INT, d DATE, ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $base VALUES
           |  (1, DATE '2026-03-01', TIMESTAMP '2026-03-01 00:00:00'), (2, DATE '2026-03-05', TIMESTAMP '2026-03-05 00:00:00'),
           |  (3, DATE '2026-03-10', TIMESTAMP '2026-03-10 09:00:00')""".stripMargin)
    create(view, query, T0)
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
    sql(s"INSERT INTO $base VALUES (4, DATE '2026-03-11', TIMESTAMP '2026-03-11 06:00:00')")
    check(view, query, hours(24), refresh(view, hours(24)))
    sql(s"DELETE FROM $base WHERE k = 3")
    check(view, query, hours(96), refresh(view, hours(96)))
  }

  it("keeps a daily state spine counted back from CURRENT_DATE() exact across days") {
    val enriched     = s"${p}rollout_enriched"
    val dates        = s"${p}dim_date"
    val states       = s"${p}dim_rollout_state"
    val groups       = s"${p}dim_service_group"
    val environments = s"${p}dim_environment"
    val view         = s"${p}rollout_state_daily"
    val query =
      s"""WITH rollouts AS (
         |  SELECT e.service_group, e.environment,
         |    CAST(DATE_FORMAT(e.start_time, 'yyyyMMdd') AS INT) AS date_key,
         |    CASE WHEN e.is_success THEN 1 WHEN e.is_degraded THEN 4 WHEN e.is_failure THEN 2
         |         WHEN e.is_in_flight THEN 3 ELSE -1 END AS state_key,
         |    e.duration_seconds
         |  FROM $enriched e WHERE e.start_time IS NOT NULL
         |), observed AS (
         |  SELECT service_group, environment, MIN(date_key) AS first_date_key, MAX(date_key) AS last_date_key
         |  FROM rollouts GROUP BY service_group, environment
         |), window_bounds AS (
         |  SELECT MIN(first_date_key) AS min_date_key, MAX(last_date_key) AS max_date_key FROM observed
         |), spine_dates AS (
         |  SELECT d.date_key, d.date FROM $dates d CROSS JOIN window_bounds w
         |  WHERE d.date_key BETWEEN w.min_date_key AND w.max_date_key AND d.date >= DATE_SUB(CURRENT_DATE(), 3)
         |), spine AS (
         |  SELECT sd.date_key, o.service_group, o.environment, s.state_key
         |  FROM spine_dates sd CROSS JOIN observed o CROSS JOIN $states s
         |), actual AS (
         |  SELECT date_key, service_group, environment, state_key, COUNT(*) AS rollout_count,
         |         AVG(duration_seconds) AS mean_duration_seconds
         |  FROM rollouts GROUP BY date_key, service_group, environment, state_key
         |), joined AS (
         |  SELECT sp.date_key, sp.service_group, sp.environment, sp.state_key,
         |         CAST(COALESCE(a.rollout_count, 0) AS INT) AS rollout_count, a.mean_duration_seconds
         |  FROM spine sp LEFT JOIN actual a
         |    ON sp.date_key = a.date_key AND sp.service_group = a.service_group
         |   AND sp.environment = a.environment AND sp.state_key = a.state_key
         |)
         |SELECT CAST(ROW_NUMBER() OVER (
         |         ORDER BY j.date_key, j.service_group, j.environment, j.state_key, STRUCT(*)) AS INT)
         |         AS rollout_state_daily_key,
         |       j.date_key, dsg.service_group_key, de.environment_key, j.state_key, j.service_group, j.environment,
         |       j.rollout_count, CAST(ROUND(j.mean_duration_seconds, 2) AS DOUBLE) AS mean_duration_seconds,
         |       (j.rollout_count > 0) AS has_activity
         |FROM joined j
         |LEFT JOIN $groups dsg ON j.service_group = dsg.service_group
         |LEFT JOIN $environments de ON j.environment = de.environment""".stripMargin
    sql(s"""CREATE TABLE $enriched (service_group STRING, environment STRING, start_time TIMESTAMP,
           |  is_success BOOLEAN, is_degraded BOOLEAN, is_failure BOOLEAN, is_in_flight BOOLEAN,
           |  duration_seconds DOUBLE) USING DELTA""".stripMargin)
    sql(s"CREATE TABLE $dates (date_key INT, date DATE) USING DELTA")
    sql(s"CREATE TABLE $states (state_key INT, state STRING) USING DELTA")
    sql(s"CREATE TABLE $groups (service_group STRING, service_group_key INT) USING DELTA")
    sql(s"CREATE TABLE $environments (environment STRING, environment_key INT) USING DELTA")
    sql(s"""INSERT INTO $dates SELECT CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT), day
           |FROM (SELECT EXPLODE(SEQUENCE(DATE '2026-03-01', DATE '2026-03-20')) AS day)""".stripMargin)
    sql(
      s"INSERT INTO $states VALUES (1, 'success'), (2, 'failure'), (3, 'in_flight'), (4, 'degraded'), (-1, 'unknown')"
    )
    sql(s"INSERT INTO $groups VALUES ('sg1', 10), ('sg2', 20)")
    sql(s"INSERT INTO $environments VALUES ('prod', 1), ('test', 2)")
    sql(s"""INSERT INTO $enriched VALUES
           |  ('sg1', 'prod', TIMESTAMP '2026-03-02 10:00:00', true, false, false, false, 60.0),
           |  ('sg1', 'prod', TIMESTAMP '2026-03-09 10:00:00', false, false, true, false, 30.0),
           |  ('sg2', 'test', TIMESTAMP '2026-03-10 08:00:00', false, false, false, true, 12.5)""".stripMargin)
    create(view, query, T0)
    // The STRUCT(*) tiebreak that STRICT's tie check needs leaves this spine to the clock-window recompute.
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
    sql(s"""INSERT INTO $enriched VALUES
           |  ('sg1', 'prod', TIMESTAMP '2026-03-11 07:00:00', true, false, false, false, 45.0),
           |  ('sg3', 'prod', TIMESTAMP '2026-03-12 01:00:00', false, true, false, false, 5.0)""".stripMargin)
    check(view, query, hours(24), refresh(view, hours(24)))
    check(view, query, hours(72), refresh(view, hours(72)))
    sql(s"DELETE FROM $enriched WHERE service_group = 'sg2'")
    check(view, query, hours(96), refresh(view, hours(96)))
  }

  it(
    "refuses an unbounded input over the lookup limit at CREATE, records one that outgrew it at refresh and stops " +
      "before scanning a probe that outgrew its limit"
  ) {
    val src  = s"${p}catalog"
    val view = s"${p}catalog_age"
    val query =
      s"SELECT name, CAST((UNIX_SECONDS(current_timestamp()) - UNIX_SECONDS(updated_at)) / 3600 AS BIGINT) AS age_hours " +
        s"FROM $src WHERE updated_at <= current_timestamp()"
    sql(s"CREATE TABLE $src (name STRING, updated_at TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', TIMESTAMP '2026-03-01 00:00:00'), ('b', TIMESTAMP '2026-03-10 09:00:00')")
    spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "1")
    try {
      val refused = intercept[AnalysisException](create(view, query, T0))
      refused.getMessage should include(ClockWindow.UnboundedInput)
      refused.getMessage should include(src)
      spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "16m")
      create(view, query, T0)
      strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
      sql(s"INSERT INTO $src VALUES ('c', TIMESTAMP '2026-03-10 10:00:00')")
      spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "1")
      val evidence = refresh(view, hours(2))
      check(view, query, hours(2), evidence)
      val lookup = evidence.get("clock_window").get("lookups").get(0)
      lookup.get("input").asText().split('.').last shouldBe src
      lookup.get("lookup_bytes").asLong() should be > 1L
      lookup.get("oversized").asBoolean() shouldBe true

      // A materialized view whose own clock window bounds every row holds only that window, so a view reading it
      // whole needs no lookup allowance. One without such a window stays a lookup.
      val events  = s"${p}audit_events"
      val recent  = s"${p}audit_recent"
      val history = s"${p}audit_history"
      val ages    = s"${p}audit_ages"
      def over(input: String) =
        s"SELECT k, CAST((UNIX_SECONDS(current_timestamp()) - UNIX_SECONDS(t)) / 3600 AS BIGINT) AS age_hours " +
          s"FROM $input WHERE t <= current_timestamp()"
      sql(s"CREATE TABLE $events (k INT, t TIMESTAMP) USING DELTA")
      sql(s"INSERT INTO $events VALUES (1, TIMESTAMP '2026-03-10 09:00:00'), (2, TIMESTAMP '2026-03-01 00:00:00')")
      create(recent, s"SELECT k, t FROM $events WHERE t >= current_timestamp() - INTERVAL 24 HOURS", T0)
      create(history, s"SELECT k, t FROM $events", T0)
      val unbounded = intercept[AnalysisException](create(s"${p}audit_all_ages", over(history), T0))
      unbounded.getMessage should include(ClockWindow.UnboundedInput)
      unbounded.getMessage should include(history)
      create(ages, over(recent), T0)
      strategy(ages) shouldBe RefreshTypeCode.ClockWindowRecomputeName
      assertMvCorrect(ages, frozen(over(recent), T0))
      sql(s"INSERT INTO $events VALUES (3, TIMESTAMP '2026-03-10 11:00:00')")
      refresh(recent, hours(2))
      val windowed = refresh(ages, hours(2))
      check(ages, over(recent), hours(2), windowed)
      windowed.get("clock_window").get("lookups").size() shouldBe 0
      windowed.get("clock_window").get("windowed_views").get(0).asText().split('.').last shouldBe recent

      // A probe that outgrows the view's limit after CREATE stops each refresh before it is scanned, whether an append
      // or a replacement grew it. The view keeps its rows until a larger limit admits the probe.
      val usage    = s"${p}probe_usage"
      val accounts = s"${p}probe_accounts"
      val access   = s"${p}probe_access"
      val keyed =
        s"SELECT r.k, c.account_key, CAST((UNIX_SECONDS(current_timestamp()) - UNIX_SECONDS(r.t)) / 3600 AS BIGINT) " +
          s"AS age_hours FROM $usage r INNER JOIN $accounts c ON r.account_id = c.account_id " +
          "WHERE r.t >= current_timestamp() - INTERVAL 24 HOURS"
      sql(s"CREATE TABLE $usage (k INT, account_id BIGINT, t TIMESTAMP) USING DELTA")
      sql(s"CREATE TABLE $accounts (account_key BIGINT, account_id BIGINT) USING DELTA")
      sql(
        s"INSERT INTO $usage VALUES (1, 100, TIMESTAMP '2026-03-10 09:00:00'), " +
          "(2, 200, TIMESTAMP '2026-03-10 01:00:00')"
      )
      sql(s"INSERT INTO $accounts VALUES (1, 100), (2, 200)")
      def accountBytes: Long = DeltaLog.forTable(spark, TableIdentifier(accounts)).update().sizeInBytes
      create(access, keyed, T0, Map(ClockWindow.ProbeLimitProperty -> accountBytes.toString))
      strategy(access) shouldBe RefreshTypeCode.ClockWindowRecomputeName
      def stopped(at: Instant): Unit = {
        val halted = intercept[AnalysisException](refresh(access, at)).getMessage
        Seq(ClockWindow.ProbeTooLarge, access, accounts, s"($accountBytes bytes)", ClockWindow.ProbeLimitProperty)
          .foreach(part => halted should include(part))
        assertMvCorrect(access, frozen(keyed, T0))
      }
      sql(s"INSERT INTO $accounts VALUES (3, 300)")
      stopped(hours(3))
      sql(s"INSERT OVERWRITE TABLE $accounts SELECT id, id * 100 FROM range(1, 1000)")
      stopped(hours(4))
      spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "16m")
      check(access, keyed, hours(5), refresh(access, hours(5)))
    } finally spark.conf.unset(FeatureGate.ClockWindowMaxLookupBytesKey)
  }

  it("takes the lookup limit from the view's TBLPROPERTIES before the session's") {
    val src  = s"${p}ledger"
    val view = s"${p}ledger_ages"
    val query =
      s"SELECT name, CAST((UNIX_SECONDS(current_timestamp()) - UNIX_SECONDS(updated_at)) / 3600 AS BIGINT) AS age_hours " +
        s"FROM $src WHERE updated_at <= current_timestamp()"
    sql(s"CREATE TABLE $src (name STRING, updated_at TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', TIMESTAMP '2026-03-01 00:00:00'), ('b', TIMESTAMP '2026-03-10 09:00:00')")
    def limited(limit: String)             = Map(ClockWindow.LookupLimitProperty -> limit)
    val sixteen                            = 16L * 1024L * 1024L
    def lookup(window: JsonNode): JsonNode = window.get("clock_window").get("lookups").get(0)
    // The session allows no lookup; the view's own limit admits it at EXPLAIN, CREATE and each refresh.
    spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "1")
    try {
      val explained = EvaluationClock.withFixedClock(T0) {
        json.readTree(
          sql(
            s"EXPLAIN CREATE MATERIALIZED VIEW ${p}ledger_explain TBLPROPERTIES " +
              s"('${ClockWindow.LookupLimitProperty}'='16m') REFRESH POLICY INCREMENTAL STRICT AS $query"
          ).head().getString(0)
        )
      }
      explained.get("blockers").size() shouldBe 0
      lookup(explained).get("max_lookup_bytes").asLong() shouldBe sixteen
      create(view, query, T0, limited("16m"))
      strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
      sql(s"INSERT INTO $src VALUES ('c', TIMESTAMP '2026-03-10 10:00:00')")
      val evidence = refresh(view, hours(1))
      check(view, query, hours(1), evidence)
      lookup(evidence).get("max_lookup_bytes").asLong() shouldBe sixteen
      lookup(evidence).get("oversized").asBoolean() shouldBe false
    } finally spark.conf.unset(FeatureGate.ClockWindowMaxLookupBytesKey)
    // Under the 16 MiB default, a smaller limit of the view's own refuses its lookup and names the property.
    val refused = intercept[AnalysisException](create(s"${p}ledger_small", query, T0, limited("1")))
    refused.getMessage should include(ClockWindow.UnboundedInput)
    refused.getMessage should include(s"exceed ${ClockWindow.LookupLimitProperty} (")
    val invalid = intercept[IllegalArgumentException](create(s"${p}ledger_typo", query, T0, limited("lots")))
    invalid.getMessage should include(s"${ClockWindow.LookupLimitProperty} must be a size in bytes")
  }

  it("explains the strategy and the proven bound of each UNION ALL branch") {
    val left  = s"${p}left_reads"
    val right = s"${p}right_reads"
    for (table <- Seq(left, right)) sql(s"CREATE TABLE $table (k INT, t TIMESTAMP) USING DELTA")
    val query =
      s"SELECT k, t FROM (SELECT k, t FROM $left UNION ALL SELECT k, t FROM $right) u " +
        "WHERE t >= current_timestamp() - INTERVAL 168 HOURS"
    val explained = json.readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${p}explained AS $query").head().getString(0))
    val window    = explained.get("clock_window")
    window.get("strategy").asText() shouldBe RefreshTypeCode.ClockWindowRecomputeName
    window.get("policies").toString should include("INCREMENTAL STRICT")
    val bounds = window.get("bounds")
    (0 until bounds.size()).map(i => bounds.get(i).get("input").asText().split('.').last).toSet shouldBe Set(
      left,
      right
    )
    (0 until bounds.size()).foreach(i => bounds.get(i).get("bound").asText() should include("current_timestamp()"))
  }
}

class ClockWindowCdfSpec
    extends ClockWindowScenarios("clock-window-cdf", "cwc_")
    with org.openivm.spark.parity.base.CdfMode {
  itCdf("skips the write while no input changes and every clock expression keeps its value") {
    val src  = "cwc_idle_src"
    val view = "cwc_idle"
    val query =
      s"SELECT k, DATE_TRUNC('HOUR', now()) AS hour FROM $src WHERE t >= DATE_TRUNC('HOUR', now()) - INTERVAL 2 HOURS"
    sql(s"CREATE TABLE $src (k INT, t TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, TIMESTAMP '2026-03-10 09:00:00'), (2, TIMESTAMP '2026-03-10 07:00:00')")
    EvaluationClock.withFixedClock(Instant.parse("2026-03-10T10:05:00Z")) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    val version = mvDataVersion(view)
    EvaluationClock.withFixedClock(Instant.parse("2026-03-10T10:55:00Z"))(refreshMv(view))
    mvDataVersion(view) shouldBe version
    EvaluationClock.withFixedClock(Instant.parse("2026-03-10T11:05:00Z"))(refreshMv(view))
    mvDataVersion(view) should be > version
    assertMvCorrect(
      view,
      s"SELECT k, TIMESTAMP '2026-03-10 11:00:00' AS hour FROM $src WHERE t >= TIMESTAMP '2026-03-10 09:00:00'"
    )
  }
}

class ClockWindowInterceptSpec
    extends ClockWindowScenarios("clock-window-intercept", "cwi_")
    with org.openivm.spark.parity.base.InterceptMode

/** The scenarios on Fabric's table defaults: with deletion vectors on, a DELETE, an UPDATE and a refresh's MERGE mark
  * rows of existing files instead of rewriting them.
  */
class ClockWindowDeletionVectorCdfSpec
    extends ClockWindowScenarios("clock-window-dv", "cwv_")
    with org.openivm.spark.parity.base.CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true")

  it("deletes the rows of its inputs through deletion vectors") {
    sql("CREATE TABLE cwv_dv_probe (k INT) USING DELTA")
    sql("INSERT INTO cwv_dv_probe VALUES (1), (2), (3)")
    sql("DELETE FROM cwv_dv_probe WHERE k = 2")
    val log = org.apache.spark.sql.delta.DeltaLog
      .forTable(spark, org.apache.spark.sql.catalyst.TableIdentifier("cwv_dv_probe"))
    log.update().allFiles.toDF().where("deletionVector IS NOT NULL").count() should be > 0L
  }
}
