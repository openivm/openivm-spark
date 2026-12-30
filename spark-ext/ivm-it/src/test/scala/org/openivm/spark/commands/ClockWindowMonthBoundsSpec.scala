package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** Month arithmetic on the clock starts a window that never moves back, so it bounds an input as reporting
  * views write their window starts. The lookup limit is one byte:
  * CREATE refuses any input it would read whole, so each view here is created only if every input is bounded or is
  * a view bounded that way. The clock starts two days before a month end, so refreshes cross month boundaries.
  */
class ClockWindowMonthBoundsSpec extends IvmParitySpecBase("clock-window-month-bounds") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "3c9e5a7d1f2b4c6e8a0b1d3f5e7a9c2b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-29T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  /** The inputs that admitting `query` bounds, reads as windowed views and reads whole, by short name. */
  private def admitted(query: String): (Set[String], Set[String], Set[String]) = {
    val analyzed = spark.sql(query).queryExecution.analyzed
    val sources  = MvCommandHelper.collectSourceSchemas(analyzed)._1
    ClockWindow.admit(spark, analyzed, sources, refuseOversized = false) match {
      case Right(admission) =>
        def short(name: String) = name.split('.').last
        (
          admission.bounds.map(b => short(b.input)).toSet,
          admission.views.map(short).toSet,
          admission.lookups.map(l => short(l.input)).toSet
        )
      case Left(refusal) => fail(s"CLOCK_WINDOW_RECOMPUTE does not admit the query: ${refusal.message}")
    }
  }

  private def create(view: String, query: String, recomputed: Boolean = true): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
      val strategy =
        MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.refreshTypeName
      if (recomputed) strategy shouldBe RefreshTypeCode.ClockWindowRecomputeName
      else strategy should not be RefreshTypeCode.FullRefreshName
      assertMvCorrect(view, frozen(query, T0))
    }

  /** Refreshes `view` at `at`: it equals its query at `at`, and a clock-window view reads no input whole. */
  private def refreshAndCheck(view: String, query: String, at: Instant, recomputed: Boolean = true): Unit = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    evidence.get("evaluation_clock").get("micros").asLong() shouldBe DateTimeUtils.instantToMicros(at)
    if (recomputed) evidence.get("clock_window").get("lookups").size() shouldBe 0
  }

  private def none = Set.empty[String]

  // An exact clocked strategy keeps a view whose clock only filters its rows or keys its days. An age in hours gives
  // a view a clock that only CLOCK_WINDOW_RECOMPUTE maintains.
  private def hoursSince(column: String): String =
    s"CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(CAST($column AS TIMESTAMP))) / 3600 AS BIGINT)"

  // A rolling resource window: the 28-day consumption of each report date over the last 12 months,
  // a date spine from an ADD_MONTHS start range-joined to the daily rows that the same start bounds.
  private def resourceWindow(daily: String, aged: Boolean): String =
    s"""WITH report_dates AS (
       |  SELECT report_date FROM (
       |    SELECT EXPLODE(CASE
       |      WHEN ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -12) <= DATE_SUB(CURRENT_DATE(), 1)
       |        THEN SEQUENCE(ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -12), DATE_SUB(CURRENT_DATE(), 1), INTERVAL 1 DAY)
       |      ELSE CAST(ARRAY() AS ARRAY<DATE>)
       |    END) AS report_date
       |  )
       |)
       |SELECT d.report_date, r.resource_key, SUM(r.consumption) AS consumption_28d
       |  ${if (aged) s", ${hoursSince("d.report_date")} AS report_age_hours" else ""}
       |FROM report_dates d
       |INNER JOIN $daily r ON r.snapshot_date BETWEEN DATE_SUB(d.report_date, 27) AND d.report_date
       |WHERE r.snapshot_date >= DATE_SUB(ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -12), 27)
       |  AND r.snapshot_date <= DATE_SUB(CURRENT_DATE(), 1)
       |GROUP BY d.report_date, r.resource_key""".stripMargin

  it("bounds rolling, as-of and parameterized window starts written with ADD_MONTHS") {
    sql("CREATE TABLE cwm_storage (resource_key STRING, event_time TIMESTAMP, used_mb DOUBLE) USING DELTA")
    sql("CREATE TABLE cwm_daily (resource_key STRING, snapshot_date DATE, consumption DOUBLE) USING DELTA")
    sql(
      "CREATE TABLE cwm_status (device_key STRING, device_state STRING, " +
        "ingested_at TIMESTAMP, event_month STRING) USING DELTA"
    )
    // Each input holds a row before its window, rows that later starts pass, and a recent row.
    sql("""INSERT INTO cwm_storage VALUES
          |  ('db1', TIMESTAMP '2024-02-29 23:00:00', 1.0), ('db1', TIMESTAMP '2024-03-01 08:00:00', 2.0),
          |  ('db2', TIMESTAMP '2024-03-03 12:00:00', 3.0), ('db2', TIMESTAMP '2024-03-31 09:00:00', 4.0),
          |  ('db1', TIMESTAMP '2026-03-28 22:00:00', 5.0)""".stripMargin)
    sql("""INSERT INTO cwm_daily VALUES
          |  ('r1', DATE '2025-02-28', 1.0), ('r1', DATE '2025-03-01', 2.0), ('r2', DATE '2025-03-05', 3.0),
          |  ('r2', DATE '2025-04-29', 4.0), ('r1', DATE '2026-03-27', 5.0)""".stripMargin)
    sql("""INSERT INTO cwm_status VALUES
          |  ('m1', 'Connected', TIMESTAMP '2025-02-27 06:00:00', '202502'),
          |  ('m1', 'Expired', TIMESTAMP '2025-03-20 06:00:00', '202503'),
          |  ('m2', 'Connected', TIMESTAMP '2026-03-28 08:00:00', '202603')""".stripMargin)

    val views = Seq(
      // An as-of history: the as-of start is 24 months before yesterday, and the source start 27 days before that.
      (
        "cwm_storage_daily",
        "cwm_storage",
        """SELECT resource_key, CAST(event_time AS DATE) AS snapshot_date, MAX(used_mb) AS used_mb,
          |  CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(MAX(event_time))) / 3600 AS BIGINT) AS hours_since
          |FROM cwm_storage
          |WHERE event_time >= CAST(DATE_SUB(ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -24), 27) AS TIMESTAMP)
          |  AND event_time < CAST(DATE_ADD(DATE_SUB(CURRENT_DATE(), 1), 1) AS TIMESTAMP)
          |GROUP BY resource_key, CAST(event_time AS DATE)""".stripMargin
      ),
      ("cwm_resource_window", "cwm_daily", resourceWindow("cwm_daily", aged = true)),
      // A parameterized history: a one-row parameters CTE holds the 12-month start, read at month granularity.
      (
        "cwm_device_state",
        "cwm_status",
        """WITH parameters AS (
          |  SELECT ADD_MONTHS(CURRENT_DATE(), -12) AS start_date,
          |    DATE_ADD(ADD_MONTHS(CURRENT_DATE(), -12), -27) AS read_start_date,
          |    CURRENT_DATE() AS end_date
          |)
          |SELECT e.device_key, COUNT(*) AS events, MAX(e.ingested_at) AS last_ingest,
          |  CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(MAX(e.ingested_at))) / 3600 AS BIGINT)
          |    AS hours_since_last
          |FROM cwm_status e
          |CROSS JOIN parameters p
          |WHERE e.event_month BETWEEN DATE_FORMAT(p.read_start_date, 'yyyyMM')
          |  AND DATE_FORMAT(p.end_date, 'yyyyMM')
          |GROUP BY e.device_key""".stripMargin
      )
    )
    views.foreach { case (view, input, query) =>
      admitted(query) shouldBe ((Set(input), none, none))
      create(view, query)
    }
    views.foreach { case (view, _, query) => refreshAndCheck(view, query, days(2)) }
    sql("INSERT INTO cwm_storage VALUES ('db3', TIMESTAMP '2026-03-31 01:00:00', 6.0)")
    sql("INSERT INTO cwm_daily VALUES ('r3', DATE '2026-03-31', 6.0)")
    sql("INSERT INTO cwm_status VALUES ('m3', 'Connected', TIMESTAMP '2026-04-01 02:00:00', '202604')")
    // On April 1 and May 1 every start moves past rows the earlier refreshes kept.
    views.foreach { case (view, _, query) => refreshAndCheck(view, query, days(3)) }
    views.foreach { case (view, _, query) => refreshAndCheck(view, query, days(33)) }
  }

  it("counts a view bounded through ADD_MONTHS as a windowed view for the views that read it") {
    sql("CREATE TABLE cwm_daily_b (resource_key STRING, snapshot_date DATE, consumption DOUBLE) USING DELTA")
    sql(
      """INSERT INTO cwm_daily_b VALUES
          |  ('r1', DATE '2025-03-01', 2.0), ('r2', DATE '2025-03-05', 3.0), ('r1', DATE '2026-03-27', 5.0)""".stripMargin
    )
    val upstream = resourceWindow("cwm_daily_b", aged = false)
    // An exact strategy may keep the window view; its rows are bounded either way.
    create("cwm_window_b", upstream, recomputed = false)
    // The report's age reads the clock, so the reader recomputes at each refresh and reads the window view whole.
    val reader =
      "SELECT w.report_date, w.resource_key, w.consumption_28d, " +
        s"${hoursSince("w.report_date")} AS age_hours FROM cwm_window_b w"
    admitted(reader) shouldBe ((none, Set("cwm_window_b"), none))
    create("cwm_window_ages", reader)

    sql("INSERT INTO cwm_daily_b VALUES ('r3', DATE '2026-03-31', 6.0)")
    for (at <- Seq(days(3), days(33))) {
      refreshAndCheck("cwm_window_b", upstream, at, recomputed = false)
      refreshAndCheck("cwm_window_ages", reader, at)
    }
  }

  it("checks a shared upstream separately when only one path reaches it within the depth limit") {
    sql("CREATE TABLE cwm_days (d DATE) USING DELTA")
    sql("INSERT INTO cwm_days VALUES (DATE '2026-03-26')")
    create("cwm_link0", "SELECT d FROM cwm_days WHERE d >= ADD_MONTHS(CURRENT_DATE(), -1)", recomputed = false)
    (1 to 4).foreach { i =>
      create(s"cwm_link$i", s"SELECT d FROM cwm_link${i - 1}", recomputed = false)
    }
    def branch(i: Int) = s"SELECT d, CURRENT_TIMESTAMP() AS observed FROM cwm_link$i"
    val expected       = (none, Set("cwm_link3"), Set("cwm_link4"))
    admitted(Seq(3, 4, 3).map(branch).mkString(" UNION ALL ")) shouldBe expected
    admitted(Seq(4, 3, 4).map(branch).mkString(" UNION ALL ")) shouldBe expected
  }

  it("bounds a date less a year-month interval across a month end it clamps to") {
    sql("CREATE TABLE cwm_events (k INT, t TIMESTAMP) USING DELTA")
    sql("""INSERT INTO cwm_events VALUES
          |  (1, TIMESTAMP '2026-02-27 23:00:00'), (2, TIMESTAMP '2026-02-28 10:00:00'),
          |  (3, TIMESTAMP '2026-03-01 09:00:00'), (4, TIMESTAMP '2026-03-29 08:00:00')""".stripMargin)
    val query =
      "SELECT k, t FROM cwm_events WHERE t >= CAST(CURRENT_DATE() - INTERVAL 1 MONTH AS TIMESTAMP) " +
        "AND t <= CURRENT_TIMESTAMP()"
    admitted(query) shouldBe ((Set("cwm_events"), none, none))
    create("cwm_recent", query)
    // A month before March 29 and before March 31 is February 28; a month before April 1 is March 1.
    refreshAndCheck("cwm_recent", query, days(2))
    sql("INSERT INTO cwm_events VALUES (5, TIMESTAMP '2026-03-31 12:00:00')")
    refreshAndCheck("cwm_recent", query, days(3))
    refreshAndCheck("cwm_recent", query, days(33))
  }
}
