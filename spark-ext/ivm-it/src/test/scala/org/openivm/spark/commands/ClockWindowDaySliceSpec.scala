package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** The SQL of a daily presence view over a table of resource events and one of subscriptions, in two forms. */
private[commands] object DailyPresence {
  val columns = Seq(
    "arm_id",
    "event_id",
    "version_id",
    "event_time",
    "event_year_date",
    "is_delete_event",
    "region",
    "subscription_id"
  )

  def picked(alias: String): String = columns.map(c => s"$alias.`$c`").mkString(", ")

  // Each event's place in the order its resource's events take, by time and then by the rest of the row.
  def order(alias: String, direction: String): String =
    Seq(
      s"CAST($alias.`event_time` AS TIMESTAMP)",
      s"COALESCE($alias.`is_delete_event`, FALSE)",
      s"COALESCE(CAST($alias.`version_id` AS STRING), '')",
      s"COALESCE(CAST($alias.`event_id` AS STRING), '')",
      "STRUCT(*)"
    ).map(term => s"$term $direction").mkString(", ")

  /** The view over `prefix`'s events and subscriptions. `ranked` ranks the events that cover each day; otherwise each
    * event covers the days up to the next event's. `anyTime` also keeps the day of a delete that follows a live state.
    */
  def daily(prefix: String, ranked: Boolean, anyTime: Boolean = false): String = {
    val states =
      if (ranked) {
        val window =
          s"PARTITION BY src.`_inventory_arm_id`, src.`_candidate_snapshot_date` ORDER BY ${order("src", "DESC")}"
        val later =
          if (!anyTime) ""
          else
            s""",
               |    LAG(COALESCE(src.`is_delete_event`, FALSE)) OVER ($window) AS `_later_is_delete_event`,
               |    LAG(CAST(src.`event_time` AS TIMESTAMP)) OVER ($window) AS `_later_event_time`,
               |    LAG(COALESCE(src.`is_delete_event`, FALSE), 2) OVER ($window) AS `_last_is_delete_event`,
               |    LAG(CAST(src.`event_time` AS TIMESTAMP), 2) OVER ($window) AS `_last_event_time`""".stripMargin
        val deleteDay =
          if (!anyTime) ""
          else
            """ OR (
              |      src.`_later_is_delete_event`
              |      AND TO_DATE(src.`_later_event_time`) = src.`_candidate_snapshot_date`
              |      AND (
              |        TO_DATE(CAST(src.`event_time` AS TIMESTAMP)) = src.`_candidate_snapshot_date`
              |        OR src.`_later_event_time` > CAST(src.`_candidate_snapshot_date` AS TIMESTAMP)
              |      )
              |      AND NOT (
              |        NOT COALESCE(src.`_last_is_delete_event`, TRUE)
              |        AND TO_DATE(src.`_last_event_time`) = src.`_candidate_snapshot_date`
              |      )
              |    )""".stripMargin
        s"""state_candidates AS (
           |  SELECT src.*, candidate.`_candidate_snapshot_date`
           |  FROM source_rows AS src
           |  LATERAL VIEW EXPLODE(
           |    SEQUENCE(
           |      TO_DATE(CAST(src.`event_time` AS TIMESTAMP)),
           |      TO_DATE(CAST(src.`event_time` AS TIMESTAMP) + INTERVAL 60 HOURS),
           |      INTERVAL 1 DAY
           |    )
           |  ) candidate AS `_candidate_snapshot_date`
           |),
           |state_ranked AS (
           |  SELECT src.*, ROW_NUMBER() OVER ($window) AS `_state_rank`$later
           |  FROM state_candidates AS src
           |),
           |base_rows AS (
           |  SELECT
           |    ${picked("src")},
           |    src.`_inventory_arm_id`,
           |    DATE_FORMAT(src.`_candidate_snapshot_date`, 'yyyyMMdd') AS `_snapshot_event_year_date`,
           |    DATE_FORMAT(CAST(src.`_candidate_snapshot_date` AS TIMESTAMP), 'yyyyMM') AS `_snapshot_event_year_month`,
           |    CAST(src.`_candidate_snapshot_date` AS TIMESTAMP) AS `_snapshot_event_time`
           |  FROM state_ranked AS src
           |  CROSS JOIN inventory_as_of AS cutoff
           |  WHERE NOT COALESCE(src.`is_delete_event`, FALSE)
           |    AND src.`_candidate_snapshot_date` <= TO_DATE(cutoff.`_as_of_time`)
           |    AND (src.`_state_rank` = 1$deleteDay)
           |)""".stripMargin
      } else {
        val window = s"PARTITION BY src.`_inventory_arm_id` ORDER BY ${order("src", "")}"
        val following =
          if (!anyTime) ""
          else
            s""",
               |    LEAD(COALESCE(src.`is_delete_event`, FALSE)) OVER ($window) AS `_next_is_delete_event`,
               |    LEAD(CAST(src.`event_time` AS TIMESTAMP), 2) OVER ($window) AS `_following_event_time`,
               |    LEAD(COALESCE(src.`is_delete_event`, FALSE), 2) OVER ($window) AS `_following_is_delete_event`""".stripMargin
        val stop =
          if (!anyTime) "DATE_SUB(TO_DATE(CAST(src.`_next_event_time` AS TIMESTAMP)), 1)"
          else
            """CASE
              |      WHEN
              |        NOT COALESCE(src.`is_delete_event`, FALSE)
              |        AND src.`_next_is_delete_event`
              |        AND (
              |          TO_DATE(src.`_next_event_time`) = TO_DATE(CAST(src.`event_time` AS TIMESTAMP))
              |          OR src.`_next_event_time` > CAST(TO_DATE(src.`_next_event_time`) AS TIMESTAMP)
              |        )
              |        AND NOT (
              |          NOT COALESCE(src.`_following_is_delete_event`, TRUE)
              |          AND TO_DATE(src.`_following_event_time`) = TO_DATE(src.`_next_event_time`)
              |        )
              |        THEN TO_DATE(src.`_next_event_time`)
              |      ELSE DATE_SUB(TO_DATE(CAST(src.`_next_event_time` AS TIMESTAMP)), 1)
              |    END""".stripMargin
        s"""snapshot_bounds AS (
           |  SELECT
           |    MIN(TO_DATE(CAST(src.`event_time` AS TIMESTAMP))) AS `_min_snapshot_event_date`,
           |    MAX(cutoff.`_as_of_time`) AS `_max_snapshot_event_time`
           |  FROM source_rows AS src
           |  CROSS JOIN inventory_as_of AS cutoff
           |),
           |snapshot_dates AS (
           |  SELECT
           |    DATE_FORMAT(dates.`_snapshot_event_date`, 'yyyyMMdd') AS `_snapshot_event_year_date`,
           |    CAST(dates.`_snapshot_event_date` AS TIMESTAMP) AS `_snapshot_event_time`,
           |    dates.`_snapshot_event_date`
           |  FROM snapshot_bounds AS bounds
           |  LATERAL VIEW EXPLODE(
           |    SEQUENCE(bounds.`_min_snapshot_event_date`, TO_DATE(bounds.`_max_snapshot_event_time`), INTERVAL 1 DAY)
           |  ) dates AS `_snapshot_event_date`
           |),
           |state_windows AS (
           |  SELECT
           |    ${picked("src")},
           |    src.`_inventory_arm_id`,
           |    LEAD(CAST(src.`event_time` AS TIMESTAMP)) OVER ($window) AS `_next_event_time`$following
           |  FROM source_rows AS src
           |),
           |state_intervals AS (
           |  SELECT
           |    ${picked("src")},
           |    src.`_inventory_arm_id`,
           |    TO_DATE(CAST(src.`event_time` AS TIMESTAMP)) AS `_valid_from_date`,
           |    LEAST(
           |      COALESCE($stop, TO_DATE(bounds.`_max_snapshot_event_time`)),
           |      TO_DATE(CAST(src.`event_time` AS TIMESTAMP) + INTERVAL 60 HOURS)
           |    ) AS `_valid_to_date`
           |  FROM state_windows AS src
           |  CROSS JOIN snapshot_bounds AS bounds
           |  WHERE src.`event_time` IS NOT NULL
           |),
           |expanded_state_dates AS (
           |  SELECT
           |    ${picked("src")},
           |    src.`_inventory_arm_id`,
           |    EXPLODE(SEQUENCE(src.`_valid_from_date`, src.`_valid_to_date`, INTERVAL 1 DAY)) AS `_candidate_snapshot_date`
           |  FROM state_intervals AS src
           |  WHERE src.`_valid_to_date` >= src.`_valid_from_date`
           |),
           |base_rows AS (
           |  SELECT
           |    ${picked("src")},
           |    src.`_inventory_arm_id`,
           |    dates.`_snapshot_event_year_date`,
           |    DATE_FORMAT(dates.`_snapshot_event_time`, 'yyyyMM') AS `_snapshot_event_year_month`,
           |    dates.`_snapshot_event_time`
           |  FROM expanded_state_dates AS src
           |  INNER JOIN snapshot_dates AS dates ON src.`_candidate_snapshot_date` = dates.`_snapshot_event_date`
           |  WHERE NOT COALESCE(src.`is_delete_event`, FALSE)
           |)""".stripMargin
      }
    s"""WITH inventory_as_of AS (
       |  SELECT CAST(CURRENT_TIMESTAMP() AS TIMESTAMP) AS `_as_of_time`
       |),
       |source_rows AS (
       |  SELECT
       |    `arm_id`,
       |    LOWER(TRIM(`arm_id`)) AS `_inventory_arm_id`,
       |    ${columns.tail.map(c => s"`$c`").mkString(", ")}
       |  FROM ${prefix}_events
       |  CROSS JOIN inventory_as_of AS cutoff
       |  WHERE CAST(`event_time` AS TIMESTAMP) <= cutoff.`_as_of_time`
       |),
       |$states,
       |subscription_ranked AS (
       |  SELECT
       |    s.`subscription_id`,
       |    s.`subscription_key`,
       |    ROW_NUMBER() OVER (
       |      PARTITION BY s.`subscription_id` ORDER BY s.`selected_event_time` DESC, s.`subscription_key` DESC, STRUCT(*)
       |    ) AS `_rank`
       |  FROM ${prefix}_subscriptions AS s
       |  WHERE s.`subscription_id` IS NOT NULL AND COALESCE(s.`is_current`, TRUE)
       |),
       |subscription_context AS (
       |  SELECT `subscription_id`, `subscription_key` FROM subscription_ranked WHERE `_rank` = 1
       |)
       |SELECT
       |  COALESCE(
       |    CAST(SHA2(CONCAT_WS('||', COALESCE(b.`_inventory_arm_id`, '-1'),
       |      DATE_FORMAT(CAST(b.`_snapshot_event_time` AS TIMESTAMP), 'yyyy-MM-dd')), 256) AS STRING),
       |    '-1'
       |  ) AS primary_key,
       |  COALESCE(CAST(SHA2(b.`arm_id`, 256) AS STRING), '-1') AS resource_key,
       |  COALESCE(CAST(c.`subscription_key` AS STRING), '-1') AS subscription_key,
       |  COALESCE(CAST(b.`_snapshot_event_time` AS TIMESTAMP), TIMESTAMP '1900-01-01 00:00:00') AS event_time,
       |  b.`_snapshot_event_year_month` AS event_year_month,
       |  b.`_snapshot_event_year_date` AS event_year_date,
       |  CAST(b.`region` AS STRING) AS region
       |FROM base_rows AS b
       |LEFT JOIN subscription_context AS c ON b.`subscription_id` = c.`subscription_id`""".stripMargin
  }
}

/** A daily presence view ranks, for each resource and day, the events whose expiry window covers that day, and keeps
  * the day when the last of them is not a delete. A window partitioned by the day keeps the days apart, so a refresh
  * rewrites only the days the clock's move and its inputs' changes reach (#506), and recomputes the whole view where it
  * cannot bound them. Each refresh must equal the interval form of the same view, which derives each event's days from
  * the next event's time, at the refresh's instant.
  */
class ClockWindowDaySliceSpec extends IvmParitySpecBase("clock-window-day-slice") with CdfMode {
  import DailyPresence.daily

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "5d1a2b3c4d5e6f708192a3b4c5d6e7f8"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${clock.format(at)}'")

  private def tables(prefix: String): Unit = {
    sql(
      s"CREATE TABLE ${prefix}_events (arm_id STRING, event_id STRING, version_id BIGINT, event_time TIMESTAMP, " +
        "event_year_date STRING, is_delete_event BOOLEAN, region STRING, subscription_id STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${prefix}_subscriptions (subscription_id STRING, selected_event_time TIMESTAMP, " +
        "subscription_key STRING, is_current BOOLEAN) USING DELTA"
    )
    sql(s"""INSERT INTO ${prefix}_subscriptions VALUES
           |  ('s1', TIMESTAMP '2026-02-01 00:00:00', 'k1-old', TRUE),
           |  ('s1', TIMESTAMP '2026-03-01 00:00:00', 'k1', TRUE),
           |  ('s2', TIMESTAMP '2026-03-01 00:00:00', 'k2', TRUE)""".stripMargin)
  }

  private def event(
      arm: String,
      id: String,
      at: String,
      delete: Option[Boolean] = Some(false),
      region: String = "r1",
      subscription: String = "s1",
      version: Option[Long] = Some(1L)
  ): String =
    s"('$arm', '$id', ${version.fold("NULL")(_.toString)}, TIMESTAMP '$at', '${at.take(10).replace("-", "")}', " +
      s"${delete.fold("NULL")(_.toString.toUpperCase)}, '$region', '$subscription')"

  private def events(prefix: String, rows: String*): Unit =
    sql(s"INSERT INTO ${prefix}_events VALUES ${rows.mkString(", ")}")

  private def created(view: String, query: String, expected: String): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(expected, T0))
  }

  /** Refreshes `view` at `at`, checks that it equals `expected` there, and returns the refresh's profile steps. */
  private def refreshed(view: String, expected: String, at: Instant): Map[String, String] = {
    val refreshId = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    assertMvCorrect(view, frozen(expected, at))
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(r => r.stepName -> r.detail).toMap
  }

  private def regional(steps: Map[String, String]): Unit =
    withClue(steps.getOrElse("clock_window_region_skipped", "")) {
      steps.keySet should contain("clock_window_region")
    }

  private def whole(steps: Map[String, String]): String = {
    steps.keySet should not contain "clock_window_region"
    steps("clock_window_region_skipped")
  }

  // Live states, a delete, a state at a day's first instant and one just before midnight, a tie on time, one that
  // expires, one still ahead of the clock, a same-day delete, and an event without a delete flag or version.
  private def history(prefix: String): Unit =
    events(
      prefix,
      event("A", "a1", "2026-03-01 08:00:00"),
      event("A", "a2", "2026-03-05 09:00:00", subscription = "s2"),
      event("A", "a3", "2026-03-07 12:00:00", delete = Some(true)),
      event("A", "a4", "2026-03-08 00:00:00", region = "r2"),
      event("A", "a5", "2026-03-09 23:59:59"),
      event("B", "b1", "2026-03-08 10:00:00"),
      event("B", "b2", "2026-03-08 10:00:00", region = "r2"),
      event("C", "c1", "2026-03-02 00:00:00"),
      event("D", "d1", "2026-03-10 12:00:00"),
      event("E", "e1", "2026-03-10 09:00:00"),
      event("E", "e2", "2026-03-10 10:00:00", delete = Some(true)),
      event("F", "f1", "2026-03-09 06:00:00", delete = None, version = None)
    )

  it("ranks the events that cover each day exactly as the interval form, in both presences, at every instant") {
    tables("cwds_eq")
    history("cwds_eq")
    // Re-installs and deletes on one day, deletes at midnight, two deletes in a row.
    events(
      "cwds_eq",
      event("G", "g1", "2026-03-06 22:00:00"),
      event("G", "g2", "2026-03-07 01:00:00", delete = Some(true)),
      event("G", "g3", "2026-03-07 05:00:00"),
      event("G", "g4", "2026-03-08 00:00:00", delete = Some(true)),
      event("H", "h1", "2026-03-04 09:00:00"),
      event("H", "h2", "2026-03-05 03:00:00", delete = Some(true)),
      event("H", "h3", "2026-03-05 04:00:00", delete = Some(true)),
      event("H", "h4", "2026-03-05 05:00:00"),
      event("I", "i1", "2026-03-08 11:00:00"),
      event("I", "i2", "2026-03-08 13:00:00", delete = Some(true))
    )
    for {
      anyTime <- Seq(false, true)
      step    <- 0 to 24
    } {
      val at       = hours(step * 6.0 - 72.0)
      val ranked   = spark.sql(frozen(daily("cwds_eq", ranked = true, anyTime), at))
      val interval = spark.sql(frozen(daily("cwds_eq", ranked = false, anyTime), at))
      withClue(s"anyTime=$anyTime at=$at") {
        ranked.exceptAll(interval).count() shouldBe 0L
        interval.exceptAll(ranked).count() shouldBe 0L
      }
    }
  }

  it("rewrites only the days the clock and changed events reach, within a day, across days and into a month") {
    tables("cwds_d")
    history("cwds_d")
    val view     = daily("cwds_d", ranked = true)
    val expected = daily("cwds_d", ranked = false)
    created("cwds_d_mv", view, expected)
    // A state ahead of the clock enters within the day.
    regional(refreshed("cwds_d_mv", expected, hours(2)))
    // A later state truncates the one before it, and a late delete ends a state days ago.
    events("cwds_d", event("A", "a6", "2026-03-10 13:00:00"), event("C", "c2", "2026-03-03 06:00:00", Some(true)))
    regional(refreshed("cwds_d_mv", expected, hours(3)))
    // The next day starts.
    regional(refreshed("cwds_d_mv", expected, hours(24.5)))
    // A deleted event and an updated one.
    sql("DELETE FROM cwds_d_events WHERE event_id = 'b2'")
    sql("UPDATE cwds_d_events SET region = 'r3' WHERE event_id = 'a2'")
    regional(refreshed("cwds_d_mv", expected, hours(25.5)))
    // Five days at once.
    regional(refreshed("cwds_d_mv", expected, hours(145.5)))
    // Into the next month.
    regional(refreshed("cwds_d_mv", expected, hours(24 * 22.0)))
  }

  it("rewrites only the days the clock and changed events reach when deletes keep their day") {
    tables("cwds_a")
    history("cwds_a")
    val view     = daily("cwds_a", ranked = true, anyTime = true)
    val expected = daily("cwds_a", ranked = false, anyTime = true)
    created("cwds_a_mv", view, expected)
    regional(refreshed("cwds_a_mv", expected, hours(2)))
    events(
      "cwds_a",
      event("B", "b3", "2026-03-10 12:30:00", delete = Some(true)),
      event("C", "c2", "2026-03-10 12:45:00"),
      event("C", "c3", "2026-03-10 13:00:00", delete = Some(true))
    )
    regional(refreshed("cwds_a_mv", expected, hours(3)))
    regional(refreshed("cwds_a_mv", expected, hours(26)))
  }

  it("ignores a change to a lookup that leaves its rows as they were, and recomputes the view when they change") {
    tables("cwds_l")
    history("cwds_l")
    val view     = daily("cwds_l", ranked = true)
    val expected = daily("cwds_l", ranked = false)
    created("cwds_l_mv", view, expected)
    // An older row of a subscription changes; the newest still decides its key.
    sql(
      "UPDATE cwds_l_subscriptions SET selected_event_time = TIMESTAMP '2026-02-02 00:00:00' WHERE subscription_key = 'k1-old'"
    )
    regional(refreshed("cwds_l_mv", expected, hours(2)))
    sql("UPDATE cwds_l_subscriptions SET subscription_key = 'k1-new' WHERE subscription_key = 'k1'")
    whole(refreshed("cwds_l_mv", expected, hours(3))) should include("lookup")
  }

  it("recomputes the whole view when no column of it holds a function of the ranked day") {
    tables("cwds_h")
    history("cwds_h")
    // Only a hash of the day reaches the output.
    val hashed   = (query: String) => s"SELECT primary_key, subscription_key, region FROM ($query)"
    val view     = hashed(daily("cwds_h", ranked = true))
    val expected = hashed(daily("cwds_h", ranked = false))
    created("cwds_h_mv", view, expected)
    whole(refreshed("cwds_h_mv", expected, hours(2))) should include("off the row-local spine")
  }

  it("recomputes a view that loads quickly without reading changes that leave no region") {
    sql("CREATE TABLE cwds_q_days (k STRING, d DATE, edition STRING, n INT) USING DELTA")
    sql("CREATE TABLE cwds_q_names (k STRING, name STRING) USING DELTA")
    sql(
      "INSERT INTO cwds_q_days SELECT concat('k', id % 5), DATE'2026-03-01' + CAST(id % 9 AS INT), " +
        "IF(id % 3 = 0, NULL, concat('e', id % 2)), CAST(id AS INT) FROM range(90)"
    )
    sql("INSERT INTO cwds_q_names SELECT concat('k', id), concat('N', id) FROM range(5)")
    val query =
      """SELECT d.k, d.d, n.name, MAX(d.latest) AS latest, MAX(d.n) AS n FROM (
        |  SELECT k, d, n, LAST_VALUE(edition, TRUE) OVER (PARTITION BY k ORDER BY d, STRUCT(*)
        |    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS latest
        |  FROM cwds_q_days WHERE d >= DATE_SUB(CAST(current_timestamp() AS DATE), 7)
        |) d LEFT JOIN cwds_q_names n ON d.k = n.k GROUP BY d.k, d.d, n.name""".stripMargin
    created("cwds_q_mv", query, query)
    def change(day: Int): Unit = {
      sql(s"INSERT INTO cwds_q_days VALUES ('k1', DATE'2026-03-$day', 'new', $day), (NULL, DATE'2026-03-09', NULL, 1)")
      sql(s"DELETE FROM cwds_q_days WHERE n = $day AND k <> 'k1'")
    }
    val limit = FeatureGate.MaintainedReadsMinLoadMsKey
    try {
      change(10)
      whole(refreshed("cwds_q_mv", query, hours(2))) should include("cwds_q_days changed and is read off")
      spark.conf.set(limit, "3600000")
      change(11)
      whole(refreshed("cwds_q_mv", query, hours(3))) should include("cwds_q_days may have changed and is read off")
      // A commit that keeps every row is no change.
      sql("OPTIMIZE cwds_q_days")
      refreshed("cwds_q_mv", query, hours(4))
        .getOrElse("clock_window_region_skipped", "") should not include "may have"
    } finally spark.conf.set(limit, "0")
  }
}
