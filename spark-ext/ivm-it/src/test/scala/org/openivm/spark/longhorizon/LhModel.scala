package org.openivm.spark.longhorizon

import java.time.{Instant, LocalDate, ZoneOffset}

/** One dbt model the harness maintains as a materialized view in the project database.
  *
  * `sql` is a template: `{B}` is the bronze database (or its shadow in the oracle of a skipping lane), `{P}` the
  * project database, `{CD}` the clock's date and `{CTS}` the clock's timestamp.
  */
final case class LhView(
    name: String,
    sql: String,
    deps: Seq[String] = Nil,
    policy: String = "INCREMENTAL STRICT",
    exactPolicy: Option[String] = None
)

/** An independent harness lane: its own warehouse, metastore and state-sync root. */
final case class LhLane(name: String, skip: Boolean, copies: Int, threads: Int) {
  // A lane whose inputs keep their change commits can declare a view's exact-input policy.
  private def own: Seq[LhView] =
    LhModel.views.map(view => if (skip) view else view.copy(policy = view.exactPolicy.getOrElse(view.policy)))

  def views: Seq[LhView] =
    if (copies <= 1) own
    else
      (1 to copies).flatMap { copy =>
        own.map { view =>
          LhView(
            s"${view.name}_c$copy",
            LhModel.views.foldLeft(view.sql)((text, dep) =>
              text.replace(s"{P}.${dep.name}", s"{P}.${dep.name}_c$copy")
            ),
            view.deps.map(dep => s"${dep}_c$copy"),
            view.policy
          )
        }
      }
}

object LhModel {
  val Bronze  = "bronze"
  val Project = "proj"
  val Shadow  = "shadow"

  /** Day 0 of simulated time. Cycle N runs at 02:00 UTC of day N. */
  val Day0: LocalDate = LocalDate.of(2027, 1, 1)

  def simDate(cycle: Int): LocalDate = Day0.plusDays(cycle.toLong)

  def simInstant(cycle: Int): Instant = simDate(cycle).atTime(2, 0).toInstant(ZoneOffset.UTC)

  val views: Seq[LhView] = Seq(
    LhView(
      "v_icm_daily",
      """SELECT event_date, severity, service, COUNT(*) AS n, MIN(event_ts) AS first_ts, MAX(event_ts) AS last_ts
        |FROM {B}.icm_incidents GROUP BY event_date, severity, service""".stripMargin
    ),
    LhView(
      "v_icm_recent",
      """SELECT incident_id, event_ts, event_date, severity, service
        |FROM {B}.icm_incidents WHERE event_date >= date_sub({CD}, 7)""".stripMargin
    ),
    LhView(
      "v_icm_high",
      "SELECT incident_id, event_date, service, title FROM {B}.icm_incidents WHERE severity <= 2"
    ),
    LhView(
      "v_icm_svc_cd",
      "SELECT service, COUNT(DISTINCT incident_id) AS incidents FROM {B}.icm_incidents GROUP BY service"
    ),
    LhView(
      "v_icm_week_svc",
      """SELECT service, COUNT(*) AS n FROM {B}.icm_incidents
        |WHERE event_ts >= {CTS} - INTERVAL 7 DAYS GROUP BY service""".stripMargin
    ),
    LhView(
      "v_ado_latest",
      """SELECT id, rev, changed_ts, state, area, priority FROM (
        |  SELECT id, rev, changed_ts, state, area, priority,
        |         ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC, changed_ts DESC, state, area, priority) AS rn
        |  FROM {B}.ado_revisions) r
        |WHERE rn = 1""".stripMargin
    ),
    LhView(
      "v_ado_area_state",
      """SELECT area, state, COUNT(*) AS n, MAX(rev) AS max_rev, SUM(priority) AS prio
        |FROM {P}.v_ado_latest GROUP BY area, state""".stripMargin,
      deps = Seq("v_ado_latest")
    ),
    LhView(
      "v_ado_open",
      "SELECT id, area, state, priority, changed_ts FROM {B}.ado_workitems WHERE state <> 'Closed'"
    ),
    LhView(
      "v_ado_recent",
      """SELECT id, state, area, changed_ts FROM {B}.ado_workitems
        |WHERE changed_ts >= {CTS} - INTERVAL 14 DAYS""".stripMargin
    ),
    LhView(
      "v_ado_team",
      """SELECT COALESCE(s.team, 'unmapped') AS team, w.state, COUNT(*) AS n
        |FROM {B}.ado_workitems w LEFT JOIN {P}.seed_area_team s ON w.area = s.area
        |GROUP BY COALESCE(s.team, 'unmapped'), w.state""".stripMargin
    ),
    LhView(
      "v_team_open",
      """SELECT s.team, COUNT(*) AS n, SUM(o.priority) AS prio
        |FROM {P}.v_ado_open o JOIN {P}.seed_area_team s ON o.area = s.area GROUP BY s.team""".stripMargin,
      deps = Seq("v_ado_open")
    ),
    LhView(
      "v_ado_no_icm",
      """SELECT w.id, w.area FROM {B}.ado_workitems w
        |WHERE NOT EXISTS (SELECT 1 FROM {B}.icm_incidents i WHERE i.related_item = w.id)""".stripMargin
    ),
    // A whole-table daily snapshot: under kept change commits each overwrite replaces the input, which STRICT refuses.
    LhView(
      "v_fedramp_status",
      "SELECT status, COUNT(*) AS n, MAX(snapshot_date) AS snap FROM {B}.fedramp_controls GROUP BY status",
      exactPolicy = Some("AUTO")
    ),
    LhView(
      "v_ev2_latest",
      """SELECT rollout_id, region, status, updated_ts FROM (
        |  SELECT rollout_id, region, status, updated_ts,
        |         ROW_NUMBER() OVER (PARTITION BY rollout_id ORDER BY updated_ts DESC, seq DESC, region, status) AS rn
        |  FROM {B}.ev2_events) e
        |WHERE rn = 1""".stripMargin
    ),
    // C66: a week of revisions joined to each area's MAX, MIN and COUNT of work items, which a clock-window view
    // keeps as state; each run raises and restores a maximum, and writes and deletes a minimum, before the refresh.
    LhView(
      "v_c66_area_peak",
      """WITH p AS (
        |  SELECT area, MAX(priority) AS peak, MIN(priority) AS low, COUNT(*) AS n
        |  FROM {B}.ado_workitems GROUP BY area)
        |SELECT r.id, r.rev, r.area, r.changed_ts, p.peak, p.low, p.n
        |FROM {B}.ado_revisions r JOIN p ON p.area = r.area
        |WHERE r.changed_ts >= {CTS} - INTERVAL 7 DAYS""".stripMargin
    ),
    // A staging model over two text-stamped feeds: month partitions, an hour window from DATE_TRUNC and a feed
    // dimension. Over skipping inputs it is a clock-window recompute that keeps a snapshot and its compensation.
    LhView(
      "v_feed_staged",
      """WITH source_rows AS (
        |  SELECT 'f0' AS feed_name, CAST(s.k AS STRING) AS message_id, s.v,
        |    TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time
        |  FROM {B}.feed_a AS s
        |  WHERE s.event_month BETWEEN date_format(CAST(date_sub(to_date({CTS}), 9) AS TIMESTAMP), 'yyyyMM')
        |    AND date_format({CTS}, 'yyyyMM')
        |  UNION ALL
        |  SELECT 'f1' AS feed_name, CAST(s.k AS STRING) AS message_id, s.v,
        |    TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time
        |  FROM {B}.feed_b AS s
        |  WHERE s.event_month BETWEEN date_format(CAST(date_sub(to_date({CTS}), 9) AS TIMESTAMP), 'yyyyMM')
        |    AND date_format({CTS}, 'yyyyMM')
        |), staged AS (
        |  SELECT r.feed_name, r.message_id, r.v, r.event_time FROM source_rows AS r
        |  WHERE r.event_time >= DATE_TRUNC('HOUR', {CTS}) - INTERVAL 197 HOURS AND r.event_time <= {CTS}
        |)
        |SELECT r.feed_name, r.message_id, r.v, r.event_time,
        |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
        |FROM staged AS r LEFT JOIN {B}.feed_dim AS d ON r.feed_name = d.feed_name""".stripMargin
    )
  )

  def lane(name: String): LhLane = name match {
    case n if n.startsWith("exact-conc") => LhLane(n, skip = false, copies = 3, threads = 16)
    case n if n.startsWith("skip-conc")  => LhLane(n, skip = true, copies = 3, threads = 16)
    case n if n.startsWith("exact")      => LhLane(n, skip = false, copies = 1, threads = 4)
    case n if n.startsWith("skip")       => LhLane(n, skip = true, copies = 1, threads = 4)
    case other                           => throw new IllegalArgumentException(s"unknown lane $other")
  }

  /** The definition the harness issues for a view. */
  def definitionSql(view: LhView): String =
    view.sql
      .replace("{B}", Bronze)
      .replace("{P}", Project)
      .replace("{CD}", "current_date()")
      .replace("{CTS}", "current_timestamp()")

  /** The oracle: the definition over the rows the view should have accepted, at the cycle's clock. */
  def oracleSql(view: LhView, lane: LhLane, cycle: Int): String = {
    val timestamp = simInstant(cycle).toString.replace("T", " ").replace("Z", "")
    view.sql
      .replace("{B}", if (lane.skip) Shadow else Bronze)
      .replace("{P}", Project)
      .replace("{CD}", s"DATE'${simDate(cycle)}'")
      .replace("{CTS}", s"TIMESTAMP'$timestamp'")
  }
}
