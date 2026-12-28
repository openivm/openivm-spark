package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicLong

/** A clock-window view that aggregates a whole history by day keeps those daily groups as state, and each refresh
  * recomputes only the days a change touches or the moving boundary between its two inputs crosses. The lookup limit
  * is one byte, so the view is created only if the whole history it reads is kept that way.
  */
class ClockWindowSlicedReadSpec extends IvmParitySpecBase("clock-window-sliced-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    // File statistics let a refresh skip the files of slices it keeps.
    "spark.databricks.delta.stats.collect" -> "true",
    "spark.sql.session.timeZone"           -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "7b1d3f5a9c2e4b6d8f0a1c3e5b7d9f2a"
  private val gate = "spark.openivm.clockWindow.maintainedReads.enabled"
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")

  private def at(days: Long, hours: Long = 0L): Instant = T0.plusSeconds(days * 86400L + hours * 3600L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def create(view: String, query: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def refresh(view: String, when: Instant): JsonNode =
    EvaluationClock.withFixedClock(when) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

  /** The sliced state's outcome, with the slices a change touched and the boundary ranges the clock crossed. */
  private def sliced(evidence: JsonNode): String = {
    val reads = evidence.path("maintained_reads")
    val all = (0 until reads.size()).map(reads.get).map { read =>
      val reason = read.path("reason")
      read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "") +
        (if (read.has("changed_slices")) s" ${read.get("changed_slices").asLong()}/${read.get("clock_ranges").asLong()}"
         else "")
    }
    all.mkString(", ")
  }

  private def refreshed(view: String, query: String, when: Instant): String = {
    val evidence = refresh(view, when)
    assertMvCorrect(view, frozen(query, when))
    sliced(evidence)
  }

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  // A daily history of twenty rows per holder and day, weekly from 2024-01-01, one file per range of dates. The
  // recent history restates every day half a unit higher than the legacy one.
  private def history(table: String, offset: Double): Unit = {
    sql(
      s"CREATE TABLE $table (snapshot_date DATE, holder STRING, account_id BIGINT, units DOUBLE, is_active BOOLEAN) " +
        "USING DELTA"
    )
    sql(s"""INSERT INTO $table
           |SELECT /*+ REPARTITION_BY_RANGE(24, snapshot_date) */ snapshot_date, holder, account_id, units, is_active
           |FROM (
           |  SELECT DATE_ADD(DATE '2024-01-01', CAST(w.id * 7 AS INT)) AS snapshot_date,
           |         CONCAT('h', CAST(h.id AS STRING)) AS holder,
           |         CASE WHEN h.id = 2 THEN CAST(NULL AS BIGINT) ELSE h.id END AS account_id,
           |         CAST((w.id + h.id + s.id) % 4 AS DOUBLE) / 2 + $offset AS units,
           |         (w.id + s.id) % 3 <> 0 AS is_active
           |  FROM range(115) w CROSS JOIN range(3) h CROSS JOIN range(20) s
           |)""".stripMargin)
  }

  private val boundary = "DATE_SUB(ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -12), 55)"

  // Each holder's first and last days of each year, one of them only before the moving boundary, over the legacy
  // history before the boundary and the recent one from it.
  private def query(prefix: String): String =
    s"""WITH daily_source AS (
       |  SELECT snapshot_date, holder, account_id, units, is_active FROM ${prefix}_legacy
       |  WHERE snapshot_date < $boundary
       |  UNION ALL
       |  SELECT snapshot_date, holder, account_id, units, is_active FROM ${prefix}_recent
       |  WHERE snapshot_date >= $boundary
       |),
       |daily AS (
       |  SELECT snapshot_date, holder, account_id, SUM(COALESCE(units, 0)) AS units,
       |         MAX(CASE WHEN is_active THEN 1 ELSE 0 END) = 1 AS active
       |  FROM daily_source GROUP BY snapshot_date, holder, account_id
       |),
       |annual AS (
       |  SELECT holder, account_id, YEAR(snapshot_date) AS yr, MIN(snapshot_date) AS first_seen_in_year,
       |         MIN(CASE WHEN units > 20 THEN snapshot_date END) AS first_busy,
       |         MAX(CASE WHEN active THEN snapshot_date END) AS last_active_in_year,
       |         MAX(CASE WHEN active AND snapshot_date < $boundary THEN snapshot_date END) AS last_active_before_window,
       |         SUM(units) AS units_in_year
       |  FROM daily GROUP BY holder, account_id, YEAR(snapshot_date)
       |)
       |SELECT holder, account_id, yr, first_seen_in_year, first_busy, last_active_in_year,
       |       last_active_before_window, units_in_year
       |FROM annual""".stripMargin

  private def histories(prefix: String): (String, String) = {
    history(s"${prefix}_legacy", 0.0)
    history(s"${prefix}_recent", 0.5)
    val view = s"${prefix}_v"
    create(view, query(prefix))
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query(prefix), T0))
    view -> query(prefix)
  }

  // A refresh the day after CREATE moves the boundary, so the view recomputes and its state is built. A refresh on the
  // day of CREATE with no input change is skipped.
  it("keeps the daily groups of a whole history as state and recomputes only the days a change touches") {
    val (view, q) = histories("cws_kept")
    val first     = refresh(view, at(1, 1))
    assertMvCorrect(view, frozen(q, at(1, 1)))
    val window = first.path("clock_window")
    window.path("lookups").size() shouldBe 0
    window.path("maintained").get(0).path("shape").asText() shouldBe "sliced"
    window.path("maintained").get(0).path("slice").asText() shouldBe "snapshot_date"
    sliced(first) shouldBe "rebuilt:no_state"
    // A restatement of one recent day.
    sql("UPDATE cws_kept_recent SET units = units + 1 WHERE snapshot_date = DATE '2026-02-02' AND holder = 'h1'")
    refreshed(view, q, at(1, 2)) shouldBe "updated 1/0"
    // A retraction of another, and a new day.
    sql("DELETE FROM cws_kept_recent WHERE snapshot_date = DATE '2025-12-29' AND holder = 'h0'")
    sql(
      "INSERT INTO cws_kept_recent VALUES (DATE '2026-03-09', 'h0', 0, 3.5, true), (DATE '2026-03-09', 'h2', NULL, 0, false)"
    )
    refreshed(view, q, at(1, 3)) shouldBe "updated 2/0"
  }

  it("recomputes only the days the moving boundary crosses as the clock advances, reading only their files") {
    val (view, q) = histories("cws_clock")
    refreshed(view, q, at(1, 1)) shouldBe "rebuilt:no_state"
    // A day later the boundary moves from 2025-01-14 to 2025-01-15. No input changes.
    var advanced = ""
    val kept     = rowsRead { advanced = sliced(refresh(view, at(2, 1))) }
    assertMvCorrect(view, frozen(q, at(2, 1)))
    advanced shouldBe "updated 0/1"
    spark.conf.set(gate, "false")
    val whole =
      try rowsRead(refresh(view, at(3, 1)))
      finally spark.conf.unset(gate)
    assertMvCorrect(view, frozen(q, at(3, 1)))
    withClue(s"rows read: sliced $kept, whole $whole: ")(kept * 4 should be < whole)
    // A week later the boundary passes 2025-01-20, and that day leaves the recent history for the legacy one.
    refreshed(view, q, at(10, 1)) shouldBe "updated 0/1"
  }

  it("rebuilds its slices once, for a typed reason, after VACUUM removed the changes since its state") {
    val (view, q) = histories("cws_vacuum")
    refreshed(view, q, at(1, 1)) shouldBe "rebuilt:no_state"
    sql("UPDATE cws_vacuum_recent SET units = units + 1 WHERE snapshot_date = DATE '2026-02-02'")
    val cleaner = spark.newSession()
    cleaner.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    cleaner.sql("VACUUM cws_vacuum_recent RETAIN 0 HOURS").collect()
    // Without the input's changes the view recomputes from its snapshot, and its state waits for the next replay.
    val recomputed = refresh(view, at(1, 2))
    assertMvCorrect(view, frozen(q, at(1, 2)))
    recomputed.path("reason").asText() shouldBe "clocked_cdf_plan_unavailable"
    sliced(recomputed) shouldBe ""
    sql("UPDATE cws_vacuum_recent SET units = units + 1 WHERE snapshot_date = DATE '2026-02-09'")
    refreshed(view, q, at(1, 3)) shouldBe "rebuilt:history_unavailable"
    sql("UPDATE cws_vacuum_recent SET units = units + 1 WHERE snapshot_date = DATE '2026-02-16'")
    refreshed(view, q, at(2, 3)) shouldBe "updated 1/1"
  }

  it("reads the whole history, as a lookup, when maintained reads are off") {
    history("cws_off_legacy", 0.0)
    history("cws_off_recent", 0.5)
    spark.conf.set(gate, "false")
    try {
      val refused = intercept[AnalysisException](create("cws_off_v", query("cws_off")))
      refused.getMessage should include(ClockWindow.UnboundedInput)
      refused.getMessage should include("cws_off_legacy")
    } finally spark.conf.unset(gate)
  }
}
