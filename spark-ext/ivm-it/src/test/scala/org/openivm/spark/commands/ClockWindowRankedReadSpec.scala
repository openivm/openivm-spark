package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicLong

/** A clock-window view that seeds each tracked node with its latest status before the window, the first row of a rank
  * over the whole status history, keeps the first row of each node and month as state. Appended statuses merge into it
  * without reading the history, a removed or changed status recomputes only its month, and a month the clock passes
  * joins the seed from the same state. The lookup limit is one byte, so the view is created only if the history is
  * kept that way.
  */
class ClockWindowRankedReadSpec extends IvmParitySpecBase("clock-window-ranked-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "5d7f9b1c3e5a7c9e1b3d5f7a9c2e4b6d"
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

  /** The ranked state's outcome, with the slices a removed row touched. */
  private def ranked(evidence: JsonNode): String = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "") +
          (if (read.has("changed_slices")) s" ${read.get("changed_slices").asLong()}" else "")
      }
      .mkString(", ")
  }

  private def refreshed(view: String, query: String, when: Instant): String = {
    val evidence = refresh(view, when)
    assertMvCorrect(view, frozen(query, when))
    ranked(evidence)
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

  // Six nodes' daily statuses from 2025-01-01 through 2026-03-08, partitioned by month. Node n1's last January status
  // ties in time with two more, which the status orders, NULL last. Heartbeats track n0 to n4.
  private def statuses(prefix: String): Unit = {
    sql(s"""CREATE TABLE ${prefix}_events (node_key STRING, status STRING, ingest_ts TIMESTAMP, event_month STRING)
           |USING DELTA PARTITIONED BY (event_month)""".stripMargin)
    sql(s"""INSERT INTO ${prefix}_events
           |SELECT node_key, status, ingest_ts, DATE_FORMAT(ingest_ts, 'yyyyMM') FROM (
           |  SELECT CONCAT('n', CAST(n.id AS STRING)) AS node_key,
           |         CASE WHEN (d.id + n.id) % 5 = 0 THEN NULL WHEN (d.id + n.id) % 3 = 0 THEN 'down' ELSE 'up' END
           |           AS status,
           |         TIMESTAMP '2025-01-01 06:00:00' + make_dt_interval(CAST(d.id AS INT), CAST(n.id AS INT), 0, 0)
           |           AS ingest_ts
           |  FROM range(432) d CROSS JOIN range(6) n
           |)""".stripMargin)
    sql(s"""INSERT INTO ${prefix}_events VALUES
           |('n1', 'zz', TIMESTAMP '2026-01-31 07:00:00', '202601'),
           |('n1', NULL, TIMESTAMP '2026-01-31 07:00:00', '202601')""".stripMargin)
    sql(s"CREATE TABLE ${prefix}_beats (node_key STRING, beat_ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_beats VALUES
           |('n0', TIMESTAMP '2026-03-01 00:00:00'), ('n1', TIMESTAMP '2026-03-02 00:00:00'),
           |('n2', TIMESTAMP '2026-02-20 00:00:00'), ('n3', TIMESTAMP '2026-03-05 00:00:00'),
           |('n4', TIMESTAMP '2026-02-01 00:00:00'), ('n5', TIMESTAMP '2025-11-01 00:00:00')""".stripMargin)
  }

  // Each tracked node's statuses from the month before this one, seeded with its latest status before that month.
  private def query(prefix: String, order: String = "e.ingest_ts DESC, e.status DESC NULLS LAST, STRUCT(*)"): String =
    s"""WITH params AS (
       |  SELECT TRUNC(ADD_MONTHS(current_date(), -1), 'MM') AS source_start_date
       |), tracked AS (
       |  SELECT DISTINCT node_key FROM ${prefix}_beats
       |  WHERE beat_ts >= CAST(DATE_SUB(current_date(), 60) AS TIMESTAMP)
       |), in_window AS (
       |  SELECT e.node_key, e.status, e.ingest_ts FROM ${prefix}_events e CROSS JOIN params p
       |  WHERE e.event_month >= DATE_FORMAT(p.source_start_date, 'yyyyMM')
       |), seed AS (
       |  SELECT node_key, status, ingest_ts FROM (
       |    SELECT e.node_key, e.status, e.ingest_ts,
       |           ROW_NUMBER() OVER (PARTITION BY e.node_key ORDER BY $order) AS seed_rn
       |    FROM ${prefix}_events e CROSS JOIN params p
       |    INNER JOIN tracked t ON e.node_key = t.node_key
       |    WHERE e.event_month < DATE_FORMAT(p.source_start_date, 'yyyyMM')
       |  ) s WHERE seed_rn = 1
       |)
       |SELECT node_key, status, ingest_ts, 'seed' AS part FROM seed
       |UNION ALL
       |SELECT node_key, status, ingest_ts, 'window' AS part FROM in_window""".stripMargin

  private def seeded(prefix: String): (String, String) = {
    statuses(prefix)
    val view = s"${prefix}_v"
    create(view, query(prefix))
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query(prefix), T0))
    view -> query(prefix)
  }

  // A refresh the day after CREATE moves the clock, so the view recomputes and its state is built.
  it("keeps each node's first status per month as state and merges appended statuses without reading the history") {
    val (view, q) = seeded("cwrr_kept")
    val first     = refresh(view, at(1, 1))
    assertMvCorrect(view, frozen(q, at(1, 1)))
    val window = first.path("clock_window")
    window.path("lookups").size() shouldBe 0
    window.path("maintained").get(0).path("shape").asText() shouldBe "ranked"
    window.path("maintained").get(0).path("slice").asText() shouldBe "event_month"
    ranked(first) shouldBe "rebuilt:no_state"
    // A late January status of n2, now its latest before the window, and a status this month.
    sql("""INSERT INTO cwrr_kept_events VALUES
          |('n2', 'late', TIMESTAMP '2026-01-31 23:00:00', '202601'),
          |('n3', 'up', TIMESTAMP '2026-03-10 08:00:00', '202603')""".stripMargin)
    val history = spark.sql("SELECT COUNT(*) FROM cwrr_kept_events WHERE event_month < '202602'").head().getLong(0)
    var merged  = ""
    val read    = rowsRead { merged = ranked(refresh(view, at(1, 2))) }
    assertMvCorrect(view, frozen(q, at(1, 2)))
    merged shouldBe "updated"
    read should be < history
  }

  it("joins the month the clock passes to the seed from the same state") {
    val (view, q) = seeded("cwrr_month")
    refreshed(view, q, at(1, 1)) shouldBe "rebuilt:no_state"
    // In April the window starts in March, so February joins the months before it.
    refreshed(view, q, Instant.parse("2026-04-02T10:30:00Z")) shouldBe "reused"
  }

  it("recomputes only the months a removed or changed status touched") {
    val (view, q) = seeded("cwrr_removed")
    refreshed(view, q, at(1, 1)) shouldBe "rebuilt:no_state"
    // A retention delete of a whole month, and a correction of n4's latest status before the window.
    sql("DELETE FROM cwrr_removed_events WHERE event_month = '202501'")
    sql(
      "UPDATE cwrr_removed_events SET status = 'fixed' " +
        "WHERE node_key = 'n4' AND ingest_ts = TIMESTAMP '2026-01-31 10:00:00'"
    )
    refreshed(view, q, at(1, 2)) shouldBe "updated 2"
  }

  it("rebuilds its state once, for a typed reason, after VACUUM removed the changes since it") {
    val (view, q) = seeded("cwrr_vacuum")
    refreshed(view, q, at(1, 1)) shouldBe "rebuilt:no_state"
    sql("UPDATE cwrr_vacuum_events SET status = 'fixed' WHERE node_key = 'n0' AND event_month = '202512'")
    val cleaner = spark.newSession()
    cleaner.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    cleaner.sql("VACUUM cwrr_vacuum_events RETAIN 0 HOURS").collect()
    // Without the input's changes the view recomputes from its snapshot, and its state waits for the next replay.
    val recomputed = refresh(view, at(2, 1))
    assertMvCorrect(view, frozen(q, at(2, 1)))
    recomputed.path("reason").asText() shouldBe "clocked_cdf_plan_unavailable"
    ranked(recomputed) shouldBe ""
    sql("INSERT INTO cwrr_vacuum_events VALUES ('n0', 'up', TIMESTAMP '2026-03-12 06:00:00', '202603')")
    refreshed(view, q, at(3, 1)) shouldBe "rebuilt:history_unavailable"
    sql("INSERT INTO cwrr_vacuum_events VALUES ('n1', 'up', TIMESTAMP '2026-03-13 06:00:00', '202603')")
    refreshed(view, q, at(4, 1)) shouldBe "updated"
  }

  it("keeps apart the rows a lowered partition key shares but a join on the column tells apart") {
    statuses("cwrr_case")
    // N1 shares n1's partition and holds its latest statuses, but has no heartbeat.
    sql("""INSERT INTO cwrr_case_events VALUES
          |('N1', 'up', TIMESTAMP '2026-03-09 23:00:00', '202603'),
          |('N1', 'down', TIMESTAMP '2026-02-27 23:00:00', '202602')""".stripMargin)
    val view = "cwrr_case_v"
    val q =
      """WITH params AS (
        |  SELECT TRUNC(ADD_MONTHS(current_date(), -1), 'MM') AS source_start_date
        |), tracked AS (
        |  SELECT DISTINCT node_key FROM cwrr_case_beats
        |  WHERE beat_ts >= CAST(DATE_SUB(current_date(), 60) AS TIMESTAMP)
        |), in_window AS (
        |  SELECT e.node_key, e.status, e.ingest_ts FROM cwrr_case_events e CROSS JOIN params p
        |  WHERE e.event_month >= DATE_FORMAT(p.source_start_date, 'yyyyMM')
        |), latest AS (
        |  SELECT node_key, status, ingest_ts FROM (
        |    SELECT e.node_key, e.status, e.ingest_ts,
        |           ROW_NUMBER() OVER (PARTITION BY LOWER(e.node_key) ORDER BY e.ingest_ts DESC, STRUCT(*)) AS rn
        |    FROM cwrr_case_events e INNER JOIN tracked t ON e.node_key = t.node_key
        |  ) s WHERE rn = 1
        |)
        |SELECT node_key, status, ingest_ts, 'latest' AS part FROM latest
        |UNION ALL
        |SELECT node_key, status, ingest_ts, 'window' AS part FROM in_window""".stripMargin
    create(view, q)
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(q, T0))
    val first = refresh(view, at(1, 1))
    assertMvCorrect(view, frozen(q, at(1, 1)))
    val kept = first.path("clock_window").path("maintained").get(0)
    kept.path("shape").asText() shouldBe "ranked"
    kept.path("slice").asText() shouldBe "node_key"
    ranked(first) shouldBe "rebuilt:no_state"
    sql("DELETE FROM cwrr_case_events WHERE node_key = 'N1'")
    refreshed(view, q, at(1, 2)) shouldBe "updated 1"
  }

  it("reads the history whole when the ranking mixes its columns with another input's") {
    statuses("cwrr_mixed")
    val mixed   = query("cwrr_mixed", "CONCAT(e.status, t.node_key) DESC, e.ingest_ts DESC, STRUCT(*)")
    val refused = intercept[AnalysisException](create("cwrr_mixed_v", mixed))
    refused.getMessage should include(ClockWindow.UnboundedInput)
    refused.getMessage should include("cwrr_mixed_events")
  }
}
