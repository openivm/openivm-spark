package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

/** A clock-window view keeps an input it reads whole only to aggregate it, such as the latest day of a usage fact or
  * of a windowed view, as state next to the view, and each refresh reads the input's changes instead of the input. The
  * lookup limit here is one byte, so a view is created only if every input it reads whole is maintained.
  */
class ClockWindowMaintainedReadSpec extends IvmParitySpecBase("clock-window-maintained-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "3c5e7a9b1d2f4e6a8c0b2d4f6a8c0e1b"
  private val gate      = "spark.openivm.clockWindow.maintainedReads.enabled"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def short(name: String): String = name.split('.').last

  private def create(view: String, query: String, at: Instant = T0): Unit =
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def created(view: String, query: String, at: Instant = T0): Unit = {
    create(view, query, at)
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, at))
  }

  private def refresh(view: String, at: Instant): JsonNode =
    EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns its refresh evidence. */
  private def refreshed(view: String, query: String, at: Instant): JsonNode = {
    val evidence = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    evidence
  }

  /** How the refresh brought each maintained input's state to the version it read, by short name. */
  private def outcomes(evidence: JsonNode): Map[String, String] = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        val detail = if (reason.isTextual) s":${reason.asText()}" else ""
        short(read.get("input").asText()) -> (read.get("outcome").asText() + detail)
      }
      .toMap
  }

  private def maintained(evidence: JsonNode): Set[String] = {
    val inputs = evidence.path("clock_window").path("maintained")
    (0 until inputs.size()).map(i => short(inputs.get(i).get("input").asText())).toSet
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

  private def usage(table: String): Unit = {
    sql(s"CREATE TABLE $table (event_ts TIMESTAMP, unit_class STRING, units INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5),
           |  (TIMESTAMP '2026-03-09 06:00:00', 'single', 7), (NULL, 'pool', 1)""".stripMargin)
  }

  private def metrics(table: String): Unit = {
    sql(s"CREATE TABLE $table (d DATE, k STRING, total_items INT, units INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (DATE '2026-03-09', 'a', 3, 0), (DATE '2026-03-01', 'b', 0, 2), (DATE '2026-01-01', 'c', 1, 1),
           |  (DATE '2026-03-10', 'd', 0, 0)""".stripMargin)
  }

  // The latest usage day of two facts, capped at yesterday, on each metrics row of the last 30 days.
  private def coverage(a: String, b: String, m: String): String =
    s"""WITH coverage_parts AS (
       |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM $a WHERE event_ts IS NOT NULL
       |  UNION ALL
       |  SELECT MAX(CAST(event_ts AS DATE)) FROM $b
       |  WHERE event_ts IS NOT NULL AND unit_class IN ('pool', 'pooled_item')
       |),
       |usage_coverage AS (SELECT MIN(latest_date) AS latest_date FROM coverage_parts),
       |coverage AS (
       |  SELECT CASE WHEN latest_date IS NULL THEN CAST(NULL AS DATE)
       |              ELSE LEAST(latest_date, DATE_SUB(CURRENT_DATE(), 1)) END AS usage_through_date
       |  FROM usage_coverage
       |)
       |SELECT m.d, m.k, m.total_items, c.usage_through_date
       |FROM $m m CROSS JOIN coverage c
       |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30) AND (m.total_items > 0 OR m.units <> 0)""".stripMargin

  private def coverageOf(prefix: String): (String, String) = {
    usage(s"${prefix}_a")
    usage(s"${prefix}_b")
    metrics(s"${prefix}_m")
    val view = s"${prefix}_v"
    view -> coverage(s"${prefix}_a", s"${prefix}_b", s"${prefix}_m")
  }

  it("#763 updates a saved MAX across ordinary publications instead of rebuilding the read") {
    usage("cwmr_feed")
    sql(
      "CREATE MATERIALIZED VIEW cwmr_publisher TBLPROPERTIES ('openivm.publish.table'='cwmr_served'," +
        "'delta.enableChangeDataFeed'='true') REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM cwmr_feed"
    )
    val query =
      """SELECT w.unit_class, w.units, w.event_ts, c.latest FROM cwmr_served w
        |CROSS JOIN (SELECT MAX(event_ts) AS latest FROM cwmr_served) c
        |WHERE CAST(w.event_ts AS DATE) >= DATE_SUB(CURRENT_DATE(),28) AND CAST(w.event_ts AS DATE) < CURRENT_DATE()""".stripMargin
    created("cwmr_maximum", query)
    def publish(day: Int): String = {
      sql(s"INSERT INTO cwmr_feed VALUES (TIMESTAMP '2026-03-$day 08:00:00','pool',$day)")
      refreshMv("cwmr_publisher")
      outcomes(refreshed("cwmr_maximum", query, days(day - 9)))("cwmr_served")
    }
    publish(10) shouldBe "rebuilt:no_state"
    publish(11) shouldBe "updated"
  }

  it("keeps the latest day of each whole-read fact as state under a one-byte lookup limit") {
    val (view, query) = coverageOf("cwmr_kept")
    created(view, query)
    sql("INSERT INTO cwmr_kept_a VALUES (TIMESTAMP '2026-03-10 05:00:00', 'single', 2)")
    val first = refreshed(view, query, days(1))
    maintained(first) shouldBe Set("cwmr_kept_a", "cwmr_kept_b")
    first.path("clock_window").path("lookups").size() shouldBe 0
    // The pinned unit classes would otherwise make the second fact a probe, read whole under the probe limit.
    first.path("clock_window").path("probes").size() shouldBe 0
    outcomes(first) shouldBe Map("cwmr_kept_a" -> "rebuilt:no_state", "cwmr_kept_b" -> "rebuilt:no_state")
    sql(
      "INSERT INTO cwmr_kept_b VALUES (TIMESTAMP '2026-03-11 02:00:00', 'pool', 4), " +
        "(TIMESTAMP '2026-03-12 02:00:00', 'single', 4)"
    )
    sql("INSERT INTO cwmr_kept_m VALUES (DATE '2026-03-11', 'e', 2, 0)")
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwmr_kept_a" -> "reused", "cwmr_kept_b" -> "updated")
    // The clock alone moves the cap to yesterday.
    outcomes(refreshed(view, query, days(6))) shouldBe Map("cwmr_kept_a" -> "reused", "cwmr_kept_b" -> "reused")
  }

  it("reads the inputs instead of their state in a view that loads quickly, and builds the state once it is used") {
    val (view, query) = coverageOf("cwmr_quick")
    created(view, query)
    // Unsetting it would bring back the default, not the value the suites run with.
    def quick(minLoadMs: String): Unit = spark.conf.set(FeatureGate.MaintainedReadsMinLoadMsKey, minLoadMs)
    try {
      quick("3600000")
      // A late row, the delete of the latest day and a clock that moves.
      sql("INSERT INTO cwmr_quick_a VALUES (TIMESTAMP '2026-03-10 05:00:00', 'single', 2), (NULL, 'pool', 1)")
      sql("DELETE FROM cwmr_quick_b WHERE CAST(event_ts AS DATE) = DATE '2026-03-08'")
      outcomes(refreshed(view, query, days(1))) shouldBe empty
      outcomes(refreshed(view, query, days(2))) shouldBe empty
      quick("0")
      sql("DELETE FROM cwmr_quick_a WHERE CAST(event_ts AS DATE) = DATE '2026-03-10'")
      outcomes(refreshed(view, query, days(3))) shouldBe
        Map("cwmr_quick_a" -> "rebuilt:no_state", "cwmr_quick_b" -> "rebuilt:no_state")
      quick("3600000")
      sql("INSERT INTO cwmr_quick_a VALUES (TIMESTAMP '2026-03-11 05:00:00', 'single', 2)")
      outcomes(refreshed(view, query, days(4))) shouldBe empty
      // The state follows the changes of both refreshes.
      quick("0")
      sql("INSERT INTO cwmr_quick_b VALUES (TIMESTAMP '2026-03-12 05:00:00', 'pool', 2)")
      outcomes(refreshed(view, query, days(5))) shouldBe Map("cwmr_quick_a" -> "updated", "cwmr_quick_b" -> "updated")
    } finally quick("0")
  }

  it("reads only the changes of a maintained input, never its earlier files") {
    val (view, query) = coverageOf("cwmr_moved")
    created(view, query)
    refreshed(view, query, days(1))
    sql("INSERT INTO cwmr_moved_a VALUES (TIMESTAMP '2026-03-11 05:00:00', 'single', 2)")
    // A refresh that read the input whole would fail on its first file, which is set aside while it runs.
    val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("cwmr_moved_a")).location.toString
    val log      = DeltaLog.forTable(spark, location)
    val first    = new Path(log.dataPath, log.getSnapshotAt(1L).allFiles.collect().head.path)
    val aside    = new Path(first.getParent, s"_aside_${first.getName}")
    val fs       = first.getFileSystem(spark.sessionState.newHadoopConf())
    require(fs.rename(first, aside), s"Cannot set $first aside")
    val evidence =
      try refresh(view, days(2))
      finally require(fs.rename(aside, first), s"Cannot restore $first")
    outcomes(evidence)("cwmr_moved_a") shouldBe "updated"
    assertMvCorrect(view, frozen(query, days(2)))
  }

  it("rebuilds a latest day that a delete retracts, and keeps one a restatement writes again") {
    val (view, query) = coverageOf("cwmr_restated")
    created(view, query)
    refreshed(view, query, days(1))
    // A dimension change rewrites the latest day: a delete and an insert of rows of the same day.
    sql("UPDATE cwmr_restated_a SET units = units + 1 WHERE CAST(event_ts AS DATE) = DATE '2026-03-09'")
    outcomes(refreshed(view, query, days(2)))("cwmr_restated_a") shouldBe "updated"
    // A retraction of the latest day moves the maximum down to a day no change names.
    sql("DELETE FROM cwmr_restated_a WHERE CAST(event_ts AS DATE) = DATE '2026-03-09'")
    outcomes(refreshed(view, query, days(3)))("cwmr_restated_a") shouldBe "rebuilt:extremum_deleted"
    sql("DELETE FROM cwmr_restated_b WHERE unit_class = 'pool'")
    sql("INSERT INTO cwmr_restated_a VALUES (TIMESTAMP '2026-03-12 01:00:00', 'single', 1)")
    outcomes(refreshed(view, query, days(4))) shouldBe Map(
      "cwmr_restated_a" -> "updated",
      "cwmr_restated_b" -> "updated"
    )
  }

  it("keeps the latest event per product of a windowed view as state and reads a fraction of the view") {
    sql("CREATE TABLE cwmr_events (event_ts TIMESTAMP, product STRING, kind STRING, n INT) USING DELTA")
    // Forty days of events, 2000 a day at distinct instants, up to the day before the views are created.
    sql("""INSERT INTO cwmr_events
          |SELECT TIMESTAMP '2026-01-29 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id * 43.2),
          |       CONCAT('p', CAST(id % 3 AS STRING)), CONCAT('k', CAST(id % 2 AS STRING)), CAST(id % 7 AS INT)
          |FROM range(80000)""".stripMargin)
    val window = "SELECT event_ts, product, kind, n FROM cwmr_events " +
      "WHERE event_ts >= CAST(DATE_SUB(CURRENT_DATE(), 30) AS TIMESTAMP)"
    // An exact clocked strategy may keep this one; either way its own window bounds every row.
    create("cwmr_recent", window)
    assertMvCorrect("cwmr_recent", frozen(window, T0))
    metrics("cwmr_inv_m")
    val query =
      """WITH latest AS (SELECT product, kind, MAX(event_ts) AS latest FROM cwmr_recent GROUP BY product, kind),
        |through AS (SELECT MIN(latest) AS through FROM latest)
        |SELECT m.d, m.k, m.total_items, t.through FROM cwmr_inv_m m CROSS JOIN through t
        |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30)""".stripMargin
    created("cwmr_latest", query)
    def day(n: Long): Unit = {
      sql(s"""INSERT INTO cwmr_events
             |SELECT TIMESTAMP '2026-03-10 11:00:00' + make_interval(0, 0, 0, ${n - 1}, 0, 0, id * 4.0),
             |       CONCAT('p', CAST(id % 3 AS STRING)), CONCAT('k', CAST(id % 2 AS STRING)), 1
             |FROM range(2000)""".stripMargin)
      refreshed("cwmr_recent", window, days(n))
    }
    day(1)
    val first = refreshed("cwmr_latest", query, days(1))
    maintained(first) shouldBe Set("cwmr_recent")
    first.path("clock_window").path("windowed_views").size() shouldBe 0
    // The rows each refresh reads, apart from the oracle's own reads of the windowed view.
    def measured(at: Instant): (Long, Map[String, String]) = {
      var evidence: JsonNode = null
      val rows               = rowsRead { evidence = refresh("cwmr_latest", at) }
      assertMvCorrect("cwmr_latest", frozen(query, at))
      rows -> outcomes(evidence)
    }
    day(2)
    val (kept, updated) = measured(days(2))
    updated shouldBe Map("cwmr_recent" -> "updated")
    day(3)
    spark.conf.set(gate, "false")
    val (whole, unmaintained) =
      try measured(days(3))
      finally spark.conf.unset(gate)
    unmaintained shouldBe Map.empty[String, String]
    withClue(s"rows read: maintained $kept, whole $whole: ")(kept * 4 should be < whole)
    day(4)
    outcomes(refreshed("cwmr_latest", query, days(4))) shouldBe Map("cwmr_recent" -> "updated")
  }

  it("keeps a whole read that only feeds SELECT DISTINCT as state, dropping a row with the last input row behind it") {
    sql("CREATE TABLE cwmr_pairs_map (sub_id STRING, tenant_id STRING, seen_at TIMESTAMP) USING DELTA")
    sql(
      """INSERT INTO cwmr_pairs_map VALUES
          |  ('s1', 't1', TIMESTAMP '2025-01-01 00:00:00'), ('s1', 't1', TIMESTAMP '2025-06-01 00:00:00'),
          |  ('s2', 't2', TIMESTAMP '2025-02-01 00:00:00'), ('s3', 't2', TIMESTAMP '2025-03-01 00:00:00')""".stripMargin
    )
    sql("CREATE TABLE cwmr_pairs_m (d DATE, sub_id STRING, units INT) USING DELTA")
    sql("""INSERT INTO cwmr_pairs_m VALUES
          |  (DATE '2026-03-09', 's1', 3), (DATE '2026-03-01', 's2', 1), (DATE '2026-01-01', 's3', 1),
          |  (DATE '2026-03-10', 's4', 2)""".stripMargin)
    // Each subscription's tenant, and how many tenants there are, over the recent usage rows. Counting the tenants
    // reads the mapping whole, so only its state admits the view under the one-byte lookup limit.
    val query =
      """WITH params AS (SELECT DATE_SUB(CURRENT_DATE(), 30) AS start_date),
        |pairs AS (SELECT DISTINCT sub_id, tenant_id FROM cwmr_pairs_map),
        |tenants AS (SELECT COUNT(*) AS tenants FROM (SELECT DISTINCT tenant_id FROM pairs))
        |SELECT m.d, m.sub_id, m.units, p.tenant_id, t.tenants
        |FROM cwmr_pairs_m m CROSS JOIN params w CROSS JOIN tenants t
        |LEFT JOIN pairs p ON m.sub_id = p.sub_id
        |WHERE m.d >= w.start_date""".stripMargin
    created("cwmr_pairs_v", query)
    val first = refreshed("cwmr_pairs_v", query, days(1))
    maintained(first) shouldBe Set("cwmr_pairs_map")
    first.path("clock_window").path("lookups").size() shouldBe 0
    first.path("clock_window").path("probes").size() shouldBe 0
    outcomes(first) shouldBe Map("cwmr_pairs_map" -> "rebuilt:no_state")
    // One of the two rows behind s1's pair goes, so the pair stays.
    sql("DELETE FROM cwmr_pairs_map WHERE seen_at = TIMESTAMP '2025-01-01 00:00:00'")
    outcomes(refreshed("cwmr_pairs_v", query, days(2))) shouldBe Map("cwmr_pairs_map" -> "updated")
    // Its last row goes, s2 moves to a new tenant, and s4 gets one.
    sql("DELETE FROM cwmr_pairs_map WHERE sub_id = 's1'")
    sql("UPDATE cwmr_pairs_map SET tenant_id = 't9' WHERE sub_id = 's2'")
    sql("INSERT INTO cwmr_pairs_map VALUES ('s4', 't4', TIMESTAMP '2026-03-11 00:00:00')")
    outcomes(refreshed("cwmr_pairs_v", query, days(3))) shouldBe Map("cwmr_pairs_map" -> "updated")
  }

  it("reads an aggregated input whole, as a lookup, when maintained reads are off") {
    val (view, query) = coverageOf("cwmr_off")
    spark.conf.set(gate, "false")
    try {
      val refused = intercept[AnalysisException](create(view, query))
      refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
      refused.getMessage should include("cwmr_off_")
    } finally spark.conf.unset(gate)
  }
}
