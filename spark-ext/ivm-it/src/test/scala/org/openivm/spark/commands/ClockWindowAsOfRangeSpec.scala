package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

import scala.jdk.CollectionConverters._

/** A read through a range join to dates a clock window bounds, such as a 28-day lookback, is bounded by that window
  * shifted back, and so is a read filtered by an OR of clock windows on different columns. A function that falls as
  * the date rises, or an OR branch without a window, bounds nothing. The lookup limit is one byte, so a view is created
  * only if a window bounds each read, unless it sets its own limit.
  */
class ClockWindowAsOfRangeSpec extends IvmParitySpecBase("clock-window-as-of-range") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "9e1b3d5f7a2c4e6b8d0f1a3c5e7b9d2f"
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")
  private val wide = s", '${ClockWindow.LookupLimitProperty}'='1g'"

  private def at(days: Long): Instant = T0.plusSeconds(days * 86400L + 3600L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def create(view: String, query: String, properties: String = ""): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'" +
          s"$properties) REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** The clock window of the refresh at `when`, after checking the view against its query at that instant. */
  private def refreshed(view: String, query: String, when: Instant): JsonNode =
    EvaluationClock.withFixedClock(when) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      assertMvCorrect(view, frozen(query, when))
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4))).path("clock_window")
    }

  private def short(entry: JsonNode): String = entry.path("input").asText().split('.').last

  private def names(window: JsonNode, field: String): Seq[String] =
    window.path(field).elements().asScala.map(short).toVector

  private def boundsOf(window: JsonNode, table: String): Seq[String] =
    window.path("bounds").elements().asScala.filter(short(_) == table).map(_.path("bound").asText()).toVector

  /** Checks that no window bounds `table`, so each refresh reads it whole, as a lookup, or keeps it as state. */
  private def unbounded(window: JsonNode, table: String): Unit = {
    boundsOf(window, table) shouldBe empty
    (names(window, "lookups") ++ names(window, "maintained")) should contain(table)
  }

  // Days from 2026-01-01, and an event per node every 3 days from 2025-11-01, scored by day and node.
  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_days (day DATE) USING DELTA")
    sql(s"INSERT INTO ${prefix}_days SELECT EXPLODE(SEQUENCE(DATE '2026-01-01', DATE '2026-04-30'))")
    sql(s"CREATE TABLE ${prefix}_events (node_key STRING, status STRING, ingest_ts TIMESTAMP, score INT) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_events
           |SELECT CONCAT('n', CAST(n.id AS STRING)), IF((d.id + n.id) % 3 = 0, 'down', 'up'),
           |       TIMESTAMP '2025-11-01 06:00:00' + make_dt_interval(CAST(d.id * 3 AS INT), CAST(n.id AS INT), 0, 0),
           |       CAST(d.id + n.id AS INT)
           |FROM range(60) d CROSS JOIN range(4) n""".stripMargin)
  }

  it("bounds a read joined by a 28-day lookback to dates a clock window bounds") {
    tables("cwar_back")
    val query =
      """WITH recent AS (
        |  SELECT day FROM cwar_back_days WHERE day >= DATE_SUB(current_date(), 7) AND day <= current_date()
        |)
        |SELECT day, node_key, status, ingest_ts FROM (
        |  SELECT d.day, e.node_key, e.status, e.ingest_ts,
        |         ROW_NUMBER() OVER (PARTITION BY d.day, e.node_key ORDER BY e.ingest_ts DESC, STRUCT(*)) AS rn
        |  FROM recent d INNER JOIN cwar_back_events e
        |    ON e.ingest_ts >= CAST(d.day AS TIMESTAMP) - INTERVAL 28 DAYS AND e.ingest_ts < CAST(d.day AS TIMESTAMP)
        |) r WHERE rn = 1""".stripMargin
    create("cwar_back_v", query)
    val window = refreshed("cwar_back_v", query, at(2))
    names(window, "lookups") shouldBe empty
    names(window, "probes") shouldBe empty
    boundsOf(window, "cwar_back_events").exists(_.startsWith("ingest_ts >= ")) shouldBe true
    sql("""INSERT INTO cwar_back_events VALUES
          |('n1', 'down', TIMESTAMP '2026-03-11 08:00:00', 7),
          |('n9', 'up', TIMESTAMP '2026-03-12 09:00:00', 1)""".stripMargin)
    refreshed("cwar_back_v", query, at(4))
    sql("DELETE FROM cwar_back_events WHERE node_key = 'n2' AND ingest_ts >= TIMESTAMP '2026-03-01 00:00:00'")
    refreshed("cwar_back_v", query, at(15))
  }

  it("bounds nothing through a join term that falls as the bounded date rises") {
    tables("cwar_fall")
    // A later day admits lower scores, so the earliest day's threshold would drop rows that later days match.
    val query =
      """WITH recent AS (
        |  SELECT day FROM cwar_fall_days WHERE day >= DATE_SUB(current_date(), 7) AND day <= current_date()
        |)
        |SELECT day, node_key, score FROM (
        |  SELECT d.day, e.node_key, e.score,
        |         ROW_NUMBER() OVER (PARTITION BY d.day, e.node_key ORDER BY e.score, STRUCT(*)) AS rn
        |  FROM recent d INNER JOIN cwar_fall_events e ON e.score >= 20530 - UNIX_DATE(d.day)
        |) r WHERE rn = 1""".stripMargin
    create("cwar_fall_v", query, wide)
    unbounded(refreshed("cwar_fall_v", query, at(2)), "cwar_fall_events")
    refreshed("cwar_fall_v", query, at(9))
  }

  // Server e1 has a recent day without an upload and an old day with a recent upload, e2 an old event and a recent
  // one, e3 an event that leaves the window first, and e4 a future day and a future upload.
  private def statuses(table: String): Unit = {
    sql(s"""CREATE TABLE $table (server_key STRING, event_date DATE, last_upload_ts TIMESTAMP, ingest_ts TIMESTAMP)
           |USING DELTA""".stripMargin)
    sql(s"""INSERT INTO $table VALUES
           |('e1', DATE '2026-03-08', NULL, TIMESTAMP '2026-03-08 10:00:00'),
           |('e1', DATE '2026-01-15', TIMESTAMP '2026-03-09 12:00:00', TIMESTAMP '2026-01-15 10:00:00'),
           |('e2', DATE '2026-01-10', TIMESTAMP '2026-01-11 00:00:00', TIMESTAMP '2026-01-10 10:00:00'),
           |('e2', DATE '2026-03-01', TIMESTAMP '2026-03-02 00:00:00', TIMESTAMP '2026-03-01 10:00:00'),
           |('e3', DATE '2026-02-20', NULL, TIMESTAMP '2026-02-20 10:00:00'),
           |('e4', DATE '2026-03-20', NULL, TIMESTAMP '2026-03-20 10:00:00'),
           |('e4', DATE '2026-02-25', TIMESTAMP '2026-03-25 00:00:00', TIMESTAMP '2026-02-25 10:00:00'),
           |('pinned', DATE '2025-06-01', NULL, TIMESTAMP '2025-06-01 10:00:00')""".stripMargin)
  }

  it("bounds a read filtered by an OR of clock windows on two columns") {
    statuses("cwar_or_status")
    val query =
      """WITH params AS (
        |  SELECT DATE_SUB(current_date(), 27) AS source_start_date, current_date() AS end_date
        |), raw_status AS (
        |  SELECT s.server_key, s.event_date, s.last_upload_ts, s.ingest_ts
        |  FROM cwar_or_status s CROSS JOIN params p
        |  WHERE s.event_date BETWEEN p.source_start_date AND p.end_date
        |     OR (s.last_upload_ts >= CAST(p.source_start_date AS TIMESTAMP)
        |         AND s.last_upload_ts < CAST(DATE_ADD(p.end_date, 1) AS TIMESTAMP))
        |)
        |SELECT server_key, event_date, last_upload_ts, ingest_ts FROM (
        |  SELECT r.*, ROW_NUMBER() OVER (PARTITION BY r.server_key
        |                                 ORDER BY COALESCE(r.last_upload_ts, r.ingest_ts) DESC, STRUCT(*)) AS rn
        |  FROM raw_status r
        |) WHERE rn = 1""".stripMargin
    create("cwar_or_v", query)
    val window = refreshed("cwar_or_v", query, at(1))
    names(window, "lookups") shouldBe empty
    names(window, "probes") shouldBe empty
    boundsOf(window, "cwar_or_status").exists(b =>
      b.startsWith("event_date >= ") && b.contains(" OR last_upload_ts >= ")
    ) shouldBe true
    sql("INSERT INTO cwar_or_status VALUES ('e5', DATE '2026-03-11', NULL, TIMESTAMP '2026-03-11 09:00:00')")
    sql(
      "UPDATE cwar_or_status SET last_upload_ts = TIMESTAMP '2026-03-12 00:00:00' WHERE event_date = DATE '2026-03-01'"
    )
    sql("DELETE FROM cwar_or_status WHERE server_key = 'e1' AND event_date = DATE '2026-01-15'")
    refreshed("cwar_or_v", query, at(4))
    // e3's day leaves the window, and e4's future day enters it.
    refreshed("cwar_or_v", query, at(12))
  }

  it("bounds nothing by an OR whose other branch has no clock window") {
    statuses("cwar_pin_status")
    val query =
      """WITH params AS (SELECT DATE_SUB(current_date(), 27) AS source_start_date)
        |SELECT server_key, event_date, ingest_ts FROM (
        |  SELECT s.server_key, s.event_date, s.ingest_ts,
        |         ROW_NUMBER() OVER (PARTITION BY s.server_key ORDER BY s.ingest_ts DESC, STRUCT(*)) AS rn
        |  FROM cwar_pin_status s CROSS JOIN params p
        |  WHERE s.event_date >= p.source_start_date OR s.server_key = 'pinned'
        |) WHERE rn = 1""".stripMargin
    create("cwar_pin_v", query, wide)
    unbounded(refreshed("cwar_pin_v", query, at(1)), "cwar_pin_status")
    refreshed("cwar_pin_v", query, at(40))
  }
}
