package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

import scala.jdk.CollectionConverters._

/** An interval history's overlap filter, a clock window beside `IS NULL`, bounds the history: an interval that has not
  * ended stays, and one that ended before the window leaves as the clock advances. The lookup limit is one byte, so a
  * view over the history is created only if that window bounds it.
  */
class ClockWindowOpenIntervalSpec extends IvmParitySpecBase("clock-window-open-interval") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "4c2e8a6f0b1d3e5f7a9c2b4d6e8f0a1c"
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

  private def bounds(window: JsonNode): Seq[String] =
    window.path("bounds").elements().asScala.map(_.path("bound").asText()).toVector

  private def lookups(window: JsonNode): Seq[String] =
    window.path("lookups").elements().asScala.map(_.path("input").asText().split('.').last).toVector

  private def reads(window: JsonNode, field: String, table: String): Seq[JsonNode] =
    window.path(field).elements().asScala.filter(_.path("input").asText().split('.').last == table).toVector

  /** Checks that no window bounds `table`, so each refresh reads it whole, as a lookup, or keeps it as state. */
  private def unbounded(window: JsonNode, table: String): Unit = {
    reads(window, "bounds", table) shouldBe empty
    (reads(window, "lookups", table) ++ reads(window, "maintained", table)) should not be empty
  }

  // Server s1 changed state on 2026-03-05, s2 on 2026-03-08, s3 ended long ago, and s4 starts in the future.
  private def history(table: String): Unit = {
    sql(s"CREATE TABLE $table (server_id STRING, status STRING, valid_from TIMESTAMP, valid_to TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |('s1', 'up', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-02-01 00:00:00'),
           |('s1', 'down', TIMESTAMP '2026-02-01 00:00:00', TIMESTAMP '2026-03-05 06:00:00'),
           |('s1', 'up', TIMESTAMP '2026-03-05 06:00:00', NULL),
           |('s2', 'up', TIMESTAMP '2026-02-20 00:00:00', TIMESTAMP '2026-03-08 00:00:00'),
           |('s2', 'down', TIMESTAMP '2026-03-08 00:00:00', NULL),
           |('s3', 'up', TIMESTAMP '2025-12-01 00:00:00', TIMESTAMP '2026-02-15 00:00:00'),
           |('s4', 'up', TIMESTAMP '2026-03-20 00:00:00', NULL)""".stripMargin)
  }

  it("bounds an interval history by its end below an as-of join, keeping the intervals that have not ended") {
    history("cwoi_spans")
    sql("CREATE TABLE cwoi_spans_targets (server_id STRING) USING DELTA")
    sql("INSERT INTO cwoi_spans_targets VALUES ('s1'), ('s2'), ('s3'), ('s4')")
    sql("CREATE TABLE cwoi_spans_cal (cal_date DATE) USING DELTA")
    sql("INSERT INTO cwoi_spans_cal SELECT EXPLODE(SEQUENCE(DATE '2026-02-01', DATE '2026-04-30'))")
    val query =
      """WITH params AS (
        |  SELECT DATE_SUB(current_date(), 6) AS start_date, current_date() AS end_date
        |), date_spine AS (
        |  SELECT c.cal_date AS report_date FROM cwoi_spans_cal c CROSS JOIN params p
        |  WHERE c.cal_date BETWEEN p.start_date AND p.end_date
        |), spans_windowed AS (
        |  SELECT h.server_id, h.status, h.valid_from, h.valid_to FROM cwoi_spans h CROSS JOIN params p
        |  WHERE h.valid_from <= CAST(p.end_date AS TIMESTAMP)
        |    AND (h.valid_to IS NULL OR h.valid_to >= CAST(p.start_date AS TIMESTAMP))
        |)
        |SELECT server_id, status, report_date FROM (
        |  SELECT h.server_id, h.status, d.report_date,
        |         ROW_NUMBER() OVER (PARTITION BY h.server_id, d.report_date
        |                            ORDER BY h.valid_from DESC, STRUCT(*)) AS rn
        |  FROM spans_windowed h
        |  INNER JOIN cwoi_spans_targets t ON h.server_id = t.server_id
        |  CROSS JOIN date_spine d
        |  WHERE CAST(d.report_date AS TIMESTAMP) >= h.valid_from
        |    AND (h.valid_to IS NULL OR CAST(d.report_date AS TIMESTAMP) < h.valid_to)
        |) r WHERE rn = 1""".stripMargin
    create("cwoi_spans_v", query)
    val window = refreshed("cwoi_spans_v", query, at(3))
    lookups(window) shouldBe empty
    bounds(window).exists(b => b.contains("valid_to IS NULL OR valid_to >=")) shouldBe true
    // s2 goes down and up again: its open interval closes and a new one opens.
    sql("UPDATE cwoi_spans SET valid_to = TIMESTAMP '2026-03-14 00:00:00' WHERE server_id = 's2' AND valid_to IS NULL")
    sql("INSERT INTO cwoi_spans VALUES ('s2', 'up', TIMESTAMP '2026-03-14 00:00:00', NULL)")
    refreshed("cwoi_spans_v", query, at(5))
    // A week later the intervals that ended by 2026-03-15 leave, and s4 begins.
    refreshed("cwoi_spans_v", query, at(12))
  }

  it("bounds the history through the clock values of a one-row CTE, as an overlap with a reporting range does") {
    history("cwoi_ranged")
    sql("CREATE TABLE cwoi_ranged_targets (server_id STRING) USING DELTA")
    sql("INSERT INTO cwoi_ranged_targets VALUES ('s1'), ('s2'), ('s3')")
    val query =
      """WITH params AS (
        |  SELECT CAST(DATE_SUB(current_date(), 7) AS TIMESTAMP) AS source_start,
        |         CAST(current_date() AS TIMESTAMP) AS end_ts
        |)
        |SELECT h.server_id, h.status, h.valid_from
        |FROM cwoi_ranged h CROSS JOIN params p
        |INNER JOIN cwoi_ranged_targets t ON h.server_id = t.server_id
        |WHERE h.valid_from <= p.end_ts AND (h.valid_to IS NULL OR h.valid_to >= p.source_start)""".stripMargin
    create("cwoi_ranged_v", query)
    val window = refreshed("cwoi_ranged_v", query, at(4))
    lookups(window) shouldBe empty
    sql("INSERT INTO cwoi_ranged_targets VALUES ('s4')")
    refreshed("cwoi_ranged_v", query, at(11))
  }

  it("keeps a window that keeps null rows above the null-extended side of an outer join") {
    history("cwoi_outer")
    sql("CREATE TABLE cwoi_outer_servers (server_id STRING) USING DELTA")
    sql("INSERT INTO cwoi_outer_servers VALUES ('s1'), ('s3'), ('s9')")
    // s3 has only an interval that ended long ago, so it has no row; s9 has no history, so its row passes.
    val query =
      """SELECT s.server_id, h.status, h.valid_to
        |FROM cwoi_outer_servers s LEFT JOIN cwoi_outer h ON s.server_id = h.server_id
        |WHERE h.valid_to IS NULL OR h.valid_to >= CAST(DATE_SUB(current_date(), 7) AS TIMESTAMP)""".stripMargin
    create("cwoi_outer_v", query, wide)
    unbounded(refreshed("cwoi_outer_v", query, at(3)), "cwoi_outer")
    refreshed("cwoi_outer_v", query, at(12))
  }

  it("keeps a window that keeps null rows above a window function ordered by that row") {
    history("cwoi_ordered")
    // A null end sorts first, so its frame reads every interval of its server, including those the window drops.
    val query =
      """SELECT server_id, valid_to, first_end FROM (
        |  SELECT server_id, valid_to,
        |         MIN(valid_to) OVER (PARTITION BY server_id ORDER BY valid_to
        |                             RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS first_end
        |  FROM cwoi_ordered
        |) WHERE valid_to IS NULL OR valid_to >= CAST(DATE_SUB(current_date(), 7) AS TIMESTAMP)""".stripMargin
    create("cwoi_ordered_v", query, wide)
    unbounded(refreshed("cwoi_ordered_v", query, at(3)), "cwoi_ordered")
    refreshed("cwoi_ordered_v", query, at(12))
  }
}
