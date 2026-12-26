package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view keeps an input it reads whole only to aggregate it by GROUPING SETS, ROLLUP or CUBE as state:
  * the state keeps each grouping set's groups, keyed by the set's ID too, and a refresh expands each change row as
  * Spark expands each input row. The lookup limit here is one byte, so a view is created only if every input it reads
  * whole is maintained.
  */
class ClockWindowMaintainedGroupingSetsSpec
    extends IvmParitySpecBase("clock-window-maintained-grouping-sets")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "5e7a9c1b3d5f7a9c1e3b5d7f9a1c3e5b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def short(name: String): String = name.split('.').last

  private def create(view: String, query: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def created(view: String, query: String): Unit = {
    create(view, query)
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns its refresh evidence. */
  private def refreshed(view: String, query: String, at: Instant): JsonNode = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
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

  private def maintained(evidence: JsonNode): Set[String] =
    evidence.path("clock_window").path("maintained").elements().asScala.map(e => short(e.get("input").asText())).toSet

  /** Checks the first refresh after CREATE builds the state of every input of `view`, each read only as state. */
  private def built(view: String, query: String, inputs: String*): Unit = {
    val first = refreshed(view, query, days(1))
    maintained(first) shouldBe inputs.toSet
    first.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(first) shouldBe inputs.map(_ -> "rebuilt:no_state").toMap
  }

  private def events(table: String): Unit = {
    sql(s"CREATE TABLE $table (kind STRING, event_ts TIMESTAMP, status STRING, n INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  ('vm', TIMESTAMP '2026-03-01 08:00:00', 'ok', 2),
           |  ('vm', TIMESTAMP '2026-03-09 06:00:00', 'failed', 1),
           |  ('vm', TIMESTAMP '2026-03-09 07:00:00', 'failed', NULL),
           |  ('disk', TIMESTAMP '2026-03-05 10:00:00', 'ok', 3),
           |  ('disk', NULL, NULL, NULL),
           |  ('nic', TIMESTAMP '2026-03-02 00:00:00', 'failed', 4)""".stripMargin)
  }

  it("keeps each grouping set's groups as state, with GROUPING and GROUPING_ID, through a set's last row") {
    events("cwmg_sets_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |counted AS (
        |  SELECT kind, status, COUNT(*) AS rows_seen, SUM(n) AS total, COUNT_IF(n > 1) AS large,
        |         GROUPING(kind) AS all_kinds, GROUPING_ID() AS set_id
        |  FROM cwmg_sets_n GROUP BY GROUPING SETS ((kind, status), (kind), ())
        |)
        |SELECT c.*, p.as_of FROM counted c CROSS JOIN parameters p""".stripMargin
    created("cwmg_sets_v", query)
    built("cwmg_sets_v", query, "cwmg_sets_n")
    sql("INSERT INTO cwmg_sets_n VALUES ('gpu', TIMESTAMP '2026-03-10 09:30:00', 'failed', 7)")
    sql("UPDATE cwmg_sets_n SET status = 'ok' WHERE kind = 'vm' AND n = 1")
    // nic's only row leaves its (kind, status) and (kind) groups, and the total keeps the rest.
    sql("DELETE FROM cwmg_sets_n WHERE kind = 'nic'")
    outcomes(refreshed("cwmg_sets_v", query, days(2))) shouldBe Map("cwmg_sets_n" -> "updated")
    sql("DELETE FROM cwmg_sets_n WHERE status IS NULL OR n IS NULL")
    outcomes(refreshed("cwmg_sets_v", query, days(3))) shouldBe Map("cwmg_sets_n" -> "updated")
  }

  it("keeps ROLLUP and CUBE groups as state side by side") {
    events("cwmg_roll_n")
    events("cwmg_cube_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |rolled AS (
        |  SELECT kind, status, COUNT(*) AS rolled_rows, SUM(n) AS rolled_total
        |  FROM cwmg_roll_n GROUP BY ROLLUP (kind, status)
        |),
        |cubed AS (
        |  SELECT kind, status, COUNT(n) AS cubed_counted, GROUPING_ID(kind, status) AS cubed_set
        |  FROM cwmg_cube_n GROUP BY CUBE (kind, status)
        |)
        |SELECT r.kind, r.status, r.rolled_rows, r.rolled_total, c.cubed_counted, c.cubed_set, p.as_of
        |FROM rolled r FULL OUTER JOIN cubed c ON r.kind <=> c.kind AND r.status <=> c.status
        |CROSS JOIN parameters p""".stripMargin
    created("cwmg_both_v", query)
    built("cwmg_both_v", query, "cwmg_roll_n", "cwmg_cube_n")
    sql("INSERT INTO cwmg_roll_n VALUES ('vm', TIMESTAMP '2026-03-10 09:00:00', 'late', 5)")
    sql("DELETE FROM cwmg_cube_n WHERE kind = 'disk'")
    outcomes(refreshed("cwmg_both_v", query, days(2))) shouldBe Map(
      "cwmg_roll_n" -> "updated",
      "cwmg_cube_n" -> "updated"
    )
  }

  it("keeps the extrema of each rolled-up group and rebuilds one a delete takes") {
    events("cwmg_top_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |latest AS (
        |  SELECT kind, status, MAX(n) AS top, MIN(event_ts) AS first_seen
        |  FROM cwmg_top_n GROUP BY ROLLUP (kind, status)
        |)
        |SELECT l.*, p.as_of FROM latest l CROSS JOIN parameters p""".stripMargin
    created("cwmg_top_v", query)
    built("cwmg_top_v", query, "cwmg_top_n")
    sql("INSERT INTO cwmg_top_n VALUES ('vm', TIMESTAMP '2026-03-10 08:00:00', 'ok', 9)")
    outcomes(refreshed("cwmg_top_v", query, days(2))) shouldBe Map("cwmg_top_n" -> "updated")
    // The largest n of vm, of vm's ok rows and of every row leaves with this delete.
    sql("DELETE FROM cwmg_top_n WHERE n = 9")
    outcomes(refreshed("cwmg_top_v", query, days(3))) shouldBe Map("cwmg_top_n" -> "rebuilt:extremum_deleted")
  }

  it("still reads an input whole when a grouping set key reads the clock, and says so") {
    events("cwmg_clock_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |counted AS (
        |  SELECT kind, event_ts < current_timestamp() - INTERVAL 7 DAYS AS aged, COUNT(*) AS rows_seen
        |  FROM cwmg_clock_n GROUP BY GROUPING SETS ((kind, event_ts < current_timestamp() - INTERVAL 7 DAYS), (kind))
        |)
        |SELECT c.*, p.as_of FROM counted c CROSS JOIN parameters p""".stripMargin
    val refused = intercept[AnalysisException](create("cwmg_clock_v", query))
    refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
    refused.getMessage should include("cwmg_clock_n")
    refused.getMessage should include("reads the clock")
  }
}
