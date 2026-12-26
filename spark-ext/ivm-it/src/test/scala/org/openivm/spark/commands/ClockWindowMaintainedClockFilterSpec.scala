package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view keeps an input it reads whole through a filter that compares its rows with the clock, such as
  * `start < CURRENT_TIMESTAMP()`, as state: a refresh applies the input's changes as the filter admitted rows at the
  * state's instant, then the rows the filter decides differently at its own instant. The lookup limit here is one byte,
  * so a view is created only if every input it reads whole is maintained.
  */
class ClockWindowMaintainedClockFilterSpec
    extends IvmParitySpecBase("clock-window-maintained-clock-filter")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "9c1e3b5d7f9a1c3e5b7d9f1a3c5e7b9d"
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

  /** How the refresh brought each maintained state to the versions it read, by the short name of its first input. */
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

  /** The inputs of each maintained state, by its shape. */
  private def maintained(evidence: JsonNode): Map[String, Set[String]] =
    evidence
      .path("clock_window")
      .path("maintained")
      .elements()
      .asScala
      .map { entry =>
        val inputs = entry.path("inputs")
        entry.get("shape").asText() ->
          (if (inputs.isArray) inputs.elements().asScala.map(i => short(i.asText())).toSet
           else Set(short(entry.get("input").asText())))
      }
      .toSeq
      .groupBy(_._1)
      .map { case (shape, entries) => shape -> entries.flatMap(_._2).toSet }

  /** Checks the first refresh after CREATE builds one clocked state over `inputs`, each read only as state. */
  private def built(view: String, query: String, first: String, inputs: String*): Unit = {
    val evidence = refreshed(view, query, days(1))
    maintained(evidence) shouldBe Map("clocked" -> inputs.toSet)
    evidence.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(evidence) shouldBe Map(first -> "rebuilt:no_state")
  }

  private def events(table: String): Unit = {
    sql(s"CREATE TABLE $table (kind STRING, event_ts TIMESTAMP, status STRING, n INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  ('vm', TIMESTAMP '2026-03-01 08:00:00', 'ok', 2),
           |  ('vm', TIMESTAMP '2026-03-09 06:00:00', 'failed', 1),
           |  ('disk', TIMESTAMP '2026-03-05 10:00:00', 'ok', 3),
           |  ('disk', NULL, 'ok', 4),
           |  ('nic', TIMESTAMP '2026-03-12 00:00:00', 'failed', 5),
           |  ('nic', TIMESTAMP '2026-03-02 00:00:00', NULL, 6)""".stripMargin)
  }

  private def ceiling(table: String): String =
    s"""WITH parameters AS (SELECT current_timestamp() AS as_of),
       |seen AS (
       |  SELECT kind, COUNT(*) AS rows_seen, SUM(n) AS total
       |  FROM $table WHERE event_ts < current_timestamp() AND status IS NOT NULL GROUP BY kind
       |)
       |SELECT s.*, p.as_of FROM seen s CROSS JOIN parameters p""".stripMargin

  it("keeps the rows a rising ceiling admits as state, and adds each one once the clock passes it") {
    events("cwmk_ceil_n")
    val query = ceiling("cwmk_ceil_n")
    created("cwmk_ceil_v", query)
    built("cwmk_ceil_v", query, "cwmk_ceil_n", "cwmk_ceil_n")
    // The past row counts at once; the row dated before the refresh enters as the clock reaches it; the last waits.
    sql(
      "INSERT INTO cwmk_ceil_n VALUES ('vm', TIMESTAMP '2026-03-01 00:00:00', 'ok', 7), " +
        "('gpu', TIMESTAMP '2026-03-11 22:00:00', 'ok', 8), ('gpu', TIMESTAMP '2026-03-14 00:00:00', 'failed', 9)"
    )
    outcomes(refreshed("cwmk_ceil_v", query, days(2))) shouldBe Map("cwmk_ceil_n" -> "updated")
    outcomes(refreshed("cwmk_ceil_v", query, days(4))) shouldBe Map("cwmk_ceil_n" -> "updated")
    // No row lies between these two instants.
    outcomes(refreshed("cwmk_ceil_v", query, days(4).plusSeconds(3600))) shouldBe Map("cwmk_ceil_n" -> "reused")
  }

  it("moves the rows a ceiling admitted back out when the clock moves back") {
    events("cwmk_back_n")
    val query = ceiling("cwmk_back_n")
    created("cwmk_back_v", query)
    built("cwmk_back_v", query, "cwmk_back_n", "cwmk_back_n")
    outcomes(refreshed("cwmk_back_v", query, days(3))) shouldBe Map("cwmk_back_n" -> "updated")
    outcomes(refreshed("cwmk_back_v", query, days(1))) shouldBe Map("cwmk_back_n" -> "updated")
    sql("INSERT INTO cwmk_back_n VALUES ('nic', TIMESTAMP '2026-03-11 12:00:00', 'ok', 1)")
    outcomes(refreshed("cwmk_back_v", query, days(3))) shouldBe Map("cwmk_back_n" -> "updated")
  }

  private def history(table: String): Unit = {
    sql(
      s"CREATE TABLE $table (entity_key STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, removed BOOLEAN) USING DELTA"
    )
    sql(s"""INSERT INTO $table VALUES
           |  ('/Fleet/A/One/', TIMESTAMP '2026-03-01 00:00:00', TIMESTAMP '2026-03-05 00:00:00', false),
           |  ('/fleet/a//one', TIMESTAMP '2026-03-05 00:00:00', NULL, false),
           |  ('/fleet/a/two', TIMESTAMP '2026-03-02 12:00:00', NULL, true),
           |  ('/fleet/a/three', TIMESTAMP '1900-01-01 00:00:00', NULL, false),
           |  ('/fleet/a/four', TIMESTAMP '2026-03-09 08:00:00', NULL, NULL),
           |  ('/fleet/a/five', TIMESTAMP '2026-03-11 06:00:00', NULL, false),
           |  (NULL, TIMESTAMP '2026-03-03 00:00:00', NULL, false)""".stripMargin)
  }

  // Grouping sets of each entity and each day over the versions a ceiling on their start admits, from a UNION ALL of
  // two histories, rolled up by day as a cohort count does.
  private val cohorts =
    """WITH parameters AS (SELECT current_timestamp() AS as_of),
      |versions AS (
      |  SELECT 'kind.a' AS kind, entity_key, UNIX_DATE(CAST(valid_from AS DATE)) AS start_day, valid_from, removed
      |  FROM cwmk_hist_a WHERE valid_from <> TIMESTAMP '1900-01-01 00:00:00'
      |  UNION ALL
      |  SELECT 'kind.b' AS kind, entity_key, UNIX_DATE(CAST(valid_from AS DATE)) AS start_day, valid_from, removed
      |  FROM cwmk_hist_b WHERE valid_from <> TIMESTAMP '1900-01-01 00:00:00'
      |),
      |admitted AS (
      |  SELECT kind,
      |         NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(entity_key)), '/+', '/'), '/$', ''), '') AS entity,
      |         start_day, valid_from, removed
      |  FROM versions
      |  WHERE valid_from < current_timestamp() AND removed IS NOT NULL
      |),
      |grouped AS (
      |  SELECT kind, start_day AS active_day, MIN(start_day) AS first_day,
      |         MAX(NAMED_STRUCT('start', valid_from, 'removed', removed)) AS last_state
      |  FROM admitted
      |  WHERE entity IS NOT NULL
      |  GROUP BY GROUPING SETS ((kind, entity), (kind, start_day))
      |),
      |daily AS (
      |  SELECT kind, day_number, COUNT_IF(active_day IS NOT NULL) > 0 AS active,
      |         COUNT_IF(active_day IS NULL AND NOT final) AS first_seen, COUNT_IF(final) AS final_seen
      |  FROM grouped
      |    LATERAL VIEW STACK(
      |      2,
      |      COALESCE(active_day, first_day), FALSE,
      |      CASE WHEN active_day IS NULL AND last_state.removed THEN UNIX_DATE(CAST(last_state.start AS DATE)) END,
      |      TRUE
      |    ) AS day_number, final
      |  WHERE day_number IS NOT NULL
      |  GROUP BY kind, day_number
      |)
      |SELECT d.*, p.as_of FROM daily d CROSS JOIN parameters p""".stripMargin

  it("keeps the grouping sets of a clock-filtered UNION ALL of histories as state through new versions and the clock") {
    history("cwmk_hist_a")
    history("cwmk_hist_b")
    created("cwmk_hist_v", cohorts)
    built("cwmk_hist_v", cohorts, "cwmk_hist_a", "cwmk_hist_a", "cwmk_hist_b")
    // New versions, one dated after the next refresh, and an end date that changes no admitted value.
    sql(
      "INSERT INTO cwmk_hist_a VALUES ('/fleet/a/two', TIMESTAMP '2026-03-11 12:00:00', NULL, false), " +
        "('/fleet/a/six', TIMESTAMP '2026-03-13 00:00:00', NULL, true)"
    )
    sql("UPDATE cwmk_hist_b SET valid_to = TIMESTAMP '2026-03-11 06:00:00' WHERE entity_key = '/fleet/a//one'")
    outcomes(refreshed("cwmk_hist_v", cohorts, days(2))) shouldBe Map("cwmk_hist_a" -> "updated")
    // The clock alone admits the version dated in the future.
    outcomes(refreshed("cwmk_hist_v", cohorts, days(4))) shouldBe Map("cwmk_hist_a" -> "updated")
    // Deleting an entity's latest version takes the extremum of its group, which no other row restores.
    sql("DELETE FROM cwmk_hist_b WHERE entity_key = '/fleet/a/five'")
    outcomes(refreshed("cwmk_hist_v", cohorts, days(5))) shouldBe Map("cwmk_hist_a" -> "rebuilt:extremum_deleted")
  }

  it("still reads an input whole when its filter reads the clock other than by a comparison, and says so") {
    events("cwmk_or_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |seen AS (
        |  SELECT kind, COUNT(*) AS rows_seen
        |  FROM cwmk_or_n WHERE event_ts < current_timestamp() OR n > 3 GROUP BY kind
        |)
        |SELECT s.*, p.as_of FROM seen s CROSS JOIN parameters p""".stripMargin
    val refused = intercept[AnalysisException](create("cwmk_or_v", query))
    refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
    refused.getMessage should include("cwmk_or_n")
    refused.getMessage should include("reads the clock")
  }
}
