package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view keeps an input it reads whole only to aggregate it as state even when an output of the aggregate
  * is an expression of its keys and aggregates, such as `COUNT(*) > 1` or `COALESCE(SUM(n), 0)`: the state keeps the
  * keys and aggregates, and each refresh computes the output from them. The lookup limit here is one byte, so a view is
  * created only if every input it reads whole is maintained.
  */
class ClockWindowMaintainedOutputsSpec extends IvmParitySpecBase("clock-window-maintained-outputs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "3c5e7a9b1d3f5a7c9e1b3d5f7a9c1e3b"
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

  it("keeps the keys and counts behind outputs computed from them, and drops a group with its last row") {
    events("cwmo_count_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |counted AS (
        |  SELECT kind, UPPER(kind) AS label, COUNT(*) > 1 AS repeated, COALESCE(SUM(n), 0) AS total,
        |         SUM(n) / COUNT(n) AS mean, COUNT_IF(status = 'failed') * 2 AS failures_doubled,
        |         CONCAT(kind, ':', CAST(COUNT(*) AS STRING)) AS tag
        |  FROM cwmo_count_n GROUP BY kind
        |)
        |SELECT c.kind, c.label, c.repeated, c.total, c.mean, c.failures_doubled, c.tag, p.as_of
        |FROM counted c CROSS JOIN parameters p""".stripMargin
    created("cwmo_count_v", query)
    built("cwmo_count_v", query, "cwmo_count_n")
    sql(
      "INSERT INTO cwmo_count_n VALUES ('vm', TIMESTAMP '2026-03-10 09:00:00', 'ok', 5), " +
        "('gpu', TIMESTAMP '2026-03-10 09:30:00', 'failed', 7)"
    )
    sql("UPDATE cwmo_count_n SET n = n + 1 WHERE kind = 'disk'")
    sql("DELETE FROM cwmo_count_n WHERE kind = 'nic'")
    outcomes(refreshed("cwmo_count_v", query, days(2))) shouldBe Map("cwmo_count_n" -> "updated")
    sql("DELETE FROM cwmo_count_n WHERE kind = 'gpu' OR (kind = 'vm' AND n IS NULL)")
    sql("UPDATE cwmo_count_n SET status = 'ok' WHERE kind = 'vm'")
    outcomes(refreshed("cwmo_count_v", query, days(3))) shouldBe Map("cwmo_count_n" -> "updated")
  }

  it("keeps the extrema behind outputs computed from them, also against the clock, and rebuilds a deleted one") {
    events("cwmo_top_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |latest AS (
        |  SELECT kind, COALESCE(MAX(n), 0) AS top, MIN(event_ts) IS NULL AS undated,
        |         MAX(event_ts) >= current_timestamp() - INTERVAL 2 DAYS AS recent
        |  FROM cwmo_top_n GROUP BY kind
        |)
        |SELECT l.kind, l.top, l.undated, l.recent, p.as_of FROM latest l CROSS JOIN parameters p""".stripMargin
    created("cwmo_top_v", query)
    built("cwmo_top_v", query, "cwmo_top_n")
    sql("INSERT INTO cwmo_top_n VALUES ('vm', TIMESTAMP '2026-03-11 12:00:00', 'ok', 9)")
    outcomes(refreshed("cwmo_top_v", query, days(2))) shouldBe Map("cwmo_top_n" -> "updated")
    // Deleting vm's largest n leaves no row that restores it.
    sql("DELETE FROM cwmo_top_n WHERE kind = 'vm' AND n = 9")
    outcomes(refreshed("cwmo_top_v", query, days(3))) shouldBe Map("cwmo_top_n" -> "rebuilt:extremum_deleted")
    // The clock alone turns every kind's recent off.
    outcomes(refreshed("cwmo_top_v", query, days(9))) shouldBe Map("cwmo_top_n" -> "reused")
  }

  it("keeps a global count and sum behind outputs computed from them down to an empty input") {
    events("cwmo_glob_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of)
        |SELECT g.empty, g.total, g.scaled, p.as_of
        |FROM (
        |  SELECT COUNT(*) = 0 AS empty, COALESCE(SUM(n), 0) AS total, COUNT(*) * 10 AS scaled FROM cwmo_glob_n
        |) g CROSS JOIN parameters p""".stripMargin
    created("cwmo_glob_v", query)
    built("cwmo_glob_v", query, "cwmo_glob_n")
    sql("DELETE FROM cwmo_glob_n WHERE kind = 'vm'")
    outcomes(refreshed("cwmo_glob_v", query, days(2))) shouldBe Map("cwmo_glob_n" -> "updated")
    sql("DELETE FROM cwmo_glob_n")
    outcomes(refreshed("cwmo_glob_v", query, days(3))) shouldBe Map("cwmo_glob_n" -> "updated")
  }

  it("still reads an input whole when an output of its aggregate has a subquery, and says so") {
    events("cwmo_sub_n")
    events("cwmo_sub_k")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |counted AS (
        |  SELECT kind, COUNT(*) > (SELECT COUNT(*) FROM cwmo_sub_k WHERE status = 'failed') AS many
        |  FROM cwmo_sub_n GROUP BY kind
        |)
        |SELECT c.kind, c.many, p.as_of FROM counted c CROSS JOIN parameters p""".stripMargin
    val refused = intercept[AnalysisException](create("cwmo_sub_v", query))
    refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
    refused.getMessage should include("cwmo_sub_n")
    refused.getMessage should include("which has a subquery")
  }
}
