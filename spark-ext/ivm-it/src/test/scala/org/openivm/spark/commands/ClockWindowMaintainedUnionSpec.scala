package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view keeps the inputs it reads whole only through the branches of a UNION ALL that one aggregate
  * reads as one state: a refresh passes each input's changes through its own branches, and the state records every
  * input's version. The lookup limit here is one byte, so a view is created only if every input it reads whole is
  * maintained.
  */
class ClockWindowMaintainedUnionSpec extends IvmParitySpecBase("clock-window-maintained-union") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "7a9c1e3b5d7f9a1c3e5b7d9f1a3c5e7b"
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

  /** Checks the first refresh after CREATE builds one union state over `inputs`, each read only as state. */
  private def built(view: String, query: String, first: String, inputs: String*): Unit = {
    val evidence = refreshed(view, query, days(1))
    maintained(evidence) shouldBe Map("union" -> inputs.toSet)
    evidence.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(evidence) shouldBe Map(first -> "rebuilt:no_state")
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

  private def unioned(prefix: String): String =
    s"""WITH parameters AS (SELECT current_timestamp() AS as_of),
       |unioned AS (
       |  SELECT kind, status, n FROM ${prefix}_a WHERE n IS NOT NULL
       |  UNION ALL
       |  SELECT UPPER(kind) AS kind, status, n * 10 AS n FROM ${prefix}_b
       |),
       |counted AS (
       |  SELECT kind, COUNT(*) AS rows_seen, SUM(n) AS total, COUNT_IF(status = 'failed') AS failures,
       |         COUNT(*) > 1 AS repeated
       |  FROM unioned GROUP BY kind
       |)
       |SELECT c.*, p.as_of FROM counted c CROSS JOIN parameters p""".stripMargin

  it("keeps one state for an aggregate over a UNION ALL of two inputs, each changing through its own branch") {
    events("cwmu_two_a")
    events("cwmu_two_b")
    val query = unioned("cwmu_two")
    created("cwmu_two_v", query)
    built("cwmu_two_v", query, "cwmu_two_a", "cwmu_two_a", "cwmu_two_b")
    sql("INSERT INTO cwmu_two_a VALUES ('gpu', TIMESTAMP '2026-03-10 09:30:00', 'failed', 7)")
    outcomes(refreshed("cwmu_two_v", query, days(2))) shouldBe Map("cwmu_two_a" -> "updated")
    // NIC comes only from the second input, so its one row there takes the group.
    sql("DELETE FROM cwmu_two_b WHERE kind = 'nic'")
    sql("UPDATE cwmu_two_a SET n = n + 1 WHERE kind = 'disk'")
    outcomes(refreshed("cwmu_two_v", query, days(3))) shouldBe Map("cwmu_two_a" -> "updated")
    outcomes(refreshed("cwmu_two_v", query, days(4))) shouldBe Map("cwmu_two_a" -> "reused")
  }

  it("keeps the extrema of one input read in two branches and of another, and rebuilds one a delete takes") {
    events("cwmu_top_s")
    events("cwmu_top_t")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |unioned AS (
        |  SELECT kind, n FROM cwmu_top_s WHERE status = 'ok'
        |  UNION ALL
        |  SELECT kind, -n AS n FROM cwmu_top_s WHERE status = 'failed'
        |  UNION ALL
        |  SELECT kind, n FROM cwmu_top_t
        |),
        |latest AS (SELECT kind, MAX(n) AS top, MIN(n) AS bottom, COUNT(n) AS counted FROM unioned GROUP BY kind)
        |SELECT l.*, p.as_of FROM latest l CROSS JOIN parameters p""".stripMargin
    created("cwmu_top_v", query)
    built("cwmu_top_v", query, "cwmu_top_s", "cwmu_top_s", "cwmu_top_t")
    // Inserts never take an extremum, and the failed one reaches the state through the second branch, negated.
    sql("INSERT INTO cwmu_top_t VALUES ('vm', TIMESTAMP '2026-03-10 08:00:00', 'ok', 9)")
    sql("INSERT INTO cwmu_top_s VALUES ('gpu', TIMESTAMP '2026-03-10 08:30:00', 'failed', 5)")
    outcomes(refreshed("cwmu_top_v", query, days(2))) shouldBe Map("cwmu_top_s" -> "updated")
    // vm's largest n leaves with this delete, and no other row restores it.
    sql("DELETE FROM cwmu_top_t WHERE n = 9")
    outcomes(refreshed("cwmu_top_v", query, days(3))) shouldBe Map("cwmu_top_s" -> "rebuilt:extremum_deleted")
  }

  it("rebuilds the state when an overwrite replaces either input") {
    events("cwmu_over_a")
    events("cwmu_over_b")
    val query = unioned("cwmu_over")
    created("cwmu_over_v", query)
    built("cwmu_over_v", query, "cwmu_over_a", "cwmu_over_a", "cwmu_over_b")
    // The refresh that reads the overwrite recomputes the view from both inputs whole, without the state.
    sql("INSERT OVERWRITE TABLE cwmu_over_b VALUES ('vm', TIMESTAMP '2026-03-10 09:00:00', 'ok', 6)")
    outcomes(refreshed("cwmu_over_v", query, days(2))) shouldBe Map.empty
    // The state from before it is never moved across it: the next refresh that reads it rebuilds it.
    sql("DELETE FROM cwmu_over_a WHERE kind = 'vm'")
    outcomes(refreshed("cwmu_over_v", query, days(3))) shouldBe Map("cwmu_over_a" -> "rebuilt:input_replaced")
    sql("DELETE FROM cwmu_over_b")
    outcomes(refreshed("cwmu_over_v", query, days(4))) shouldBe Map("cwmu_over_a" -> "updated")
  }

  it("keeps the rows of a UNION of two inputs as state, and counts them from it") {
    events("cwmu_rows_a")
    events("cwmu_rows_b")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |kinds AS (SELECT kind FROM cwmu_rows_a UNION SELECT kind FROM cwmu_rows_b WHERE status = 'failed')
        |SELECT k.kinds, p.as_of FROM (SELECT COUNT(*) AS kinds FROM kinds) k CROSS JOIN parameters p""".stripMargin
    created("cwmu_rows_v", query)
    built("cwmu_rows_v", query, "cwmu_rows_a", "cwmu_rows_a", "cwmu_rows_b")
    sql("INSERT INTO cwmu_rows_b VALUES ('gpu', TIMESTAMP '2026-03-10 09:30:00', 'failed', 7)")
    outcomes(refreshed("cwmu_rows_v", query, days(2))) shouldBe Map("cwmu_rows_a" -> "updated")
    // nic's last row in either input takes it.
    sql("DELETE FROM cwmu_rows_a WHERE kind = 'nic'")
    sql("DELETE FROM cwmu_rows_b WHERE kind = 'nic'")
    outcomes(refreshed("cwmu_rows_v", query, days(3))) shouldBe Map("cwmu_rows_a" -> "updated")
  }

  it("still reads an input whole when a branch of its UNION ALL reads a clock window, and says so") {
    events("cwmu_win_a")
    events("cwmu_win_b")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |unioned AS (
        |  SELECT kind, n FROM cwmu_win_a
        |  UNION ALL
        |  SELECT kind, n FROM cwmu_win_b WHERE event_ts >= current_timestamp() - INTERVAL 3 DAYS
        |),
        |counted AS (SELECT kind, COUNT(*) AS rows_seen FROM unioned GROUP BY kind)
        |SELECT c.*, p.as_of FROM counted c CROSS JOIN parameters p""".stripMargin
    val refused = intercept[AnalysisException](create("cwmu_win_v", query))
    refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
    refused.getMessage should include("cwmu_win_a")
    refused.getMessage should include("a UNION combines it with")
  }
}
