package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view keeps an input it reads whole only to count or test its rows per group, with COUNT_IF, BOOL_OR
  * (ANY, SOME) or BOOL_AND (EVERY), as state, the way it keeps MIN, MAX and COUNT: Spark runs them as a COUNT, a MAX and
  * a MIN, and COUNT(DISTINCT) as Spark splits it. The lookup limit here is one byte, so a view is created only if every
  * input it reads whole is maintained, and a refusal or EXPLAIN says why one isn't.
  */
class ClockWindowMaintainedAggregatesSpec extends IvmParitySpecBase("clock-window-maintained-aggregates") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "7d9f1b3a5c7e9b1d3f5a7c9e1b3d5f7a"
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

  private def inputs(report: JsonNode, kind: String): Set[String] =
    report.path(kind).elements().asScala.map(entry => short(entry.get("input").asText())).toSet

  private def notifications(table: String): Unit = {
    sql(
      s"CREATE TABLE $table (kind STRING, event_ts TIMESTAMP, arrival_ts TIMESTAMP, status STRING, n INT) USING DELTA"
    )
    sql(s"""INSERT INTO $table VALUES
           |  ('vm', TIMESTAMP '2026-03-01 08:00:00', TIMESTAMP '2026-03-01 08:05:00', 'typed', 2),
           |  ('vm', TIMESTAMP '2026-03-09 06:00:00', TIMESTAMP '2026-03-09 06:30:00', 'pending', 1),
           |  ('vm', TIMESTAMP '2026-03-09 07:00:00', NULL, 'lost_upstream', 0),
           |  ('disk', TIMESTAMP '2026-03-05 10:00:00', TIMESTAMP '2026-03-05 10:01:00', 'typed', 3),
           |  ('disk', NULL, TIMESTAMP '2026-03-06 00:00:00', NULL, NULL),
           |  ('nic', TIMESTAMP '2026-03-02 00:00:00', TIMESTAMP '2026-03-02 00:00:00', 'delayed', 1)""".stripMargin)
  }

  private def staged(table: String): Unit = {
    sql(s"CREATE TABLE $table (kind STRING, event_ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  ('vm', TIMESTAMP '2026-03-02 00:00:00'), ('disk', TIMESTAMP '2026-03-08 00:00:00'),
           |  ('vm', TIMESTAMP '2026-03-09 12:00:00')""".stripMargin)
  }

  // Each kind's coverage of its notifications, summarized by `aggregates`, judged against the instant of the refresh
  // through a one-row CTE of clock values.
  private def horizon(prefix: String, aggregates: String, columns: String): (String, String) = {
    notifications(s"${prefix}_n")
    staged(s"${prefix}_s")
    s"${prefix}_v" ->
      s"""WITH parameters AS (
         |  SELECT current_timestamp() AS as_of,
         |         DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 197 HOURS AS history_start
         |),
         |coverage AS (SELECT kind, $aggregates FROM ${prefix}_n GROUP BY kind),
         |staged AS (
         |  SELECT kind, MIN(event_ts) AS staged_first, MAX(event_ts) AS staged_last FROM ${prefix}_s GROUP BY kind
         |)
         |SELECT c.kind, $columns, s.staged_first, p.as_of,
         |       CASE
         |         WHEN c.last_arrival IS NULL OR c.last_arrival < p.as_of - INTERVAL 12 HOURS THEN 'stale_source'
         |         WHEN s.staged_first > p.history_start + INTERVAL 24 HOURS THEN 'immature_history'
         |         ELSE 'attested'
         |       END AS source_status
         |FROM coverage c LEFT JOIN staged s ON c.kind = s.kind CROSS JOIN parameters p""".stripMargin
  }

  private val counted =
    """MAX(arrival_ts) AS last_arrival, COUNT(*) AS rows_seen, COUNT_IF(n > 0) AS notified,
      |COUNT_IF(status = 'typed') AS typed, COUNT_IF(status LIKE 'lost_%') AS lost""".stripMargin

  private val tested =
    """MAX(arrival_ts) AS last_arrival,
      |MIN(CASE WHEN status IN ('pending', 'delayed') THEN event_ts END) AS oldest_unprocessed,
      |ANY(status = 'delayed') AS any_delayed, SOME(arrival_ts IS NULL) AS some_unarrived,
      |BOOL_OR(status = 'pending') AS any_pending, EVERY(status = 'typed') AS all_typed,
      |BOOL_AND(n > 0) AS all_notified""".stripMargin

  it("keeps COUNT_IF of each group as state and applies the input's deletes and updates to it") {
    val (view, query) = horizon("cwma_count", counted, "c.rows_seen, c.notified, c.typed, c.lost, c.last_arrival")
    created(view, query)
    val first = refreshed(view, query, days(1))
    inputs(first.path("clock_window"), "maintained") shouldBe Set("cwma_count_n", "cwma_count_s")
    first.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(first) shouldBe Map("cwma_count_n" -> "rebuilt:no_state", "cwma_count_s" -> "rebuilt:no_state")
    // Counts move both ways without a rebuild; the latest arrival of each kind stays.
    sql("UPDATE cwma_count_n SET status = 'typed' WHERE status IN ('pending', 'delayed')")
    sql("DELETE FROM cwma_count_n WHERE status = 'lost_upstream'")
    sql("INSERT INTO cwma_count_n VALUES ('nic', TIMESTAMP '2026-03-10 09:00:00', NULL, 'lost_parse', 2)")
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwma_count_n" -> "updated", "cwma_count_s" -> "reused")
    // The clock alone moves the status.
    outcomes(refreshed(view, query, days(9))) shouldBe Map("cwma_count_n" -> "reused", "cwma_count_s" -> "reused")
  }

  it("keeps ANY, SOME, BOOL_OR, EVERY and BOOL_AND of each group as state, rebuilding a value a delete takes") {
    val (view, query) = horizon(
      "cwma_test",
      tested,
      "c.oldest_unprocessed, c.any_delayed, c.some_unarrived, c.any_pending, c.all_typed, c.all_notified, c.last_arrival"
    )
    created(view, query)
    val first = refreshed(view, query, days(1))
    inputs(first.path("clock_window"), "maintained") shouldBe Set("cwma_test_n", "cwma_test_s")
    first.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(first) shouldBe Map("cwma_test_n" -> "rebuilt:no_state", "cwma_test_s" -> "rebuilt:no_state")
    sql(
      "INSERT INTO cwma_test_n VALUES ('disk', TIMESTAMP '2026-03-10 08:00:00', NULL, 'delayed', 0), " +
        "('vm', TIMESTAMP '2026-03-10 09:00:00', TIMESTAMP '2026-03-10 09:00:00', 'typed', 1)"
    )
    sql("INSERT INTO cwma_test_s VALUES ('nic', TIMESTAMP '2026-03-10 00:00:00')")
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwma_test_n" -> "updated", "cwma_test_s" -> "updated")
    // Typing the only delayed notification of a kind takes the true its ANY kept.
    sql("UPDATE cwma_test_n SET status = 'typed' WHERE kind = 'nic'")
    outcomes(refreshed(view, query, days(3))) shouldBe Map(
      "cwma_test_n" -> "rebuilt:extremum_deleted",
      "cwma_test_s" -> "reused"
    )
  }

  it("replays duplicate and null STACK outputs on both change images below a maintained aggregate") {
    val input = "cwma_stack_input"
    val view  = "cwma_stack_v"
    sql(s"CREATE TABLE $input (id INT, a INT, b INT) USING DELTA")
    sql(s"INSERT INTO $input VALUES (1, 4, 4), (2, 7, NULL), (3, NULL, NULL)")
    val query = s"""WITH counts AS (
                   |  SELECT val, COUNT(*) AS n FROM $input LATERAL VIEW STACK(2, a, b) s AS val GROUP BY val
                   |)
                   |SELECT val, n, current_timestamp() AS as_of FROM counts""".stripMargin
    created(view, query)
    outcomes(refreshed(view, query, days(1))) shouldBe Map(input -> "rebuilt:no_state")
    sql(s"UPDATE $input SET b = 7 WHERE id = 1")
    sql(s"DELETE FROM $input WHERE id = 3")
    outcomes(refreshed(view, query, days(2))) shouldBe Map(input -> "updated")
    outcomes(refreshed(view, query, days(3))) shouldBe Map(input -> "reused")
  }

  private def explain(view: String, query: String): JsonNode =
    json.readTree(EvaluationClock.withFixedClock(T0) {
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").head().getString(0)
    })

  /** Why each input `explained` reads whole is not kept as state, by short name. */
  private def unmaintained(explained: JsonNode): Map[String, String] =
    explained
      .path("clock_window")
      .path("lookups")
      .elements()
      .asScala
      .map(l => short(l.get("input").asText()) -> l.path("not_maintained_because").asText())
      .toMap

  it("explains the view as it creates it, and names why an AVG input is read whole") {
    val (view, query) = horizon("cwma_plan", tested, "c.any_delayed, c.all_typed, c.last_arrival")
    val explained     = explain(view, query)
    explained.get("refresh_type_name").asText() shouldBe RefreshTypeCode.ClockWindowRecomputeName
    inputs(explained.get("clock_window"), "maintained") shouldBe Set("cwma_plan_n", "cwma_plan_s")
    explained.get("clock_window").get("lookups").size() shouldBe 0
    created(view, query)
    // AVG is no aggregate a refresh can update from changes, so the input stays a lookup. The error says so, and that
    // the clock in the SELECT list, which the strategy handles, may stay.
    val averaged = query.replace("ANY(status = 'delayed') AS any_delayed", "AVG(n) > 1 AS any_delayed")
    val refused  = intercept[AnalysisException](create("cwma_plan_d", averaged))
    refused.getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
    refused.getMessage should include("cwma_plan_n")
    refused.getMessage should include(
      "isn't kept as aggregate state instead because the aggregate over it computes avg(n), which a refresh can't " +
        "update from the input's changes"
    )
    refused.getMessage should include("the clock can stay where it is")
    refused.getMessage should not include "Compute it in the query that reads the view instead"
    val why = unmaintained(explain("cwma_plan_d", averaged))
    why.keySet shouldBe Set("cwma_plan_n")
    why("cwma_plan_n") should startWith("the aggregate over it computes avg(n), which a refresh can't update")
  }

  it("reports the oversized cross join lookup on a skipping input without changing its admission policy") {
    val table = "cwma_landing.cwma_skip_events"
    sql("CREATE DATABASE IF NOT EXISTS cwma_landing")
    notifications(table)
    val query = s"""WITH p AS (SELECT current_timestamp() AS as_of)
                   |SELECT e.kind, MAX(e.arrival_ts) AS latest, p.as_of
                   |FROM $table e CROSS JOIN p GROUP BY e.kind, p.as_of""".stripMargin
    val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    spark.conf.set(key, "cwma_landing")
    try {
      val view        = "cwma_skip_v"
      val explainPlan = explain(view, query)
      explainPlan.path("eligible").asBoolean(true) shouldBe false
      withClue(explainPlan.toString) {
        explainPlan.path("delta_inputs").path("inputs").path(0).path("skip_change_commits").asBoolean() shouldBe true
      }
      explainPlan.path("blockers").elements().asScala.map(_.path("code").asText()).toSet should contain(
        ClockWindow.UnboundedInput
      )
      val lookup = explainPlan.path("clock_window").path("lookups").get(0)
      val why    = unmaintained(explainPlan)(short(table))
      why should include("CROSS JOIN")
      lookup.path("max_lookup_bytes").asLong() shouldBe 1L
      val bytes = lookup.path("lookup_bytes").asLong()
      bytes should be > 1L
      val message = intercept[DeltaInputs.SkipPlanRequired](create(view, query)).getMessage
      Seq(ClockWindow.UnboundedInput, table, why, s"$bytes bytes", "limit in bytes: 1", ClockWindow.LookupLimitProperty)
        .foreach { detail =>
          message should include(detail)
        }
      EvaluationClock.withFixedClock(T0) {
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${ClockWindow.LookupLimitProperty}'='64m') REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
      assertMvCorrect(view, frozen(query, T0))
    } finally spark.conf.unset(key)
  }

  it("names what keeps each other input it reads whole from being state") {
    notifications("cwma_why_n")
    staged("cwma_why_s")
    sql("CREATE TABLE cwma_why_k (kind STRING, tier STRING) USING DELTA")
    sql("INSERT INTO cwma_why_k VALUES ('vm', 'compute'), ('disk', 'storage')")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |flagged AS (SELECT kind, COUNT(*) > 1 AS many FROM cwma_why_n GROUP BY kind),
        |tiered AS (
        |  SELECT k.tier, COUNT(*) AS staged FROM cwma_why_s s JOIN cwma_why_k k ON s.kind = k.kind GROUP BY k.tier
        |)
        |SELECT f.kind, f.many, t.tier, t.staged, p.as_of
        |FROM flagged f CROSS JOIN tiered t CROSS JOIN parameters p""".stripMargin
    val why = unmaintained(explain("cwma_why_v", query))
    why.keySet shouldBe Set("cwma_why_n", "cwma_why_s", "cwma_why_k")
    why("cwma_why_n") should include("outputs (count(1) > 1), which is neither an aggregate nor a GROUP BY key")
    why("cwma_why_s") should (include("it is joined with") and include("cwma_why_k"))
    why("cwma_why_k") should (include("it is joined with") and include("cwma_why_s"))
  }

  private val distinctCounted =
    """MAX(arrival_ts) AS last_arrival, COUNT(*) AS rows_seen, COUNT(DISTINCT status) AS statuses,
      |COUNT(DISTINCT CASE WHEN n > 0 THEN status END) AS notified_statuses, COUNT(DISTINCT status, n) AS pairs,
      |COUNT(DISTINCT status) > 1 AS mixed""".stripMargin

  it("keeps COUNT(DISTINCT) of each group as state, and drops a value with its last row") {
    val (view, query) = horizon(
      "cwma_dist",
      distinctCounted,
      "c.rows_seen, c.statuses, c.notified_statuses, c.pairs, c.mixed, c.last_arrival"
    )
    created(view, query)
    val first = refreshed(view, query, days(1))
    inputs(first.path("clock_window"), "maintained") shouldBe Set("cwma_dist_n", "cwma_dist_s")
    first.path("clock_window").path("lookups").size() shouldBe 0
    outcomes(first) shouldBe Map("cwma_dist_n" -> "rebuilt:no_state", "cwma_dist_s" -> "rebuilt:no_state")
    // A repeated status keeps its count, the last row of a status takes it, and a new status adds one.
    sql(
      "INSERT INTO cwma_dist_n VALUES " +
        "('vm', TIMESTAMP '2026-03-09 08:00:00', TIMESTAMP '2026-03-09 08:10:00', 'typed', 1)"
    )
    sql("DELETE FROM cwma_dist_n WHERE status = 'lost_upstream'")
    sql("UPDATE cwma_dist_n SET status = 'typed' WHERE status = 'delayed'")
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwma_dist_n" -> "updated", "cwma_dist_s" -> "reused")
    sql("INSERT INTO cwma_dist_n VALUES ('disk', TIMESTAMP '2026-03-10 07:00:00', NULL, 'pending', 0)")
    sql("DELETE FROM cwma_dist_n WHERE kind = 'vm' AND status = 'pending'")
    outcomes(refreshed(view, query, days(3))) shouldBe Map("cwma_dist_n" -> "updated", "cwma_dist_s" -> "reused")
  }

  it("keeps a global COUNT(DISTINCT) and COUNT as state down to an empty input") {
    notifications("cwma_glob_n")
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of)
        |SELECT g.kinds, g.pairs, g.rows_seen, g.notified, p.as_of
        |FROM (
        |  SELECT COUNT(DISTINCT kind) AS kinds, COUNT(DISTINCT kind, status) AS pairs, COUNT(*) AS rows_seen,
        |         COUNT_IF(n > 0) AS notified
        |  FROM cwma_glob_n
        |) g CROSS JOIN parameters p""".stripMargin
    created("cwma_glob_v", query)
    val first = refreshed("cwma_glob_v", query, days(1))
    inputs(first.path("clock_window"), "maintained") shouldBe Set("cwma_glob_n")
    outcomes(first) shouldBe Map("cwma_glob_n" -> "rebuilt:no_state")
    sql("DELETE FROM cwma_glob_n WHERE kind = 'vm'")
    outcomes(refreshed("cwma_glob_v", query, days(2))) shouldBe Map("cwma_glob_n" -> "updated")
    sql("DELETE FROM cwma_glob_n")
    outcomes(refreshed("cwma_glob_v", query, days(3))) shouldBe Map("cwma_glob_n" -> "updated")
  }

  it("maintains a scalar count over union branches at their independent source versions") {
    Seq("column" -> "v", "rows" -> "*").foreach { case (suffix, argument) =>
      val left  = s"cwma_union_${suffix}_l"
      val right = s"cwma_union_${suffix}_r"
      val view  = s"cwma_union_${suffix}_v"
      Seq(left, right).foreach(table => sql(s"CREATE TABLE $table (v INT) USING DELTA"))
      sql(s"INSERT INTO $left VALUES (2), (2), (NULL)")
      sql(s"INSERT INTO $right VALUES (2), (NULL)")
      val query = s"""WITH parameters AS (SELECT current_timestamp() AS as_of)
                     |SELECT c.n, p.as_of FROM (
                     |  SELECT COUNT($argument) AS n FROM (SELECT v FROM $left UNION ALL SELECT v FROM $right) u
                     |) c CROSS JOIN parameters p""".stripMargin
      created(view, query)
      val first = refreshed(view, query, days(1))
      inputs(first.path("clock_window"), "lookups") shouldBe empty
      inputs(first.path("clock_window"), "maintained") shouldBe Set(left, right)
      outcomes(first) shouldBe Map(left -> "rebuilt:no_state", right -> "rebuilt:no_state")
      sql(s"INSERT INTO $right VALUES (7), (7), (NULL)")
      outcomes(refreshed(view, query, days(2))) shouldBe Map(left -> "reused", right -> "updated")
      sql(s"UPDATE $right SET v = NULL WHERE v = 7")
      outcomes(refreshed(view, query, days(3))) shouldBe Map(left -> "reused", right -> "updated")
      sql(s"DELETE FROM $left")
      outcomes(refreshed(view, query, days(4))) shouldBe Map(left -> "updated", right -> "reused")
      sql(s"DELETE FROM $right")
      outcomes(refreshed(view, query, days(5))) shouldBe Map(left -> "reused", right -> "updated")
      sql(s"INSERT INTO $left VALUES (NULL), (NULL)")
      outcomes(refreshed(view, query, days(6))) shouldBe Map(left -> "updated", right -> "reused")
    }
  }

  it("maintains scalar union extrema through empty branches, independent changes and clock-only refreshes") {
    Seq("MIN" -> 1, "MAX" -> 9).foreach { case (aggregate, extremum) =>
      val prefix = s"cwma_union_${aggregate.toLowerCase}"
      val left   = s"${prefix}_l"
      val right  = s"${prefix}_r"
      val view   = s"${prefix}_v"
      Seq(left, right).foreach(table => sql(s"CREATE TABLE $table (v INT) USING DELTA"))
      sql(s"INSERT INTO $right VALUES (NULL), (NULL)")
      val query = s"""WITH parameters AS (SELECT current_timestamp() AS as_of)
                     |SELECT c.extremum, p.as_of FROM (
                     |  SELECT $aggregate(v) AS extremum FROM (SELECT v FROM $left UNION ALL SELECT v FROM $right) u
                     |) c CROSS JOIN parameters p""".stripMargin
      created(view, query)
      val first = refreshed(view, query, days(1))
      inputs(first.path("clock_window"), "lookups") shouldBe empty
      inputs(first.path("clock_window"), "maintained") shouldBe Set(left, right)
      outcomes(first) shouldBe Map(left -> "rebuilt:no_state", right -> "rebuilt:no_state")
      outcomes(refreshed(view, query, days(2))) shouldBe Map(left -> "reused", right -> "reused")
      sql(s"INSERT INTO $left VALUES (2), (7), (NULL)")
      outcomes(refreshed(view, query, days(3))) shouldBe Map(left -> "updated", right -> "reused")
      sql(s"UPDATE $left SET v = 4 WHERE v IS NULL")
      outcomes(refreshed(view, query, days(4))) shouldBe Map(left -> "updated", right -> "reused")
      sql(s"INSERT INTO $right VALUES (1), (9)")
      outcomes(refreshed(view, query, days(5))) shouldBe Map(left -> "reused", right -> "updated")
      intercept[AnalysisException](
        create(s"${prefix}_sum", query.replace(s"$aggregate(v)", "SUM(v)"))
      ).getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
      sql(s"DELETE FROM $right WHERE v = $extremum")
      outcomes(refreshed(view, query, days(6))) shouldBe Map(left -> "reused", right -> "rebuilt:extremum_deleted")
      sql(s"DELETE FROM $left")
      refreshed(view, query, days(7))
      sql(s"DELETE FROM $right WHERE v IS NOT NULL")
      refreshed(view, query, days(8))
      sql(s"DELETE FROM $right")
      refreshed(view, query, days(9))
      outcomes(refreshed(view, query, days(10))) shouldBe Map(left -> "reused", right -> "reused")
    }
  }

  it("maintains the count and last arrival of joined facts with nonunique mapping keys") {
    val fact = "cwma_join_fact"
    val map  = "cwma_join_map"
    val view = "cwma_join_v"
    sql(s"CREATE TABLE $fact (id INT, kind STRING, arrival_ts TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE $map (id INT, tag STRING) USING DELTA")
    sql(s"""INSERT INTO $fact VALUES
           |  (1, 'vm', TIMESTAMP '2026-03-09 01:00:00'), (1, 'vm', TIMESTAMP '2026-03-09 01:00:00'),
           |  (2, 'vm', TIMESTAMP '2026-03-11 11:00:00'), (1, NULL, NULL), (3, 'disk', NULL),
           |  (NULL, 'never', TIMESTAMP '2026-03-12 12:00:00')""".stripMargin)
    sql(s"INSERT INTO $map VALUES (1, 'a'), (1, 'a'), (3, 'c'), (NULL, 'never')")
    val query = s"""WITH params AS (SELECT current_timestamp() AS as_of),
                   |core AS (SELECT f.kind, MAX(f.arrival_ts) AS last_arrival, COUNT(*) AS n
                   |  FROM $fact f JOIN $map m ON f.id = m.id GROUP BY f.kind)
                   |SELECT c.kind, c.last_arrival, c.n, p.as_of,
                   |       CASE WHEN c.last_arrival < p.as_of - INTERVAL 12 HOURS THEN 'stale' ELSE 'fresh' END AS status
                   |FROM core c CROSS JOIN params p""".stripMargin
    created(view, query)
    val types = sql(s"SELECT last_arrival, n FROM $view").schema.fields.map(_.dataType.sql).toSeq
    types shouldBe Seq("TIMESTAMP", "BIGINT")
    outcomes(refreshed(view, query, days(1))) shouldBe Map(fact -> "rebuilt:no_state", map -> "rebuilt:no_state")
    sql(s"INSERT INTO $map VALUES (2, 'b'), (2, 'b')")
    outcomes(refreshed(view, query, days(2))) shouldBe Map(fact -> "reused", map -> "updated")
    sql(s"INSERT INTO $fact VALUES (1, 'vm', TIMESTAMP '2026-03-13 10:00:00'), (3, 'disk', NULL)")
    outcomes(refreshed(view, query, days(3))) shouldBe Map(fact -> "updated", map -> "reused")
    sql(s"DELETE FROM $map WHERE id = 1")
    outcomes(refreshed(view, query, days(4))) shouldBe Map(fact -> "reused", map -> "updated")
    sql(s"DELETE FROM $fact WHERE id = 2")
    outcomes(refreshed(view, query, days(5))) shouldBe Map(fact -> "rebuilt:extremum_deleted", map -> "reused")
    val refused =
      Seq(query.replace(" f JOIN ", " f LEFT JOIN "), query.replace("f.id = m.id", "f.id = m.id AND f.kind = m.tag"))
    refused.foreach { body =>
      intercept[AnalysisException](create("cwma_join_refused", body)).getMessage should include(
        "CLOCK_WINDOW_LOOKUP_TOO_LARGE"
      )
    }
  }

  private def groupedJoinInputs(left: String, right: String): Unit = {
    Seq(left, right).foreach { table =>
      sql(s"CREATE TABLE $table (id BIGINT, grp STRING, n INT, t TIMESTAMP) USING DELTA")
    }
    sql(
      s"""INSERT INTO $left VALUES (1,'x',7,TIMESTAMP '2026-03-09'), (1,'x',7,TIMESTAMP '2026-03-09'),
           |(1,'x',NULL,NULL), (1,NULL,NULL,NULL), (2,'x',NULL,TIMESTAMP '2026-03-11'), (NULL,'bad',1,NULL)""".stripMargin
    )
    sql(s"""INSERT INTO $right VALUES (1,'a',2,TIMESTAMP '2026-03-01'), (1,'a',2,TIMESTAMP '2026-03-01'),
           |(1,'a',NULL,NULL), (1,NULL,NULL,NULL), (2,'a',9,TIMESTAMP '2026-03-05'), (NULL,'bad',1,NULL)""".stripMargin)
  }

  it("maintains a grouped joined core with groups, nullable counts and extrema on both sides") {
    val left  = "cwma_both_l"
    val right = "cwma_both_r"
    val view  = "cwma_both_v"
    groupedJoinInputs(left, right)
    val query = s"""WITH p AS (SELECT current_timestamp() AS as_of), g AS (
                   |  SELECT l.grp AS lg, r.grp AS rg, COUNT(l.n) AS ln, COUNT(r.n) AS rn, COUNT(*) AS pairs,
                   |         COUNT(l.t) AS times, MAX(l.t) AS last_ts, MIN(r.t) AS first_ts
                   |  FROM $left l JOIN $right r ON r.id = l.id GROUP BY l.grp, r.grp)
                   |SELECT g.*, p.as_of FROM g CROSS JOIN p""".stripMargin
    created(view, query)
    outcomes(refreshed(view, query, days(1))) shouldBe Map(left -> "rebuilt:no_state", right -> "rebuilt:no_state")
    sql(s"INSERT INTO $right VALUES (2,'a',NULL,NULL), (1,NULL,17,TIMESTAMP '2026-03-02')")
    outcomes(refreshed(view, query, days(2))) shouldBe Map(left -> "reused", right -> "updated")
    sql(s"UPDATE $left SET n = 4 WHERE id = 1 AND grp IS NULL")
    outcomes(refreshed(view, query, days(3))) shouldBe Map(left -> "updated", right -> "reused")
    val mixed = query.replace("COUNT(l.n)", "COUNT(l.n + r.n)")
    intercept[AnalysisException](create("cwma_both_refused", mixed)).getMessage should include(
      "CLOCK_WINDOW_LOOKUP_TOO_LARGE"
    )
  }

  it("maintains a grouped joined core with just a nullable count and a projected join key") {
    val left  = "cwma_only_l"
    val right = "cwma_only_r"
    val view  = "cwma_only_v"
    groupedJoinInputs(left, right)
    val query = s"""WITH p AS (SELECT current_timestamp() AS as_of), g AS (
                   |  SELECT l.id AS k, r.grp AS rg, COUNT(r.n) AS n FROM $left l JOIN $right r ON l.id = r.id
                   |  GROUP BY l.id, r.grp)
                   |SELECT g.*, p.as_of FROM g CROSS JOIN p""".stripMargin
    created(view, query)
    outcomes(refreshed(view, query, days(1))) shouldBe Map(left -> "rebuilt:no_state", right -> "rebuilt:no_state")
    sql(s"DELETE FROM $left WHERE n IS NULL")
    outcomes(refreshed(view, query, days(2))) shouldBe Map(left -> "updated", right -> "reused")
    sql(s"UPDATE $right SET n = NULL WHERE id = 1")
    outcomes(refreshed(view, query, days(3))) shouldBe Map(left -> "reused", right -> "updated")
  }
}
