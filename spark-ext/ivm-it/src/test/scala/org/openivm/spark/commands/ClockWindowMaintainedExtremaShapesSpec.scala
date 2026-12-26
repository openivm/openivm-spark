package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view keeps the MAX and MIN of an input it reads whole as state, and one refresh of it applies two
  * commits of that input that delete and update rows: a materialized view's two refreshes that move a row to other keys
  * and back or add a value and take it back, and a flag of each team's other value inserted and deleted again under
  * BOOL_OR and BOOL_AND, which run as a MAX and a MIN. Each leaves the view exact without a rebuild. The lookup limit
  * is one byte, so each view keeps its inputs as state.
  */
class ClockWindowMaintainedExtremaShapesSpec
    extends IvmParitySpecBase("clock-window-maintained-extrema-shapes")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "7c9e1a3b5d7f9a1c3e5b7d9f1a3c5e7b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def created(view: String, query: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns how the refresh brought the state of
    * each of its maintained reads to the version it read, sorted.
    */
  private def refreshed(view: String, query: String, at: Instant): Seq[String] = {
    val receipt = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getString(5) shouldBe "incremental_executed"
    assertMvCorrect(view, frozen(query, at))
    val reads: JsonNode =
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4))).path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
      }
      .sorted
  }

  /** Each team's BOOL_OR and BOOL_AND of whether an incident paged, on each of the team's events of the last week. */
  private def flags(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_inc (team STRING, paged BOOLEAN, tag STRING) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_inc VALUES
           |  ('x', false, 'a'), ('x', false, 'b'), ('y', true, 'a'), ('y', true, 'b')""".stripMargin)
    sql(s"CREATE TABLE ${prefix}_ev (id INT, team STRING, ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_ev VALUES
           |  (1, 'x', TIMESTAMP '2026-03-09 08:00:00'), (2, 'y', TIMESTAMP '2026-03-09 09:00:00'),
           |  (3, 'x', TIMESTAMP '2026-03-05 10:00:00'), (4, 'y', TIMESTAMP '2026-03-02 11:00:00')""".stripMargin)
    s"""WITH per_team AS (
       |  SELECT team, BOOL_OR(paged) AS any_paged, BOOL_AND(paged) AS all_paged FROM ${prefix}_inc GROUP BY team
       |)
       |SELECT e.id, e.team, e.ts, t.any_paged, t.all_paged
       |FROM ${prefix}_ev e JOIN per_team t ON t.team = e.team
       |WHERE e.ts >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin
  }

  /** One commit gives each team a row of its other value and the next deletes both. */
  private def flipped(prefix: String): Unit = {
    sql(s"INSERT INTO ${prefix}_inc VALUES ('x', true, 'flip'), ('y', false, 'flip')")
    sql(s"DELETE FROM ${prefix}_inc WHERE tag = 'flip'")
  }

  it("keeps a customer's activity flag exact when one input refresh moves its active row to other keys and back") {
    sql("""CREATE TABLE cwms_usage (snapshot_date DATE, product STRING, customer STRING, tp_id STRING,
          |  mapping_status STRING, queries INT) USING DELTA""".stripMargin)
    sql("""INSERT INTO cwms_usage VALUES
          |  (DATE '2026-03-09', 'sql', 'c1', 'tp1', 'mapped', 12), (DATE '2026-03-09', 'sql', 'c1', 'tp2', 'mapped', 3),
          |  (DATE '2026-03-09', 'sql', 'c2', 'tp1', 'unmapped', 4)""".stripMargin)
    sql("""CREATE MATERIALIZED VIEW cwms_history REFRESH POLICY INCREMENTAL STRICT AS
          |SELECT snapshot_date, product, customer, tp_id, mapping_status, queries FROM cwms_usage
          |WHERE customer IS NOT NULL""".stripMargin).collect()
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |activity AS (
        |  SELECT snapshot_date, product, customer, tp_id, mapping_status,
        |         MAX(CASE WHEN queries >= 10 THEN 1 ELSE 0 END) AS active_flag
        |  FROM cwms_history GROUP BY snapshot_date, product, customer, tp_id, mapping_status
        |)
        |SELECT a.snapshot_date, a.product, a.customer, a.tp_id, a.mapping_status, a.active_flag = 1 AS is_active,
        |       p.as_of
        |FROM activity a CROSS JOIN parameters p""".stripMargin
    created("cwms_flags", query)
    refreshed("cwms_flags", query, days(1)) shouldBe Seq("rebuilt:no_state")
    sql("UPDATE cwms_usage SET tp_id = 'tp2' WHERE customer = 'c1' AND queries = 12")
    refreshMv("cwms_history")
    sql("UPDATE cwms_usage SET tp_id = 'tp1' WHERE customer = 'c1' AND queries = 12")
    refreshMv("cwms_history")
    refreshed("cwms_flags", query, days(2)) shouldBe Seq("updated")
  }

  it("keeps a coverage date exact when one input refresh adds a product's later snapshot and the next takes it back") {
    sql("CREATE TABLE cwms_inventory_src (product STRING, snapshot_date DATE, servers INT) USING DELTA")
    sql("""INSERT INTO cwms_inventory_src VALUES
          |  ('sql', DATE '2026-03-07', 3), ('sql', DATE '2026-03-08', 4), ('mi', DATE '2026-03-09', 2)""".stripMargin)
    sql("""CREATE MATERIALIZED VIEW cwms_inventory REFRESH POLICY INCREMENTAL STRICT AS
          |SELECT product, snapshot_date, SUM(servers) AS servers FROM cwms_inventory_src
          |GROUP BY product, snapshot_date""".stripMargin).collect()
    sql("CREATE TABLE cwms_billing (event_time TIMESTAMP, units INT) USING DELTA")
    sql("INSERT INTO cwms_billing VALUES (TIMESTAMP '2026-03-09 21:00:00', 5), (TIMESTAMP '2026-03-08 06:00:00', 1)")
    sql("CREATE TABLE cwms_metrics (d DATE, k STRING, total INT) USING DELTA")
    sql(
      "INSERT INTO cwms_metrics VALUES (DATE '2026-03-09', 'a', 3), (DATE '2026-03-01', 'b', 2), (DATE '2026-01-01', 'c', 1)"
    )
    // The day the usage facts cover: the earliest of each product's latest snapshot and the billing fact's latest day.
    val query =
      """WITH coverage_parts AS (
        |  SELECT MAX(snapshot_date) AS latest_date FROM cwms_inventory GROUP BY product
        |  UNION ALL
        |  SELECT MAX(CAST(event_time AS DATE)) FROM cwms_billing
        |),
        |coverage AS (SELECT MIN(latest_date) AS usage_through_date FROM coverage_parts)
        |SELECT m.d, m.k, m.total, c.usage_through_date
        |FROM cwms_metrics m CROSS JOIN coverage c
        |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30)""".stripMargin
    created("cwms_coverage", query)
    refreshed("cwms_coverage", query, days(1)) shouldBe Seq("rebuilt:no_state", "rebuilt:no_state")
    sql("INSERT INTO cwms_inventory_src VALUES ('sql', DATE '2026-03-10', 5)")
    refreshMv("cwms_inventory")
    sql("DELETE FROM cwms_inventory_src WHERE snapshot_date = DATE '2026-03-10'")
    refreshMv("cwms_inventory")
    refreshed("cwms_coverage", query, days(2)) shouldBe Seq("reused", "updated")
  }

  it("keeps BOOL_OR and BOOL_AND exact when the changes insert each team's other value and delete it again") {
    val query = flags("cwms_bool")
    created("cwms_bool_v", query)
    refreshed("cwms_bool_v", query, days(1)) shouldBe Seq("rebuilt:no_state")
    flipped("cwms_bool")
    refreshed("cwms_bool_v", query, days(2)) shouldBe Seq("updated")
    refreshed("cwms_bool_v", query, days(3)) shouldBe Seq("reused")
  }
}
