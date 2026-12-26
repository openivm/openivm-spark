package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

import scala.jdk.CollectionConverters._

/** A point-in-time lookup of a slowly changing history, joined by key to the days of a calendar window with the
  * version's interval in the join's WHERE, reads only the versions that overlap the window: the history is bounded, not
  * a probe. Both size limits here are one byte, so a view is created only if it reads no input whole and probes none.
  */
class ClockWindowScdBoundSpec extends IvmParitySpecBase("clock-window-scd-bound") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    FeatureGate.ClockWindowMaxProbeBytesKey  -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "4c8b65794e8746b0bf2234e94796b073"
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atZone(ZoneOffset.UTC).toLocalDate}'")

  private def short(name: String) = name.split('.').last

  /** The inputs admitting `query` bounds, reads whole, and probes, by short name. */
  private def admitted(query: String): (Set[String], Set[String], Set[String]) = {
    val analyzed = spark.sql(query).queryExecution.analyzed
    ClockWindow.admit(
      spark,
      analyzed,
      MvCommandHelper.collectSourceSchemas(analyzed)._1,
      refuseOversized = false
    ) match {
      case Right(admission) =>
        (
          admission.bounds.map(b => short(b.input)).toSet,
          admission.lookups.map(l => short(l.input)).toSet,
          admission.probes.map(p => short(p.input)).toSet
        )
      case Left(refusal) => fail(s"CLOCK_WINDOW_RECOMPUTE does not admit the query: ${refusal.message}")
    }
  }

  private def create(view: String, query: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  /** Refreshes `view` at `at`: it equals its query at `at` and reads `history` through its window alone. */
  private def refreshAndCheck(view: String, query: String, at: Instant, history: String): Unit = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    val window = evidence.get("clock_window")
    window.get("lookups").size() shouldBe 0
    window.get("probes").size() shouldBe 0
    val bounds = window.get("bounds").elements().asScala.filter(b => short(b.get("input").asText()) == history).toSeq
    bounds.map(_.get("bound").asText()).exists(_.contains("row_effective_end IS NULL OR")) shouldBe true
  }

  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_calendar (date DATE) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_calendar SELECT explode(sequence(DATE '2025-12-01', DATE '2026-06-30', INTERVAL 1 DAY))"
    )
    sql(
      s"CREATE TABLE ${prefix}_health (instance_arm_id STRING, status STRING, row_effective_start TIMESTAMP, " +
        "row_effective_end TIMESTAMP) USING DELTA"
    )
    sql(s"""INSERT INTO ${prefix}_health VALUES
           |  ('a', 'connected', TIMESTAMP '2026-01-01 00:00:00', NULL),
           |  ('b', 'connected', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-03-01 06:00:00'),
           |  ('b', 'registered', TIMESTAMP '2026-03-01 06:00:00', NULL),
           |  ('c', 'connected', TIMESTAMP '2025-12-01 00:00:00', TIMESTAMP '2026-01-20 00:00:00'),
           |  ('e', 'connected', TIMESTAMP '2026-01-01 00:00:00', NULL)""".stripMargin)
    sql(
      s"CREATE TABLE ${prefix}_versions (instance_arm_id STRING, sql_version STRING, row_effective_start TIMESTAMP, " +
        "row_effective_end TIMESTAMP) USING DELTA"
    )
    // Versions that end before the window, at a day's first instant, and not at all; `e` has only one that ended.
    sql(s"""INSERT INTO ${prefix}_versions VALUES
           |  ('a', '14.0', TIMESTAMP '2025-06-01 00:00:00', TIMESTAMP '2026-01-15 00:00:00'),
           |  ('a', '15.0', TIMESTAMP '2026-01-15 00:00:00', TIMESTAMP '2026-02-20 00:00:00'),
           |  ('a', '16.0', TIMESTAMP '2026-02-20 00:00:00', NULL),
           |  ('b', '15.0', TIMESTAMP '2026-02-01 00:00:00', TIMESTAMP '2026-02-08 00:00:00'),
           |  ('b', '16.0', TIMESTAMP '2026-02-08 00:00:00', NULL),
           |  ('c', '13.0', TIMESTAMP '2025-01-01 00:00:00', NULL),
           |  ('e', '12.0', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00')""".stripMargin)
  }

  /** Each instance's health and version on each day of the last 30, as of that day. `join` places the version's
    * interval: in the WHERE of an inner join, in its ON clause, or its end in the WHERE of a left join.
    */
  private def pointInTime(prefix: String, join: String): String = {
    val started = "CAST(rid.report_as_of_date AS TIMESTAMP) >= ivd.row_effective_start"
    val ongoing = "(ivd.row_effective_end IS NULL OR CAST(rid.report_as_of_date AS TIMESTAMP) < ivd.row_effective_end)"
    val versions = join match {
      case "where" =>
        s"FROM ${prefix}_versions ivd INNER JOIN required_instance_dates rid " +
          s"ON ivd.instance_arm_id = rid.instance_arm_id WHERE $started AND $ongoing"
      case "on" =>
        s"FROM required_instance_dates rid INNER JOIN ${prefix}_versions ivd " +
          s"ON ivd.instance_arm_id = rid.instance_arm_id AND $started AND $ongoing"
      case "left" =>
        s"FROM required_instance_dates rid LEFT JOIN ${prefix}_versions ivd " +
          s"ON ivd.instance_arm_id = rid.instance_arm_id AND $started WHERE $ongoing"
    }
    s"""WITH parameters AS (
       |  SELECT DATE_SUB(CURRENT_DATE(), 30) AS start_date, CURRENT_DATE() AS end_date
       |),
       |date_spine AS (
       |  SELECT c.date AS report_as_of_date FROM ${prefix}_calendar c CROSS JOIN parameters p
       |  WHERE c.date BETWEEN p.start_date AND p.end_date
       |),
       |health AS (
       |  SELECT h.instance_arm_id, h.status, h.row_effective_start, h.row_effective_end
       |  FROM ${prefix}_health h CROSS JOIN parameters p
       |  WHERE h.row_effective_start <= CAST(p.end_date AS TIMESTAMP)
       |    AND (h.row_effective_end IS NULL OR h.row_effective_end >= CAST(p.start_date AS TIMESTAMP))
       |),
       |pit_health AS (
       |  SELECT instance_arm_id, status, report_as_of_date FROM (
       |    SELECT h.instance_arm_id, h.status, ds.report_as_of_date,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY h.instance_arm_id, ds.report_as_of_date ORDER BY h.row_effective_start DESC, STRUCT(*)
       |      ) AS rn
       |    FROM health h CROSS JOIN date_spine ds
       |    WHERE CAST(ds.report_as_of_date AS TIMESTAMP) >= h.row_effective_start
       |      AND (h.row_effective_end IS NULL OR CAST(ds.report_as_of_date AS TIMESTAMP) < h.row_effective_end)
       |  ) ranked WHERE rn = 1
       |),
       |required_instance_dates AS (
       |  SELECT DISTINCT instance_arm_id, report_as_of_date FROM pit_health
       |),
       |pit_version AS (
       |  SELECT instance_arm_id, sql_version, report_as_of_date FROM (
       |    SELECT rid.instance_arm_id, ivd.sql_version, rid.report_as_of_date,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY rid.instance_arm_id, rid.report_as_of_date ORDER BY ivd.row_effective_start DESC, STRUCT(*)
       |      ) AS rn
       |    $versions
       |  ) ranked WHERE rn = 1
       |)
       |SELECT ph.report_as_of_date, ph.instance_arm_id, ph.status, pv.instance_arm_id AS versioned, pv.sql_version
       |FROM pit_health ph
       |LEFT JOIN pit_version pv
       |  ON ph.instance_arm_id = pv.instance_arm_id AND ph.report_as_of_date = pv.report_as_of_date""".stripMargin
  }

  it("reads a history whose version interval sits in an inner join's WHERE through a window, as days move") {
    tables("cwsb_w")
    val query = pointInTime("cwsb_w", "where")
    admitted(query) shouldBe ((Set("cwsb_w_calendar", "cwsb_w_health", "cwsb_w_versions"), Set.empty, Set.empty))
    create("cwsb_w_mv", query)
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("cwsb_w_mv"))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect("cwsb_w_mv", frozen(query, T0))
    refreshAndCheck("cwsb_w_mv", query, days(1), "cwsb_w_versions")
    // A version closes and the next opens the same day; a new instance arrives with its first version.
    sql(
      "UPDATE cwsb_w_versions SET row_effective_end = TIMESTAMP '2026-03-11 12:00:00' " +
        "WHERE instance_arm_id = 'a' AND sql_version = '16.0'"
    )
    sql(s"""INSERT INTO cwsb_w_versions VALUES
           |  ('a', '16.1', TIMESTAMP '2026-03-11 12:00:00', NULL),
           |  ('d', '16.0', TIMESTAMP '2026-03-11 00:00:00', NULL)""".stripMargin)
    sql("INSERT INTO cwsb_w_health VALUES ('d', 'connected', TIMESTAMP '2026-03-11 00:00:00', NULL)")
    refreshAndCheck("cwsb_w_mv", query, days(2), "cwsb_w_versions")
    sql("DELETE FROM cwsb_w_versions WHERE instance_arm_id = 'b' AND sql_version = '16.0'")
    refreshAndCheck("cwsb_w_mv", query, days(45), "cwsb_w_versions")
  }

  it("bounds the history the same way when the interval sits in the inner join's ON clause") {
    tables("cwsb_o")
    val query = pointInTime("cwsb_o", "on")
    admitted(query) shouldBe ((Set("cwsb_o_calendar", "cwsb_o_health", "cwsb_o_versions"), Set.empty, Set.empty))
    create("cwsb_o_mv", query)
    assertMvCorrect("cwsb_o_mv", frozen(query, T0))
    sql(
      "UPDATE cwsb_o_versions SET row_effective_end = TIMESTAMP '2026-03-12 00:00:00' " +
        "WHERE instance_arm_id = 'b' AND sql_version = '16.0'"
    )
    refreshAndCheck("cwsb_o_mv", query, days(3), "cwsb_o_versions")
  }

  it("keeps probing a history whose interval end sits in a left join's WHERE, which keeps a day without a version") {
    tables("cwsb_l")
    val query = pointInTime("cwsb_l", "left")
    // Leaving out `e`'s version, which ended before the window, would turn its days into days without a version, which
    // this WHERE keeps and an inner join would drop, so the history stays a probe.
    admitted(query) shouldBe ((Set("cwsb_l_calendar", "cwsb_l_health"), Set.empty, Set("cwsb_l_versions")))
    val refused = intercept[AnalysisException](create("cwsb_l_mv", query))
    refused.getMessage should include(ClockWindow.ProbeTooLarge)
    spark.conf.set(FeatureGate.ClockWindowMaxProbeBytesKey, "1g")
    try {
      create("cwsb_l_mv", query)
      assertMvCorrect("cwsb_l_mv", frozen(query, T0))
      sql("DELETE FROM cwsb_l_versions WHERE instance_arm_id = 'a' AND sql_version = '16.0'")
      EvaluationClock.withFixedClock(days(2)) {
        sql(s"REFRESH MATERIALIZED VIEW cwsb_l_mv EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      }
      assertMvCorrect("cwsb_l_mv", frozen(query, days(2)))
    } finally spark.conf.set(FeatureGate.ClockWindowMaxProbeBytesKey, "1")
  }
}
