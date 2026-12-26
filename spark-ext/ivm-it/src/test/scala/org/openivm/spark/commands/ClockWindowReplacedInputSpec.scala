package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view stays exact under INCREMENTAL STRICT when a republish gives one of its inputs a new Delta table
  * ID: the refresh that reads the republish recomputes the window at its clock from the inputs' new snapshots, and the
  * next one rebuilds the replaced input's maintained state once and goes back to reading changes (#503).
  */
class ClockWindowReplacedInputSpec extends IvmParitySpecBase("clock-window-replaced-input") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "4d6f8a0b2c4e6f8a0b2c4d6e8f0a1b3c"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def usage(table: String): Unit = {
    sql(s"CREATE TABLE $table (event_ts TIMESTAMP, unit_class STRING, units INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5),
           |  (TIMESTAMP '2026-03-09 06:00:00', 'single', 7), (NULL, 'pool', 1)""".stripMargin)
  }

  // The latest usage day of two facts, capped at yesterday, on each metrics row of the last 30 days.
  private val query =
    """WITH coverage_parts AS (
      |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM cwri_a WHERE event_ts IS NOT NULL
      |  UNION ALL
      |  SELECT MAX(CAST(event_ts AS DATE)) FROM cwri_b
      |  WHERE event_ts IS NOT NULL AND unit_class IN ('pool', 'pooled_item')
      |),
      |usage_coverage AS (SELECT MIN(latest_date) AS latest_date FROM coverage_parts),
      |coverage AS (
      |  SELECT CASE WHEN latest_date IS NULL THEN CAST(NULL AS DATE)
      |              ELSE LEAST(latest_date, DATE_SUB(CURRENT_DATE(), 1)) END AS usage_through_date
      |  FROM usage_coverage
      |)
      |SELECT m.d, m.k, m.total_items, c.usage_through_date
      |FROM cwri_m m CROSS JOIN coverage c
      |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30) AND (m.total_items > 0 OR m.units <> 0)""".stripMargin

  /** Refreshes the view at `at`, checks its outcome and that it equals its query there, and returns how it brought
    * each maintained input's state to the version it read, by input.
    */
  private def refreshed(at: Instant): Map[String, String] = {
    val receipt = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW cwri_v EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getString(5) shouldBe "incremental_executed"
    assertMvCorrect("cwri_v", frozen(query, at))
    val reads: JsonNode =
      json.readTree(RefreshEvidence.evidence(spark, "cwri_v", receipt.getString(4))).path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("input").asText().split('.').last ->
          (read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else ""))
      }
      .toMap
  }

  it("stays exact across republishes of a maintained input and of its main input, rebuilding that state once") {
    usage("cwri_a")
    usage("cwri_b")
    sql("CREATE TABLE cwri_m (d DATE, k STRING, total_items INT, units INT) USING DELTA")
    sql(
      "INSERT INTO cwri_m VALUES (DATE '2026-03-09', 'a', 3, 0), (DATE '2026-03-01', 'b', 0, 2), " +
        "(DATE '2026-01-01', 'c', 1, 1), (DATE '2026-03-10', 'd', 0, 0)"
    )
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW cwri_v TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    refreshed(days(1)) shouldBe Map("cwri_a" -> "rebuilt:no_state", "cwri_b" -> "rebuilt:no_state")
    sql(
      "CREATE OR REPLACE TABLE cwri_a USING DELTA AS SELECT * FROM VALUES " +
        "(TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5), (TIMESTAMP '2026-03-10 06:00:00', 'single', 7) " +
        "AS t(event_ts, unit_class, units)"
    )
    refreshed(days(2))
    sql("INSERT INTO cwri_a VALUES (TIMESTAMP '2026-03-11 01:00:00', 'single', 1)")
    refreshed(days(3)) shouldBe Map("cwri_a" -> "rebuilt:no_state", "cwri_b" -> "reused")
    sql(
      "CREATE OR REPLACE TABLE cwri_m USING DELTA AS SELECT * FROM VALUES " +
        "(DATE '2026-03-09', 'a', 4, 0), (DATE '2026-03-12', 'e', 2, 0) AS t(d, k, total_items, units)"
    )
    refreshed(days(4))
    sql("INSERT INTO cwri_b VALUES (TIMESTAMP '2026-03-13 02:00:00', 'pool', 4)")
    refreshed(days(5)) shouldBe Map("cwri_a" -> "reused", "cwri_b" -> "updated")
  }
}
