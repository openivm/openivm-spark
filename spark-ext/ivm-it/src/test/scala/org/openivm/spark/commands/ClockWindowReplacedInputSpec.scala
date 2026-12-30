package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourceChanges, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view stays exact under INCREMENTAL STRICT when a republish gives one of its inputs a new Delta table
  * ID: the refresh that reads the republish recomputes the window at its clock from the inputs' new snapshots, and the
  * next one rebuilds the replaced input's maintained state once and goes back to reading changes (#503). A republish
  * never reaches the merge of maintained state, so one that removes an input's maximum cannot leave it behind.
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

  it("refuses a ranked clock window whose collected source was recreated at the same path") {
    val src  = "cwri_cut_src"
    val mv   = "cwri_cut_mv"
    val path = new java.io.File(warehouseDir, src + "_data")
    val ddl = s"CREATE TABLE $src (id INT, k INT, v INT, event_time TIMESTAMP) USING DELTA " +
      s"LOCATION '${path.toURI}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    val seed = s"INSERT INTO $src VALUES (1, 1, 10, TIMESTAMP '2026-03-10 08:00:00')"
    val query = s"SELECT id,k,v,ROW_NUMBER() OVER(PARTITION BY k ORDER BY v,id) AS rn FROM $src " +
      "WHERE event_time >= CURRENT_TIMESTAMP() - INTERVAL 72 HOURS"
    sql(ddl)
    sql(seed)
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    def state = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      (mvDataVersion(mv), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, mv, meta.sourceTables))
    }
    val before = state
    sql(s"INSERT INTO $src VALUES (2, 1, 20, TIMESTAMP '2026-03-10 09:00:00')")
    val end = DeltaTableVersion.requireSnapshot(spark, src)
    end.version shouldBe 2L
    val failure = intercept[DeltaSourceChanges.RecreatedTable] {
      EvaluationClock.withFixedClock(T0.plusSeconds(60)) {
        CommandConcurrencyInjection.withAfterRefreshCollect {
          sql(s"DROP TABLE $src")
          deleteDir(path)
          sql(ddl)
          sql(seed)
          DeltaTableVersion.requireSnapshot(spark, src).metadata.id should not be end.metadata.id
        }(refreshMv(mv))
      }
    }
    failure.recorded shouldBe end.metadata.id
    failure.found shouldBe DeltaTableVersion.requireSnapshot(spark, src).metadata.id
    state shouldBe before
    assertMvCorrect(mv, "SELECT 1 AS id, 1 AS k, 10 AS v, 1 AS rn")
  }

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
  private def coverage(p: String): String =
    s"""WITH coverage_parts AS (
       |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM ${p}_a WHERE event_ts IS NOT NULL
       |  UNION ALL
       |  SELECT MAX(CAST(event_ts AS DATE)) FROM ${p}_b
       |  WHERE event_ts IS NOT NULL AND unit_class IN ('pool', 'pooled_item')
       |),
       |usage_coverage AS (SELECT MIN(latest_date) AS latest_date FROM coverage_parts),
       |coverage AS (
       |  SELECT CASE WHEN latest_date IS NULL THEN CAST(NULL AS DATE)
       |              ELSE LEAST(latest_date, DATE_SUB(CURRENT_DATE(), 1)) END AS usage_through_date
       |  FROM usage_coverage
       |)
       |SELECT m.d, m.k, m.total_items, c.usage_through_date
       |FROM ${p}_m m CROSS JOIN coverage c
       |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30) AND (m.total_items > 0 OR m.units <> 0)""".stripMargin

  /** Creates the view `<p>_v` over [[coverage]] and its inputs, at `T0`. */
  private def create(p: String): Unit = {
    usage(s"${p}_a")
    usage(s"${p}_b")
    sql(s"CREATE TABLE ${p}_m (d DATE, k STRING, total_items INT, units INT) USING DELTA")
    sql(
      s"INSERT INTO ${p}_m VALUES (DATE '2026-03-09', 'a', 3, 0), (DATE '2026-03-01', 'b', 0, 2), " +
        "(DATE '2026-01-01', 'c', 1, 1), (DATE '2026-03-10', 'd', 0, 0)"
    )
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW ${p}_v TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${coverage(p)}"
      ).collect()
    }
  }

  /** Refreshes the view `<p>_v` at `at`, checks its outcome and that it equals its query there, and returns how it
    * brought each maintained input's state to the version it read, by input.
    */
  private def refreshed(p: String, at: Instant): Map[String, String] = {
    val receipt = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW ${p}_v EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getString(5) shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_v", frozen(coverage(p), at))
    val reads: JsonNode =
      json.readTree(RefreshEvidence.evidence(spark, s"${p}_v", receipt.getString(4))).path("maintained_reads")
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
    create("cwri")
    refreshed("cwri", days(1)) shouldBe Map("cwri_a" -> "rebuilt:no_state", "cwri_b" -> "rebuilt:no_state")
    sql(
      "CREATE OR REPLACE TABLE cwri_a USING DELTA AS SELECT * FROM VALUES " +
        "(TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5), (TIMESTAMP '2026-03-10 06:00:00', 'single', 7) " +
        "AS t(event_ts, unit_class, units)"
    )
    refreshed("cwri", days(2))
    sql("INSERT INTO cwri_a VALUES (TIMESTAMP '2026-03-11 01:00:00', 'single', 1)")
    refreshed("cwri", days(3)) shouldBe Map("cwri_a" -> "rebuilt:no_state", "cwri_b" -> "reused")
    sql(
      "CREATE OR REPLACE TABLE cwri_m USING DELTA AS SELECT * FROM VALUES " +
        "(DATE '2026-03-09', 'a', 4, 0), (DATE '2026-03-12', 'e', 2, 0) AS t(d, k, total_items, units)"
    )
    refreshed("cwri", days(4))
    sql("INSERT INTO cwri_b VALUES (TIMESTAMP '2026-03-13 02:00:00', 'pool', 4)")
    refreshed("cwri", days(5)) shouldBe Map("cwri_a" -> "reused", "cwri_b" -> "updated")
  }

  it("recomputes, never merges, a republish that removes a maintained maximum, after a plain view read it") {
    create("cwrg")
    val plain = "SELECT event_ts, unit_class, units FROM cwrg_a"
    sql(
      s"CREATE MATERIALIZED VIEW cwrg_p TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $plain"
    ).collect()
    refreshed("cwrg", days(1)) shouldBe Map("cwrg_a" -> "rebuilt:no_state", "cwrg_b" -> "rebuilt:no_state")
    // The republish and the append after it leave the input's latest day at 2026-03-06, below the 2026-03-09 it
    // removed and the other fact's 2026-03-08: state that kept the removed maximum would still give 2026-03-08.
    sql(
      "CREATE OR REPLACE TABLE cwrg_a USING DELTA AS SELECT * FROM VALUES " +
        "(TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-05 06:00:00', 'single', 2) " +
        "AS t(event_ts, unit_class, units)"
    )
    sql("INSERT INTO cwrg_a VALUES (TIMESTAMP '2026-03-06 01:00:00', 'single', 1)")
    // A view that reads the input the usual way reads the republish first, as the difference of its rows.
    sql(s"REFRESH MATERIALIZED VIEW cwrg_p EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(5) shouldBe
      "incremental_executed"
    assertMvCorrect("cwrg_p", plain)
    refreshed("cwrg", days(2)).get("cwrg_a") should not be Some("updated")
    sql("INSERT INTO cwrg_a VALUES (TIMESTAMP '2026-03-07 01:00:00', 'single', 1)")
    refreshed("cwrg", days(3)) shouldBe Map("cwrg_a" -> "rebuilt:no_state", "cwrg_b" -> "reused")
  }
}
