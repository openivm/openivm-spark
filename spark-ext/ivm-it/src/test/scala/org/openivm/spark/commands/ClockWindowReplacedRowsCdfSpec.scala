package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.desc
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** Clock-window views whose rows all hold one clock value, such as the first hour of a window. When that value moves,
  * no recomputed row equals a stored row, so the refresh writes the recomputed rows in one overwrite instead of
  * comparing them with the stored rows, and the views reading it stay exact. A clock value that not every row holds
  * keeps the comparison.
  */
class ClockWindowReplacedRowsCdfSpec extends IvmParitySpecBase("clock-window-replaced-cdf") with CdfMode {

  private val p = "cwrc_"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "5f0c1a6e6b2b4f3d9a8e7c6b5a493827"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def minutes(n: Long): Instant = T0.plusSeconds(n * 60L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def create(view: String, query: String, at: Instant, properties: String = ""): Unit =
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$properties) " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def refresh(view: String, at: Instant): JsonNode = EvaluationClock.withFixedClock(at) {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def latest(view: String) =
    spark.sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(view)}`").orderBy(desc("version")).head()

  /** The view equals its query at `at` and VERIFY replays the refresh from its evidence. Returns how the refresh
    * wrote its rows: `overwrite` or `merge`.
    */
  private def check(view: String, query: String, at: Instant): String = {
    val before   = latest(view).getAs[Long]("version")
    val evidence = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    evidence.get("evaluation_clock").get("micros").asLong() shouldBe DateTimeUtils.instantToMicros(at)
    val refreshId = evidence.get("refresh_id").asText()
    val actual    = RefreshEvidence.actual(spark, view, refreshId)
    val columns   = actual.columns.toSeq
    val replayed  = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
    replayed.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(replayed).count() shouldBe 0L
    val commit = latest(view)
    commit.getAs[Long]("version") should be > before
    commit.getAs[String]("operation") match {
      case "WRITE" =>
        RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(_.stepName) should contain(
          "clock_window_overwrite"
        )
        "overwrite"
      case "MERGE" => "merge"
      case other   => fail(s"$view: unexpected commit $other")
    }
  }
  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}events (resource_type STRING, resource_key STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE ${prefix}cutoffs (resource_type STRING, cutoff_at TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${prefix}events VALUES
           |  ('vm', 'a', TIMESTAMP '2026-03-09 08:00:00'), ('vm', 'a', TIMESTAMP '2026-03-09 08:00:00'),
           |  ('vm', 'a', TIMESTAMP '2026-03-09 15:00:00'), ('vm', 'a', TIMESTAMP '2026-03-10 02:00:00'),
           |  ('vm', 'b', TIMESTAMP '2026-03-09 13:00:00'), ('db', 'c', TIMESTAMP '2026-03-09 20:15:00'),
           |  ('db', 'c', TIMESTAMP '2026-03-10 09:00:00'), ('db', 'd', TIMESTAMP '2026-03-10 10:40:00')""".stripMargin)
    sql(s"INSERT INTO ${prefix}cutoffs VALUES ('vm', TIMESTAMP '2026-03-10 08:00:00')")
  }

  // Intervals of each resource's events in a window of whole hours, each measured from the window's first hour.
  private def intervals(prefix: String): String =
    s"""WITH parameters AS (
       |  SELECT DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 23 HOURS AS window_first,
       |         DATE_TRUNC('HOUR', current_timestamp()) AS window_last,
       |         current_timestamp() AS cutoff_at
       |), deduplicated AS (
       |  SELECT resource_type, resource_key, event_time, COUNT(*) AS occurrences
       |  FROM ${prefix}events GROUP BY resource_type, resource_key, event_time
       |), ordered AS (
       |  SELECT *, LEAD(event_time) OVER (PARTITION BY resource_type, resource_key ORDER BY event_time) AS next_event_time
       |  FROM deduplicated
       |)
       |SELECT o.resource_type, o.resource_key, o.event_time, o.next_event_time, o.occurrences, p.window_first,
       |       COALESCE(LEAST(h.cutoff_at, p.cutoff_at), p.cutoff_at) AS cutoff_at,
       |       CAST(CEIL((UNIX_MICROS(o.event_time) - UNIX_MICROS(p.window_first)) / 3600000000.0) AS INT) AS start_index
       |FROM ordered o CROSS JOIN parameters p
       |LEFT JOIN ${prefix}cutoffs h ON o.resource_type = h.resource_type
       |WHERE o.event_time >= p.window_first - INTERVAL 6 HOURS AND o.event_time <= p.window_last""".stripMargin

  it("overwrites a view whose first hour moves, merges one whose hour stays, and keeps its consumer exact") {
    val view     = s"${p}intervals"
    val consumer = s"${p}ranges"
    tables(p)
    val query = intervals(p)
    val consumed =
      s"""SELECT resource_type, resource_key, 'tracked' AS range_type, start_index FROM $view
         |WHERE next_event_time IS NOT NULL
         |UNION ALL
         |SELECT resource_type, resource_key, 'open' AS range_type, start_index FROM $view
         |WHERE next_event_time IS NULL""".stripMargin
    create(view, query, T0)
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS $consumed").collect()
    def consumerExact(): Unit = {
      refreshMv(consumer)
      assertMvCorrect(consumer, consumed)
    }

    // Within the hour only the rows that read the clock directly move, so the refresh writes just those.
    check(view, query, minutes(20)) shouldBe "merge"
    consumerExact()
    check(view, query, minutes(60)) shouldBe "overwrite"
    consumerExact()
    sql(
      s"INSERT INTO ${p}events VALUES ('vm', 'b', TIMESTAMP '2026-03-10 11:15:00'), ('db', 'e', TIMESTAMP '2026-03-10 12:05:00')"
    )
    sql(s"UPDATE ${p}cutoffs SET cutoff_at = TIMESTAMP '2026-03-10 12:00:00' WHERE resource_type = 'vm'")
    check(view, query, minutes(120)) shouldBe "overwrite"
    consumerExact()
    check(view, query, minutes(130)) shouldBe "merge"
    consumerExact()
    // A day later most events have left the window.
    check(view, query, minutes(26 * 60)) shouldBe "overwrite"
    consumerExact()
  }

  it("records the rows a merging refresh compared and wrote") {
    val view = s"${p}steps"
    tables(s"${p}s_")
    val query = intervals(s"${p}s_")
    create(view, query, T0)
    val evidence  = refresh(view, minutes(25))
    val refreshId = evidence.get("refresh_id").asText()
    val details = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == refreshId)
      .map(r => r.stepName -> r.detail)
      .toMap
    details("clock_window_diff") should startWith("changed_rows=")
    details("clock_window_merged") should fullyMatch regex "removed_rows=[0-9]+;appended_rows=[0-9]+"
    assertMvCorrect(view, frozen(query, minutes(25)))
  }

  it("bins small clock overwrites by bytes unless the target disables optimized write") {
    val prefix = s"${p}sizing_"
    tables(prefix)
    sql(
      s"INSERT INTO ${prefix}events SELECT 'vm', CAST(id AS STRING), TIMESTAMP '2026-03-10 08:00:00' FROM range(256)"
    )
    val query = intervals(prefix)
    val settings = Map(
      "spark.sql.shuffle.partitions"                 -> "8",
      "spark.sql.adaptive.enabled"                   -> "false",
      "spark.databricks.delta.optimizeWrite.enabled" -> "false",
      "spark.databricks.delta.autoCompact.enabled"   -> "false"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      def files(label: String, properties: String): Int = {
        val view = s"$prefix$label"
        create(view, query, T0, properties)
        val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
        val expected = frozen(query, minutes(60))
        val rows     = sql(expected).repartition(8)
        ClockWindow.write(spark, meta, rows, moved = Some("window_first"))
        assertMvCorrect(view, expected)
        val version        = latest(view).getAs[Long]("version")
        val log            = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
        val (actual, adds) = log.getChanges(version, failOnDataLoss = true).next()
        actual shouldBe version
        adds.count(_.isInstanceOf[AddFile])
      }
      files("optout", ", 'delta.autoOptimize.optimizeWrite'='false'") shouldBe 8
      files("sized", "") shouldBe 1
    }
  }

  it("merges when the moved clock value comes from the side an outer join extends with nulls") {
    // Events before the window's first hour plus twelve hours get no first hour, so their rows can stay unchanged
    // however the projection above the join names or derives it.
    val writes = Seq(
      "direct"  -> "p.window_first",
      "alias"   -> "p.window_first AS boundary",
      "derived" -> "p.window_first + INTERVAL 1 HOUR AS boundary"
    ).map { case (shape, column) =>
      val view = s"${p}padded_$shape"
      tables(s"${p}n${shape}_")
      val query =
        s"""WITH parameters AS (SELECT DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 23 HOURS AS window_first)
           |SELECT e.resource_type, e.resource_key, e.event_time, $column
           |FROM ${p}n${shape}_events e LEFT JOIN parameters p ON e.event_time >= p.window_first + INTERVAL 12 HOURS
           |WHERE e.event_time >= current_timestamp() - INTERVAL 30 HOURS""".stripMargin
      create(view, query, T0)
      shape -> Seq(check(view, query, minutes(60)), check(view, query, minutes(180)))
    }
    writes.toMap shouldBe Map(
      "direct"  -> Seq("merge", "merge"),
      "alias"   -> Seq("merge", "merge"),
      "derived" -> Seq("merge", "merge")
    )
  }

  it("overwrites a moved clock in an aggregate output and publishes its signed rows") {
    val prefix   = s"${p}aggregate_"
    val view     = s"${prefix}mv"
    val consumer = s"${prefix}consumer"
    tables(prefix)
    val query = s"""SELECT current_timestamp() AS processed, resource_type, COUNT(*) AS n
                   |FROM ${prefix}events WHERE event_time >= current_timestamp() - INTERVAL 30 HOURS
                   |GROUP BY resource_type""".stripMargin
    create(view, query, T0)
    val consumed = s"SELECT processed, resource_type, n FROM $view"
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS $consumed").collect()
    val before = latest(view).getAs[Long]("version")
    val id     = refresh(view, minutes(60)).get("refresh_id").asText()
    val steps  = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id)
    steps.filter(_.stepName == "clock_window_overwrite").map(_.detail) shouldBe Seq("moved_column=processed")
    steps.map(_.stepName) should not contain "clock_window_diff"
    steps.map(_.stepName) should not contain "clock_window_merge"
    latest(view).getAs[Long]("version") shouldBe before + 1L
    assertMvCorrect(view, frozen(query, minutes(60)))
    refreshMv(consumer)
    assertMvCorrect(consumer, consumed)
  }

  it("merges when an aggregate output derives its clock from a nullable lookup") {
    val prefix = s"${p}aggregate_padded_"
    val view   = s"${prefix}mv"
    tables(prefix)
    val query =
      s"""WITH parameters AS (SELECT current_timestamp() - INTERVAL 24 HOURS AS boundary)
         |SELECT p.boundary + INTERVAL 1 HOUR AS processed, e.resource_type, COUNT(*) AS n
         |FROM ${prefix}events e LEFT JOIN parameters p ON e.event_time >= p.boundary + INTERVAL 12 HOURS
         |WHERE e.event_time >= current_timestamp() - INTERVAL 30 HOURS
         |GROUP BY e.resource_type, p.boundary""".stripMargin
    create(view, query, T0)
    check(view, query, minutes(180)) shouldBe "merge"
  }

  it("merges when a column holds one of several clock values") {
    val view = s"${p}several"
    tables(s"${p}u_")
    val query =
      s"""WITH parameters AS (
         |  SELECT DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 23 HOURS AS window_first,
         |         DATE_TRUNC('HOUR', current_timestamp()) AS window_last
         |)
         |SELECT e.resource_type, e.event_time, p.window_first AS boundary FROM ${p}u_events e CROSS JOIN parameters p
         |WHERE e.event_time >= p.window_first AND e.resource_type = 'vm'
         |UNION ALL
         |SELECT e.resource_type, e.event_time, p.window_last AS boundary FROM ${p}u_events e CROSS JOIN parameters p
         |WHERE e.event_time >= p.window_first AND e.resource_type = 'db'""".stripMargin
    create(view, query, T0)
    check(view, query, minutes(60)) shouldBe "merge"
    check(view, query, minutes(150)) shouldBe "merge"
  }
}
