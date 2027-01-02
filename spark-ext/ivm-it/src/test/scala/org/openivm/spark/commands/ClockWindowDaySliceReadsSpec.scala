package org.openivm.spark.commands

import org.apache.logging.log4j.LogManager
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

/** What a refresh of a daily presence view reads when only the clock moves (#506), over a month of a resource's four
  * events a day, one file a day, into a view partitioned by day as such views are. A whole recompute reads every event
  * and the whole view. The region refresh reads the events the clock admits and, when a day starts, the events within
  * an expiry window of it and the view's last days.
  */
class ClockWindowDaySliceReadsSpec extends IvmParitySpecBase("clock-window-day-slice-reads") with CdfMode {
  import DailyPresence.daily

  private val Resources = 500
  private val Days      = 30
  private val PerDay    = Resources * 4

  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC",
    // Delta skips files by their statistics, as production tables keep them; a file holds a day of events.
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.maxRecordsPerFile"                  -> PerDay.toString
  )

  private val log     = LogManager.getLogger(getClass)
  private val hash    = "6e2b3c4d5e6f708192a3b4c5d6e7f809"
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0      = Instant.parse("2026-03-30T10:30:00Z")

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${instant.format(at)}'")

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  /** A day of events a commit, each resource's four six hours apart, the last day's later ones ahead of `T0`. */
  private def seed(p: String): Unit = {
    sql(
      s"CREATE TABLE ${p}_events (arm_id STRING, event_id STRING, version_id BIGINT, event_time TIMESTAMP, " +
        "event_year_date STRING, is_delete_event BOOLEAN, region STRING, subscription_id STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_subscriptions (subscription_id STRING, selected_event_time TIMESTAMP, " +
        "subscription_key STRING, is_current BOOLEAN) USING DELTA"
    )
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s0', TIMESTAMP '2026-01-01 00:00:00', 'k0', TRUE)")
    val first = T0.getEpochSecond / 86400L * 86400L - (Days - 1).toLong * 86400L
    (0 until Days).foreach { d =>
      spark
        .range(PerDay.toLong)
        .selectExpr(
          "concat('R', CAST(id DIV 4 AS STRING)) AS arm_id",
          s"concat('e$d-', CAST(id AS STRING)) AS event_id",
          "CAST(1 AS BIGINT) AS version_id",
          s"timestamp_seconds(${first + d * 86400L + 1800L} + (id % 4) * 21600) AS event_time",
          "CAST(NULL AS STRING) AS event_year_date",
          "id % 97 = 3 AS is_delete_event",
          "concat('r', CAST(id % 3 AS STRING)) AS region",
          "CASE WHEN id % 5 = 0 THEN 's0' ELSE 's1' END AS subscription_id"
        )
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(s"${p}_events")
    }
  }

  it("reads a fraction of what a whole recompute reads as the clock moves within a day and into the next") {
    val p = "cwdsr"
    seed(p)
    val query    = daily(p, ranked = true)
    val expected = daily(p, ranked = false)
    val views    = Seq(s"${p}_whole", s"${p}_region")
    EvaluationClock.withFixedClock(T0) {
      views.foreach { view =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"PARTITIONED BY (event_year_date) REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
    }
    var lastRefresh = ""
    def refresh(view: String, at: Instant): Long = rowsRead {
      lastRefresh = EvaluationClock.withFixedClock(at) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
    }
    // CREATE cannot prove a STRING partition survived storage exactly. Establish both proofs before timing the cuts.
    val warm = T0.plusSeconds(1L)
    views.foreach { view =>
      refresh(view, warm)
      RefreshProfileCatalog
        .scanAll(spark)
        .find(r => r.refreshId == lastRefresh && r.stepName == "stored_rows_proof")
        .map(_.detail)
        .toSeq should contain oneOf ("proof=clock_window;outcome=checked", "proof=clock_window;outcome=proved")
    }
    val instants = Seq(T0.plusSeconds(3600L), T0.plusSeconds(3600L + 86400L))
    val reads = instants.map { at =>
      spark.conf.set(FeatureGate.ClockWindowClockDeltaEnabledKey, "false")
      val whole =
        try refresh(views.head, at)
        finally spark.conf.unset(FeatureGate.ClockWindowClockDeltaEnabledKey)
      val region = refresh(views(1), at)
      views.foreach(view => assertMvCorrect(view, frozen(expected, at)))
      whole -> region
    }
    val (hourWhole, hourRegion) = reads.head
    val (dayWhole, dayRegion)   = reads(1)
    log.info(
      s"day-slice rows read with unchanged inputs: an hour later whole=$hourWhole region=$hourRegion; " +
        s"a day later whole=$dayWhole region=$dayRegion"
    )
    hourRegion should be < hourWhole / 4
    dayRegion should be < dayWhole / 3
    // The day's recompute fed the generator of days only the events near the region's days.
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == lastRefresh)
      .map(_.stepName)
      .toSet should contain("clock_window_region_generator")
  }
}
