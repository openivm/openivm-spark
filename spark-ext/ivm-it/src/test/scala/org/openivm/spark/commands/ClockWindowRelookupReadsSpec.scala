package org.openivm.spark.commands

import org.apache.logging.log4j.LogManager
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

/** What a refresh of a daily presence view reads when only its subscription lookup changes (#506), over a month of a
  * resource's four events a day across fifty subscriptions. A whole recompute, and a recompute of the changed keys'
  * rows, read every event. Reading the lookup's columns again from the stored rows reads the view and the lookup,
  * whether the view gives out the key the join matches by or keeps it hidden.
  */
class ClockWindowRelookupReadsSpec extends IvmParitySpecBase("clock-window-relookup-reads") with CdfMode {
  import DailyPresence.{daily, keyed}

  private val Resources = 500
  private val Days      = 30
  private val PerDay    = Resources * 4

  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.maxRecordsPerFile"                  -> PerDay.toString
  )

  private val log     = LogManager.getLogger(getClass)
  private val hash    = "8c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f"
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

  /** A day of events a commit, each resource's four six hours apart, its subscription one of fifty. */
  private def seed(p: String): Unit = {
    sql(
      s"CREATE TABLE ${p}_events (arm_id STRING, event_id STRING, version_id BIGINT, event_time TIMESTAMP, " +
        "event_year_date STRING, is_delete_event BOOLEAN, region STRING, subscription_id STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_subscriptions (subscription_id STRING, selected_event_time TIMESTAMP, " +
        "subscription_key STRING, is_current BOOLEAN) USING DELTA"
    )
    spark
      .range(50L)
      .selectExpr(
        "concat('s', CAST(id AS STRING)) AS subscription_id",
        "TIMESTAMP '2026-01-01 00:00:00' AS selected_event_time",
        "concat('k', CAST(id AS STRING)) AS subscription_key",
        "TRUE AS is_current"
      )
      .write
      .format("delta")
      .mode("append")
      .saveAsTable(s"${p}_subscriptions")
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
          "concat('s', CAST((id DIV 4) % 50 AS STRING)) AS subscription_id"
        )
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(s"${p}_events")
    }
  }

  it("reads the view and the lookup alone when only a subscription's key changes") {
    val p     = "cwrlr"
    val shown = keyed(daily(p, ranked = true))
    // The key the join matches the subscriptions by is no output column, so the view keeps it hidden.
    val hidden = daily(p, ranked = true)
    seed(p)
    val views = Seq(
      "shown_whole"   -> shown,
      "shown_keys"    -> shown,
      "shown_relook"  -> shown,
      "hidden_whole"  -> hidden,
      "hidden_relook" -> hidden
    ).map { case (v, q) => s"${p}_$v" -> q }
    EvaluationClock.withFixedClock(T0) {
      views.foreach { case (view, query) =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"PARTITIONED BY (event_year_date) REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
    }
    sql(s"INSERT INTO ${p}_subscriptions VALUES ('s7', TIMESTAMP '2026-02-01 00:00:00', 'k7b', TRUE)")
    var lastRefresh = ""
    def refresh(view: String, gate: Option[String]): Long = {
      gate.foreach(spark.conf.set(_, "false"))
      try
        rowsRead {
          lastRefresh = EvaluationClock.withFixedClock(T0) {
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
          }
        }
      finally gate.foreach(spark.conf.unset)
    }
    val off = Some(FeatureGate.ClockWindowClockDeltaEnabledKey)
    val reads = views
      .zip(Seq(off, Some(FeatureGate.ClockWindowRelookupEnabledKey), None, off, None))
      .map { case ((view, query), gate) =>
        val read = refresh(view, gate)
        assertMvCorrect(view, frozen(query, T0))
        view.stripPrefix(s"${p}_") -> read
      }
      .toMap
    log.info(s"lookup-only refresh rows read: $reads (events=${Days * PerDay})")
    // Relooking reads none of the events; the view and the catalog, which every refresh reads, make up the rest.
    val events = (Days * PerDay).toLong * 9 / 10
    reads("shown_whole") - reads("shown_relook") should be >= events
    reads("shown_keys") - reads("shown_relook") should be >= events
    reads("hidden_whole") - reads("hidden_relook") should be >= events
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == lastRefresh)
      .map(_.stepName)
      .toSet should contain("clock_window_region_relookup")
  }
}
