package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

class GroupedClockAggregateSpec extends IvmParitySpecBase("grouped-clock-aggregate") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val day   = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))
  private def ts(at: Instant): String                       = s"TIMESTAMP '${clock.format(at)}'"

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", ts(at))
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${day.format(at)}'")

  private def created(view: String, query: String, at: Instant = T0): Unit = {
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, at))
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns the refresh's profile steps. */
  private def refreshed(view: String, query: String, at: Instant): Map[String, String] = {
    val refreshId = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    assertMvCorrect(view, frozen(query, at))
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(r => r.stepName -> r.detail).toMap
  }

  private val window =
    "event_time >= current_timestamp() - INTERVAL 48 HOURS AND event_time <= current_timestamp()"

  it("slides grouped counts and sums without scanning the unchanged interior") {
    val table = "cwgcs_events"
    val view  = "cwgcs_view"
    sql(s"CREATE TABLE $table (event_time TIMESTAMP, grp INT, v INT) USING DELTA PARTITIONED BY (event_time)")
    sql(s"""INSERT INTO $table VALUES
           |(${ts(hours(-47))}, 1, 8), (${ts(hours(-47))}, NULL, 9), (${ts(hours(-47))}, 3, 4),
           |(${ts(hours(-12))}, NULL, 1), (${ts(hours(-12))}, 3, NULL),
           |(${ts(hours(2))}, 4, NULL), (${ts(hours(2))}, NULL, -6), (${ts(hours(2))}, NULL, -6),
           |(NULL, 5, 10)""".stripMargin)
    val interior = 32768
    sql(s"INSERT INTO $table SELECT ${ts(hours(-12))}, 2, IF(id % 2 = 0, CAST(id AS INT), NULL) FROM range($interior)")
    val query =
      s"SELECT SUM(v) AS total, grp AS g, COUNT(v) AS present, COUNT(*) AS n FROM $table WHERE $window GROUP BY grp"
    created(view, query)
    val sc   = spark.sparkContext
    val read = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val id =
      try {
        val refreshId = EvaluationClock.withFixedClock(hours(3)) {
          sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
        }
        OpenIvmCostCountBus.drain(sc)
        refreshId
      } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, frozen(query, hours(3)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Grouped clock slide: ${read.get()} records read")
    read.get() should be < interior.toLong
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName) should contain(
      "clock_window_signed_groups"
    )
    refreshed(view, query, hours(72)).keySet should contain("clock_window_signed_groups")
    sql(s"INSERT INTO $table VALUES (${ts(hours(72))}, NULL, -3)")
    refreshed(view, query, hours(73)).keySet should not contain "clock_window_signed_groups"
  }

  it("does not sign a nullable count as support or reuse a group without target proof") {
    val table = "cwgcs_guard_events"
    sql(s"CREATE TABLE $table (event_time TIMESTAMP, g INT, v INT) USING DELTA")
    sql(
      s"INSERT INTO $table VALUES (${ts(hours(-47))}, 1, NULL), (${ts(hours(-12))}, NULL, NULL), (${ts(hours(2))}, 2, NULL)"
    )
    val noSupport = s"SELECT g, COUNT(v) AS n FROM $table WHERE $window GROUP BY g"
    created("cwgcs_no_support", noSupport)
    refreshed("cwgcs_no_support", noSupport, hours(3)).keySet should not contain "clock_window_signed_groups"
    val supported = s"SELECT g, COUNT(*) AS n FROM $table WHERE $window GROUP BY g"
    created("cwgcs_no_proof", supported)
    spark.conf.set(FeatureGate.ClockWindowRegionProofEnabledKey, "false")
    try refreshed("cwgcs_no_proof", supported, hours(3)).keySet should not contain "clock_window_signed_groups"
    finally spark.conf.unset(FeatureGate.ClockWindowRegionProofEnabledKey)
  }

}
