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

  private def measuredRefresh(view: String, at: Instant): (String, Long) = {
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
        val refreshId = EvaluationClock.withFixedClock(at) {
          sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
        }
        OpenIvmCostCountBus.drain(sc)
        refreshId
      } finally sc.removeSparkListener(listener)
    id -> read.get()
  }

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
    val (id, records) = measuredRefresh(view, hours(3))
    assertMvCorrect(view, frozen(query, hours(3)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Grouped clock slide: $records records read")
    records should be < interior.toLong
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName) should contain(
      "clock_window_signed_groups"
    )
    refreshed(view, query, hours(18))
    val (denseId, denseReads) = measuredRefresh(view, hours(40))
    assertMvCorrect(view, frozen(query, hours(40)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Grouped clock expiry: $denseReads records read")
    denseReads should be < interior.toLong
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == denseId).map(_.stepName) should contain(
      "clock_window_dense_departure"
    )
    refreshed(view, query, hours(72)).keySet should contain("clock_window_signed_groups")
    sql(s"INSERT INTO $table VALUES (${ts(hours(72))}, NULL, -3)")
    refreshed(view, query, hours(73))("clock_window_signed_groups") shouldBe "changed_source"
  }

  it("keeps a clock-free filter on both window edges and on source change images") {
    val table = "cwgcs_filtered_events"
    val view  = "cwgcs_filtered_v"
    sql(s"CREATE TABLE $table (event_time TIMESTAMP, g INT, keep BOOLEAN) USING DELTA PARTITIONED BY (event_time)")
    sql(s"""INSERT INTO $table VALUES (${ts(hours(-47))}, 1, true), (${ts(hours(-47))}, 1, false),
           |(${ts(hours(2))}, 2, true), (${ts(hours(2))}, 2, NULL)""".stripMargin)
    val interior = 32768
    sql(s"INSERT INTO $table SELECT ${ts(hours(-12))}, 3, id % 2 = 0 FROM range($interior)")
    val query = s"SELECT g, COUNT(*) AS n FROM $table WHERE keep AND $window GROUP BY g"
    created(view, query)
    val (id, records) = measuredRefresh(view, hours(3))
    assertMvCorrect(view, frozen(query, hours(3)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Filtered clock slide: $records records read")
    withClue(s"filtered clock refresh read $records records: ") { records should be < interior.toLong }
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName) should contain(
      "clock_window_signed_groups"
    )
    sql(s"UPDATE $table SET keep = false WHERE g = 2")
    sql(s"INSERT INTO $table VALUES (${ts(hours(3))}, 4, false), (${ts(hours(3))}, 4, true)")
    refreshed(view, query, hours(4))("clock_window_signed_groups") shouldBe "changed_source"
  }

  it("slides clock-first bounds with mixed inclusive and exclusive edges") {
    val table = "cwgcs_reversed_events"
    val view  = "cwgcs_reversed_v"
    sql(s"CREATE TABLE $table (event_time TIMESTAMP, g INT) USING DELTA PARTITIONED BY (event_time)")
    sql(s"""INSERT INTO $table VALUES (${ts(hours(-48))}, 1), (${ts(hours(-45))}, 2),
           |(${ts(hours(0))}, 3), (${ts(hours(3))}, 4), (NULL, 5)""".stripMargin)
    val interior = 32768
    sql(s"INSERT INTO $table SELECT ${ts(hours(-12))}, 6 FROM range($interior)")
    val query = s"SELECT g, COUNT(*) AS n FROM $table WHERE " +
      "current_timestamp() - INTERVAL 48 HOURS <= event_time AND current_timestamp() > event_time GROUP BY g"
    created(view, query)
    val (id, records) = measuredRefresh(view, hours(3))
    assertMvCorrect(view, frozen(query, hours(3)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Clock-first aggregate: $records records read")
    withClue(s"clock-first aggregate read $records records: ") { records should be < interior.toLong }
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName) should contain(
      "clock_window_signed_groups"
    )
  }

  it("refreshes a thin clock layer without rescanning the facts behind a strict core") {
    val facts    = "cwgcs_core_facts"
    val lookup   = "cwgcs_core_lookup"
    val core     = "cwgcs_core_v"
    val thin     = "cwgcs_core_clock_v"
    val joined   = "cwgcs_core_inline_v"
    val interior = 4096
    sql(s"CREATE TABLE $facts USING DELTA AS SELECT CAST(id % 4 AS INT) AS k FROM range($interior)")
    sql(s"CREATE TABLE $lookup USING DELTA AS SELECT CAST(id AS INT) AS k FROM range(4)")
    val coreQuery = s"SELECT f.k, COUNT(*) AS n FROM $facts f JOIN $lookup l ON f.k = l.k GROUP BY f.k"
    val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW $core $props AS $coreQuery")
    def clockLayer(source: String): String =
      s"SELECT k, n, as_of FROM $source CROSS JOIN (SELECT current_timestamp() AS as_of) p"
    val inlineQuery = clockLayer(s"($coreQuery) c")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $thin $props AS ${clockLayer(core)}").collect()
      sql(s"CREATE MATERIALIZED VIEW $joined $props AS $inlineQuery").collect()
    }
    val version          = mvDataVersion(core)
    val at               = hours(3)
    val (_, coreReads)   = measuredRefresh(core, at)
    val (_, thinReads)   = measuredRefresh(thin, at)
    val (_, inlineReads) = measuredRefresh(joined, at)
    assertMvCorrect(thin, frozen(inlineQuery, at))
    assertMvCorrect(joined, frozen(inlineQuery, at))
    mvDataVersion(core) shouldBe version
    coreReads shouldBe 0L
    org.apache.logging.log4j.LogManager
      .getLogger(getClass)
      .info(
        s"Clock layer: core=$coreReads, thin=$thinReads, inline=$inlineReads records read"
      )
    coreReads + thinReads should be < inlineReads
    inlineReads should be >= interior.toLong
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

  it("slides a stable grouped join without reading the interior or collapsing lookup matches") {
    val fact   = "cwgcs_join_fact"
    val lookup = "cwgcs_join_dim"
    val view   = "cwgcs_join_v"
    sql(s"CREATE TABLE $fact (event_time TIMESTAMP, id INT, v INT) USING DELTA PARTITIONED BY (event_time)")
    sql(s"CREATE TABLE $lookup (k INT, grp INT, weight INT) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES (1, 2, 10), (1, 2, 10), (1, NULL, -7), (2, NULL, 3), (3, 5, NULL), (NULL, 50, 99)")
    sql(s"INSERT INTO $fact VALUES (${ts(hours(-47))}, 3, 5), (${ts(hours(-47))}, 2, 4), (${ts(hours(1))}, 1, 7), (${ts(
        hours(1)
      )}, 1, 7), (${ts(hours(1))}, NULL, 10)")
    val interior = 32768
    sql(s"INSERT INTO $fact SELECT ${ts(hours(-12))}, 2, IF(id % 2 = 0, CAST(id AS INT), NULL) FROM range($interior)")
    val query =
      s"SELECT grp, COUNT(*) AS n, COUNT(v) AS nn, SUM(v) AS total, COUNT(weight) AS weights, SUM(weight) AS weighted FROM $fact JOIN $lookup ON id = k WHERE $window GROUP BY grp"
    created(view, query)
    val (id, records) = measuredRefresh(view, hours(3))
    assertMvCorrect(view, frozen(query, hours(3)))
    org.apache.logging.log4j.LogManager.getLogger(getClass).info(s"Grouped join slide: $records records read")
    records should be < interior.toLong
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == id)
      .map(r => r.stepName -> r.detail)
      .toMap
      .apply("clock_window_signed_groups") shouldBe "unchanged_source"
    sql(s"INSERT INTO $lookup VALUES (2, 6, 1)")
    sql(s"INSERT INTO $fact VALUES (${ts(hours(3))}, 2, 4)")
    refreshed(view, query, hours(4)).keySet should not contain "clock_window_signed_groups"
  }

  it("slides grouped joins with fact images without scanning the unchanged interior") {
    val fact   = "cwgcs_fact_images"
    val lookup = "cwgcs_fact_images_dim"
    val view   = "cwgcs_fact_images_v"
    sql(s"CREATE TABLE $fact (id INT, event_time TIMESTAMP, v INT) USING DELTA PARTITIONED BY (event_time)")
    sql(s"CREATE TABLE $lookup (k INT, grp INT, weight INT) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES (1, 1, 3), (1, 1, 3), (1, NULL, NULL), (2, 2, -2), (3, 3, 1)")
    sql(s"""INSERT INTO $fact VALUES
           |(1, ${ts(hours(-47))}, 5), (1, ${ts(hours(-1))}, 7), (3, ${ts(hours(1))}, NULL),
           |(NULL, ${ts(hours(-1))}, 99)""".stripMargin)
    val interior = 32768
    sql(s"INSERT INTO $fact SELECT 2, ${ts(hours(-12))}, CAST(id AS INT) FROM range($interior)")
    val query =
      s"SELECT grp, COUNT(*) AS n, COUNT(v) AS nn, SUM(v) AS total, COUNT(weight) AS nw, SUM(weight) AS w FROM $fact JOIN $lookup ON id = k WHERE $window GROUP BY grp"
    created(view, query)
    sql(s"INSERT INTO $fact VALUES (1, ${ts(hours(-1))}, -4), (1, ${ts(hours(-1))}, -4)")
    sql(s"UPDATE $fact SET id = 3, v = NULL, event_time = ${ts(hours(2))} WHERE v = 7")
    val (id, records) = measuredRefresh(view, hours(3))
    assertMvCorrect(view, frozen(query, hours(3)))
    records should be < interior.toLong
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == id)
      .map(r => r.stepName -> r.detail)
      .toMap
      .apply("clock_window_signed_groups") shouldBe "changed_source"
    sql(s"DELETE FROM $fact WHERE id IN (1, 3)")
    refreshed(view, query, hours(4))("clock_window_signed_groups") shouldBe "changed_source"
  }

  it("slides grouped joins with lookup images while preserving null groups and duplicate matches") {
    val fact   = "cwgcs_lookup_images_fact"
    val lookup = "cwgcs_lookup_images"
    val view   = "cwgcs_lookup_images_v"
    sql(s"CREATE TABLE $fact (id INT, event_time TIMESTAMP, v INT) USING DELTA")
    sql(s"CREATE TABLE $lookup (k INT, grp INT, weight INT) USING DELTA")
    sql(s"""INSERT INTO $fact VALUES
           |(1, ${ts(hours(-47))}, 5), (1, ${ts(hours(-1))}, 7), (1, ${ts(hours(-1))}, 7),
           |(2, ${ts(hours(1))}, NULL), (3, ${ts(hours(1))}, -6), (NULL, ${ts(hours(-1))}, 99)""".stripMargin)
    sql(s"INSERT INTO $lookup VALUES (1, 1, 3), (1, 1, 3), (2, 2, NULL), (NULL, 9, 10)")
    val query =
      s"SELECT grp, COUNT(*) AS n, COUNT(v) AS nn, SUM(v) AS total, COUNT(weight) AS nw, SUM(weight) AS w FROM $lookup JOIN $fact ON k = id WHERE $window GROUP BY grp"
    created(view, query)
    sql(s"UPDATE $lookup SET grp = NULL, weight = -2 WHERE k = 1")
    sql(s"INSERT INTO $lookup VALUES (3, NULL, 4), (3, NULL, 4), (1, 8, 1)")
    sql(s"DELETE FROM $lookup WHERE grp = 8")
    refreshed(view, query, hours(3))("clock_window_signed_groups") shouldBe "changed_source"
    sql(s"DELETE FROM $lookup WHERE k = 1")
    refreshed(view, query, hours(4))("clock_window_signed_groups") shouldBe "changed_source"
    sql(s"DELETE FROM $lookup")
    refreshed(view, query, hours(5))("clock_window_signed_groups") shouldBe "changed_source"
  }

  it("applies grouped source images at the old clock before adding and removing boundary groups") {
    val table = "cwgcs_images"
    val view  = "cwgcs_images_v"
    sql(s"CREATE TABLE $table (id INT, event_time TIMESTAMP, grp INT, v INT) USING DELTA")
    sql(
      s"INSERT INTO $table VALUES (1, ${ts(hours(-46))}, NULL, 3), (2, ${ts(hours(-1))}, 1, -5), (3, ${ts(hours(1))}, 2, NULL)"
    )
    val query = s"SELECT grp, COUNT(*) AS n, COUNT(v) AS nn, SUM(v) AS total FROM $table WHERE $window GROUP BY grp"
    created(view, query)
    sql(
      s"INSERT INTO $table VALUES (4, ${ts(hours(-1))}, 7, 4), (4, ${ts(hours(-1))}, 7, 4), (5, ${ts(hours(-47))}, 9, 20)"
    )
    sql(s"DELETE FROM $table WHERE id = 4")
    sql(s"UPDATE $table SET grp = NULL, v = NULL, event_time = ${ts(hours(2))} WHERE id = 2")
    refreshed(view, query, hours(3))("clock_window_signed_groups") shouldBe "changed_source"
    sql(s"DELETE FROM $table WHERE id IN (2, 3)")
    refreshed(view, query, hours(4))("clock_window_signed_groups") shouldBe "changed_source"
  }

}
