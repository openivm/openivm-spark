package org.openivm.spark.commands

import com.codahale.metrics.Counter
import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{FeatureGate, GroupedDistinctState, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

/** As in ForwardedClockSpec, each view records its settings before an unrelated ALTER TABLE ADD COLUMNS registers
  * Spark 4.1's map-key collation default. The first case creates every view and runs that ALTER, so it must run
  * first; each later case refreshes one view.
  */
class LazySettingsRegistrationSpec extends IvmParitySpecBase("lazy-settings-registration") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "true",
    AppendOnlyProjection.EnabledKey               -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey       -> "true"
  )

  private val mapKeys    = "spark.sql.collation.allowInMapKeys"
  private def registered = spark.sessionState.conf.getAllDefinedConfs.exists(_._1 == mapKeys)
  private def lazily     = spark.version.startsWith("4.1.")
  private val json       = new ObjectMapper()
  private val feeds      = Seq("lsr_feed_a", "lsr_feed_b")
  private val totals     = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM lsr_orders GROUP BY k"
  private val full       = "SELECT k, v FROM lsr_full_src"
  private val sourceFree = "SELECT CAST(0 AS INT) AS id UNION ALL SELECT id FROM VALUES (1), (2) AS t(id)"
  private val ranked =
    "WITH grouped AS (SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM lsr_gw_input GROUP BY k) " +
      "SELECT k, n, d, s, RANK() OVER (ORDER BY n DESC) AS rank FROM grouped"
  private val calendar =
    "SELECT id, payload FROM lsr_events WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 2), 'yyyyMMdd')"
  private val clock =
    """SELECT id, n, current_timestamp() AS generated
      |FROM (SELECT id, n, row_number() OVER (PARTITION BY id ORDER BY n DESC) rn FROM lsr_quota_stage)
      |WHERE rn = 1""".stripMargin
  private val set = {
    val arms = feeds.map(feed => s"SELECT lower(trim(region)) AS k FROM ${feed}_stage WHERE day_key <= current_date()")
    s"""WITH members AS (${arms.mkString(" UNION ")})
       |SELECT sha2(k, 256) AS id, k FROM members WHERE nullif(k, '') IS NOT NULL
       |UNION ALL SELECT 'constant' AS id, 'constant' AS k""".stripMargin
  }

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def steps(name: String): Int = RefreshProfileCatalog.scanAll(spark).count(_.stepName == name)

  private def evidence(view: String) =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == RefreshEvidence.StepName)
      .sortBy(_.profileTimestamp.getTime)
      .map(row => json.readTree(row.detail))
      .filter(_.get("view").asText().split('.').last == view)

  private def assertReplays(view: String, refreshId: String): Unit = {
    val actual   = RefreshEvidence.actual(spark, view, refreshId)
    val expected = RefreshEvidence.expected(spark, view, refreshId)
    val replayed = expected.select(actual.columns.head, actual.columns.tail.toIndexedSeq: _*)
    replayed.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(replayed).count() shouldBe 0L
  }

  private def changeTypes(view: String, after: Long): Seq[String] =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", after + 1)
      .load(mvDataLocation(view))
      .select("_change_type")
      .collect()
      .map(_.getString(0))
      .toSeq

  private def groupedCounters(body: => Unit): Map[String, Long] = {
    def counts = OpenIvmMetrics.snapshot("refresh.grouped_window.").collect { case (name, c: Counter) =>
      name -> c.getCount
    }
    val before = counts
    body
    counts.map { case (name, count) => name -> (count - before.getOrElse(name, 0L)) }.filter(_._2 != 0L)
  }

  it("records every view's settings before ALTER TABLE ADD COLUMNS registers a Spark 4.1 setting") {
    sql("CREATE TABLE lsr_orders (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lsr_orders VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW lsr_totals REFRESH POLICY INCREMENTAL STRICT AS $totals")
    sql("CREATE TABLE lsr_full_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lsr_full_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW lsr_full REFRESH POLICY FULL AS $full")
    sql(s"CREATE MATERIALIZED VIEW lsr_static REFRESH POLICY INCREMENTAL STRICT AS $sourceFree")
    sql("CREATE TABLE lsr_events (id BIGINT, event_date STRING, payload STRING) USING DELTA")
    sql("""INSERT INTO lsr_events VALUES
          |  (1, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'today'),
          |  (2, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 3), 'yyyyMMdd'), 'old')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW lsr_calendar REFRESH POLICY AUTO AS $calendar")
    sql("CREATE TABLE lsr_quotas (id BIGINT, n INT) USING DELTA")
    sql("INSERT INTO lsr_quotas VALUES (1, 21), (1, 29), (2, 5)")
    sql("CREATE MATERIALIZED VIEW lsr_quota_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM lsr_quotas")
    sql(s"CREATE MATERIALIZED VIEW lsr_clock REFRESH POLICY AUTO AS $clock")
    feeds.foreach { feed =>
      sql(s"CREATE TABLE $feed (region STRING, day_key DATE) USING DELTA")
      sql(s"INSERT INTO $feed VALUES (' London ', current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${feed}_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $feed")
    }
    sql(s"CREATE MATERIALIZED VIEW lsr_set REFRESH POLICY AUTO AS $set")
    sql("CREATE TABLE lsr_gw_input (k BIGINT, v BIGINT) USING DELTA")
    sql("INSERT INTO lsr_gw_input VALUES (1, 7), (1, 7), (2, 8)")
    sql(s"CREATE MATERIALIZED VIEW lsr_ranked AS $ranked")
    Seq(
      "lsr_full"     -> FullSourceSnapshot.Key,
      "lsr_static"   -> FullSourceSnapshot.StaticSettingsKey,
      "lsr_calendar" -> AppendOnlyProjection.DateSnapshotKey,
      "lsr_clock"    -> StatementClockProjection.Property,
      "lsr_set"      -> RollingSetAppend.Property
    ).foreach { case (view, property) => withClue(view)(metadata(view).properties.contains(property) shouldBe true) }
    GroupedDistinctState.checkpoint(spark, "lsr_ranked") should not be empty
    evidence("lsr_totals") should not be empty
    if (lazily) registered shouldBe false
    sql("CREATE TABLE lsr_other (id INT) USING DELTA")
    sql("ALTER TABLE lsr_other ADD COLUMNS (note STRING)")
    if (lazily) registered shouldBe true
  }

  it("replays refresh evidence recorded before the registration and refreshes incrementally") {
    assertReplays("lsr_totals", RefreshEvidence.createRefreshId(spark, "lsr_totals"))
    sql("INSERT INTO lsr_orders VALUES (1, 5), (3, 7)")
    refreshMv("lsr_totals")
    val refreshed = evidence("lsr_totals").last
    refreshed.get("outcome").asText() shouldBe "incremental_executed"
    assertReplays("lsr_totals", refreshed.get("refresh_id").asText())
    assertMvCorrect("lsr_totals", totals)
  }

  it("refreshes a grouped-window view from the state written before the registration") {
    sql("INSERT INTO lsr_gw_input VALUES (1, 9), (3, 9)")
    val counters = groupedCounters(refreshMv("lsr_ranked"))
    counters.get("selected") shouldBe Some(1L)
    counters.keys.filter(_.contains("rejected")) shouldBe empty
    assertMvCorrect("lsr_ranked", ranked)
  }

  it("skips the recompute of a FULL view recorded before the registration") {
    val version = mvDataVersion("lsr_full")
    refreshMv("lsr_full")
    mvDataVersion("lsr_full") shouldBe version
    assertMvCorrect("lsr_full", full)
  }

  it("keeps a source-free STRICT view recorded before the registration") {
    val version = mvDataVersion("lsr_static")
    refreshMv("lsr_static")
    mvDataVersion("lsr_static") shouldBe version
    assertMvCorrect("lsr_static", sourceFree)
  }

  it("appends to a calendar-filtered view recorded before the registration") {
    sql("INSERT INTO lsr_events VALUES (3, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'new')")
    val version = mvDataVersion("lsr_calendar")
    refreshMv("lsr_calendar")
    changeTypes("lsr_calendar", version) shouldBe Seq("insert")
    assertMvCorrect("lsr_calendar", calendar)
  }

  it("reuses the ranked rows of a statement-clock proof recorded before the registration") {
    val reused = steps("full_refresh_clock_projection")
    refreshMv("lsr_clock")
    steps("full_refresh_clock_projection") shouldBe reused + 1
    val expected = spark.sql(clock).drop("generated")
    val actual   = spark.table("lsr_clock").drop("generated")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("appends to a rolling set whose proof was recorded before the registration") {
    val appended = steps("calendar_set_append")
    feeds.foreach { feed =>
      sql(s"INSERT INTO $feed VALUES ('Paris', current_date())")
      refreshMv(s"${feed}_stage")
    }
    refreshMv("lsr_set")
    steps("calendar_set_append") shouldBe appended + 1
    assertMvCorrect("lsr_set", set)
  }
}
