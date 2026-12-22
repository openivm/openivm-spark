package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.Timestamp

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshProfileRow,
  SqlSettingsDigestInput
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Spark 4.1 registers some SQL settings on first use, and Delta sets one when a session prepares its first
  * query. Neither may change a settings digest. The first case must run first: it registers the setting.
  */
class LazySettingsDigestSpec extends IvmParitySpecBase("lazy-settings-digest") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey    -> "false",
    FeatureGate.ProfileRefreshKey           -> "true",
    AppendOnlyProjection.EnabledKey         -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey -> "true"
  )

  private val mapKeys = "spark.sql.collation.allowInMapKeys"

  private def declaresLazily: Boolean = spark.version.startsWith("4.1.")

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def steps(name: String): Int = RefreshProfileCatalog.scanAll(spark).count(_.stepName == name)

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

  // Rewrites the settings in the `key` record of `view` as a JVM without the map-key default wrote them.
  private def recordBeforeRegistration(view: String, key: String): Unit = {
    val meta   = metadata(view)
    val input  = SqlSettingsDigestInput(spark)
    val stored = meta.properties(key)
    val rewritten = Seq(false, true).foldLeft(stored) { (value, ignoreStyle) =>
      def digest(settings: Map[String, String]) =
        FullSourceSnapshot.settingsDigest(spark.version, settings, ignoreStyle, ignorePartitionSizing = false)
      value.replace(digest(input), digest(input - mapKeys))
    }
    (rewritten != stored) shouldBe declaresLazily
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties.updated(key, rewritten)))
  }

  it("matches a settings digest taken before Spark registers a lazily declared default") {
    val before = FullSourceSnapshot.settings(spark)
    sql("CREATE TABLE lsd_columns (k INT) USING DELTA")
    sql("ALTER TABLE lsd_columns ADD COLUMNS (v INT)")
    spark.sessionState.conf.getAllDefinedConfs.exists(_._1 == mapKeys) shouldBe declaresLazily
    SqlSettingsDigestInput
      .registrations(spark, SqlSettingsDigestInput(spark))
      .map(FullSourceSnapshot.settingsDigest(spark.version, _, false, false)) should contain(before)
  }

  it("digests the same settings of a new session before and after its first query") {
    val session = spark.newSession()
    val before  = FullSourceSnapshot.settings(session)
    session.sql("SELECT 1").collect()
    session.conf.get("spark.sql.parquet.fieldId.read.enabled") shouldBe "true"
    FullSourceSnapshot.settings(session) shouldBe before
  }

  it("replays refresh evidence recorded before the registration in a new session") {
    val view = "lsd_totals"
    sql("CREATE TABLE lsd_orders (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lsd_orders VALUES (1, 10), (2, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM lsd_orders GROUP BY k"
    )
    sql("INSERT INTO lsd_orders VALUES (1, 5), (3, 7)")
    refreshMv(view)
    val json = new ObjectMapper()
    val recorded = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == RefreshEvidence.StepName)
      .sortBy(_.profileTimestamp.getTime)
      .map(row => json.readTree(row.detail))
      .filter(_.get("view").asText().split('.').last == view)
      .last
    def sha256(text: String) =
      MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)).map("%02x".format(_)).mkString
    val input = SqlSettingsDigestInput(spark)
    val digest =
      (settings: Map[String, String]) => FullSourceSnapshot.settingsDigest(spark.version, settings, false, false)
    recorded.get("settings_digest").asText() shouldBe sha256(digest(input))
    val earlier   = recorded.deepCopy[ObjectNode]()
    val refreshId = recorded.get("refresh_id").asText() + "_before_registration"
    earlier.put("refresh_id", refreshId).put("settings_digest", sha256(digest(input - mapKeys)))
    (earlier.get("settings_digest") != recorded.get("settings_digest")) shouldBe declaresLazily
    RefreshProfileCatalog.record(
      spark,
      Seq(
        RefreshProfileRow(
          refreshId,
          recorded.get("view").asText(),
          new Timestamp(System.currentTimeMillis()),
          Int.MaxValue,
          RefreshEvidence.StepName,
          0L,
          json.writeValueAsString(earlier)
        )
      )
    )
    val probe    = spark.newSession()
    val expected = RefreshEvidence.expected(probe, view, refreshId)
    val actual   = RefreshEvidence.actual(probe, view, refreshId)
    val replayed = expected.select(actual.columns.head, actual.columns.tail.toIndexedSeq: _*)
    actual.count() shouldBe 3L
    replayed.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(replayed).count() shouldBe 0L
  }

  it("skips the recompute of a FULL view recorded before the registration") {
    val view = "lsd_full"
    val body = "SELECT k FROM lsd_full_src"
    sql("CREATE TABLE lsd_full_src (k INT) USING DELTA")
    sql("INSERT INTO lsd_full_src VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body")
    recordBeforeRegistration(view, FullSourceSnapshot.Key)
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)
  }

  it("keeps a source-free STRICT view recorded before the registration") {
    val view = "lsd_static"
    val body = "SELECT CAST(0 AS INT) AS id UNION ALL SELECT id FROM VALUES (1), (2) AS t(id)"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    recordBeforeRegistration(view, FullSourceSnapshot.StaticSettingsKey)
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)
  }

  it("appends to a calendar-filtered view whose baseline was recorded before the registration") {
    val view = "lsd_calendar"
    val query =
      "SELECT id, payload FROM lsd_events WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 2), 'yyyyMMdd')"
    sql("CREATE TABLE lsd_events (id BIGINT, event_date STRING, payload STRING) USING DELTA")
    sql("""INSERT INTO lsd_events VALUES
          |  (1, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'today'),
          |  (2, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 3), 'yyyyMMdd'), 'old')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    recordBeforeRegistration(view, AppendOnlyProjection.DateSnapshotKey)
    sql("INSERT INTO lsd_events VALUES (3, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'new')")
    val version = mvDataVersion(view)
    refreshMv(view)
    changeTypes(view, version) shouldBe Seq("insert")
    assertMvCorrect(view, query)
  }

  it("reuses the ranked rows of a statement-clock proof recorded before the registration") {
    val view = "lsd_clock"
    val query =
      """SELECT id, n, current_timestamp() AS generated
        |FROM (SELECT id, n, row_number() OVER (PARTITION BY id ORDER BY n DESC) rn FROM lsd_quota_stage)
        |WHERE rn = 1""".stripMargin
    sql("CREATE TABLE lsd_quotas (id BIGINT, n INT) USING DELTA")
    sql("INSERT INTO lsd_quotas VALUES (1, 21), (1, 29), (2, 5)")
    sql("CREATE MATERIALIZED VIEW lsd_quota_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM lsd_quotas")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    recordBeforeRegistration(view, StatementClockProjection.Property)
    val reused = steps("full_refresh_clock_projection")
    refreshMv(view)
    steps("full_refresh_clock_projection") shouldBe reused + 1
    val expected = spark.sql(query).drop("generated")
    val actual   = spark.table(view).drop("generated")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("appends to a rolling set whose proof was recorded before the registration") {
    val feeds = Seq("lsd_feed_a", "lsd_feed_b")
    val view  = "lsd_set"
    val arms  = feeds.map(feed => s"SELECT lower(trim(region)) AS k FROM ${feed}_stage WHERE day_key <= current_date()")
    val query =
      s"""WITH members AS (${arms.mkString(" UNION ")})
         |SELECT sha2(k, 256) AS id, k FROM members WHERE nullif(k, '') IS NOT NULL
         |UNION ALL SELECT 'constant' AS id, 'constant' AS k""".stripMargin
    feeds.foreach { feed =>
      sql(s"CREATE TABLE $feed (region STRING, day_key DATE) USING DELTA")
      sql(s"INSERT INTO $feed VALUES (' London ', current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${feed}_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $feed")
    }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    recordBeforeRegistration(view, RollingSetAppend.Property)
    val appended = steps("calendar_set_append")
    feeds.foreach { feed =>
      sql(s"INSERT INTO $feed VALUES ('Paris', current_date())")
      refreshMv(s"${feed}_stage")
    }
    refreshMv(view)
    steps("calendar_set_append") shouldBe appended + 1
    assertMvCorrect(view, query)
  }
}
