package org.openivm.spark.commands

import java.time.{LocalTime, ZoneOffset}

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class MaintenanceCursorProofSpec extends IvmParitySpecBase("maintenance-cursor-proof") with CdfMode {
  override protected val extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.NoopFastExitEnabledKey          -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true",
    "spark.sql.session.timeZone"                -> ZoneOffset.ofHours(12 - LocalTime.now(ZoneOffset.UTC).getHour).getId
  )

  private val hash             = "0123456789abcdef0123456789abcdef"
  private def meta(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def create(mv: String, body: String, policy: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $body"
    ).collect()
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
  private def source(mv: String, name: String) = meta(mv).sourceTables.find(_.endsWith(s".$name")).get
  private def state(mv: String) = (
    meta(mv),
    CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables),
    RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
  )

  private def vacuum(mv: String): Long = {
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    val cmd  = s"VACUUM delta.`${meta(mv).location}`$lite RETAIN 168 HOURS"
    maintenance.sql(s"$cmd DRY RUN").collect() shouldBe empty
    maintenance.sql(cmd).collect()
    val end = mvDataVersion(mv)
    end should be > meta(mv).lastVersion
    end
  }

  private def lookup(mv: String, policy: String): String = {
    sql(s"CREATE TABLE ${mv}_events (id INT) USING DELTA")
    sql(s"CREATE TABLE ${mv}_items (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${mv}_events VALUES (1),(2)")
    sql(s"INSERT INTO ${mv}_items VALUES (1,10)")
    val body = s"SELECT e.id,i.v FROM ${mv}_events e LEFT JOIN ${mv}_items i ON e.id=i.id"
    create(mv, body, policy)
    body
  }

  Seq("AUTO", "INCREMENTAL", "INCREMENTAL STRICT").foreach { policy =>
    it(s"does not certify an unread $policy append from an ahead cursor") {
      val mv    = "mcp_" + policy.toLowerCase(java.util.Locale.ROOT).replace(' ', '_')
      val items = s"${mv}_items"
      val body = if (policy == "INCREMENTAL STRICT") {
        sql(s"CREATE TABLE $items (id INT, v INT) USING DELTA")
        sql(s"INSERT INTO $items VALUES (1,10)")
        create(mv, s"SELECT id,v FROM $items", policy)
        s"SELECT id,v FROM $items"
      } else lookup(mv, policy)
      sql(s"INSERT INTO $items VALUES (2,20)")
      val changed = source(mv, items)
      CdfWatermarkCatalog.put(spark, mv, changed, 2L)
      if (policy == "INCREMENTAL") CdfWatermarkCatalog.put(spark, mv, source(mv, s"${mv}_events"), 0L)
      else vacuum(mv)
      val before = state(mv)
      val end    = mvDataVersion(mv)
      intercept[IllegalArgumentException](guarded(mv)).getMessage should include("committed CDF")
      state(mv) shouldBe before
      mvDataVersion(mv) shouldBe end
      CdfWatermarkCatalog.removeSources(spark, mv, Seq(changed))
      guarded(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, body)
    }
  }

  it("retains a proved no-write cut across later target maintenance") {
    val mv = "mcp_skipped"
    sql("CREATE TABLE mcp_skipped_src (id INT) USING DELTA")
    sql("INSERT INTO mcp_skipped_src VALUES (1)")
    val body = "SELECT id FROM mcp_skipped_src"
    create(mv, body, "INCREMENTAL STRICT")
    sql("INSERT INTO mcp_skipped_src VALUES (2)")
    sql("DELETE FROM mcp_skipped_src WHERE id=2")
    guarded(mv) shouldBe "cdf_net_zero_skip"
    val end = vacuum(mv)
    guarded(mv) shouldBe "no_pending_deltas"
    meta(mv).lastVersion shouldBe end
    CdfWatermarkCatalog.get(spark, mv, meta(mv).sourceTables.head) shouldBe Some(3L)
    sql("INSERT INTO mcp_skipped_src VALUES (3)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, body)
  }

  Seq(MvMetadata.TargetDeltaTableIdKey, CdfCreateSnapshots.Property).zipWithIndex.foreach { case (key, index) =>
    it(s"keeps an ordinary legacy no-op without promoting or repairing a missing $key proof") {
      val mv     = s"mcp_legacy_$index"
      val body   = lookup(mv, "AUTO")
      val stored = meta(mv)
      val legacy = stored.copy(properties = stored.properties - key)
      MvCatalog.upsert(spark, legacy)
      val input = source(mv, s"${mv}_events")
      CdfWatermarkCatalog.put(spark, mv, input, 0L)
      val end = vacuum(mv)
      refreshMv(mv)
      meta(mv) shouldBe legacy
      mvDataVersion(mv) shouldBe end
      CdfWatermarkCatalog.get(spark, mv, input) shouldBe Some(0L)
      assertMvCorrect(mv, body)
      if (key == MvMetadata.TargetDeltaTableIdKey) intercept[IllegalStateException](guarded(mv))
      else intercept[IllegalArgumentException](guarded(mv))
    }
  }

  it("leaves a verified same-day property update unpromoted but rejects a later target race") {
    val mv = "mcp_day"
    sql("CREATE TABLE mcp_day_src (id INT,d DATE) USING DELTA")
    sql("INSERT INTO mcp_day_src VALUES (1,current_date())")
    val body = "SELECT id FROM mcp_day_src WHERE d=current_date()"
    create(mv, body, "INCREMENTAL STRICT")
    val before = meta(mv)
    before.properties should contain key ClockedCdf.Property
    val src = before.sourceTables.head
    CdfWatermarkCatalog.put(spark, mv, src, 0L)
    def mark(v: Int): Unit =
      spark.sql(s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES ('test.marker'='$v')").collect()
    mark(1)
    refreshMv(mv)
    meta(mv) shouldBe before
    CdfWatermarkCatalog.get(spark, mv, src) shouldBe Some(0L)
    intercept[IllegalArgumentException](CommandConcurrencyInjection.withBeforeRefreshFinalize(mark(2))(refreshMv(mv)))
    meta(mv) shouldBe before
    assertMvCorrect(mv, body)
  }

  Seq("noop_fast_exit", "cdf_net_zero_skip", "incremental_executed").foreach { outcome =>
    it(s"never repairs a replaced lagging input on $outcome") {
      val mv = s"mcp_$outcome"
      lookup(mv, "INCREMENTAL STRICT")
      val input = source(mv, s"${mv}_events")
      CdfWatermarkCatalog.put(spark, mv, input, 0L)
      if (outcome == "noop_fast_exit")
        sql(s"ALTER TABLE ${mv}_items SET TBLPROPERTIES ('test.marker'='ok')")
      else {
        sql(s"INSERT INTO ${mv}_items VALUES (2,20)")
        if (outcome == "cdf_net_zero_skip") sql(s"DELETE FROM ${mv}_items WHERE id=2")
      }
      var fired = false
      def run() = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        sql(s"DROP TABLE ${mv}_events")
        sql(s"CREATE TABLE ${mv}_events (id INT) USING DELTA")
        sql(s"INSERT INTO ${mv}_events VALUES (3)")
        fired = true
      }(guarded(mv))
      // A skip publishes the collected cut, so a replaced input refuses it before any write.
      if (outcome == "incremental_executed") run() shouldBe outcome
      else {
        val before = state(mv)
        intercept[IllegalArgumentException](run()).getMessage should include(
          s"CDF input '$input' changed physical identity after collection"
        )
        state(mv) shouldBe before
      }
      fired shouldBe true
      CdfWatermarkCatalog.get(spark, mv, input) shouldBe Some(0L)
    }
  }

  it("keeps a STRICT append receipt when the lagging input alone becomes an unresolvable view") {
    val mv = "mcp_unresolved"
    lookup(mv, "INCREMENTAL STRICT")
    val events = source(mv, s"${mv}_events")
    val items  = source(mv, s"${mv}_items")
    CdfWatermarkCatalog.put(spark, mv, events, 0L)
    sql(s"INSERT INTO $items VALUES (2,20)")
    val before = state(mv)
    val result = CommandConcurrencyInjection.withBeforeRefreshFinalize {
      sql(s"DROP TABLE $events")
      sql(s"CREATE TABLE ${mv}_backing (id INT) USING DELTA")
      sql(s"CREATE VIEW $events AS SELECT id FROM ${mv}_backing")
      sql(s"DROP TABLE ${mv}_backing")
      sql(s"CREATE TABLE ${mv}_backing (k INT) USING DELTA")
      val failure = intercept[AnalysisException](spark.table(events).queryExecution.analyzed)
      SparkCommandCompat.errorCondition(failure).get should startWith("UNRESOLVED_COLUMN")
    }(guarded(mv))
    result shouldBe "incremental_executed"
    val after = state(mv)
    after._1.lastVersion should be > before._1.lastVersion
    after._1.lastVersion shouldBe mvDataVersion(mv)
    after._2 shouldBe Map(events -> 0L, items -> 2L)
    after._3.size shouldBe before._3.size + 1
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,10),(2,20) AS expected(id,v)")
  }
}
