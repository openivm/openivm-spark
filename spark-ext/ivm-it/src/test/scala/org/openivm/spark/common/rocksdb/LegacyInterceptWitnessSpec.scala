package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Paths}

import org.openivm.spark.commands.{CommandConcurrencyInjection, SimulatedReplaceCrash}
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmStatePaths, RefreshProfileCatalog, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

class LegacyInterceptWitnessSpec extends IvmParitySpecBase("legacy-intercept-witness") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.CatalogBackendKey        -> "delta",
    FeatureGate.CatalogPathKey           -> new File(warehouseDir, "delta-catalog").toURI.toString,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.GcEnabledKey             -> "false"
  )

  private def refreshProfile(): String =
    RefreshProfileCatalog.scanAll(spark).map(row => s"${row.stepName}:${row.detail}").mkString("\n")

  private def createSource(src: String): String = {
    val query = s"SELECT id, SUM(amount) AS total FROM $src GROUP BY id"
    sql(s"CREATE TABLE $src(id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    query
  }

  private def refreshIncrementally(src: String, mv: String, query: String): Unit = {
    sql(s"INSERT INTO $src VALUES (2, 7)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    refreshProfile() should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
  }

  it("recomputes once after a CREATE stopped before its witness, then refreshes incrementally") {
    val src   = "liw_unwitnessed_src"
    val mv    = "liw_unwitnessed"
    val query = createSource(src)
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    StagingCatalog.retireCompletedRefresh(spark, mv)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 20)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    refreshProfile() should include("state_lag=true")
    assertMvCorrect(mv, query)
    refreshIncrementally(src, mv, query)
  }

  it("retires the witness on DROP and never accepts a dropped generation's witness") {
    val src   = "liw_regenerated_src"
    val mv    = "liw_regenerated"
    val query = createSource(src)
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    val dropped = StagingCatalog.completedRefreshWitness(spark, mv).get
    sql(s"DROP MATERIALIZED VIEW $mv")
    StagingCatalog.completedRefreshWitness(spark, mv) shouldBe None
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    // The recreating driver stopped before its witness, over state that still held the dropped one.
    StagingCatalog.recordCompletedRefresh(spark, mv, dropped.token, dropped.dataVersion, dropped.tableId)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $src VALUES (1, 5), (3, 30)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    refreshIncrementally(src, mv, query)
  }

  it("recovers the published replacement rather than trusting the old generation's completed witness") {
    val src   = "liw_swap_src"
    val mv    = "liw_swap"
    val query = createSource(src)
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT id, amount FROM $src")
    val previous = StagingCatalog.completedRefreshWitness(spark, mv).get
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withReplaceSwapPoint { published =>
        if (published) throw new SimulatedReplaceCrash
      }(sql(s"CREATE OR REPLACE MATERIALIZED VIEW $mv AS $query").collect())
    }
    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .exists(_.isInstanceOf[SimulatedReplaceCrash]) shouldBe true
    spark.catalog.tableExists(mv) shouldBe false
    StagingCatalog.completedRefreshWitness(spark, mv) shouldBe Some(previous)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $src VALUES (1, 5)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    refreshProfile() should include("state_lag=true")
    StagingCatalog.completedRefreshWitness(spark, mv).get.tableId should not be previous.tableId
    assertMvCorrect(mv, query)
    refreshIncrementally(src, mv, query)
  }

  it("recovers a CREATE whose witness write failed without restarting the driver") {
    val src   = "liw_unwritten_src"
    val mv    = "liw_unwritten"
    val id    = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val query = createSource(src)
    // A regular file where the view's state store belongs fails only the witness write.
    val blocker = Paths.get(OpenIvmStatePaths.perMvDbPath(spark, mv)).getParent
    Files.createDirectories(blocker.getParent)
    Files.write(blocker, Array[Byte](1))
    intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $mv AS $query"))
    MvCatalog.lookup(spark, id).isDefined shouldBe true
    Files.delete(blocker)
    intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $mv AS $query")).getMessage should
      include("TABLE_OR_VIEW_ALREADY_EXISTS")
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 20)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv AS $query")
    sql(s"DROP MATERIALIZED VIEW $mv")
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    refreshIncrementally(src, mv, query)
  }

  it("ignores bare t: text from an older Delta catalog without losing or replaying inserts") {
    val source = "default.liw_legacy_cut"
    val mv     = "liw_legacy_cut_mv"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val query  = s"SELECT id FROM $source"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    val saved = MvCatalog.lookup(spark, id).get.properties
    MvCatalog.updateProperties(spark, id, saved.updated(s"_ivm_watermark:$source", "t:4102444800000"))
    sql(s"INSERT INTO $source VALUES (2), (2)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    val version = mvDataVersion(mv)
    refreshMv(mv)
    mvDataVersion(mv) shouldBe version
    assertMvCorrect(mv, query)
  }

  it("bootstraps an existing view without changing its incremental refresh path") {
    val source = "legacy_witness_src"
    val mv     = "legacy_witness_mv"
    val query  = s"SELECT id, SUM(amount) AS total FROM $source GROUP BY id"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)

    sql(s"CREATE TABLE $source(id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    val legacy = MvCatalog.lookup(spark, id).get
    MvCatalog.upsert(spark, legacy.copy(properties = legacy.properties - StagingCatalog.CompletedRefreshTokenKey))
    val storedName = legacy.name.database.fold(legacy.name.table)(db => s"$db.${legacy.name.table}")
    val state = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, storedName),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    state.withBatch(batch =>
      OpenIvmRocksDBBatchOps.delete(state, batch, "meta", RocksDBCodec.utf8("_ivm_completed_refresh_witness"))
    )
    OpenIvmStateSync.backupNow(spark)
    MvCatalog.lookup(spark, id).get.properties.contains(StagingCatalog.CompletedRefreshTokenKey) shouldBe false

    sql(s"INSERT INTO $source VALUES (1, 25)")
    RefreshProfileCatalog.removeAll(spark)
    val catalogAdvances = OpenIvmMetrics.timer("catalog.mv_catalog.advance").getCount
    refreshMv(s"default.$mv")
    OpenIvmMetrics.timer("catalog.mv_catalog.advance").getCount should be > catalogAdvances
    val profile = RefreshProfileCatalog.scanAll(spark).map(row => s"${row.stepName}:${row.detail}").mkString("\n")
    profile should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
    val meta = MvCatalog.lookup(spark, id).get
    meta.properties.contains(StagingCatalog.CompletedRefreshTokenKey) shouldBe true

    sql(s"INSERT INTO $source VALUES (1, 5)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(row => s"${row.stepName}:${row.detail}").mkString("\n") should
      include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO $source VALUES (2, 5)")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new java.io.IOException("injected crash"))
    try {
      intercept[Exception](refreshMv(mv))
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("fails explicitly if a legacy view's target identity cannot be read") {
    val source = "legacy_missing_target_src"
    val mv     = "default.legacy_missing_target_mv"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    sql(s"CREATE TABLE $source(id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT id, SUM(amount) AS total FROM $source GROUP BY id")
    val legacy = MvCatalog.lookup(spark, id).get
    MvCatalog.upsert(
      spark,
      legacy.copy(
        location = legacy.location + "-missing",
        properties = legacy.properties - StagingCatalog.CompletedRefreshTokenKey
      )
    )
    val failure = intercept[Exception](refreshMv(mv))
    failure.getMessage should include("Cannot identify legacy materialized view")
  }

  it("retains a subscription witness across a no-op but rejects a stale witness after a real append") {
    val src = "liw_subscription_source"
    val mv  = "liw_subscription"
    val id  = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    )
    val original = StagingCatalog.completedRefreshWitness(spark, mv).get
    def restoreWitness(): Unit = {
      StagingCatalog.recordCompletedRefresh(spark, mv, original.token, original.dataVersion, original.tableId)
      OpenIvmRocksDBRegistry.closeAll()
    }
    refreshMv(mv)
    mvDataVersion(mv) shouldBe original.dataVersion
    // The Delta catalog is current, but the driver stopped before a separate witness write.
    restoreWitness()
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(mv)
    assertMvCorrect(mv, s"SELECT id FROM $src")
    val advanced = MvCatalog.lookup(spark, id).get
    advanced.lastVersion should be > original.dataVersion
    restoreWitness()
    intercept[IllegalArgumentException](refreshMv(mv)).getMessage should include("Delta subscription")
    mvDataVersion(mv) shouldBe advanced.lastVersion
    MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe advanced.changeWatermarks
  }
}
