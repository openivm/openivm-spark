package org.openivm.spark.common.rocksdb

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.commands.{CommandConcurrencyInjection, SimulatedReplaceCrash}
import org.openivm.spark.common.{
  ChangeFeedMode,
  FeatureGate,
  MvCatalog,
  OpenIvmStatePaths,
  RefreshProfileCatalog,
  StagingCatalog
}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import scala.jdk.CollectionConverters._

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
    intercept[AnalysisException](refreshMv(mv)).getMessage should include(
      "MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED"
    )
    mvDataVersion(mv) shouldBe advanced.lastVersion
    MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe advanced.changeWatermarks
  }
}

/** A driver whose local state path is empty, over the same warehouse, Delta catalog and synced state. Its first
  * openivm command refreshes `view`; it then appends to `source`, refreshes again and writes the view's refresh
  * profile.
  */
private[rocksdb] object FreshDriverRefresh {
  def settings(root: String): Map[String, String] = Map(
    FeatureGate.CatalogBackendKey        -> "delta",
    FeatureGate.CatalogPathKey           -> new File(root, "delta-catalog").toURI.toString,
    FeatureGate.StateSyncUriKey          -> new File(root, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.GcEnabledKey             -> "false"
  )

  def main(args: Array[String]): Unit = {
    val Array(root, source, sourceLocation, view, viewLocation) = args
    val name                                                    = view.split('.').last
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName("fresh-driver-refresh")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", root)
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, ChangeFeedMode.Intercept.value)
      .config(FeatureGate.StatePathKey, new File(root, s"fresh-$name").getAbsolutePath)
    settings(root).foreach { case (key, value) => builder.config(key, value) }
    val spark                        = builder.getOrCreate()
    def sql(statement: String): Unit = { spark.sql(statement).collect(); () }
    try {
      sql(s"CREATE TABLE $source USING DELTA LOCATION '$sourceLocation'")
      sql(s"CREATE TABLE $view USING DELTA LOCATION '$viewLocation'")
      sql(s"REFRESH MATERIALIZED VIEW $view")
      sql(s"INSERT INTO $source VALUES (4)")
      sql(s"REFRESH MATERIALIZED VIEW $view")
      val profile = RefreshProfileCatalog
        .scanAll(spark)
        .filter(_.viewName.split('.').last == name)
        .map(row => s"${row.stepName}:${row.detail}")
      Files.write(Paths.get(root, s"$name.profile"), profile.mkString("\n").getBytes(UTF_8))
    } finally spark.stop()
  }
}

class FreshDriverInterceptWitnessSpec extends IvmParitySpecBase("fresh-driver-intercept-witness") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = FreshDriverRefresh.settings(warehouseDir)

  private def location(table: String): String = new File(warehouseDir, table.split('.').last).toURI.toString

  private def refreshInFreshDriver(source: String, view: String): String = {
    val name = view.split('.').last
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    // A STRICT view refuses to refresh under Spark SQL settings other than its CREATE baseline.
    val options = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-") || arg.startsWith("-Dspark.") || arg.startsWith("-Dhadoop."))
    val log    = Paths.get(warehouseDir, s"$name.log")
    val target = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    val command = Seq(java, "-Xmx2g") ++ options ++ Seq(
      "-cp",
      System.getProperty("java.class.path"),
      FreshDriverRefresh.getClass.getName.stripSuffix("$"),
      warehouseDir,
      source,
      location(source),
      view,
      target
    )
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
    val finished =
      try process.waitFor(240, TimeUnit.SECONDS)
      finally if (process.isAlive) process.destroyForcibly()
    withClue(Files.readAllLines(log).asScala.takeRight(20).mkString("\n")) {
      finished shouldBe true
      process.exitValue() shouldBe 0
    }
    new String(Files.readAllBytes(Paths.get(warehouseDir, s"$name.profile")), UTF_8)
  }

  it("refreshes AUTO and INCREMENTAL STRICT views incrementally from a driver whose first command is REFRESH") {
    val views = Seq("fdw_auto" -> "", "fdw_strict" -> " REFRESH POLICY INCREMENTAL STRICT").map { case (name, policy) =>
      val source = s"default.${name}_src"
      val view   = s"default.$name"
      spark.sql(s"CREATE TABLE $source (id INT) USING DELTA LOCATION '${location(source)}'").collect()
      sql(s"INSERT INTO $source VALUES (1), (2)")
      sql(s"CREATE MATERIALIZED VIEW $view$policy AS SELECT id FROM $source")
      sql(s"INSERT INTO $source VALUES (3)")
      source -> view
    }
    OpenIvmStateSync.backupNow(spark)
    // This application stops writing, as one that ended would, so that each fresh driver may write the root.
    OpenIvmStateSync.releaseWriterLeases(Some(spark.sparkContext.applicationId))
    // Each view is the first one its driver refreshes.
    views.foreach { case (source, view) =>
      val profile = refreshInFreshDriver(source, view)
      withClue(profile) {
        profile should include("outcome=incremental_executed")
        profile should not include "state_lag=true"
      }
      assertMvCorrect(view, s"SELECT id FROM $source")
    }
  }
}
