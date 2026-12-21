package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  StagingCatalog,
  OpenIvmStatePaths,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.Files

class StateSyncRecoverySpec extends IvmParitySpecBase("state-sync-recovery") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def restoreFromRemote(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  it("refuses an unprotected intercept load after restoring the snapshot from before its CTAS") {
    val source = "default.ssr_intercept_src"
    val query  = s"SELECT id FROM $source"
    val reader = "ssr_intercept_pending"
    val ddl    = s"CREATE MATERIALIZED VIEW $reader AS $query"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW ssr_intercept_fast AS $query")
    // Keep the actual committed CTAS apart from the in-process rollback, as on a lost driver.
    val location = new File(warehouseDir, s"_ivm/views/$reader").toPath
    val saved    = location.resolveSibling("ssr_saved")
    val stop     = new IllegalStateException("after CTAS")
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withAfterCreateDataWrite {
        Files.move(location, saved)
        throw stop
      }(sql(ddl).collect())
    }
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(stop)
    Files.move(saved, location)
    restoreFromRemote()
    MvCatalog.viewsForSource(spark, source).map(_.name.table) shouldBe Seq("ssr_intercept_fast")
    sql(s"INSERT INTO $source VALUES (2)")
    val stage = StagingCatalog.collectFor(spark, "ssr_intercept_fast", Seq(source)).head
    sql(s"CREATE MATERIALIZED VIEW ssr_intercept_late AS $query")
    refreshMv("ssr_intercept_fast")
    StagingCatalog.referencedStagingPaths(spark) should not contain stage.stagingPath
    (1 to 2).foreach { _ =>
      intercept[IllegalStateException](sql(ddl).collect()).getMessage should include("unprotected intercept")
      MvCatalog.lookup(spark, TableIdentifier(reader)) shouldBe empty
      spark.catalog.tableExists(reader) shouldBe false
      Files.exists(location) shouldBe true
    }
  }

  it("keeps a dropped view out of the restored catalog and allows the name to be reused") {
    val source = "default.state_sync_drop_src"
    val view   = "state_sync_drop_mv"
    val query  = s"SELECT id FROM $source"
    val create = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
    sql(create)
    sql(s"DROP MATERIALIZED VIEW $view")
    restoreFromRemote()

    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe empty
    MvCatalog.viewsForSource(spark, source) shouldBe empty
    sql(create)
    sql(s"INSERT INTO $source VALUES (2)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("retries a failed DROP publication on IF EXISTS but skips a clean miss") {
    val view = "state_sync_retry_mv"
    sql("CREATE TABLE state_sync_retry_src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM state_sync_retry_src")
    val error = new java.io.IOException("injected DROP publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw error)
    try {
      sql("DROP MATERIALIZED VIEW IF EXISTS state_sync_never_created")
      val failure = intercept[Exception](sql(s"DROP MATERIALIZED VIEW $view").collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)

    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view")
    restoreFromRemote()
    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe empty
  }

  it("restores a chained view's metadata and continues incremental refresh") {
    sql("CREATE TABLE state_sync_recovery_src(id INT, amount INT) USING DELTA")
    sql("INSERT INTO state_sync_recovery_src VALUES (1, 10)")
    sql(
      "CREATE MATERIALIZED VIEW state_sync_recovery_up AS " +
        "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )
    sql(
      "CREATE MATERIALIZED VIEW state_sync_recovery_down AS " +
        "SELECT id, total FROM state_sync_recovery_up"
    )
    sql("INSERT INTO state_sync_recovery_src VALUES (1, 20)")
    refreshMv("state_sync_recovery_up")
    refreshMv("state_sync_recovery_down")

    restoreFromRemote()
    Seq("state_sync_recovery_up", "state_sync_recovery_down").foreach { name =>
      val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
      meta.refreshType should not be RefreshTypeCode.FullRefresh
      meta.lastVersion shouldBe DeltaTableVersion.requireLatest(spark, meta.location)
    }
    assertMvCorrect(
      "state_sync_recovery_down",
      "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )

    sql("INSERT INTO state_sync_recovery_src VALUES (1, 30), (2, 5)")
    refreshMv("state_sync_recovery_up")
    refreshMv("state_sync_recovery_down")
    assertMvCorrect(
      "state_sync_recovery_down",
      "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )
  }
}

class StateSyncCatalogRestartSpec extends IvmParitySpecBase("state-sync-catalog-restart") with CdfMode {
  private val remote = new File(warehouseDir, "remote")
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false"
  )

  it("refuses an unrelated CREATE on a partial root and keeps the complete CDF cut restorable") {
    def source(id: String) = s"default.scr_src_$id"
    def view(id: String)   = s"default.scr_mv_$id"
    def query(id: String)  = s"SELECT k FROM ${source(id)}"
    def store(id: String)  = new File(OpenIvmStatePaths.perMvDbPath(spark, view(id)))
    def create(id: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW ${view(id)} REFRESH POLICY INCREMENTAL STRICT AS ${query(id)}").collect()
    def commits = new File(remote, ".openivm-state-sync/commits").list().filter(_.endsWith(".commit")).toSet

    Seq("a", "b", "c").foreach(id => sql(s"CREATE TABLE ${source(id)} (k INT) USING DELTA"))
    sql(s"INSERT INTO ${source("a")} VALUES (1),(1)")
    create("a")
    sql(s"INSERT INTO ${source("a")} VALUES (2)")
    refreshMv(view("a"))
    val before = MvCatalog.list(spark).head
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    create("b")
    val published = commits
    OpenIvmRocksDBRegistry.closeAll()

    val local = OpenIvmStatePaths.openIvmRoot(spark).toFile
    val edge  = new File(OpenIvmStatePaths.sourceDependencyDbPath(spark, source("a")))
    def refuse(): Unit = {
      val hadEdge = edge.exists()
      OpenIvmStateSync.resetForTesting()
      val error = intercept[Exception](create("c"))
      Iterator
        .iterate[Throwable](error)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.toString.contains("incomplete local state")) shouldBe true
      store("c").exists() shouldBe false
      edge.exists() shouldBe hadEdge
      commits shouldBe published
    }

    val current  = new File(store("a"), "CURRENT").toPath
    val original = Files.readAllBytes(current)
    Files.write(current, "MANIFEST-999999\n".getBytes("UTF-8"))
    refuse()
    Files.write(current, original)
    deleteDir(edge)
    refuse()
    deleteDir(store("a"))
    refuse()
    val log   = new File(store("b"), "LOG")
    val bytes = Files.readAllBytes(log.toPath)
    deleteDir(local)
    Files.createDirectories(log.getParentFile.toPath)
    Files.write(log.toPath, bytes)
    refuse()

    deleteDir(local)
    OpenIvmStateSync.resetForTesting()
    MvCatalog.lookup(spark, before.name) shouldBe Some(before)
    new File(edge, "CURRENT").isFile shouldBe true
    MvCatalog.viewsForSource(spark, source("a")) shouldBe Seq(before)
    CdfWatermarkCatalog.get(spark, view("a"), source("a")) shouldBe Some(2L)
    sql(s"INSERT INTO ${source("a")} VALUES (2),(2),(3)")
    refreshMv(view("a"))
    CdfWatermarkCatalog.get(spark, view("a"), source("a")) shouldBe Some(3L)
    assertMvCorrect(view("a"), query("a"))
  }
}
