package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path, RawLocalFileSystem}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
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
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.{Seconds, Span}

import java.io.{File, IOException}
import java.net.URI
import java.nio.file.{Files, Path => NioPath}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

object DropRecoveryFileSystem {
  @volatile var beforeInitialize: () => Unit = () => ()
}

class DropRecoveryFileSystem extends RawLocalFileSystem {
  override def getUri(): URI       = URI.create("drop-recovery:///")
  override def getScheme(): String = "drop-recovery"

  override def initialize(uri: URI, conf: Configuration): Unit = {
    DropRecoveryFileSystem.beforeInitialize()
    super.initialize(uri, conf)
  }
}

class StateSyncRecoverySpec extends IvmParitySpecBase("state-sync-recovery") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey -> s"drop-recovery:${new File(warehouseDir, "state-sync-remote").toURI.getRawPath}",
    FeatureGate.StateSyncAsyncEnabledKey               -> "false",
    "spark.hadoop.fs.drop-recovery.impl"               -> classOf[DropRecoveryFileSystem].getName,
    "spark.hadoop.fs.drop-recovery.impl.disable.cache" -> "true"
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

  private def expectFailure(error: IOException)(statement: => Unit): Unit = {
    val failure = intercept[Exception](statement)
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
  }

  private def failBeforeCommit(error: IOException)(statement: => Unit): Unit = {
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw error)
    try statement
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  private def committedSnapshots(destination: NioPath): Long = {
    val commits = destination.resolve(".openivm-state-sync").resolve("commits")
    if (!Files.isDirectory(commits)) 0L
    else {
      val files = Files.list(commits)
      try files.filter(_.getFileName.toString.endsWith(".commit")).count()
      finally files.close()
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

  it("binds the DROP destination before deletion and retries lookup failure after removal") {
    val view  = "state_sync_destination_mv"
    val query = "SELECT id FROM state_sync_destination_src"
    sql("CREATE TABLE state_sync_destination_src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    val error = new IOException("injected state-sync filesystem initialization failure")
    DropRecoveryFileSystem.beforeInitialize = () => throw error
    try {
      expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $view").collect() }
      MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) should not be empty
      spark.catalog.tableExists(view) shouldBe true
      sql("DROP MATERIALIZED VIEW IF EXISTS state_sync_destination_missing").collect()
    } finally DropRecoveryFileSystem.beforeInitialize = () => ()

    val initializations = new AtomicInteger()
    DropRecoveryFileSystem.beforeInitialize = () => if (initializations.getAndIncrement() > 0) throw error
    try {
      expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $view").collect() }
      MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    } finally DropRecoveryFileSystem.beforeInitialize = () => ()

    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    restoreFromRemote()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
  }

  it("does not republish a DROP already covered by a subsequent CREATE snapshot") {
    val dropped  = "state_sync_covered_drop"
    val survivor = "state_sync_covered_survivor"
    val query    = "SELECT id FROM state_sync_covered_src"
    sql("CREATE TABLE state_sync_covered_src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $dropped AS $query")
    val error = new IOException("injected snapshot commit failure")
    failBeforeCommit(error) { expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $dropped").collect() } }

    sql(s"CREATE MATERIALIZED VIEW $survivor AS $query")
    failBeforeCommit(error) { sql(s"DROP MATERIALIZED VIEW IF EXISTS $dropped").collect() }
    restoreFromRemote()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(dropped)) shouldBe empty
    sql("INSERT INTO state_sync_covered_src VALUES (2)")
    refreshMv(survivor)
    assertMvCorrect(survivor, query)
  }

  it("keeps a newer DROP pending when an older asynchronous snapshot commits") {
    val older = "state_sync_older_drop"
    val newer = "state_sync_newer_drop"
    val query = "SELECT id FROM state_sync_concurrent_src"
    sql("CREATE TABLE state_sync_concurrent_src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $older AS $query")
    sql(s"CREATE MATERIALIZED VIEW $newer AS $query")
    val error = new IOException("injected later publication failure")
    failBeforeCommit(error) { expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $older").collect() } }

    val uploaded = new CountDownLatch(1)
    val release  = new CountDownLatch(1)
    val attempts = new AtomicInteger()
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
      if (attempts.getAndIncrement() == 0) {
        uploaded.countDown()
        require(release.await(30, TimeUnit.SECONDS), "timed out waiting for the newer DROP")
      } else throw error
    )
    try {
      OpenIvmStateSync.backupAsync(spark)
      uploaded.await(30, TimeUnit.SECONDS) shouldBe true
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
      try sql(s"DROP MATERIALIZED VIEW $newer").collect()
      finally {
        spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
        release.countDown()
      }
      eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      attempts.get() shouldBe 2
      expectFailure(error) { sql(s"DROP MATERIALIZED VIEW IF EXISTS $newer").collect() }
    } finally {
      release.countDown()
      try eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    }
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $newer").collect()
    restoreFromRemote()
    Seq(older, newer).foreach { view => MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty }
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

  it("retains a failed DROP when a destination alias rebinds and another DROP publishes") {
    val older      = "state_sync_alias_older"
    val other      = "state_sync_alias_other"
    val source     = "state_sync_alias_src"
    val first      = Files.createDirectory(new File(warehouseDir, "alias-first").toPath)
    val second     = Files.createDirectory(new File(warehouseDir, "alias-second").toPath)
    val alias      = new File(warehouseDir, "alias-active").toPath
    val configured = alias.toUri.toString
    def bind(target: NioPath): Unit = {
      Files.deleteIfExists(alias)
      Files.createSymbolicLink(alias, target)
    }

    bind(first)
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(configured))
    try {
      sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
      Seq(older, other).foreach(view => sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $source").collect())
      val storedName      = MvCatalog.lookup(spark, TableIdentifier(older)).get.name
      val firstBeforeDrop = committedSnapshots(first)
      firstBeforeDrop should be > 0L
      val error = new IOException("injected first-destination commit failure")
      failBeforeCommit(error) { expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $older").collect() } }

      bind(second)
      sql(s"DROP MATERIALIZED VIEW $other").collect()
      committedSnapshots(second) shouldBe 1L
      bind(first)
      sql(s"DROP MATERIALIZED VIEW IF EXISTS $older").collect()
      withClue("the first destination must still be retryable: ") {
        committedSnapshots(first) shouldBe firstBeforeDrop + 1L
      }

      restoreFromRemote()
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(first.toUri.toString))
      OpenIvmStateSync.maybeRestore(spark)
      MvCatalog.lookupStored(spark, storedName) shouldBe empty
    } finally {
      OpenIvmStateSync.setStateSyncUriHookForTesting(null)
      Files.deleteIfExists(alias)
    }
  }

  it("refuses a deferred DROP when its relative destination rebinds") {
    val older    = "state_sync_relative_older"
    val other    = "state_sync_relative_other"
    val source   = "state_sync_relative_src"
    val first    = Files.createDirectory(new File(warehouseDir, "relative-first").toPath)
    val second   = Files.createDirectory(new File(warehouseDir, "relative-second").toPath)
    val relative = "state-sync-remote"
    val fs       = FileSystem.getLocal(spark.sessionState.newHadoopConf())
    val original = fs.getWorkingDirectory
    fs.setWorkingDirectory(new Path(first.toUri))
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(relative))
    try {
      sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
      Seq(older, other).foreach(view => sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $source").collect())
      val id              = TableIdentifier(older)
      val meta            = MvCatalog.lookup(spark, id).get
      val firstBeforeDrop = committedSnapshots(first.resolve(relative))
      firstBeforeDrop should be > 0L
      val (recordRemoval, publishOlder) = OpenIvmStateSync.prepareDropBackup(spark)
      MaterializedViewLifecycle.dropOne(spark, id, meta, "deferred-drop", onCatalogRemoved = recordRemoval)

      fs.setWorkingDirectory(new Path(second.toUri))
      val error = new IOException("injected second-destination commit failure")
      failBeforeCommit(error) { expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $other").collect() } }
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
      intercept[IOException](publishOlder()).getMessage should include("publication binding changed")
      committedSnapshots(second.resolve(relative)) shouldBe 0L

      sql(s"DROP MATERIALIZED VIEW IF EXISTS $other").collect()
      eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      committedSnapshots(second.resolve(relative)) shouldBe 1L
      fs.setWorkingDirectory(new Path(first.toUri))
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      publishOlder()
      committedSnapshots(first.resolve(relative)) shouldBe firstBeforeDrop + 1L
    } finally {
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      try eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      finally {
        OpenIvmStateSync.setStateSyncUriHookForTesting(null)
        fs.setWorkingDirectory(original)
      }
    }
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
