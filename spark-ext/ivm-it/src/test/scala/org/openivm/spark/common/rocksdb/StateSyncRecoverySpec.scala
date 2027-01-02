package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path, RawLocalFileSystem}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  StagingCatalog,
  OpenIvmCreateNotAdoptedException,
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
import scala.concurrent.duration._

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
    Seq(older, newer).foreach(v => sql(s"CREATE MATERIALIZED VIEW ${v}_child AS SELECT id FROM $v"))
    def cascade(view: String): Set[String] = Set(view, s"${view}_child")
    val error                              = new IOException("injected later publication failure")
    failBeforeCommit(error) { expectFailure(error) { sql(s"DROP MATERIALIZED VIEW $older CASCADE").collect() } }

    val uploaded = new CountDownLatch(1)
    val release  = new CountDownLatch(1)
    val attempts = new AtomicInteger()
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
      if (attempts.getAndIncrement() == 0) {
        uploaded.countDown()
        require(release.await(30, TimeUnit.SECONDS), "timed out waiting for the newer DROP")
      } else throw error
    )
    spark.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
    try {
      OpenIvmStateSync.backupAsync(spark)
      uploaded.await(30, TimeUnit.SECONDS) shouldBe true
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
      try {
        sql(s"DROP MATERIALIZED VIEW $newer CASCADE").collect()
        MaterializedDropProofs.targets(warehouseDir) shouldBe (cascade(older) ++ cascade(newer))
      } finally {
        spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
        release.countDown()
      }
      eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      attempts.get() shouldBe 2
      OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 1
      expectFailure(error) { sql(s"DROP MATERIALIZED VIEW IF EXISTS $newer").collect() }
      MaterializedDropProofs.targets(warehouseDir) shouldBe cascade(newer)
    } finally {
      release.countDown()
      try eventually(timeout(Span(15, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }
      finally {
        OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
        spark.conf.unset(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey)
      }
    }
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $newer").collect()
    MaterializedDropProofs.targets(warehouseDir) shouldBe empty
    restoreFromRemote()
    (cascade(older) ++ cascade(newer)).foreach { view =>
      MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    }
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

abstract class StateSyncLostCreateSpec(slug: String) extends StateSyncLostPublicationSpec(slug) with CdfMode

abstract class StateSyncLostPublicationSpec(slug: String) extends IvmParitySpecBase(slug) {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  protected val remote = new File(warehouseDir, "remote")
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StateSyncUriKey                   -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.GcEnabledKey                      -> "false",
    FeatureGate.StrictRepairEnabledKey            -> "false"
  )

  // The driver that lost this publication never retries it, and no later request or session-end drain publishes it.
  protected def losePublication(create: => Unit): Unit = {
    val failed = new AtomicInteger()
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    spark.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
      failed.incrementAndGet()
      throw new java.io.IOException("injected publication failure")
    }
    try {
      create
      val deadline = 30.seconds.fromNow
      while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
      OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
      failed.get() shouldBe 1
      OpenIvmStateSync.pendingPublicationCountForTesting should be > 0
    } finally {
      OpenIvmStateSync.discardPendingPublicationsForTesting()
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      spark.conf.unset(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey)
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
    }
  }

  private val coldStarts = new AtomicInteger()

  protected def coldStart(): Unit =
    restartSpark(
      extraSparkConf.updated(
        FeatureGate.StatePathKey,
        new File(warehouseDir, s"cold-${coldStarts.incrementAndGet()}").getAbsolutePath
      )
    )

  protected def remove(path: Path): Unit =
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true) shouldBe true

  // Hive stamps each DDL with its time, and Spark copies the session's last Delta commit into each view it creates.
  // Every other part of the public view must survive a recovery.
  protected def wrapper(name: String): (Option[String], Map[String, String]) = {
    val view = spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(name))
    view.viewText -> (view.properties - "transient_lastDdlTime" -
      "view.sqlConfig.spark.databricks.delta.lastCommitVersionInSession")
  }
}

class StateSyncDirectCreateSpec extends StateSyncLostCreateSpec("state-sync-direct-create") {
  it("restores a redeclared compound key before the cold driver's first write") {
    val source = "default.sdc_compound_src"
    val view   = "sdc_compound_mv"
    val query  = s"SELECT id, v FROM $source"
    def declare(key: String): Unit =
      sql(s"""CREATE MATERIALIZED VIEW IF NOT EXISTS $view
             |TBLPROPERTIES ('openivm.contract.uniqueKey'='$key')
             |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin).collect()
    def key     = MvCatalog.lookup(spark, TableIdentifier(view)).get.properties("openivm.contract.uniqueKey")
    def commits = new File(remote, ".openivm-state-sync/commits").list().filter(_.endsWith(".commit")).toSet

    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(2,20)")
    val single   = """["id"]"""
    val compound = """["id","v"]"""
    declare(single)
    key shouldBe single
    val initial = commits
    declare(compound)
    key shouldBe compound
    val widened = commits
    (widened -- initial) should not be empty
    declare(compound)
    commits shouldBe widened
    coldStart()
    key shouldBe compound
    sql(s"INSERT INTO $source VALUES (1,11),(1,12),(2,21)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("does not publish direct CREATE rows under another definition after losing the first publication") {
    val source               = "default.sdc_source"
    val all                  = s"SELECT k FROM $source"
    val filtered             = s"$all WHERE k > 1"
    val hash                 = "0123456789abcdef0123456789abcdef"
    def props(value: String) = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$value')"
    def create(view: String, query: String, properties: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view $properties REFRESH POLICY INCREMENTAL STRICT AS $query")
        .collect()
    def commits = new File(remote, ".openivm-state-sync/commits").list().filter(_.endsWith(".commit")).toSet
    val views   = Seq("default.sdc_hashed" -> props(hash), "default.sdc_plain" -> "")
    sql(s"CREATE TABLE $source (k INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1),(1),(2)")
    create("default.sdc_control", all, "")
    val published = commits

    views.foreach { case (view, properties) => losePublication(create(view, filtered, properties)) }
    commits shouldBe published
    def generation(view: String) = {
      val target = DeltaTableVersion.requireSnapshot(spark, mvDataLocation(view))
      target.metadata.id -> target.version
    }
    val versions = views.map { case (view, _) => view -> generation(view) }.toMap
    coldStart()
    sql(s"INSERT INTO $source VALUES (3),(3)")
    views.foreach { case (view, properties) =>
      intercept[IllegalStateException](create(view, all, properties)).getMessage should include("definition")
      Seq("", props(hash), props(hash.reverse)).filterNot(_ == properties).foreach { changed =>
        intercept[IllegalStateException](create(view, filtered, changed)).getMessage should include("query hash")
      }
      MvCatalog.lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)) shouldBe empty
    }
    commits shouldBe published
    MvCatalog.viewsForSource(spark, source).map(_.name.table) shouldBe Seq("sdc_control")
    views.foreach { case (view, properties) =>
      create(view, filtered, properties)
      generation(view) shouldBe versions(view)
      assertMvCorrect(view, s"$all VERSION AS OF 1 WHERE k > 1")
      refreshMv(view)
      CdfWatermarkCatalog.get(spark, view, source) shouldBe Some(2L)
      assertMvCorrect(view, filtered)
    }
  }
}

class StateSyncBackedCreateSpec extends StateSyncLostCreateSpec("state-sync-backed-create") {
  it("drops only an unchanged backed CREATE after losing its publication and recreates it from current rows") {
    val source  = "default.sbc_source"
    val query   = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
    val view    = "sbc_lost"
    val changed = "sbc_changed"
    val stale   = "sbc_stale"
    def create(name: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    def drop(name: String): Unit = sql(s"DROP MATERIALIZED VIEW IF EXISTS default.$name").collect()
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,10),(2,30)")
    create("sbc_control")
    // A failed asynchronous backup leaves no in-process synchronous retry guard on the name we recreate.
    losePublication(create(view))
    val path    = mvDataLocation(view)
    val sync    = "sbc_sync"
    val failure = new java.io.IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try
      Seq(sync, changed, stale).foreach { name =>
        val error = intercept[Exception](create(name))
        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
        MvCatalog.lookup(spark, TableIdentifier(name)).get.usesBackingDataTable shouldBe true
      }
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)

    coldStart()
    Seq(view, sync, changed, stale).foreach { name =>
      MvCatalog.lookupReadOnly(spark, TableIdentifier(name)) shouldBe empty
      spark.catalog.tableExists(name) shouldBe true
    }
    sql(s"INSERT INTO $source VALUES (1,5),(3,40)")
    sql(s"ALTER VIEW $changed AS SELECT id,total FROM ${changed}__ivm_data WHERE id = 2")
    sql(s"ALTER TABLE ${stale}__ivm_data SET TBLPROPERTIES ('after.create'='true')")
    sql("CREATE VIEW sbc_foreign AS SELECT id,total FROM sbc_lost__ivm_data")
    sql("CREATE TABLE sbc_table USING DELTA AS SELECT 1 AS id")
    Seq("sbc_foreign", "sbc_table").foreach { name =>
      drop(name)
      spark.catalog.tableExists(name) shouldBe true
    }
    assertMvCorrect(changed, s"SELECT id,total FROM ${changed}__ivm_data WHERE id = 2")
    sql("DROP VIEW sbc_foreign")
    sql(
      "CREATE VIEW sbc_unproved TBLPROPERTIES ('_ivm_public_projection_v1'='true') AS SELECT id,total FROM sbc_lost__ivm_data"
    )
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $sync")
    spark.catalog.tableExists(sync) shouldBe false
    intercept[IllegalStateException](drop("sbc_unproved")).getMessage should include("ownership")
    spark.catalog.tableExists("sbc_unproved") shouldBe true
    sql("DROP VIEW sbc_unproved")
    Seq(changed, stale).foreach { name =>
      intercept[IllegalStateException](drop(name)).getMessage should include("ownership")
      spark.catalog.tableExists(name) shouldBe true
      spark.catalog.tableExists(s"${name}__ivm_data") shouldBe true
    }
    spark.sql(s"CREATE TABLE sbc_alias USING DELTA LOCATION '$path'")
    intercept[IllegalStateException](drop(view)).getMessage should include("ownership")
    spark.catalog.tableExists(view) shouldBe true
    sql("DROP TABLE sbc_alias")
    sql(s"DROP MATERIALIZED VIEW default.$view")
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
    create(view)
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $source VALUES (2,1),(3,2)")
    Seq(view, "sbc_control").foreach { name =>
      refreshMv(name)
      assertMvCorrect(name, query)
    }
  }

  it("keeps an unregistered wrapper over a managed parent until its exact CREATE reattaches the edge") {
    val source = "default.sbc_edge_source"
    val parent = "sbc_edge_parent"
    val child  = "sbc_edge_child"
    val body   = s"SELECT id, SUM(v) AS total FROM $parent GROUP BY id"
    val create = s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS $body"
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,20)")
    sql(s"CREATE MATERIALIZED VIEW $parent AS SELECT id, v FROM $source")
    losePublication(sql(create).collect())
    val path = mvDataLocation(child)
    val data = DeltaTableVersion.requireSnapshot(spark, path)
    coldStart()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(child)) shouldBe empty
    intercept[IllegalStateException](
      sql(s"DROP MATERIALIZED VIEW IF EXISTS $child").collect()
    ).getMessage should include(
      "ownership"
    )
    assertMvCorrect(child, body)
    sql(s"DROP VIEW $child")
    sql(create).collect()
    val reused = DeltaTableVersion.requireSnapshot(spark, path)
    (reused.metadata.id, reused.version) shouldBe ((data.metadata.id, data.version))
    assertMvCorrect(child, body)
    sql(s"DROP MATERIALIZED VIEW $child")
    sql(s"DROP MATERIALIZED VIEW $parent")
  }

  it("keeps a backed wrapper's generation through a raw DROP VIEW retry that also loses its publication") {
    val source = "default.sbr_source"
    val query  = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
    val view   = "sbr_lost"
    val data   = s"${view}__ivm_data"
    def create(body: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(2,30)")
    losePublication(create(query))
    val written = DeltaTableVersion.requireSnapshot(spark, mvDataLocation(view))
    val token   = written.metadata.configuration.get("_ivm_wrapper_generation_v1")
    val created = wrapper(view)
    token should not be empty
    created._2.get("_ivm_wrapper_generation_v1") shouldBe token

    coldStart()
    sql(s"INSERT INTO $source VALUES (1,5),(3,40)")
    sql(s"DROP VIEW $view")
    val filtered = s"SELECT id, SUM(v) AS total FROM $source WHERE v > 10 GROUP BY id"
    intercept[IllegalStateException](create(filtered)).getMessage should include("definition")
    spark.catalog.tableExists(view) shouldBe false
    losePublication(create(query))
    val reused = DeltaTableVersion.requireSnapshot(spark, mvDataLocation(view))
    (reused.metadata.id, reused.version) shouldBe ((written.metadata.id, written.version))
    wrapper(view) shouldBe created

    coldStart()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    wrapper(view) shouldBe created
    sql(s"CREATE VIEW sbr_foreign AS SELECT id, total FROM $data")
    sql("DROP MATERIALIZED VIEW IF EXISTS sbr_foreign")
    spark.catalog.tableExists("sbr_foreign") shouldBe true
    sql("DROP VIEW sbr_foreign")
    spark.sql(s"CREATE TABLE sbr_alias USING DELTA LOCATION '${reused.deltaLog.dataPath}'")
    intercept[IllegalStateException](sql(s"DROP MATERIALIZED VIEW $view").collect()).getMessage should include(
      "ownership"
    )
    sql("DROP TABLE sbr_alias")
    sql(s"DROP MATERIALIZED VIEW $view")
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(data) shouldBe false
    create(query)
    sql(s"INSERT INTO $source VALUES (2,1)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}

class StateSyncCreateBoundarySpec extends StateSyncLostCreateSpec("state-sync-create-boundary") {
  private def deltaId(path: Path): String = DeltaLog.forTable(spark, path).update().metadata.id
  private def removeStagedProof(path: Path): Unit = {
    val snapshot = DeltaLog.forTable(spark, path).update()
    val token    = snapshot.metadata.configuration("openivm.create.writeToken")
    val staged   = new Path(LakehouseRoots.workRoot(spark), f"_ivm/create-proofs/*/$token/${snapshot.version}%020d")
    val fs       = staged.getFileSystem(spark.sessionState.newHadoopConf())
    val markers  = fs.globStatus(staged)
    markers should have size 1
    fs.delete(markers.head.getPath, false) shouldBe true
  }

  // A published seed view gives the restart a snapshot. Each later CREATE loses its publication, and
  // removing what it had not reached yet leaves the objects a driver that stopped at that boundary would leave.
  it("reuses a backed CREATE's rows only after its proof and only for the same declaration") {
    val source = "default.scb_source"
    val query  = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
    val other  = s"SELECT id, SUM(v) AS total FROM $source WHERE v > 10 GROUP BY id"
    def create(view: String, body: String = query): Unit =
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,20),(2,30)")
    create("scb_seed")
    val views = Seq("scb_load", "scb_proof", "scb_named", "scb_view")
    views.foreach(view => losePublication(create(view)))
    val paths = views.map(view => view -> new Path(mvDataLocation(view))).toMap

    coldStart()
    remove(new Path(paths("scb_view"), "_openivm-wrapper-v1"))
    Seq("scb_named", "scb_proof", "scb_load").foreach { view =>
      remove(new Path(paths(view), "_openivm-wrapper-v1"))
      sql(s"DROP VIEW $view")
    }
    Seq("scb_proof", "scb_load").foreach(view => sql(s"DROP TABLE ${view}__ivm_data"))
    remove(new Path(paths("scb_load"), "_openivm-backed-create-v1"))
    remove(new Path(paths("scb_load"), "_openivm-streaming-children-v1"))
    removeStagedProof(paths("scb_load"))
    sql(s"INSERT INTO $source VALUES (2,5),(3,40)")

    val load = deltaId(paths("scb_load"))
    intercept[OpenIvmCreateNotAdoptedException](create("scb_load")).mismatch shouldBe "staged_proof"
    deltaId(paths("scb_load")) shouldBe load
    spark.catalog.tableExists("scb_load") shouldBe false
    // Another declaration builds fresh over the load: it never reached certification and nothing claims its path.
    create("scb_load", other)
    deltaId(paths("scb_load")) should not be load
    assertMvCorrect("scb_load", other)

    Seq("scb_proof", "scb_named").foreach { view =>
      intercept[IllegalStateException](create(view, other)).getMessage should include("definition")
      create(view)
      refreshMv(view)
      assertMvCorrect(view, query)
    }

    intercept[IllegalStateException](sql("DROP MATERIALIZED VIEW scb_view").collect()).getMessage should include(
      "DROP VIEW"
    )
    spark.catalog.tableExists("scb_view") shouldBe true
    sql("DROP VIEW scb_view")
    intercept[IllegalStateException](create("scb_view", other)).getMessage should include("definition")
    create("scb_view")
    refreshMv("scb_view")
    assertMvCorrect("scb_view", query)
  }

  it("reuses a direct CREATE's rows only after its proof and only for the same declaration") {
    val source = "default.scd_source"
    val query  = s"SELECT k FROM $source"
    val other  = s"SELECT k FROM $source WHERE k > 1"
    def create(view: String, body: String = query): Unit =
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    sql(s"CREATE TABLE $source (k INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1),(1),(2)")
    create("scd_seed")
    val views = Seq("scd_load", "scd_proof")
    views.foreach(view => losePublication(create(view)))
    val paths = views.map(view => view -> new Path(mvDataLocation(view))).toMap

    coldStart()
    views.foreach(view => sql(s"DROP TABLE $view"))
    remove(new Path(paths("scd_load"), "_openivm-direct-create-v1"))
    remove(new Path(paths("scd_load"), "_openivm-streaming-children-v1"))
    removeStagedProof(paths("scd_load"))
    sql(s"INSERT INTO $source VALUES (3),(3)")

    val load = deltaId(paths("scd_load"))
    intercept[OpenIvmCreateNotAdoptedException](create("scd_load")).mismatch shouldBe "staged_proof"
    deltaId(paths("scd_load")) shouldBe load
    // Another declaration builds fresh over the load: it never reached certification and nothing claims its path.
    create("scd_load", other)
    deltaId(paths("scd_load")) should not be load
    assertMvCorrect("scd_load", other)

    intercept[IllegalStateException](create("scd_proof", other)).getMessage should include("definition")
    create("scd_proof")
    refreshMv("scd_proof")
    assertMvCorrect("scd_proof", query)
  }
}

class StateSyncManagedRootCreateSpec extends StateSyncLostCreateSpec("state-sync-managed-root") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.openivm.managedTablesRoot" -> s"$warehouseDir/Tables")

  it("refuses to drop an unregistered wrapper it cannot prove instead of ignoring it") {
    val source = "default.smr_source"
    val query  = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
    val view   = "default.smr_lost"
    def create(): Unit =
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(2,30)")
    sql(s"CREATE MATERIALIZED VIEW default.smr_seed AS $query").collect()
    losePublication(create())

    coldStart()
    MvCatalog.lookupReadOnly(spark, TableIdentifier("smr_lost", Some("default"))) shouldBe empty
    Seq("", "IF EXISTS ").foreach { clause =>
      intercept[IllegalStateException](sql(s"DROP MATERIALIZED VIEW $clause$view").collect()).getMessage should
        include("DROP VIEW")
      spark.catalog.tableExists(view) shouldBe true
    }
    sql(s"DROP VIEW $view")
    sql(s"INSERT INTO $source VALUES (1,5),(3,40)")
    create()
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
