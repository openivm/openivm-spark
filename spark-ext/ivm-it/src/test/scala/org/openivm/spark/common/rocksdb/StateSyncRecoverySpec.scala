package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.RawLocalFileSystem
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.{Seconds, Span}

import java.io.{File, IOException}
import java.net.URI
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

  private def expectFailure(error: IOException)(statement: => Unit): Unit = {
    val failure = intercept[Exception](statement)
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
  }

  private def failBeforeCommit(error: IOException)(statement: => Unit): Unit = {
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw error)
    try statement
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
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
}
