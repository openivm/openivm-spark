package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.{Seconds, Span}

import java.io.{File, IOException}
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

/** Asynchronous state sync never leaves a successful command unpublished on a quiet driver or across a normal
  * `spark.stop()`, so a fresh driver restores it.
  */
class AsyncPublicationDurabilitySpec extends IvmParitySpecBase("async-publication-durability") with InterceptMode {
  private def remote: File = new File(warehouseDir, "state-sync-remote")
  // Literal key: the spec also runs against builds that predate the retry settings.
  private val RetryBackoffKey = "spark.openivm.stateSync.async.retry.backoff"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "true",
    RetryBackoffKey                      -> "200ms"
  )

  private def commits(): Long = {
    val dir = remote.toPath.resolve(".openivm-state-sync").resolve("commits")
    if (!Files.isDirectory(dir)) 0L
    else {
      val files = Files.list(dir)
      try files.filter(_.getFileName.toString.endsWith(".commit")).count()
      finally files.close()
    }
  }

  private def awaitIdle(): Unit =
    eventually(timeout(Span(30, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }

  private def failFirstCommit(attempts: AtomicInteger): Unit =
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
      if (attempts.incrementAndGet() == 1) throw new IOException("injected storage outage")
    )

  private def setup(prefix: String): (String, Long) = {
    if (spark == null) startSpark(extraSparkConf)
    val source = s"default.${prefix}_src"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT id FROM VALUES (1), (2), (2) AS t(id)")
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_v1 AS SELECT id FROM $source")
    awaitIdle()
    (source, commits())
  }

  private def sourcePath(source: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(source))
      .location
      .toString

  /** After the driver stopped, start a fresh one on an empty local root; it restores the published state. */
  private def startFromRemote(): Unit = {
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf)
  }

  /** The restarted driver's in-memory catalog has no tables, so compare the restored view by location. */
  private def assertRestored(view: String, sourceLocation: String, projection: String): Unit = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view))
    withClue(s"$view restored from the remote state: ")(meta should not be empty)
    val actual   = spark.read.format("delta").load(meta.get.location).select("id")
    val expected = spark.read.format("delta").load(sourceLocation).selectExpr(s"$projection AS id")
    (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))
  }

  it("publishes a failed asynchronous pass without a later command") {
    val (source, published) = setup("apd_quiet")
    val attempts            = new AtomicInteger()
    failFirstCommit(attempts)
    try {
      sql(s"CREATE MATERIALIZED VIEW apd_quiet_v2 AS SELECT id * 10 AS id FROM $source")
      eventually(timeout(Span(30, Seconds))) {
        attempts.get() should be >= 2
        OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
      }
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    commits() shouldBe published + 1L
    val location = sourcePath(source)
    stopSpark()
    startFromRemote()
    assertRestored("apd_quiet_v2", location, "id * 10")
  }

  it("publishes a failed asynchronous pass before spark.stop() returns") {
    val (source, published) = setup("apd_failed")
    val location            = sourcePath(source)
    val attempts            = new AtomicInteger()
    spark.conf.set(RetryBackoffKey, "1h")
    failFirstCommit(attempts)
    try {
      sql(s"CREATE MATERIALIZED VIEW apd_failed_v2 AS SELECT id + 1 AS id FROM $source")
      eventually(timeout(Span(30, Seconds)))(attempts.get() shouldBe 1)
      stopSpark()
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    attempts.get() shouldBe 2
    commits() shouldBe published + 1L
    startFromRemote()
    assertRestored("apd_failed_v2", location, "id + 1")
  }

  it("waits for an in-flight pass before spark.stop() returns") {
    val (source, published) = setup("apd_slow")
    val location            = sourcePath(source)
    val committing          = new CountDownLatch(1)
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
      committing.countDown()
      Thread.sleep(3000L)
    }
    try {
      sql(s"CREATE MATERIALIZED VIEW apd_slow_v2 AS SELECT id - 1 AS id FROM $source")
      committing.await(30, TimeUnit.SECONDS) shouldBe true
      stopSpark()
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    commits() shouldBe published + 1L
    startFromRemote()
    assertRestored("apd_slow_v2", location, "id - 1")
  }
}
