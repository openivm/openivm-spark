package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.util.UUID
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

abstract class StateSyncPublicationCutScenarios(incremental: Boolean)
    extends IvmParitySpecBase(s"state-sync-publication-cut-$incremental")
    with CdfMode {
  private val tag           = UUID.randomUUID().toString.take(8)
  private val state         = new File(s"target/publication-cut-state-$tag").getAbsoluteFile
  private val restoredState = new File(s"target/publication-cut-restored-state-$tag").getAbsoluteFile
  private val remote        = new File(s"target/publication-cut-remote-$tag").getAbsoluteFile
  private val receipts      = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> incremental.toString,
    FeatureGate.StatePathKey                   -> state.getPath,
    FeatureGate.ProfileRefreshKey              -> "true"
  )

  override def afterAll(): Unit =
    try {
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
      super.afterAll()
    } finally {
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      deleteDir(state)
      deleteDir(restoredState)
      deleteDir(remote)
    }

  private def exercise(step: Int, crash: Boolean, metadataChange: Boolean = false): Unit = {
    val prefix = s"sspc_${if (incremental) "v3" else "v2"}_${step}_${if (crash) "crash" else "commit"}_$metadataChange"
    val names = Seq("a", "b", "fast").map { suffix =>
      val name = s"${prefix}_$suffix"
      sql(s"CREATE TABLE ${name}_src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${name}_src VALUES (1, 10)")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id, v FROM ${name}_src")
      val registered = MvCatalog.lookup(spark, TableIdentifier(name)).get.name
      registered.database.fold(registered.identifier)(db => s"$db.${registered.identifier}")
    }
    names.take(2).foreach(name => CdfWatermarkCatalog.put(spark, name, "cut_probe", 7L))
    OpenIvmStateSync.backupNow(spark)
    sql(s"INSERT INTO ${prefix}_fast_src VALUES (2, 20)")
    receipts.clear()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val failure                       = new IllegalStateException("simulated writer crash")
    val slow = Future {
      OpenIvmStateBarrier.withMeasuredMutation(spark)((_, _, _, _, _, _) => ()) {
        names.take(step).foreach(name => CdfWatermarkCatalog.put(spark, name, "cut_probe", 91L))
        if (metadataChange) {
          val meta = MvCatalog.lookup(spark, TableIdentifier(s"${prefix}_a")).get
          MvCatalog.updateProperties(spark, meta.name, meta.properties.updated("cut_probe", "changed"))
        }
        parked.countDown()
        require(release.await(60, TimeUnit.SECONDS), "cut writer was not released")
        if (crash) throw failure
      }
      OpenIvmStateSync.backupNow(spark)
    }
    try {
      parked.await(30, TimeUnit.SECONDS) shouldBe true
      val fast = Future { refreshMv(s"${prefix}_fast") }
      try {
        if (metadataChange) {
          val deadline = System.nanoTime() + 30.seconds.toNanos
          val root     = org.openivm.spark.common.OpenIvmStatePaths.openIvmRoot(spark)
          while (
            !OpenIvmStateBarrier.captureQueuedForTesting(root) && !fast.isCompleted &&
            System.nanoTime() < deadline
          ) Thread.sleep(10L)
          OpenIvmStateBarrier.captureQueuedForTesting(root) shouldBe true
          fast.isCompleted shouldBe false
          receipts.asScala.exists(_.acknowledged) shouldBe false
        } else {
          Await.result(fast, 30.seconds)
          slow.isCompleted shouldBe false
          receipts.asScala.exists(r => r.acknowledged && r.coverageProven) shouldBe true
        }
      } finally {
        release.countDown()
        if (crash) intercept[IllegalStateException](Await.result(slow, 60.seconds)) shouldBe failure
        else Await.result(slow, 60.seconds)
        Await.result(fast, 60.seconds)
      }
    } finally {
      release.countDown()
      pool.shutdown()
    }
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    names.take(2).foreach { name =>
      CdfWatermarkCatalog.get(spark, name, "cut_probe") shouldBe Some(if (crash) 7L else 91L)
    }
    Seq("a", "b", "fast").foreach { suffix =>
      assertMvCorrect(s"${prefix}_$suffix", s"SELECT id, v FROM ${prefix}_${suffix}_src")
    }
  }

  private def exerciseRestoredFirstPublication(): Unit = {
    val prefix = s"sspc_${if (incremental) "v3" else "v2"}_restored_${UUID.randomUUID().toString.take(8)}"
    val names = Seq("slow", "fast").map { suffix =>
      val name = s"${prefix}_$suffix"
      sql(s"CREATE TABLE ${name}_src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${name}_src VALUES (1, 10)")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id, v FROM ${name}_src")
      val registered = MvCatalog.lookup(spark, TableIdentifier(name)).get.name
      registered.database.fold(registered.identifier)(db => s"$db.${registered.identifier}")
    }
    names.foreach(name => CdfWatermarkCatalog.put(spark, name, "cut_probe", 7L))
    OpenIvmStateSync.backupNow(spark)

    restartSpark(extraSparkConf.updated(FeatureGate.StatePathKey, restoredState.getPath))
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(restoredState)
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    names.foreach(name => CdfWatermarkCatalog.get(spark, name, "cut_probe") shouldBe Some(7L))

    receipts.clear()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val slow = Future {
      OpenIvmStateBarrier.withMeasuredMutation(spark)((_, _, _, _, _, _) => ()) {
        CdfWatermarkCatalog.put(spark, names.head, "cut_probe", 91L)
        parked.countDown()
        require(release.await(60, TimeUnit.SECONDS), "restored-cut writer was not released")
      }
    }
    try {
      parked.await(30, TimeUnit.SECONDS) shouldBe true
      val fast = Future { OpenIvmStateSync.backupNow(spark) }
      try {
        Await.result(fast, 30.seconds)
        slow.isCompleted shouldBe false
        receipts.asScala.exists(r => r.acknowledged && r.coverageProven) shouldBe true
      } finally {
        release.countDown()
        Await.result(slow, 60.seconds)
        Await.result(fast, 60.seconds)
      }
      CdfWatermarkCatalog.get(spark, names.head, "cut_probe") shouldBe Some(91L)
      OpenIvmStateSync.backupNow(spark)
    } finally {
      release.countDown()
      Await.ready(slow, 60.seconds)
      pool.shutdown()
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    }

    restartSpark(extraSparkConf.updated(FeatureGate.StatePathKey, restoredState.getPath))
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(restoredState)
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    CdfWatermarkCatalog.get(spark, names.head, "cut_probe") shouldBe Some(91L)
    CdfWatermarkCatalog.get(spark, names.last, "cut_probe") shouldBe Some(7L)
  }

  private val format = if (incremental) "V3" else "V2"
  (0 to 2).foreach { step =>
    it(s"$format restores one coherent cut after a writer crashes at multi-shard step $step") {
      exercise(step, crash = true)
    }
  }
  it(s"$format publishes unrelated work before a multi-shard writer and later covers all its shards") {
    exercise(2, crash = false)
  }
  it(s"$format waits when a catalog projection read by the fast command differs from the committed cut") {
    exercise(2, crash = false, metadataChange = true)
  }
  it(s"$format installs a restored committed cut before its first synchronous publication") {
    exerciseRestoredFirstPublication()
  }
}

class StateSyncPublicationCutV2Spec extends StateSyncPublicationCutScenarios(false)
class StateSyncPublicationCutV3Spec extends StateSyncPublicationCutScenarios(true)
