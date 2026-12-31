package org.openivm.spark.common.rocksdb

import org.openivm.spark.commands.CommandConcurrencyInjection
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  FeatureGate,
  MvCatalog,
  OpenIvmStatePaths,
  RefreshProfileCatalog,
  RefreshProfileRow
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.Files
import java.sql.Timestamp
import java.util.UUID
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

class StateSyncReadAdmissionSpec extends IvmParitySpecBase("state-sync-read-admission") with CdfMode {
  private val tag      = UUID.randomUUID().toString.take(8)
  private val state    = new File(s"target/read-admission-state-$tag").getAbsoluteFile
  private val remote   = new File(s"target/read-admission-remote-$tag").getAbsoluteFile
  private val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> state.getPath,
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
  }

  override def afterAll(): Unit =
    try OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    finally {
      super.afterAll()
      deleteDir(state)
      deleteDir(remote)
    }

  private def create(prefix: String): Unit =
    Seq("slow", "fast").foreach { side =>
      sql(s"CREATE TABLE ${prefix}_${side}_src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${prefix}_${side}_src VALUES (1, 10)")
      sql(s"CREATE MATERIALIZED VIEW ${prefix}_$side AS SELECT id, v FROM ${prefix}_${side}_src")
      sql(s"INSERT INTO ${prefix}_${side}_src VALUES (2, 20)")
    }

  private def diagnostic(prefix: String): Unit =
    RefreshProfileCatalog.record(
      spark,
      Seq(RefreshProfileRow(prefix, prefix, new Timestamp(System.currentTimeMillis()), 0, "admission", 0L, "probe"))
    )

  private def exercise(prefix: String, durable: Boolean, fastMode: String = "changed")(beforePause: => Unit): Unit = {
    create(prefix)
    if (fastMode != "changed") {
      refreshMv(s"${prefix}_fast")
      if (fastMode == "net_zero") {
        sql(s"INSERT INTO ${prefix}_fast_src VALUES (3, 30)")
        sql(s"DELETE FROM ${prefix}_fast_src WHERE id = 3")
      }
    }
    receipts.clear()
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val fastFinished                  = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    var slow                          = Option.empty[Future[Unit]]
    var fast                          = Option.empty[Future[Unit]]
    try {
      CommandConcurrencyInjection.withBeforeRefreshApply {
        if (spark.sparkContext.getLocalProperty("read-admission-slow") == prefix) {
          beforePause
          parked.countDown()
          require(release.await(90, TimeUnit.SECONDS), "admission test was not released")
        }
      } {
        slow = Some(Future {
          spark.sparkContext.setLocalProperty("read-admission-slow", prefix)
          try { refreshMv(s"${prefix}_slow"); () }
          finally spark.sparkContext.setLocalProperty("read-admission-slow", null)
        })
        try {
          parked.await(30, TimeUnit.SECONDS) shouldBe true
          fast = Some(Future {
            refreshMv(s"${prefix}_fast")
            fastFinished.countDown()
          })
          if (durable) {
            val deadline = System.nanoTime() + 30.seconds.toNanos
            while (
              !OpenIvmStateBarrier.captureQueuedForTesting(OpenIvmStatePaths.openIvmRoot(spark)) &&
              !fast.get.isCompleted && System.nanoTime() < deadline
            ) Thread.sleep(10L)
            OpenIvmStateBarrier.captureQueuedForTesting(OpenIvmStatePaths.openIvmRoot(spark)) shouldBe true
            fastFinished.getCount shouldBe 1L
          } else {
            fastFinished.await(30, TimeUnit.SECONDS) shouldBe true
            slow.get.isCompleted shouldBe false
            receipts.asScala.exists(_.acknowledged) shouldBe true
          }
        } finally {
          release.countDown()
          (slow.toSeq ++ fast.toSeq).foreach(Await.result(_, 90.seconds))
        }
      }
    } finally {
      release.countDown()
      pool.shutdown()
    }
    Seq("slow", "fast").foreach(side => assertMvCorrect(s"${prefix}_$side", s"SELECT id, v FROM ${prefix}_${side}_src"))
    receipts.asScala.foreach { receipt =>
      receipt.acknowledged shouldBe true
      (receipt.reused || receipt.coverageProven) shouldBe true
      receipt.capturedMutationGeneration.foreach(_ should be >= receipt.requestedMutationGeneration)
    }
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    OpenIvmStateSync.maybeRestore(spark)
    if (durable)
      Files.readAllBytes(OpenIvmStatePaths.openIvmRoot(spark).resolve("admission-durable")).toSeq shouldBe Seq[Byte](1)
    Seq("slow", "fast").foreach(side => assertMvCorrect(s"${prefix}_$side", s"SELECT id, v FROM ${prefix}_${side}_src"))
  }

  it("publishes a completed refresh while another refresh is paused after a read-only barrier scope") {
    exercise("ssra_read", durable = false) {
      OpenIvmStateBarrier.withMutation(spark, writer = false) {
        Files.exists(OpenIvmStatePaths.openIvmRoot(spark)) shouldBe true
      }
    }
  }

  it("publishes a completed refresh while another refresh is paused after a diagnostic-only write") {
    exercise("ssra_profile", durable = false)(diagnostic("ssra_profile"))
  }

  it("still waits for the complete mutation after a durable write followed by a diagnostic write") {
    exercise("ssra_dirty", durable = true) {
      OpenIvmStateBarrier.withMutation(spark) {
        Files.write(OpenIvmStatePaths.openIvmRoot(spark).resolve("admission-durable"), Array[Byte](1))
        ()
      }
      diagnostic("ssra_dirty")
    }
  }

  Seq("changed", "noop", "net_zero").foreach { mode =>
    it(s"acknowledges $mode refreshes while an unrelated refresh has written its watermark shard") {
      val prefix     = s"ssra_cut_$mode"
      var registered = ""
      exercise(prefix, durable = false, fastMode = mode) {
        val name = MvCatalog.lookup(spark, TableIdentifier(s"${prefix}_slow")).get.name
        registered = name.database.fold(name.identifier)(db => s"$db.${name.identifier}")
        CdfWatermarkCatalog.put(spark, registered, "cut_probe", 91L)
      }
      CdfWatermarkCatalog.get(spark, registered, "cut_probe") shouldBe Some(91L)
    }
  }
}
