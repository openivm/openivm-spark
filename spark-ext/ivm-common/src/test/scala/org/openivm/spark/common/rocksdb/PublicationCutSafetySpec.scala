package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}

import java.io.IOException
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

abstract class PublicationCutSafetyScenarios(incremental: Boolean) extends IncrementalStateSyncFixtures {
  private def exercise(
      shared: Boolean = false,
      dependency: Boolean = false,
      newStore: Boolean = false,
      enabled: Boolean = true,
      baseline: Boolean = true,
      interruptWait: Boolean = false,
      failure: Option[String] = None
  ): Unit = {
    val remote = newDir("cut-safety")
    val spark = newSpark(
      remote,
      FeatureGate.StateSyncIncrementalEnabledKey -> incremental.toString,
      FeatureGate.StateSyncCheckpointEnabledKey  -> "true",
      OpenIvmStateBarrier.PublicationCutsKey     -> enabled.toString
    )
    val root      = OpenIvmStatePaths.openIvmRoot(spark)
    val slowStore = if (newStore) "new" else "a"
    write(spark, "a", Map("value" -> "old"))
    write(spark, "b", Map("value" -> "old"))
    if (baseline) OpenIvmStateSync.backupNow(spark)
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val slow = Future {
      OpenIvmStateBarrier.withMeasuredMutation(spark)((_, _, _, _, _, _) => ()) {
        write(spark, slowStore, Map("value" -> "inflight"))
        parked.countDown()
        require(release.await(60, TimeUnit.SECONDS), "writer was not released")
      }
    }
    try {
      parked.await(20, TimeUnit.SECONDS) shouldBe true
      OpenIvmStateBarrier.withMeasuredMutation(spark)((_, _, _, _, _, _) => ()) {
        if (dependency) read(spark, root, slowStore)("value") shouldBe "inflight"
        write(spark, if (shared) slowStore else "b", Map("value" -> "fast"))
      }
      val injected = new IOException("injected publication failure")
      failure.foreach {
        case "capture"      => OpenIvmStateSync.setBeforeCaptureHookForTesting(() => throw injected)
        case "pack"         => OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(_ => throw injected)
        case "upload"       => OpenIvmStateSync.setCopyLocalFileHookForTesting((_, _, _) => throw injected)
        case "commit"       => OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw injected)
        case "after_commit" => OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(() => throw injected)
        case other          => fail(s"unknown failure phase $other")
      }
      if (failure.nonEmpty) {
        intercept[IOException](OpenIvmStateSync.backupNow(spark)) shouldBe injected
        OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
        OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(null)
        OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
        OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
        OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(null)
        val restored = restoreInto(spark)
        read(spark, restored, "a") shouldBe Map("value" -> "old")
        read(spark, restored, "b") shouldBe Map("value" -> (if (failure.contains("after_commit")) "fast" else "old"))
      }
      val publishingThread = new AtomicReference[Thread]()
      val publish = Future {
        publishingThread.set(Thread.currentThread())
        try OpenIvmStateSync.backupNow(spark)
        catch { case error: InterruptedException => throw new IOException("publication interrupted", error) }
      }
      try {
        if (shared || dependency || !enabled || !baseline) {
          val deadline = System.nanoTime() + 10.seconds.toNanos
          while (
            !OpenIvmStateBarrier.captureQueuedForTesting(root) && !publish.isCompleted &&
            System.nanoTime() < deadline
          ) Thread.sleep(10L)
          OpenIvmStateBarrier.captureQueuedForTesting(root) shouldBe true
          publish.isCompleted shouldBe false
          if (interruptWait)
            OpenIvmStateBarrier.withMutation(spark) {
              publishingThread.get().interrupt()
              intercept[IOException](Await.result(publish, 5.seconds)).getCause shouldBe a[InterruptedException]
            }
        } else {
          Await.result(publish, 20.seconds)
          slow.isCompleted shouldBe false
          val restored = restoreInto(spark)
          read(spark, restored, "b") shouldBe Map("value" -> "fast")
          read(spark, restored, slowStore) shouldBe (if (newStore) Map.empty else Map("value" -> "old"))
        }
      } finally {
        release.countDown()
        Await.result(slow, 30.seconds)
        if (interruptWait)
          intercept[IOException](Await.result(publish, 30.seconds)).getCause shouldBe a[InterruptedException]
        else Await.result(publish, 30.seconds)
      }
    } finally {
      release.countDown()
      pool.shutdown()
    }
  }

  it("waits rather than exclude an active shard also changed by completed work") { exercise(shared = true) }
  it("waits when completed work read an active shard before writing a different shard") { exercise(dependency = true) }
  it("omits a newly created in-flight shard from the committed cut") { exercise(newStore = true) }
  it("retains the whole-mutation barrier when publication cuts are disabled") { exercise(enabled = false) }
  it("waits when no committed baseline exists") { exercise(baseline = false) }
  it("interrupts a waiting cut without reacquiring a root held by another mutation") {
    exercise(baseline = false, interruptWait = true)
  }
  Seq("capture", "pack", "upload", "commit", "after_commit").foreach { phase =>
    it(s"retains a coherent committed cut after a failure at $phase") { exercise(failure = Some(phase)) }
  }
}

class PublicationCutSafetyV2Spec extends PublicationCutSafetyScenarios(false)
class PublicationCutSafetyV3Spec extends PublicationCutSafetyScenarios(true)
