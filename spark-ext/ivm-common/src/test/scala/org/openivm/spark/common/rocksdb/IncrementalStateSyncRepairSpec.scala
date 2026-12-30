package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, FilterFileSystem, Path => HadoopPath}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog, RefreshProfileRow}

import java.io.{DataInputStream, File, IOException}
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import scala.jdk.CollectionConverters._

/** A V3 publication acknowledges nothing, and carries nothing, from a generation it knows cannot restore. */
class IncrementalStateSyncRepairSpec extends IncrementalStateSyncFixtures {

  private def objectFile(remote: File, name: String): java.nio.file.Path =
    control(remote).toPath.resolve("objects-v3").resolve(name)

  private def copyTree(from: File, to: File): Unit = {
    val files = Files.walk(from.toPath)
    try
      files.iterator().asScala.foreach { path =>
        val target = to.toPath.resolve(from.toPath.relativize(path))
        if (Files.isDirectory(path)) Files.createDirectories(target) else Files.copy(path, target)
      }
    finally files.close()
  }

  private def restores(spark: org.apache.spark.sql.SparkSession, a: Map[String, String]): Unit = {
    val restored = restoreInto(spark)
    read(spark, restored, "a") shouldBe a
    read(spark, restored, "b") shouldBe rows("b", 1)
  }

  private def topPage(remote: File, generation: String): String = {
    val manifest = control(remote).toPath
      .resolve("snapshots")
      .resolve(generation)
      .resolve(OpenIvmIncrementalSnapshot.ManifestName)
    val in = new DataInputStream(Files.newInputStream(manifest))
    try {
      in.readFully(new Array[Byte](OpenIvmIncrementalSnapshot.RootBytes - OpenIvmSnapshotObjects.RefBytes))
      OpenIvmSnapshotObjects.readRef(in).name
    } finally in.close()
  }

  describe("a V3 publication") {
    it("retries idle evidence at session end after an untrusted commit and a failed repair") {
      val remote = newDir("remote")
      val spark = newSpark(
        remote,
        FeatureGate.StateSyncCheckpointEnabledKey     -> "true",
        FeatureGate.StateSyncConfirmedReuseEnabledKey -> "true",
        FeatureGate.ProfileRefreshKey                 -> "true",
        FeatureGate.StateSyncEvidenceTailDelayKey     -> "800ms"
      )
      val start = System.currentTimeMillis()
      val clock = new java.util.concurrent.atomic.AtomicLong(start)
      OpenIvmStateSync.setCollectionClockForTesting(() => clock.get())
      val view = "default.repair"
      def record(id: String): Unit =
        RefreshProfileCatalog.record(
          spark,
          Seq(
            RefreshProfileRow(
              id,
              view,
              new java.sql.Timestamp(start),
              0,
              RefreshProfileCatalog.EvidenceStep,
              1L,
              s"""{"view":"$view"}"""
            )
          )
        )
      val expected = rows("a", 1)
      write(spark, "a", expected)
      record("initial")
      OpenIvmStateSync.backupForCommand(spark)
      val first    = commits(remote).last
      val original = referenced(remote, first)
      val failed   = new CountDownLatch(1)
      val damaged  = new AtomicReference[String]()
      OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(() => {
        val generation = commits(remote).last
        val page       = topPage(remote, generation)
        if (!original.contains(page)) {
          Files.delete(objectFile(remote, page))
          damaged.set(generation)
        }
      })
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
        if (damaged.get() != null) {
          failed.countDown()
          throw new IOException("injected full repair failure")
        }
      )
      try {
        record("latest")
        OpenIvmStateSync.backupForCommand(spark)
        commits(remote).last shouldBe first
        clock.addAndGet(3600000L)
        failed.await(30, TimeUnit.SECONDS) shouldBe true
        original.diff(stored(remote)) shouldBe empty
        commits(remote).last shouldBe damaged.get()
      } finally {
        OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(null)
        OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      }
      OpenIvmStateSync.drainAtSessionEnd(Some(spark.sparkContext.applicationId), 10000L) shouldBe true
      newApplication(spark)
      commits(remote).last should not be damaged.get()
      read(spark, OpenIvmStateBarrier.root(spark), "a") shouldBe expected
      RefreshProfileCatalog.latestEvidence(spark, view).map(_.refreshId) shouldBe Some("latest")
    }

    it("publishes a complete generation before it returns once the whole object directory is gone") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      newApplication(spark)
      deleteRecursively(new File(control(remote), "objects-v3"))
      OpenIvmStateSync.backupNow(spark)
      referenced(remote, commits(remote).last).diff(stored(remote)) shouldBe empty
      restores(spark, rows("a", 1))
    }

    it("uploads afresh an object found with another length, instead of failing every publication") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val damaged = referenced(remote, commits(remote).last).maxBy(name => Files.size(objectFile(remote, name)))
      val digest  = damaged.substring(damaged.lastIndexOf('/') + 1)
      val bytes   = Files.readAllBytes(objectFile(remote, damaged))
      newApplication(spark)
      Files.write(objectFile(remote, damaged), bytes.take(bytes.length / 2))
      OpenIvmStateSync.backupNow(spark)
      // The new generation holds those bytes under its own namespace; the damaged object waits for collection.
      val latest = referenced(remote, commits(remote).last)
      latest should not contain damaged
      latest.exists(_.endsWith("/" + digest)) shouldBe true
      latest.diff(stored(remote)) shouldBe empty
      restores(spark, rows("a", 1))
      write(spark, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(spark)
      restores(spark, rows("a", 2))
    }

    it("carries nothing from a generation the destination no longer commits") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncCheckpointEnabledKey -> "true")
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val first = newDir("first")
      copyTree(remote, first)
      write(spark, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(spark)
      // The destination goes back to its first generation while this application still holds the second.
      deleteRecursively(remote)
      copyTree(first, remote)
      OpenIvmStateSync.backupNow(spark)
      referenced(remote, commits(remote).last).diff(stored(remote)) shouldBe empty
      restores(spark, rows("a", 2))
    }

    Seq("page", "block").foreach { kind =>
      it(s"expires cached coverage at the listing deadline and repairs a missing $kind without a write") {
        val remote = newDir("remote")
        val spark  = newSpark(remote, FeatureGate.StateSyncCheckpointEnabledKey -> "true")
        val start  = System.currentTimeMillis()
        var now    = start
        OpenIvmStateSync.setCollectionClockForTesting(() => now)
        Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
        OpenIvmStateSync.backupNow(spark)
        val generation = commits(remote).last
        val page       = topPage(remote, generation)
        val data       = referenced(remote, generation) - page
        val block      = data.maxBy(name => Files.size(objectFile(remote, name)))
        Files.size(objectFile(remote, block)) should be > 8192L
        now = start + 3599999L
        OpenIvmStateSync.backupNow(spark)
        commits(remote).last shouldBe generation
        Files.delete(objectFile(remote, if (kind == "page") page else block))
        now += 1L
        OpenIvmStateSync.backupNow(spark)
        commits(remote).last should not be generation
        restores(spark, rows("a", 1))
      }
    }

    it("recaptures without retaining a confirmed inventory when reuse is disabled") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncConfirmedReuseEnabledKey -> "false")
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val initial = referenced(remote, commits(remote).last)
      OpenIvmStateSync.backupNow(spark)
      referenced(remote, commits(remote).last).intersect(initial) shouldBe empty
      restores(spark, rows("a", 1))
    }

    it("acknowledges each request only with a generation that restores, with checkpoint acknowledgments on") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncCheckpointEnabledKey -> "true")
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val lost = referenced(remote, commits(remote).last).toSeq.min
      newApplication(spark)
      val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Files.delete(objectFile(remote, lost))
      (1 to 3).foreach { _ =>
        OpenIvmStateSync.backupNow(spark)
        restores(spark, rows("a", 1))
      }
      val acknowledged = receipts.asScala.filter(_.acknowledged).flatMap(_.publicationGeneration)
      acknowledged should have size 3
      acknowledged.foreach(generation => referenced(remote, generation).diff(stored(remote)) shouldBe empty)
    }
  }

  describe("V3 collection") {
    it("waits for every delete it started before it returns, even when another fails") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      // Unreferenced objects of an abandoned publication, long past their grace. Deletes go in name order, so the one
      // that stalls goes last.
      val abandoned = f"${System.currentTimeMillis()}%019d-${java.util.UUID.randomUUID()}"
      val names     = (0 until 4).map(i => s"$abandoned/" + f"$i%02x" * 32)
      names.foreach { name =>
        Files.createDirectories(objectFile(remote, name).getParent)
        Files.write(objectFile(remote, name), Array[Byte](1, 2, 3))
      }
      OpenIvmStateSync.setCollectionClockForTesting(() => System.currentTimeMillis() + 24L * 60L * 60L * 1000L)
      val sent    = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val stalled = names.last.split('/')(1)
      val fs = new FilterFileSystem(FileSystem.getLocal(new org.apache.hadoop.conf.Configuration())) {
        override def delete(path: HadoopPath, recursive: Boolean): Boolean =
          if (path.getName == stalled) {
            sent.countDown()
            // Like a storage call already sent, it lands whatever its caller does meanwhile.
            var waiting = true
            while (waiting)
              try { release.await(); waiting = false }
              catch { case _: InterruptedException => () }
            super.delete(path, recursive)
          } else {
            sent.await()
            throw new IOException("injected delete failure")
          }
      }
      val result = new AtomicReference[OpenIvmStateSync.PruneResult]()
      val pruning = new Thread(() =>
        result.set(
          OpenIvmStateSync.pruneGenerations(
            fs,
            new HadoopPath(control(remote).toURI),
            10,
            None,
            0L,
            deleteObjects = true
          )
        )
      )
      pruning.start()
      sent.await(30L, TimeUnit.SECONDS) shouldBe true
      pruning.join(2000L)
      pruning.isAlive shouldBe true
      release.countDown()
      pruning.join(30000L)
      pruning.isAlive shouldBe false
      result.get.failure should not be empty
      Files.exists(objectFile(remote, names.last)) shouldBe false
    }
  }
}
