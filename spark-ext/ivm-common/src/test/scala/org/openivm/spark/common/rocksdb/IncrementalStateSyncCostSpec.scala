package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}

import java.io.File
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/** What a V3 publication costs: it reads, checks and uploads only what changed, and its objects are collected. */
class IncrementalStateSyncCostSpec extends IncrementalStateSyncFixtures {
  describe("V3 publication cost") {
    it("automatically publishes V3 when a requested V2 capture exceeds its byte limit") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      write(spark, "a", rows("a", 1))
      OpenIvmSnapshotArchive.setV2LimitsForTesting(Some(1L), None)
      OpenIvmStateSync.backupNow(spark)

      val commit = new File(new File(control(remote), "commits"), s"${commits(remote).last}.commit")
      new String(java.nio.file.Files.readAllBytes(commit.toPath), "UTF-8")
        .startsWith("OPENIVM_STATE_SNAPSHOT_V3\n") shouldBe true
      read(spark, restoreInto(spark), "a") shouldBe rows("a", 1)
    }

    it("resets V2 test limits before a sibling SparkSession publishes") {
      val remote = newDir("reset")
      val spark  = newSpark(remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      OpenIvmSnapshotArchive.setV2LimitsForTesting(Some(1L), Some(2))
      OpenIvmStateSync.resetForTesting()

      val sibling = spark.newSession()
      OpenIvmSnapshotArchive.v2MaxBytes shouldBe OpenIvmSnapshotArchive.MaxBytes
      OpenIvmSnapshotArchive.v2MaxEntries shouldBe OpenIvmSnapshotArchive.MaxEntries
      write(sibling, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(sibling)

      val commit = new File(new File(control(remote), "commits"), s"${commits(remote).last}.commit")
      new String(java.nio.file.Files.readAllBytes(commit.toPath), "UTF-8")
        .startsWith("OPENIVM_STATE_SNAPSHOT_V2\n") shouldBe true
      read(sibling, restoreInto(sibling), "a") shouldBe rows("a", 1)
    }

    it("reuses unchanged closed stores across V2 publications") {
      val remote = newDir("v2-closed")
      val spark  = newSpark(remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      Seq("idle", "changed").foreach(store => write(spark, store, rows(store, 1)))
      val root                        = OpenIvmStatePaths.openIvmRoot(spark)
      def path(store: String): String = storePath(root, store)
      Seq("idle", "changed").foreach(store => OpenIvmRocksDBRegistry.close(path(store)))
      OpenIvmStateSync.backupNow(spark)

      def stateFiles(store: String): Set[String] = {
        val storeRoot = java.nio.file.Paths.get(path(store))
        val files     = java.nio.file.Files.walk(storeRoot)
        try
          files
            .iterator()
            .asScala
            .filter { file =>
              val name = file.getFileName.toString
              java.nio.file.Files.isRegularFile(file) &&
              !name.endsWith(".crc") && name != "LOCK" && name != "LOG" &&
              !name.startsWith("LOG.old.") && !name.startsWith("OPTIONS-") && !name.endsWith(".dbtmp")
            }
            .map { file =>
              val attrs = java.nio.file.Files.readAttributes(
                file,
                classOf[java.nio.file.attribute.BasicFileAttributes]
              )
              s"${storeRoot.relativize(file)}:${attrs.size()}:${attrs.lastModifiedTime().toMillis}"
            }
            .toSet
        finally files.close()
      }

      val idleBefore = stateFiles("idle")
      write(spark, "changed", rows("changed", 2).take(20))
      OpenIvmRocksDBRegistry.close(path("changed"))
      OpenIvmStateSync.backupNow(spark)

      stateFiles("idle") shouldBe idleBefore
      val restored = restoreInto(spark)
      read(spark, restored, "idle") shouldBe rows("idle", 1)
      read(spark, restored, "changed") shouldBe rows("changed", 1) ++ rows("changed", 2).take(20)
    }

    it("publishes an unchanged root without a status call, a read-back or an upload") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      Seq("a", "b", "c").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      objects.uploadedObjects should be > 0L
      OpenIvmStateSync.backupNow(spark)
      objects.objectStatusCalls shouldBe 0L
      objects.readBackBytes shouldBe 0L
      objects.uploadedObjects shouldBe 0L
      read(spark, restoreInto(spark), "b") shouldBe rows("b", 1)
    }

    it("includes time spent packing objects before the manifest in the collection grace calculation") {
      val spark = newSpark(newDir("remote"))
      write(spark, "a", rows("a", 1))
      var start = 0L
      var end   = 0L
      OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting { _ =>
        if (start == 0L) start = System.nanoTime()
      }
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => end = System.nanoTime())
      OpenIvmStateSync.backupNow(spark)
      start should be > 0L
      end should be > start
      OpenIvmStateSync.longestPublicationMsForTesting should be >= ((end - start) / 1000000L)
    }

    it("reads only the changed store, and none of its table files that did not change") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      Seq("a", "b", "c").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val local   = OpenIvmStatePaths.openIvmRoot(spark)
      val tables  = new File(storePath(local, "b")).listFiles().filter(_.getName.endsWith(".sst")).map(_.getName).toSet
      val touched = new CopyOnWriteArrayList[String]()
      write(spark, "b", rows("b", 2).take(20))
      OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(file => { touched.add(file.getPath); () })
      try OpenIvmStateSync.backupNow(spark)
      finally OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(null)
      val names = touched.asScala.map(_.replace(File.separatorChar, '/')).filter(_.contains("/stores/"))
      names should not be empty
      names.foreach(_ should include("/stores/b/rocksdb/"))
      names.map(name => name.substring(name.lastIndexOf('/') + 1)).toSet.intersect(tables) shouldBe empty
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1)
      read(spark, restored, "b") shouldBe rows("b", 1) ++ rows("b", 2).take(20)
      read(spark, restored, "c") shouldBe rows("c", 1)
    }

    it("publishes first after a restore without re-reading, checking or uploading what restore verified") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      newApplication(spark)
      OpenIvmStateSync.backupNow(spark)
      objects.objectStatusCalls shouldBe 0L
      objects.readBackBytes shouldBe 0L
      objects.uploadedObjects shouldBe 0L
      write(spark, "a", rows("a", 2).take(20))
      OpenIvmStateSync.backupNow(spark)
      // A new namespace needs no lookup; verify each newly uploaded object once after it is installed.
      objects.uploadedObjects should be > 0L
      objects.objectStatusCalls shouldBe objects.uploadedObjects
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1) ++ rows("a", 2).take(20)
      read(spark, restored, "b") shouldBe rows("b", 1)
    }

    it("deletes what recent commits stopped referencing only on a later pass, and keeps every retained generation") {
      val remote = newDir("remote")
      val spark = newSpark(
        remote,
        FeatureGate.StateSyncRetainGenerationsKey     -> "2",
        FeatureGate.StateSyncObjectDeletionEnabledKey -> "true"
      )
      OpenIvmStateSync.setObjectGraceMsForTesting(Some(0L))
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      val expected = scala.collection.mutable.LinkedHashMap.empty[String, Map[String, Map[String, String]]]
      var state    = Map("a" -> rows("a", 1), "b" -> rows("b", 1))
      state.foreach { case (store, values) => write(spark, store, values) }
      OpenIvmStateSync.backupNow(spark)
      expected(commits(remote).last) = state
      (2 to 5).foreach { round =>
        val store = if (round % 2 == 0) "a" else "b"
        write(spark, store, rows(store, round))
        state = state.updated(store, rows(store, round))
        val before = stored(remote)
        OpenIvmStateSync.backupNow(spark)
        expected(commits(remote).last) = state
        // The pass after a commit only marks what that commit stopped referencing.
        if (round == 2) stored(remote).subsetOf(before ++ referenced(remote, commits(remote).last)) shouldBe true
      }
      (1 to 2).foreach(_ => OpenIvmStateSync.backupNow(spark))
      val retained = commits(remote)
      retained should have size 2
      stored(remote) shouldBe retained.flatMap(referenced(remote, _)).toSet
      read(spark, restoreInto(spark), "a") shouldBe rows("a", 4)
      read(spark, restoreInto(spark), "b") shouldBe rows("b", 5)
    }

    it("deletes nothing once another writer holds the lease") {
      val remote = newDir("remote")
      val spark = newSpark(
        remote,
        FeatureGate.StateSyncWriterLeaseTtlKey        -> "2s",
        FeatureGate.StateSyncRetainGenerationsKey     -> "1",
        FeatureGate.StateSyncObjectDeletionEnabledKey -> "true"
      )
      val now = new AtomicLong(System.currentTimeMillis())
      OpenIvmStateSync.setWriterLeaseClockForTesting(() => now.get())
      OpenIvmStateSync.setObjectGraceMsForTesting(Some(0L))
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      write(spark, "a", rows("a", 2))
      // This publication's collection marks the first generation's objects that it replaced.
      OpenIvmStateSync.backupNow(spark)
      val before = stored(remote)
      write(spark, "a", rows("a", 3))
      val rival = new StateSyncWriterLease(
        remote.toURI.toString,
        new StateSyncWriterLease.LocalStore(control(remote).toPath.resolve(StateSyncWriterLease.Folder)),
        StateSyncWriterLease.owner("rival", "rival", "localhost", newDir("rival").getPath),
        2000L,
        () => now.get()
      )
      val holder = OpenIvmStateSync.writerLeaseForTesting(spark).getOrElse(fail("no writer lease"))
      // Model a paused holder: its heartbeat cannot renew at the advanced time before the rival takes over.
      OpenIvmStateSync.setAfterSnapshotCommitHookForTesting { () =>
        holder.synchronized {
          now.addAndGet(10000L)
          rival.acquire(None)
        }
      }
      try OpenIvmStateSync.backupNow(spark)
      finally OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(null)
      rival.held shouldBe true
      stored(remote) should contain allElementsOf before
    }

  }
}
