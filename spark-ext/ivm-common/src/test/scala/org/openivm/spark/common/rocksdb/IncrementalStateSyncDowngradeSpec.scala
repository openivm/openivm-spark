package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths, RetainedDeltaRows}
import org.rocksdb.{Options, RocksDB}

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.ZipFile
import scala.jdk.CollectionConverters._

/** A V3 root goes back to V2 for a build without V3, unless it holds V3-only state. */
class IncrementalStateSyncDowngradeSpec extends IncrementalStateSyncFixtures {

  /** A new application with its own startup settings, restored from `remote`. */
  private def restart(previous: SparkSession, remote: File, extra: (String, String)*): SparkSession = {
    OpenIvmRocksDBRegistry.closeAll()
    previous.stop()
    OpenIvmStateSync.resetForTesting()
    val spark = newSpark(remote, extra: _*)
    OpenIvmStateSync.maybeRestore(spark)
    spark
  }

  private def newestFormat(remote: File): String = {
    val generation = commits(remote).last
    Files.readAllLines(new File(control(remote), s"commits/$generation.commit").toPath).asScala.head
  }

  /** The column families of every store in the newest archive, unpacked as a reader without V3 unpacks it. */
  private def archivedFamilies(remote: File): Map[String, Set[String]] = {
    val archive = new File(control(remote), s"snapshots/${commits(remote).last}/snapshot.zip")
    val target  = newDir("v2-reader").toPath
    val zip     = new ZipFile(archive)
    try
      zip.entries().asScala.filterNot(_.isDirectory).foreach { entry =>
        val file = target.resolve(entry.getName)
        Files.createDirectories(file.getParent)
        val input = zip.getInputStream(entry)
        try Files.copy(input, file)
        finally input.close()
      }
    finally zip.close()
    RocksDB.loadLibrary()
    val walk = Files.walk(target)
    val stores =
      try walk.iterator().asScala.filter(_.getFileName.toString == "CURRENT").map(_.getParent).toVector
      finally walk.close()
    val options = new Options()
    try
      stores.map { store =>
        target.relativize(store).toString ->
          RocksDB.listColumnFamilies(options, store.toString).asScala.map(new String(_, StandardCharsets.UTF_8)).toSet
      }.toMap
    finally options.close()
  }

  private def appendRetained(spark: SparkSession, view: String): RetainedDeltaRows.Head = {
    val head = RetainedDeltaRows.append(spark.range(1L, 4L).toDF(), view, "source", 1L, None)
    RetainedDeltaRows.committed(spark, view)
    head
  }

  private def retained(spark: SparkSession, view: String, head: RetainedDeltaRows.Head): Seq[Long] =
    RetainedDeltaRows
      .read(spark, view, head, "source", "downgrade", spark.range(1).schema)
      .collect()
      .map(_.getLong(0))
      .sorted
      .toSeq

  describe("a V3 root") {
    it("goes back to V2 that a reader without V3 restores, once an application starts with incremental false") {
      val remote = newDir("remote")
      val v3     = newSpark(remote)
      write(v3, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(v3)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"
      // Without the one-way commitment, retained input keeps the layout every build reads after the V3 commit.
      val head = appendRetained(v3, "back_to_v2")
      write(v3, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(v3)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"

      val v2 = restart(v3, remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      OpenIvmStateSync.backupNow(v2)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V2"
      OpenIvmStateSync.incrementalSnapshotCommitted(v2) shouldBe false
      val families = archivedFamilies(remote)
      families should not be empty
      families.values.foreach(_ should not contain OpenIvmRocksDB.RetainedBlocks)

      val reader = restart(v2, remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      read(reader, OpenIvmStatePaths.openIvmRoot(reader), "a") shouldBe rows("a", 2)
      retained(reader, "back_to_v2", head) shouldBe Seq(1L, 2L, 3L)

      // Forward again: the next application that leaves the flag on publishes V3.
      val forward = restart(reader, remote)
      write(forward, "a", rows("a", 3))
      OpenIvmStateSync.backupNow(forward)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"
      retained(forward, "back_to_v2", head) shouldBe Seq(1L, 2L, 3L)
    }

    it("stays V3 once the operator committed to it and a store holds V3-only retained state") {
      val remote = newDir("remote")
      val v3     = newSpark(remote, FeatureGate.StateSyncIncrementalOneWayKey -> "true")
      write(v3, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(v3)
      val head = appendRetained(v3, "one_way")
      OpenIvmStateSync.backupNow(v3)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"

      val v2 = restart(v3, remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
      write(v2, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(v2)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"
      retained(v2, "one_way", head) shouldBe Seq(1L, 2L, 3L)
    }

    it("keeps new retained input readable when an application asks to go back with the one-way setting left on") {
      val remote = newDir("remote")
      val v3     = newSpark(remote, FeatureGate.StateSyncIncrementalOneWayKey -> "true")
      write(v3, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(v3)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"

      val v2 = restart(
        v3,
        remote,
        FeatureGate.StateSyncIncrementalOneWayKey  -> "true",
        FeatureGate.StateSyncIncrementalEnabledKey -> "false"
      )
      val head = appendRetained(v2, "rollback_wins")
      OpenIvmStateSync.backupNow(v2)
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V2"
      archivedFamilies(remote).values.foreach(_ should not contain OpenIvmRocksDB.RetainedBlocks)
      retained(v2, "rollback_wins", head) shouldBe Seq(1L, 2L, 3L)
    }
  }
}
