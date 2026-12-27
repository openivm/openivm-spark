package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FilterFileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}

import java.io.{File, IOException}
import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/** What V3 reuse and collection must never do: delete an object that a reader or a later publication still uses, or
  * keep bytes whose identity is uncertain.
  */
class IncrementalStateSyncSafetySpec extends IncrementalStateSyncFixtures {
  private val Grace    = 60000L
  private val Deletion = FeatureGate.StateSyncObjectDeletionEnabledKey -> "true"

  /** A collection clock that moves only when told to, with every publication listing the objects. */
  private def collectionClock(): AtomicLong = {
    val now = new AtomicLong(System.currentTimeMillis())
    OpenIvmStateSync.setCollectionClockForTesting(() => now.get())
    OpenIvmStateSync.setObjectGraceMsForTesting(Some(Grace))
    OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
    now
  }

  /** The files of `store` that `publish` reads from its capture. */
  private def reading(store: String)(publish: => Unit): Seq[String] = {
    val touched = new CopyOnWriteArrayList[String]()
    OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting { file =>
      touched.add(file.getPath.replace(File.separatorChar, '/'))
      ()
    }
    try publish
    finally OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(null)
    touched.asScala.filter(_.contains(s"/stores/$store/rocksdb/")).toSeq
  }

  private def tables(spark: SparkSession, store: String): Set[(String, Long)] =
    new File(storePath(OpenIvmStatePaths.openIvmRoot(spark), store))
      .listFiles()
      .filter(_.getName.endsWith(".sst"))
      .map(file => file.getName -> file.length())
      .toSet

  private def copyTree(from: File, to: File): Unit = {
    val files = Files.walk(from.toPath)
    try
      files.iterator().asScala.foreach { path =>
        val target = to.toPath.resolve(from.toPath.relativize(path))
        if (Files.isDirectory(path)) Files.createDirectories(target) else Files.copy(path, target)
      }
    finally files.close()
  }

  /** The root of `generation` and its digest, which a cold reader holds while it reads that generation's objects. */
  private def holdRoot(remote: File, generation: String): (File, String) = {
    val held = newDir("held")
    val name = OpenIvmIncrementalSnapshot.ManifestName
    Files.copy(new File(control(remote), s"snapshots/$generation/$name").toPath, held.toPath.resolve(name))
    held -> Files.readAllLines(new File(control(remote), s"commits/$generation.commit").toPath).get(3)
  }

  private def readHeld(spark: SparkSession, remote: File, held: (File, String), store: String): Map[String, String] = {
    val root = newDir("cold").toPath.resolve("_openivm")
    OpenIvmIncrementalSnapshot.extract(
      FileSystem.getLocal(new org.apache.hadoop.conf.Configuration()),
      new HadoopPath(control(remote).toURI),
      new HadoopPath(held._1.toURI),
      held._2,
      root.toFile,
      full = true
    )(_ => true)
    read(spark, root, store)
  }

  private def objectFile(remote: File, name: String): java.nio.file.Path =
    control(remote).toPath.resolve("objects-v3").resolve(name)

  /** A filesystem whose object deletes are only recorded, as by a writer that stalls once it confirmed its lease. */
  private def stalling(planned: java.util.List[HadoopPath]): FileSystem =
    new FilterFileSystem(FileSystem.getLocal(new Configuration())) {
      override def delete(path: HadoopPath, recursive: Boolean): Boolean =
        if (path.toUri.getPath.contains("/objects-v3/")) planned.add(path)
        else super.delete(path, recursive)
    }

  /** One collection pass that plans its deletes long past every grace period, without the writer lease. */
  private def plan(remote: File, fs: FileSystem): Unit = {
    OpenIvmStateSync.setCollectionClockForTesting(() => System.currentTimeMillis() + 24L * 60L * 60L * 1000L)
    OpenIvmStateSync
      .pruneGenerations(fs, new HadoopPath(control(remote).toURI), 2, None, 0L, deleteObjects = true)
      .failure shouldBe empty
  }

  private def land(planned: java.util.List[HadoopPath]): Unit = {
    val local = FileSystem.getLocal(new Configuration())
    planned.asScala.foreach(path => local.delete(path, false))
    planned.clear()
  }

  private def nameOf(path: HadoopPath): String = path.toUri.getPath.split("/objects-v3/").last

  describe("V3 collection") {
    it("never lets a delete planned before another writer took over remove an object that writer uses") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2")
      val blob   = OpenIvmStatePaths.openIvmRoot(spark).resolve("blobs/shared.bin")
      val bytes  = new Array[Byte](64 * 1024)
      new java.util.Random(11L).nextBytes(bytes)
      val digest = OpenIvmSnapshotObjects.sha256(bytes)
      write(spark, "a", rows("a", 1))
      Files.createDirectories(blob.getParent)
      Files.write(blob, bytes)
      OpenIvmStateSync.backupNow(spark)
      Files.delete(blob)
      (2 to 3).foreach { round =>
        write(spark, "a", rows("a", round))
        OpenIvmStateSync.backupNow(spark)
      }
      // The writer plans its deletes and confirms its lease, then stalls before they reach storage.
      val planned = new CopyOnWriteArrayList[HadoopPath]()
      plan(remote, stalling(planned))
      val names = planned.asScala.map(nameOf).toSet
      names.exists(_.endsWith("/" + digest)) shouldBe true
      // Another application takes the root over, and the same bytes return.
      newApplication(spark)
      Files.createDirectories(blob.getParent)
      Files.write(blob, bytes)
      OpenIvmStateSync.backupNow(spark)
      val latest = commits(remote).last
      referenced(remote, latest).intersect(names) shouldBe empty
      land(planned)
      referenced(remote, latest).diff(stored(remote)) shouldBe empty
      val restored = restoreInto(spark)
      Files.readAllBytes(restored.resolve("blobs/shared.bin")) shouldBe bytes
      read(spark, restored, "a") shouldBe rows("a", 3)
    }
    it("keeps a pruned generation readable for a grace period after collection first finds its objects unused") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2", Deletion)
      val now    = collectionClock()
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      val first = commits(remote).last
      val held  = holdRoot(remote, first)
      // Objects as old as can be: their age alone never makes them due.
      stored(remote).foreach(name => Files.setLastModifiedTime(objectFile(remote, name), FileTime.fromMillis(0L)))
      (2 to 3).foreach { round =>
        write(spark, "a", rows("a", round))
        OpenIvmStateSync.backupNow(spark)
      }
      commits(remote) should not contain first
      now.addAndGet(Grace - 1000L)
      OpenIvmStateSync.backupNow(spark)
      readHeld(spark, remote, held, "a") shouldBe rows("a", 1)
      now.addAndGet(2000L)
      OpenIvmStateSync.backupNow(spark)
      // A reader slower than the grace period finds an object missing; it never reads other rows.
      an[IOException] should be thrownBy readHeld(spark, remote, held, "a")
    }

    it("keeps an object that a later publication reuses after collection found it unused") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2", Deletion)
      val now    = collectionClock()
      val blob   = OpenIvmStatePaths.openIvmRoot(spark).resolve("blobs/shared.bin")
      val bytes  = new Array[Byte](64 * 1024)
      new java.util.Random(11L).nextBytes(bytes)
      val digest = OpenIvmSnapshotObjects.sha256(bytes)
      val name   = digest.take(2) + "/" + digest
      write(spark, "a", rows("a", 1))
      Files.createDirectories(blob.getParent)
      Files.write(blob, bytes)
      OpenIvmStateSync.backupNow(spark)
      stored(remote) should contain(name)
      Files.delete(blob)
      // The second publication without the object prunes the last generation that referenced it, and its listing
      // finds the object unused.
      (1 to 2).foreach(_ => OpenIvmStateSync.backupNow(spark))
      // No more listings: only the publication that reuses the object can show that it is used again.
      OpenIvmStateSync.setObjectListingMsForTesting(Some(Long.MaxValue / 4))
      Files.write(blob, bytes)
      OpenIvmStateSync.backupNow(spark)
      now.addAndGet(2 * Grace)
      Files.delete(blob)
      (1 to 2).foreach(_ => OpenIvmStateSync.backupNow(spark))
      stored(remote) should contain(name)
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      OpenIvmStateSync.backupNow(spark)
      stored(remote) should contain(name)
      now.addAndGet(Grace + 1L)
      OpenIvmStateSync.backupNow(spark)
      stored(remote) should not contain name
    }

    it("collects at a new application's first publication what an earlier one replaced long enough ago") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2", Deletion)
      collectionClock()
      (1 to 3).foreach { round =>
        write(spark, "a", rows("a", round))
        OpenIvmStateSync.backupNow(spark)
      }
      def live: Set[String] = commits(remote).flatMap(referenced(remote, _)).toSet
      stored(remote).diff(live) should not be empty
      // The next application starts a grace period, and the clock-skew margin, after the last commit.
      newApplication(spark)
      val now = collectionClock()
      now.addAndGet(Grace + 6L * 60L * 1000L)
      // An unfinished publication's upload, written just now and not referenced yet.
      val bytes = new Array[Byte](4096)
      new java.util.Random(17L).nextBytes(bytes)
      val digest = OpenIvmSnapshotObjects.sha256(bytes)
      val upload = digest.take(2) + "/" + digest
      Files.createDirectories(objectFile(remote, upload).getParent)
      Files.write(objectFile(remote, upload), bytes)
      Files.setLastModifiedTime(objectFile(remote, upload), FileTime.fromMillis(now.get()))
      write(spark, "a", rows("a", 4))
      OpenIvmStateSync.backupNow(spark)
      stored(remote) shouldBe live + upload
      read(spark, restoreInto(spark), "a") shouldBe rows("a", 4)
      now.addAndGet(Grace + 1L)
      OpenIvmStateSync.backupNow(spark)
      stored(remote) shouldBe live
    }
    it("keeps every object while deletion is off, and deletes only stale staged uploads") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2")
      val now    = collectionClock()
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      val first = stored(remote)
      (2 to 3).foreach { round =>
        write(spark, "a", rows("a", round))
        OpenIvmStateSync.backupNow(spark)
      }
      val staged = objectFile(remote, "00/.00000000-0000-0000-0000-000000000000.pending")
      Files.createDirectories(staged.getParent)
      Files.write(staged, Array[Byte](1))
      Files.setLastModifiedTime(staged, FileTime.fromMillis(0L))
      now.addAndGet(10L * 60L * 1000L)
      OpenIvmStateSync.backupNow(spark)
      // The first generation left retention, yet its objects stay.
      first.diff(stored(remote)) shouldBe empty
      Files.exists(staged) shouldBe false
    }
  }

  describe("V3 reuse") {
    it("carries a store that only compacted since, and restores the same rows") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      write(spark, "a", rows("a", 2).take(50))
      OpenIvmStateSync.backupNow(spark)
      val before = tables(spark, "a")
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, storePath(OpenIvmStatePaths.openIvmRoot(spark), "a"), Seq(Family))
        .compactFamily(Family)
      tables(spark, "a") should not equal before
      reading("a")(OpenIvmStateSync.backupNow(spark)) shouldBe empty
      val expected = rows("a", 1) ++ rows("a", 2).take(50)
      read(spark, restoreInto(spark), "a") shouldBe expected
      write(spark, "a", rows("a", 3).take(10))
      reading("a")(OpenIvmStateSync.backupNow(spark)) should not be empty
      read(spark, restoreInto(spark), "a") shouldBe expected ++ rows("a", 3).take(10)
    }

    it("captures a store whose column families changed without a write") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val db =
        OpenIvmRocksDBRegistry.getOrOpen(spark, storePath(OpenIvmStatePaths.openIvmRoot(spark), "a"), Seq(Family))
      db.withBatch(_ => db.ensureColumnFamilyInBatch("extra"))
      reading("a")(OpenIvmStateSync.backupNow(spark)) should not be empty
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1)
      val families = org.rocksdb.RocksDB.listColumnFamilies(new org.rocksdb.Options(), storePath(restored, "a"))
      families.asScala.map(RocksDBCodec.fromUtf8) should contain("extra")
    }

    it("reads every table file of a store recreated at the same path, though its file numbers repeat") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      val path   = storePath(OpenIvmStatePaths.openIvmRoot(spark), "a")
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      val first = tables(spark, "a").map(_._1)
      OpenIvmRocksDBRegistry.closeAndDelete(path)(deleted => deleteRecursively(new File(deleted)))
      write(spark, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(spark)
      tables(spark, "a").map(_._1).intersect(first) should not be empty
      read(spark, restoreInto(spark), "a") shouldBe rows("a", 2)
    }

    it("reads the table files of a store replaced by an older copy of itself, which keeps its RocksDB identity") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      val path   = new File(storePath(OpenIvmStatePaths.openIvmRoot(spark), "a"))
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.close(path.getPath)
      val copy = new File(newDir("copy"), "rocksdb")
      copyTree(path, copy)
      write(spark, "a", rows("a", 2))
      OpenIvmStateSync.backupNow(spark)
      val second = tables(spark, "a")
      OpenIvmRocksDBRegistry.close(path.getPath)
      deleteRecursively(path)
      copyTree(copy, path)
      write(spark, "a", rows("a", 3))
      OpenIvmStateSync.backupNow(spark)
      // A table file with the number and length of one in the previous generation, holding other rows.
      tables(spark, "a").intersect(second) should not be empty
      read(spark, restoreInto(spark), "a") shouldBe rows("a", 3)
    }

    it("publishes a complete generation before it returns once a listing finds an object removed after a restore") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val lost = referenced(remote, commits(remote).last).toSeq.min
      newApplication(spark)
      Files.delete(objectFile(remote, lost))
      // The publication trusts what restore verified, so its generation names the object. Its collection then lists
      // the objects and stops trusting that generation, so it publishes again, checking each object it keeps.
      OpenIvmStateSync.backupNow(spark)
      referenced(remote, commits(remote).last).diff(stored(remote)) shouldBe empty
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1)
      read(spark, restored, "b") shouldBe rows("b", 1)
    }

    it("publishes a complete generation before it returns once collection cannot read the pages it references") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
      Seq("a", "b").foreach(store => write(spark, store, rows(store, 1)))
      OpenIvmStateSync.backupNow(spark)
      val lost = referenced(remote, commits(remote).last)
      newApplication(spark)
      lost.foreach(name => Files.delete(objectFile(remote, name)))
      // Collection cannot walk the new generation's root page, so it deletes nothing and stops trusting it.
      OpenIvmStateSync.backupNow(spark)
      referenced(remote, commits(remote).last).diff(stored(remote)) shouldBe empty
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1)
      read(spark, restored, "b") shouldBe rows("b", 1)
    }

    it("fails closed, and never reads other rows, when an object is replaced after a restore") {
      val remote = newDir("remote")
      val spark  = newSpark(remote)
      write(spark, "a", rows("a", 1))
      OpenIvmStateSync.backupNow(spark)
      // The largest object is a data block. Collection reads pages, so a replaced page is found and published again.
      val replaced = referenced(remote, commits(remote).last).map(objectFile(remote, _)).maxBy(Files.size(_))
      newApplication(spark)
      val bytes = Files.readAllBytes(replaced)
      bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 0x5a).toByte
      Files.write(replaced, bytes)
      OpenIvmStateSync.backupNow(spark)
      an[IOException] should be thrownBy restoreInto(spark)
    }
  }
}
