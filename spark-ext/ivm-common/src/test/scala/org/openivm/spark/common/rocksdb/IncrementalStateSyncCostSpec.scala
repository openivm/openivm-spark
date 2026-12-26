package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/** What a V3 publication costs: it reads, checks and uploads only what changed, and its objects are collected. */
class IncrementalStateSyncCostSpec extends AnyFunSpec with BeforeAndAfterEach with Matchers {
  private val Family = "rows"
  private val dirs   = scala.collection.mutable.ArrayBuffer.empty[File]
  private val sparks = scala.collection.mutable.ArrayBuffer.empty[SparkSession]

  override def beforeEach(): Unit = {
    OpenIvmStateSync.resetForTesting()
    super.beforeEach()
  }

  override def afterEach(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    sparks.reverse.foreach { spark =>
      try spark.stop()
      catch { case _: Throwable => () }
    }
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    OpenIvmStateSync.resetForTesting()
    sparks.clear()
    dirs.reverse.foreach(deleteRecursively)
    dirs.clear()
    super.afterEach()
  }

  private def newDir(prefix: String): File = {
    val dir = new File(s"target/test-v3-cost-$prefix-${UUID.randomUUID().toString.take(8)}").getAbsoluteFile
    dir.mkdirs()
    dirs += dir
    dir
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    file.delete()
    ()
  }

  private def newSpark(remote: File, extra: (String, String)*): SparkSession = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-v3-cost")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", newDir("warehouse").getPath)
      .config(FeatureGate.StatePathKey, newDir("state").getPath)
      .config(FeatureGate.StateSyncUriKey, remote.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncIncrementalEnabledKey, "true")
    extra.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    sparks += spark
    spark
  }

  // Random values, so table files are larger than inline files and do not compress away.
  private def rows(store: String, round: Int): Map[String, String] = {
    val random = new java.util.Random((store + round).hashCode.toLong)
    (0 until 200).map { i =>
      f"k$i%05d" -> (s"$store-$round-" + Iterator.fill(1000)(('a' + random.nextInt(26)).toChar).mkString)
    }.toMap
  }

  private def storePath(root: java.nio.file.Path, store: String): String =
    root.resolve("stores").resolve(store).resolve("rocksdb").toString

  private def write(spark: SparkSession, store: String, values: Map[String, String]): Unit = {
    val db =
      OpenIvmRocksDBRegistry.getOrOpen(spark, storePath(OpenIvmStatePaths.openIvmRoot(spark), store), Seq(Family))
    db.withBatch { batch =>
      values.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, RocksDBCodec.utf8(key), RocksDBCodec.utf8(value))
      }
    }
    ()
  }

  private def read(spark: SparkSession, root: java.nio.file.Path, store: String): Map[String, String] =
    OpenIvmRocksDBRegistry
      .read(spark, storePath(root, store), Set(Family), cacheKey = None)(_.scan(Family, Array.emptyByteArray))
      .getOrElse(Vector.empty)
      .map { case (key, value) => RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value) }
      .toMap

  /** A new application: no open stores, no state in memory, and an empty local root restored from `remote`. */
  private def newApplication(spark: SparkSession): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteRecursively(OpenIvmStatePaths.openIvmRoot(spark).toFile)
    OpenIvmStateSync.maybeRestore(spark)
  }

  /** Restores the newest committed generation into a new local root, as a new application would. */
  private def restoreInto(spark: SparkSession): java.nio.file.Path = {
    val root = newDir("restore").toPath.resolve("_openivm")
    OpenIvmStateBarrier.withRootForTesting(root)(OpenIvmStateSync.maybeRestore(spark))
    root
  }

  private def control(remote: File): File = new File(remote, ".openivm-state-sync")

  private def commits(remote: File): Seq[String] =
    Option(new File(control(remote), "commits").listFiles()).toSeq.flatten
      .map(_.getName)
      .filter(_.endsWith(".commit"))
      .map(_.stripSuffix(".commit"))
      .sorted

  private def stored(remote: File): Set[String] = {
    val root = new File(control(remote), "objects-v3").toPath
    if (!Files.isDirectory(root)) Set.empty
    else {
      val files = Files.walk(root)
      try
        files
          .iterator()
          .asScala
          .filter(path => Files.isRegularFile(path) && !path.getFileName.toString.startsWith("."))
          .map(path => root.relativize(path).toString.replace(File.separatorChar, '/'))
          .toSet
      finally files.close()
    }
  }

  /** The objects the committed generation `generation` references. */
  private def referenced(remote: File, generation: String): Set[String] = {
    val lines   = Files.readAllLines(new File(control(remote), s"commits/$generation.commit").toPath).asScala
    val fs      = FileSystem.getLocal(new org.apache.hadoop.conf.Configuration())
    val objects = scala.collection.mutable.HashSet.empty[String]
    OpenIvmIncrementalSnapshot.references(
      fs,
      new HadoopPath(control(remote).toURI),
      new HadoopPath(new File(control(remote), s"snapshots/$generation").toURI),
      lines(3)
    )(ref => objects += ref.digest.take(2) + "/" + ref.digest)
    objects.toSet
  }

  private def objects: OpenIvmSnapshotObjects.Writer = OpenIvmStateSync.lastObjectsForTestingSnapshot.get

  describe("V3 publication cost") {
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
      objects.readBackBytes shouldBe 0L
      val restored = restoreInto(spark)
      read(spark, restored, "a") shouldBe rows("a", 1) ++ rows("a", 2).take(20)
      read(spark, restored, "b") shouldBe rows("b", 1)
    }

    it("deletes objects only after two passes find them unreferenced, and keeps every retained generation") {
      val remote = newDir("remote")
      val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2")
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
        FeatureGate.StateSyncWriterLeaseTtlKey    -> "2s",
        FeatureGate.StateSyncRetainGenerationsKey -> "1"
      )
      val now    = new AtomicLong(System.currentTimeMillis())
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
      // Between this commit and its collection, the lease expires and another writer takes the root over.
      OpenIvmStateSync.setAfterSnapshotCommitHookForTesting { () =>
        now.addAndGet(10000L)
        rival.acquire(None)
      }
      try OpenIvmStateSync.backupNow(spark)
      finally OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(null)
      rival.held shouldBe true
      stored(remote) should contain allElementsOf before
    }

  }
}
