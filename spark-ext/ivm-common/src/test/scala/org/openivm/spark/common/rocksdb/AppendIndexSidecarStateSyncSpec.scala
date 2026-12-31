package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{AppendStateTargetIndexStore, FeatureGate, OpenIvmStatePaths}

import java.io.{File, IOException}
import java.nio.file.{Files, Path}
import java.nio.file.attribute.FileTime
import java.util.zip.ZipFile
import scala.jdk.CollectionConverters._

class AppendIndexSidecarStateSyncSpec extends IncrementalStateSyncFixtures {
  private val view     = "sidecar_522"
  private val manifest = RocksDBCodec.utf8("synthetic-target:17")
  private val keys     = Vector("a", "b").map(RocksDBCodec.utf8)
  private val values = keys.indices.map { seed =>
    val bytes = new Array[Byte](8192)
    new java.util.Random(seed.toLong).nextBytes(bytes)
    bytes
  }
  private val counts = Map("part-a" -> 1L, "part-b" -> 1L)

  private def seeded(remote: File): SparkSession = {
    val spark = newSpark(remote, FeatureGate.StateSyncIncrementalEnabledKey -> "false")
    AppendStateTargetIndexStore.beginSeed(spark, view, manifest)
    val entries = keys.zip(values)
    AppendStateTargetIndexStore.seedPage(spark, view, Vector(1.toByte), entries, entries)
    AppendStateTargetIndexStore.finishSeed(spark, view, counts, manifest)
    OpenIvmRocksDBRegistry.close(OpenIvmStatePaths.appendIndexDbPath(spark, view))
    write(spark, "ordinary", Map("generation" -> "first"))
    spark
  }

  private def assertReady(spark: SparkSession): Unit = {
    AppendStateTargetIndexStore.manifest(spark, view).exists(_.sameElements(manifest)) shouldBe true
    val found = AppendStateTargetIndexStore.lookup(spark, view, keys :+ RocksDBCodec.utf8("absent"))
    found.map(_.map(_.toVector)) shouldBe (values.map(value => Some(value.toVector)) :+ None)
    AppendStateTargetIndexStore.fileCounts(spark, view) shouldBe counts
    val ordered = AppendStateTargetIndexStore.orderedRange(spark, view, None, None, 3, 65536L)
    ordered.map(_.map(_.toVector)) shouldBe Some(values.map(_.toVector))
  }

  private def objectFiles(remote: File): Set[Path] = {
    val files = Files.walk(control(remote).toPath.resolve(AppendIndexSidecars.ObjectsDirectory))
    try files.iterator().asScala.filter(p => Files.isRegularFile(p) && !p.getFileName.toString.startsWith(".")).toSet
    finally files.close()
  }

  private def checkArchive(remote: File, generation: String, index: String): Unit = {
    val root = control(remote).toPath
    Files.readAllLines(root.resolve(s"commits/$generation.commit")).get(0) shouldBe "OPENIVM_STATE_SNAPSHOT_V2"
    val zip = new ZipFile(root.resolve(s"snapshots/$generation/snapshot.zip").toFile)
    try {
      val names = zip.entries().asScala.map(_.getName).toSet
      names.exists(AppendIndexSidecars.descriptor) shouldBe true
      names.exists(_.startsWith(s"$index/")) shouldBe false
      names should contain("stores/ordinary/rocksdb/CURRENT")
    } finally zip.close()
  }

  it("reuses immutable index objects across two V2 publications and restores the exact ready index") {
    val remote = newDir("sidecar-ready")
    val spark  = seeded(remote)
    val root   = OpenIvmStatePaths.openIvmRoot(spark)
    val db     = new File(OpenIvmStatePaths.appendIndexDbPath(spark, view)).toPath
    val index  = root.relativize(db).iterator().asScala.mkString("/")
    OpenIvmStateSync.backupNow(spark)
    val first = commits(remote).last
    checkArchive(remote, first, index)
    val original = objectFiles(remote)
    original should not be empty
    // A fixed old timestamp catches overwrites without depending on the filesystem clock's resolution.
    val stamp = FileTime.fromMillis(1000000000000L)
    original.foreach(path => Files.setLastModifiedTime(path, stamp))

    write(spark, "ordinary", Map("generation" -> "second"))
    OpenIvmStateSync.backupNow(spark)
    val second = commits(remote).last
    second should not equal first
    checkArchive(remote, second, index)
    objectFiles(remote) shouldBe original
    original.foreach(path => Files.getLastModifiedTime(path) shouldBe stamp)

    newApplication(spark)
    assertReady(spark)
    read(spark, root, "ordinary") shouldBe Map("generation" -> "second")
  }

  it("carries the published index through physical compaction but not a logical index edit") {
    val remote = newDir("sidecar-compaction")
    val spark  = seeded(remote)
    OpenIvmStateSync.backupNow(spark)
    newApplication(spark)
    assertReady(spark)
    val path   = OpenIvmStatePaths.appendIndexDbPath(spark, view)
    val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
    val key    = RocksDBCodec.utf8("sidecar-logical-edit")
    val family = RocksDBCodec.fromUtf8(org.rocksdb.RocksDB.DEFAULT_COLUMN_FAMILY)
    def put(value: String): Unit = db.withBatch { batch =>
      OpenIvmRocksDBBatchOps.put(db, batch, family, key, RocksDBCodec.utf8(value))
    }
    def ssts = new File(path).list().filter(_.endsWith(".sst")).toSet
    put("before")
    AppendStateTargetIndexStore.update(spark, view, keys, keys.zip(values), Seq.empty, counts, manifest)
    OpenIvmStateSync.backupNow(spark)
    val before   = objectFiles(remote)
    val physical = ssts
    db.cleanup(db.conf.minVersionsToRetain)
    db.compactSmallTables(0, Long.MaxValue / 1024) shouldBe true
    ssts should not equal physical
    write(spark, "ordinary", Map("generation" -> "second"))
    OpenIvmStateSync.backupNow(spark)
    objectFiles(remote) shouldBe before

    put("after")
    OpenIvmStateSync.backupNow(spark)
    newApplication(spark)
    assertReady(spark)
    OpenIvmRocksDBRegistry
      .getOrOpen(spark, OpenIvmStatePaths.appendIndexDbPath(spark, view), OpenIvmStatePaths.PerMvColumnFamilies)
      .get(family, key)
      .map(RocksDBCodec.fromUtf8) shouldBe Some("after")
  }

  it("retires an abandoned generation's copy without deleting the retained copy of the same digest") {
    val remote = newDir("sidecar-retirement")
    val spark  = seeded(remote)
    OpenIvmStateSync.backupNow(spark)
    val live = objectFiles(remote).maxBy(Files.size(_))
    val orphan = live.getParent.getParent
      .resolve("0000000000000000001-00000000-0000-4000-8000-000000000001")
      .resolve(live.getFileName)
    Files.createDirectories(orphan.getParent)
    Files.copy(live, orphan)
    val controlPath = new HadoopPath(control(remote).toURI)
    val fs          = controlPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
    var now         = System.currentTimeMillis()
    OpenIvmStateSync.setCollectionClockForTesting(() => now)
    OpenIvmStateSync.setObjectListingMsForTesting(Some(0L))
    def collect(): Unit =
      OpenIvmStateSync.pruneGenerations(fs, controlPath, 2, None, 60000L, deleteObjects = true).failure shouldBe None
    try {
      collect()
      Files.exists(orphan) shouldBe true
      now += 60001L
      collect()
      Files.exists(orphan) shouldBe false
      Files.exists(live) shouldBe true
      newApplication(spark)
      assertReady(spark)
    } finally {
      OpenIvmStateSync.setCollectionClockForTesting(null)
      OpenIvmStateSync.setObjectListingMsForTesting(None)
    }
  }

  Seq("missing", "wrong-content").foreach { fault =>
    it(s"rejects a $fault index object before installing any V2 state") {
      val remote = newDir(s"sidecar-$fault")
      val spark  = seeded(remote)
      OpenIvmStateSync.backupNow(spark)
      val victim   = objectFiles(remote).maxBy(Files.size(_))
      val original = Files.readAllBytes(victim)
      val path     = new HadoopPath(victim.toUri)
      val fs       = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
      def replace(bytes: Array[Byte]): Unit = {
        val out = fs.create(path, true)
        try out.write(bytes)
        finally out.close()
      }
      if (fault == "missing") fs.delete(path, false) shouldBe true
      else {
        val wrong = original.clone()
        wrong(0) = (wrong(0) ^ 1).toByte
        replace(wrong) // Keep both the length and the Hadoop checksum valid.
      }
      intercept[IOException](newApplication(spark))
      val root = OpenIvmStatePaths.openIvmRoot(spark)
      Files.notExists(root) shouldBe true

      replace(original)
      OpenIvmStateSync.maybeRestore(spark)
      assertReady(spark)
      read(spark, root, "ordinary") shouldBe Map("generation" -> "first")
    }
  }
}
