package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, FileNotFoundException, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._

class IncrementalStateSyncSpec extends IvmParitySpecBase("incremental-state-sync") with CdfMode {
  private val remote  = new File(warehouseDir, "remote").toPath
  private val control = remote.resolve(".openivm-state-sync")
  private val local   = new File(warehouseDir, "_openivm").toPath

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> remote.toUri.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "true",
    FeatureGate.StateSyncRetainGenerationsKey  -> "2"
  )

  private def reset(cold: Boolean = true): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    if (cold) deleteDir(local.toFile)
  }

  private def freshRoot(): Unit = {
    reset()
    deleteDir(remote.toFile)
    OpenIvmStateSync.maybeRestore(spark)
    Files.createDirectories(local)
  }

  private def records(suffix: String): Vector[Path] = {
    val paths = Files.list(control.resolve("commits"))
    try paths.iterator().asScala.filter(_.getFileName.toString.endsWith(suffix)).toVector.sortBy(_.toString)
    finally paths.close()
  }

  private def snapshot(record: Path): Path = {
    val lines = Files.readAllLines(record, UTF_8)
    lines.size() shouldBe 4
    lines.get(0) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"
    val directory = control.resolve("snapshots").resolve(lines.get(1))
    Files.isRegularFile(directory.resolve("writer")) shouldBe true
    Files.isRegularFile(directory.resolve("manifest.v3")) shouldBe true
    directory
  }

  private def publishLargeFile(): Path = {
    val bytes = new Array[Byte](2 * 1024 * 1024)
    new java.util.Random(510L).nextBytes(bytes)
    val file = Files.write(local.resolve("large"), bytes)
    val hash = OpenIvmSnapshotArchive.sha256(file.toFile)
    OpenIvmStateSync.backupNow(spark)
    objectFor(hash)
  }

  /** The newest object holding the bytes whose SHA-256 is `hash`: the one in the latest publication's namespace. */
  private def objectFor(hash: String): Path = {
    val files = Files.walk(control.resolve("objects-v3"))
    try files.iterator().asScala.filter(_.getFileName.toString == hash).toVector.maxBy(_.getParent.getFileName.toString)
    finally files.close()
  }

  private def interruptCommit(): Unit = {
    val error = new IOException("injected before commit")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw error)
    try intercept[IOException](OpenIvmStateSync.backupNow(spark)) shouldBe error
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  private def advanceRetentionFloor(fs: FileSystem, pending: Path, selected: String): String = {
    val generation = pending.getFileName.toString.stripPrefix(".").stripSuffix(".pending")
    val source     = new HadoopPath(pending.toUri)
    val commit     = new HadoopPath(pending.getParent.resolve(s"$generation.commit").toUri)
    fs.rename(source, commit) shouldBe true
    val result =
      OpenIvmStateSync.pruneGenerations(fs, new HadoopPath(control.toUri), 1, None, 0L, deleteObjects = false)
    result.failure shouldBe empty
    Files.exists(control.resolve("snapshots").resolve(selected)) shouldBe false
    records(".commit").last.getFileName.toString.stripSuffix(".commit")
  }

  it("reuses unchanged data across pruning and omits deleted files on cold restore") {
    freshRoot()
    val removed = Files.write(local.resolve("removed"), Array[Byte](0))
    val blob    = publishLargeFile()
    val hash    = OpenIvmSnapshotArchive.sha256(blob.toFile)
    val first   = snapshot(records(".commit").last)
    val stamp   = FileTime.fromMillis(1000000000000L)
    Files.setLastModifiedTime(blob, stamp)
    Files.delete(removed)
    val changed = local.resolve("changed")
    Seq("second", "third").foreach { value =>
      Files.write(changed, value.getBytes(UTF_8))
      OpenIvmStateSync.backupNow(spark)
      Files.getLastModifiedTime(blob) shouldBe stamp
    }
    records(".commit") should have size 2
    Files.exists(first) shouldBe false
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmSnapshotArchive.sha256(local.resolve("large").toFile) shouldBe hash
    Files.exists(removed) shouldBe false
    new String(Files.readAllBytes(changed), UTF_8) shouldBe "third"
  }

  it("checks a warm RocksDB store and restores the previous commit after an interrupted update") {
    freshRoot()
    val path = local.resolve("example/rocksdb")
    def db   = OpenIvmRocksDBRegistry.getOrOpen(spark, path.toString, Seq("meta"))
    val key  = RocksDBCodec.utf8("key")
    def put(value: String): Unit = {
      val store = db
      store.withBatch(batch => store.put(batch, "meta", key, RocksDBCodec.utf8(value)))
    }
    put("published")
    OpenIvmStateSync.backupNow(spark)
    reset(cold = false)
    OpenIvmStateSync.maybeRestore(spark)
    db.get("meta", key).map(RocksDBCodec.fromUtf8) shouldBe Some("published")
    put("unpublished")
    interruptCommit()
    records(".pending") should have size 1
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    db.get("meta", key).map(RocksDBCodec.fromUtf8) shouldBe Some("published")
    reset(cold = false)
    Files.delete(path.resolve("CURRENT"))
    val stale = intercept[StateSyncWriterException](OpenIvmStateSync.maybeRestore(spark))
    stale.errorClass shouldBe StateSyncWriterException.StaleLocalState
  }

  it("recovers a fully recorded first upload without committing it on the reader's behalf") {
    freshRoot()
    val file = Files.write(local.resolve("first"), Array[Byte](42))
    interruptCommit()
    snapshot(records(".pending").head)
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    Files.readAllBytes(file) shouldBe Array[Byte](42)
    records(".commit") shouldBe empty
  }

  it("uploads afresh a corrupt object it would keep, and a restore refuses one without installing staged files") {
    // Without confirmed reuse, a publication checks every object it keeps, even one its own generation names.
    spark.conf.set(FeatureGate.StateSyncConfirmedReuseEnabledKey, "false")
    try {
      freshRoot()
      val early    = Files.write(local.resolve("a"), Array[Byte](1))
      val blob     = publishLargeFile()
      val original = Files.readAllBytes(blob)
      val corrupt  = original.clone()
      corrupt(0) = (corrupt(0) ^ 1).toByte
      // Rewrite through Hadoop so that the local filesystem's checksum remains valid, keeping the modification time.
      def rewrite(target: Path, bytes: Array[Byte]): Unit = {
        val path = new HadoopPath(target.toUri)
        val time = Files.getLastModifiedTime(target)
        val out  = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
        try out.write(bytes)
        finally out.close()
        Files.setLastModifiedTime(target, time)
      }
      rewrite(blob, corrupt)
      // The publication finds other bytes under that name, so it uploads its own copy under its namespace.
      OpenIvmStateSync.backupNow(spark)
      records(".commit") should have size 2
      val copy = objectFor(OpenIvmSnapshotArchive.sha256(local.resolve("large").toFile))
      copy should not be blob
      Files.readAllBytes(copy) shouldBe original

      rewrite(copy, corrupt)
      reset()
      intercept[IOException](OpenIvmStateSync.maybeRestore(spark)).getMessage should include("checksum")
      Files.exists(early) shouldBe false
      Files.exists(local.resolve("large")) shouldBe false
      rewrite(copy, original)
      OpenIvmStateSync.maybeRestore(spark)
      Files.readAllBytes(early) shouldBe Array[Byte](1)
      OpenIvmSnapshotArchive.sha256(local.resolve("large").toFile) shouldBe OpenIvmSnapshotArchive.sha256(copy.toFile)
    } finally spark.conf.unset(FeatureGate.StateSyncConfirmedReuseEnabledKey)
  }
  it("does not commit a new object tree after losing the writer lease") {
    freshRoot()
    publishLargeFile()
    val committed = records(".commit")
    Files.write(local.resolve("late"), Array[Byte](1))
    val successor =
      StateSyncWriterLeaseSpec.lease(remote, "successor", 60000L, () => System.currentTimeMillis() + 3600000L)
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => successor.acquire(None))
    try {
      intercept[StateSyncWriterException](OpenIvmStateSync.backupNow(spark))
      records(".commit") shouldBe committed
      records(".pending") shouldBe empty
    } finally {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      successor.release()
    }
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    Files.isRegularFile(local.resolve("large")) shouldBe true
    Files.exists(local.resolve("late")) shouldBe false
  }

  it("retries a retained refresh after its Delta write, then continues from a cold V3 restore") {
    freshRoot()
    val source  = "v3_retained_source"
    val mv      = "v3_retained_mv"
    val refresh = s"REFRESH MATERIALIZED VIEW $mv"
    sql(s"CREATE TABLE $source (k INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1), (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k FROM $source WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    ).collect()
    val initial = mvDataVersion(mv)
    val prior   = records(".commit")
    sql(s"INSERT INTO $source VALUES (2)")
    val failure = new IOException("lost refresh publication")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val error = intercept[Exception](sql(refresh).collect())
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    val written = mvDataVersion(mv)
    written should be > initial
    records(".commit") shouldBe prior
    sql(refresh).collect()
    mvDataVersion(mv) shouldBe written
    snapshot(records(".commit").last)
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    sql(s"INSERT INTO $source VALUES (3)")
    sql(refresh).collect()
    assertMvCorrect(mv, "SELECT * FROM VALUES (1), (1), (2), (3) AS t(k)")
  }

  it("reads a V2 archive before publishing the next generation as V3") {
    freshRoot()
    val generation = "0000000000000000001-11111111-1111-1111-1111-111111111111"
    val archive    = Files.createDirectories(control.resolve(s"snapshots/$generation")).resolve("snapshot.zip").toFile
    val file       = Files.write(local.resolve("legacy"), Array[Byte](2))
    val hash       = OpenIvmSnapshotArchive.pack(local.toFile, Seq(file.toFile), archive, _ => ())
    val record     = s"OPENIVM_STATE_SNAPSHOT_V2\n$generation\n${archive.length()}\n$hash\n"
    val commits    = Files.createDirectories(control.resolve("commits"))
    Files.write(commits.resolve(s"$generation.commit"), record.getBytes(UTF_8))
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    Files.readAllBytes(file) shouldBe Array[Byte](2)
    OpenIvmStateSync.backupNow(spark)
    snapshot(records(".commit").last)
    reset()
    OpenIvmStateSync.maybeRestore(spark)
    Files.readAllBytes(file) shouldBe Array[Byte](2)
  }

  it("reselects the latest V3 generation when pruning removes its manifest after selection") {
    freshRoot()
    val first = Files.write(local.resolve("first"), Array[Byte](1))
    OpenIvmStateSync.backupNow(spark)
    val selectedGeneration = records(".commit").last.getFileName.toString.stripSuffix(".commit")
    Files.write(local.resolve("newer"), Array[Byte](2))
    interruptCommit()
    records(".pending") should have size 1
    reset()

    var opened                                 = Vector.empty[String]
    var successor                              = Option.empty[String]
    var hook: (FileSystem, HadoopPath) => Unit = null
    hook = (fs, selectedSnapshot) => {
      opened :+= selectedSnapshot.getName
      if (selectedSnapshot.getName == selectedGeneration && successor.isEmpty) {
        OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(null)
        try successor = Some(advanceRetentionFloor(fs, records(".pending").last, selectedGeneration))
        finally OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(hook)
      }
    }
    OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(hook)
    try OpenIvmStateSync.maybeRestore(spark)
    finally OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(null)

    val latestGeneration = successor.getOrElse(fail("the test did not advance the retention floor"))
    opened shouldBe Vector(selectedGeneration, latestGeneration)
    records(".commit").map(_.getFileName.toString.stripSuffix(".commit")) shouldBe Vector(latestGeneration)
    Files.readAllBytes(first) shouldBe Array[Byte](1)
    Files.readAllBytes(local.resolve("newer")) shouldBe Array[Byte](2)
  }

  it("fails closed when a manifest is missing for a still-committed generation") {
    freshRoot()
    Files.write(local.resolve("published"), Array[Byte](3))
    OpenIvmStateSync.backupNow(spark)
    val manifest = snapshot(records(".commit").last).resolve("manifest.v3")
    reset()
    Files.delete(manifest)

    val error = intercept[IOException](OpenIvmStateSync.maybeRestore(spark))
    error.isInstanceOf[FileNotFoundException] shouldBe false
    error.getMessage should include("committed generation")
    Files.exists(local.resolve("published")) shouldBe false
  }

  it("returns a retryable stale-state error when pruning defeats bounded reselection") {
    freshRoot()
    val state = local.resolve("state")
    Files.write(state, Array[Byte](0))
    OpenIvmStateSync.backupNow(spark)
    (1 to 4).foreach { version =>
      Files.write(state, Array[Byte](version.toByte))
      interruptCommit()
    }
    records(".pending") should have size 4
    reset()

    var opened                                 = Vector.empty[String]
    var hook: (FileSystem, HadoopPath) => Unit = null
    hook = (fs, selectedSnapshot) => {
      val selectedGeneration = selectedSnapshot.getName
      opened :+= selectedGeneration
      val pending = records(".pending").head
      OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(null)
      try advanceRetentionFloor(fs, pending, selectedGeneration)
      finally OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(hook)
    }
    OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(hook)
    try {
      val error = intercept[StateSyncWriterException](OpenIvmStateSync.maybeRestore(spark))
      error.errorClass shouldBe StateSyncWriterException.StaleState
      error.sqlState shouldBe "40001"
      error.retryable shouldBe true
    } finally OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(null)

    opened should have size 4
    opened.distinct should have size 4
    Files.exists(local.resolve("state")) shouldBe false
  }
}

/** A new destination starts without a V3 lineage or explicit opt-in. The local layout must still fence old readers. */
class IncrementalStateSyncUpgradeSpec extends IvmParitySpecBase("incremental-state-sync-upgrade") with CdfMode {
  private val remote = new File(warehouseDir, "new-destination")
  private val local  = new File(warehouseDir, "_openivm")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  it("detects the retained layout in a closed database, then keeps V3 after restart and removal") {
    val db = new OpenIvmRocksDB(
      new File(local, "test/rocksdb").getPath,
      OpenIvmRocksDBConf.default,
      Seq(OpenIvmRocksDB.RetainedBlocks)
    )
    try db.withBatch(batch => db.put(batch, OpenIvmRocksDB.RetainedBlocks, Array[Byte](1), Array[Byte](2)))
    finally db.close()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe false
    OpenIvmStateSync.backupNow(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(local)
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true
    deleteDir(new File(local, "test"))
    Files.write(local.toPath.resolve("loose"), Array[Byte](3))
    OpenIvmStateSync.backupNow(spark)
    val control = remote.toPath.resolve(".openivm-state-sync")
    val commits = Files.list(control.resolve("commits"))
    try {
      val records = commits.iterator().asScala.filter(_.toString.endsWith(".commit")).toVector
      records.size shouldBe 2
      records.foreach { record =>
        Files.readAllLines(record, UTF_8).get(0) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"
      }
    } finally commits.close()
  }
}
