package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmStatePaths,
  RocksDbMvCatalogBackend,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.telemetry.OpenIvmExecutionSpan
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.Timestamp
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, CyclicBarrier, Executors, TimeUnit}
import java.util.UUID
import java.util.Base64

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

private[rocksdb] object DependencyPublisher {
  def main(args: Array[String]): Unit = {
    val Array(root, source) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("dependency-publisher")
      .config("spark.ui.enabled", "false")
      .config(FeatureGate.StatePathKey, root)
      .getOrCreate()
    val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
    try {
      OpenIvmRocksDBRegistry.withTransient(
        spark,
        path,
        OpenIvmStatePaths.SourceDependencyColumnFamilies,
        bounded = true
      ) { _ =>
        MvCatalog.protectLoad(spark, TableIdentifier("other_driver"), Seq(source), "first")
        Files.createFile(new File(root, "published").toPath)
        require(System.in.read() == 1)
      }
      require(System.in.read() == 2)
    } finally spark.stop()
  }
}

private[rocksdb] object OpenIvmRestoreCrashReader {
  val MidReadExit = 73

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("state-sync-crash-reader")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", args(0))
      .config(FeatureGate.StatePathKey, args(0))
      .config(FeatureGate.StateSyncUriKey, args(1))
      .getOrCreate()
    // Stop between reading the dependency and opening the referenced MV, without closing the registry.
    OpenIvmRocksDBRegistry.setAfterSlotSelectionHookForTesting { path =>
      if (path == args(3)) Runtime.getRuntime.halt(MidReadExit)
    }
    MvCatalog.viewsForSource(spark, args(2))
    sys.error("did not reach the restored MV")
  }
}

class OpenIvmRocksDBRegistrySpec extends AnyFunSpec with BeforeAndAfterEach with Matchers {
  private val TestStateSyncKey                = "spark.openivm.test.stateSync.key"
  private val RegistryRaceTimeout             = 30.seconds
  private val SourceSharingAdmissionWidth     = 18
  private val SourceSharingSource             = "source_sharing_base"
  private val NoLiveOrReachableRocksDbHandles = OpenIvmRocksDBRegistry.HandleSnapshot(0, 0, 0)

  private val sparks = ArrayBuffer.empty[SparkSession]
  private val dirs   = ArrayBuffer.empty[File]
  private val json   = new ObjectMapper()

  private def snapshot(spark: SparkSession, path: String, timeoutMs: Long = 1000L): JsonNode =
    json.readTree(OpenIvmMetadataSnapshot.captureIfOpenJson(spark, path, 8192, 8L * 1024 * 1024, timeoutMs))

  private def capturedRows(snapshot: JsonNode, family: String): Map[String, Array[Byte]] =
    snapshot
      .path("column_families")
      .path(family)
      .elements()
      .asScala
      .map { row =>
        RocksDBCodec.fromUtf8(Base64.getDecoder.decode(row.path("key_base64").asText())) ->
          Base64.getDecoder.decode(row.path("value_base64").asText())
      }
      .toMap

  private def assertUnavailable(snapshot: JsonNode, reason: String): Unit = {
    snapshot.path("available").asBoolean() shouldBe false
    snapshot.path("reason").asText() shouldBe reason
    snapshot.has("version") shouldBe false
    snapshot.has("column_families") shouldBe false
  }

  /** Captures the store at `path`, under the state root `root`, as a publication does: where, and how. */
  private def captureClosed(
      spark: SparkSession,
      root: java.nio.file.Path,
      path: String
  ): (java.nio.file.Path, String) = {
    val destination = newDir("closed-capture").getCanonicalFile.toPath.resolve("rocksdb")
    var outcome     = ""
    OpenIvmStateBarrier.withCaptureRootForTesting(root) {
      OpenIvmStateBarrier.withRootForTesting(root) {
        outcome = OpenIvmStateBarrier
          .captureDatabases(spark, Vector(path -> destination), reuse = false, copyClosed = true)
          .head
          .outcome
      }
    }
    destination -> outcome
  }

  /** The files a publication carries from a captured store, with their digests. */
  private def published(capture: java.nio.file.Path): Map[String, String] = {
    val files = Files.walk(capture)
    try
      files
        .iterator()
        .asScala
        .filter(file => Files.isRegularFile(file))
        .filterNot(file => OpenIvmStateSync.isTransientRocksDbFile(file.getFileName.toString))
        .map { file =>
          capture.relativize(file).iterator().asScala.mkString("/") -> OpenIvmSnapshotArchive.sha256(file.toFile)
        }
        .toMap
    finally files.close()
  }

  /** Each file of the store at `path`, with its size and modification time. */
  private def storeFiles(path: String): Map[String, (Long, Long)] =
    new File(path)
      .listFiles()
      .filter(_.isFile)
      .map(file => file.getName -> (file.length() -> file.lastModified()))
      .toMap

  /** Commits `key` to the store at `path`, under the state root `root`. Once a publication there is `verified`, the
    * commit carries its native head.
    */
  private def putRow(
      spark: SparkSession,
      root: java.nio.file.Path,
      path: String,
      key: String,
      verified: Boolean = true
  ): Unit =
    OpenIvmStateBarrier.withRootForTesting(root) {
      if (verified) OpenIvmStateBarrier.verifiedPublication(null, Some("published"))
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
        db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, "meta", RocksDBCodec.utf8(key), Array[Byte](1)))
      }
    }

  private def hasRow(spark: SparkSession, path: String, key: String): Boolean =
    OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"))(_.get("meta", RocksDBCodec.utf8(key)).isDefined)

  override def afterEach(): Unit = {
    OpenIvmRocksDBRegistry.clearAfterSlotSelectionHookForTesting()
    OpenIvmRocksDBRegistry.closeAll()
    sparks.reverse.foreach { spark =>
      try spark.stop()
      catch {
        case _: Throwable => ()
      }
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
    val dir = new File(s"target/test-rocksdb-registry-$prefix-${UUID.randomUUID().toString.take(8)}")
    dir.mkdirs()
    dirs += dir
    dir
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    }
    file.delete()
    ()
  }

  private def newSpark(appName: String, extraConf: Seq[(String, String)] = Seq.empty): SparkSession = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()

    val warehouse = newDir(s"$appName-warehouse")
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName(appName)
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.openivm.stateSync.checkpoint.enabled", "false")
    extraConf.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()

    sparks += spark
    spark
  }

  private def newStateSyncSession(base: SparkSession, key: String): SparkSession = {
    val session = base.newSession()
    session.conf.set(TestStateSyncKey, key)
    session
  }

  /** A state-sync root whose publications are driven directly; a fresh driver drops local state. */
  private final class FirstPublication(name: String) {
    val stateRoot  = newDir(s"$name-local")
    val remoteRoot = newDir(s"$name-remote")
    val spark = newSpark(
      name,
      Seq(
        FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
        FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
      )
    )
    val dbPath  = new File(stateRoot, s"_openivm/mvs/$name/rocksdb").getAbsolutePath
    val control = new File(remoteRoot, ".openivm-state-sync")
    private val fs =
      new org.apache.hadoop.fs.Path(remoteRoot.toURI).getFileSystem(spark.sessionState.newHadoopConf())

    def put(value: String): Unit = {
      val db = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(value)))
    }

    def value: Option[String] =
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", RocksDBCodec.utf8("key"))
        .map(RocksDBCodec.fromUtf8)

    def publishInterruptedBeforeCommit(): Unit = {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new java.io.IOException("commit interrupted"))
      try intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark))
      finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      ()
    }

    def publishInterruptedDuringUpload(): Unit = {
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, _, remote) =>
        fs.create(remote, true).close()
        throw new java.io.IOException("upload interrupted")
      }
      try intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark))
      finally OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
      ()
    }

    def freshDriver(): Unit = {
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
    }

    def localStateFiles: Seq[File] = {
      def walk(file: File): Seq[File] =
        if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.flatMap(walk)
        else if (file.exists()) Seq(file)
        else Seq.empty
      walk(new File(stateRoot, "_openivm"))
    }

    private def names(dir: String, suffix: String): Seq[String] =
      Option(new File(control, dir).list()).toSeq.flatten.filter(_.endsWith(suffix)).sorted

    def commits: Seq[String]   = names("commits", ".commit")
    def pendings: Seq[String]  = names("commits", ".pending")
    def snapshots: Seq[String] = names("snapshots", "")
    def generation: String     = pendings.last.stripPrefix(".").stripSuffix(".pending")
    def pendingRecord: File    = new File(control, s"commits/.$generation.pending")
    def archive: File          = new File(control, s"snapshots/$generation/snapshot.zip")

    def remoteDigests: Map[String, String] = {
      val root = remoteRoot.toPath
      Files
        .walk(root)
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map(path => root.relativize(path).toString -> OpenIvmSnapshotArchive.sha256(path.toFile))
        .toMap
    }

    def overwrite(file: File, bytes: Array[Byte]): Unit = {
      val output = fs.create(new org.apache.hadoop.fs.Path(file.toURI), true)
      try output.write(bytes)
      finally output.close()
    }
  }

  private def waitUntil(timeout: FiniteDuration = 10.seconds)(condition: => Boolean): Unit = {
    val deadline = timeout.fromNow
    while (!condition && deadline.hasTimeLeft()) {
      Thread.sleep(25L)
    }
    condition shouldBe true
  }

  private def waitForStateSyncIdle(session: SparkSession, timeout: FiniteDuration = 10.seconds): Unit =
    waitUntil(timeout) {
      OpenIvmStateSync
        .backupStateSnapshotForTesting(session)
        .contains(
          OpenIvmStateSync.BackupStateSnapshot(running = false, requested = false)
        )
    }

  private def awaitLatch(latch: CountDownLatch, description: String): Unit =
    withClue(s"$description within $RegistryRaceTimeout: ") {
      latch.await(RegistryRaceTimeout.toMillis, TimeUnit.MILLISECONDS) shouldBe true
    }

  private def forkDriver(log: File, main: AnyRef, args: String*): Process = {
    val jvm = java.lang.management.ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val javaBin = new File(System.getProperty("java.home"), "bin/java").getAbsolutePath
    val command = Seq(javaBin) ++ jvm ++ Seq(
      "-cp",
      System.getProperty("java.class.path"),
      main.getClass.getName.stripSuffix("$")
    ) ++ args
    new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log).start()
  }

  private def withPool[A](parallelism: Int)(body: ExecutionContext => A): A = {
    val pool = Executors.newFixedThreadPool(parallelism)
    try body(ExecutionContext.fromExecutorService(pool))
    finally {
      pool.shutdownNow()
      pool.awaitTermination(RegistryRaceTimeout.toMillis, TimeUnit.MILLISECONDS)
      ()
    }
  }

  private def withParkedSlotSelections[A](dbPaths: Set[String], expectedSelections: Int = -1)(
      body: (CountDownLatch, CountDownLatch) => A
  ): A = {
    val selected = new CountDownLatch(if (expectedSelections < 0) dbPaths.size else expectedSelections)
    val release  = new CountDownLatch(1)
    OpenIvmRocksDBRegistry.setAfterSlotSelectionHookForTesting { selectedPath =>
      if (dbPaths.contains(selectedPath)) {
        selected.countDown()
        if (!release.await(RegistryRaceTimeout.toMillis, TimeUnit.MILLISECONDS)) {
          throw new AssertionError(s"slot selection was not released for $selectedPath")
        }
      }
    }
    try body(selected, release)
    finally {
      release.countDown()
      OpenIvmRocksDBRegistry.clearAfterSlotSelectionHookForTesting()
    }
  }

  private def sourceSharingMeta(index: Int, generation: String): MvMetadata =
    MvMetadata(
      name = TableIdentifier(s"source_sharing_mv_$index", Some("registry_source_sharing")),
      querySql = s"SELECT id FROM $SourceSharingSource WHERE generation = '$generation'",
      refreshType = 0,
      refreshTypeName = "SIMPLE_PROJECTION",
      lastVersion = 0L,
      sourceTables = Seq(SourceSharingSource),
      sourceSchemaFingerprint = MvCatalog.schemaFingerprint(
        Map(SourceSharingSource -> StructType(Seq(StructField("id", StringType))))
      ),
      location = s"source-sharing-$generation-$index",
      createdAt = new Timestamp(1700000000000L),
      properties = Map("generation" -> generation)
    )

  describe("OpenIvmRocksDBRegistry") {
    it("snapshot API reports absent paths without opening, restoring, or creating slots and files") {
      val spark  = newSpark("registry-snapshot-absent")
      val absent = new File(newDir("snapshot-absent-parent"), "not-created")
      val before = OpenIvmRocksDBRegistry.handleSnapshotForTesting
      assertUnavailable(snapshot(spark, absent.getAbsolutePath), "absent")
      assertUnavailable(snapshot(spark, absent.toURI.toString), "absent")
      absent.exists() shouldBe false
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe before
    }

    it("snapshot API returns immutable versioned metadata and binary values without writes or native reopen") {
      val spark = newSpark("registry-snapshot-values")
      val dir   = newDir("snapshot-values")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, OpenIvmMetadataSnapshot.ColumnFamilies)
      val query = "(\nSELECT id FROM sample_source VERSION AS OF 7\n)"
      val sourceTables = RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("db.one"), RocksDBCodec.utf8("db.two")))
      val values = Seq(
        ("meta", "query_sql", RocksDBCodec.utf8(query)),
        ("meta", "source_tables", sourceTables),
        ("properties", "_ivm_watermark:db.one", RocksDBCodec.utf8("v:7")),
        ("cdf_watermarks", "db.one", RocksDBCodec.encodeLongBE(7L)),
        ("consumed", "staging-path", Array.emptyByteArray),
        ("dependent_mvs", "db.consumer", Array.emptyByteArray),
        ("staging", "staging-record", RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("insert"))))
      )
      db.withBatch { batch =>
        values.foreach { case (family, key, value) => db.put(batch, family, RocksDBCodec.utf8(key), value) }
      }
      val version = db.currentVersion
      db.markDirtyForTesting(Seq("meta"))
      db.setAfterRawOpenHookForTesting(() => fail("snapshot reopened RocksDB"))
      db.setBeforeFlushHookForTesting(_ => fail("snapshot flushed RocksDB"))
      db.setBeforeSyncWalHookForTesting(() => fail("snapshot synced the WAL"))
      db.setAfterManifestHookForTesting(() => fail("snapshot wrote a manifest"))
      val captured =
        try {
          // Verify the exact static Java entry point Py4J calls, not Scala's MODULE$ implementation.
          val method = Class
            .forName("org.openivm.spark.common.rocksdb.OpenIvmMetadataSnapshot")
            .getMethod("captureIfOpenJson", classOf[SparkSession], classOf[String])
          val encoded = method.invoke(null, spark, dir.getAbsolutePath).asInstanceOf[String]
          val result  = json.readTree(encoded)
          result.path("schema_id").asText() shouldBe "openivm.metadata-snapshot"
          result.path("schema_version").asInt() shouldBe 1
          result.path("available").asBoolean() shouldBe true
          result.path("version").asLong() shouldBe version
          result.path("entry_count").asInt() shouldBe values.size
          result.path("byte_count").asLong() shouldBe values.map { case (_, key, value) =>
            RocksDBCodec.utf8(key).length.toLong + value.length
          }.sum
          result.path("absent_column_families").size() shouldBe 0
          result.path("column_families").has("__openivm_txn") shouldBe false
          values.foreach { case (family, key, value) =>
            capturedRows(result, family)(key).toSeq shouldBe value.toSeq
          }
          db.currentVersion shouldBe version
          encoded
        } finally {
          db.setAfterRawOpenHookForTesting(() => ())
          db.setBeforeFlushHookForTesting(_ => ())
          db.setBeforeSyncWalHookForTesting(() => ())
          db.setAfterManifestHookForTesting(() => ())
        }
      db.withBatch(batch =>
        db.put(batch, "properties", RocksDBCodec.utf8("_ivm_watermark:db.one"), RocksDBCodec.utf8("v:8"))
      )
      OpenIvmRocksDBRegistry.close(dir.getAbsolutePath)
      RocksDBCodec.fromUtf8(capturedRows(json.readTree(captured), "meta")("query_sql")) shouldBe query
      RocksDBCodec.fromUtf8(capturedRows(json.readTree(captured), "properties")("_ivm_watermark:db.one")) shouldBe "v:7"
      assertUnavailable(snapshot(spark, dir.getAbsolutePath), "absent")
    }

    it("snapshot API distinguishes missing families and rejects limits without returning partial metadata") {
      val spark = newSpark("registry-snapshot-bounds")
      val dir   = newDir("snapshot-bounds")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      db.withBatch { batch =>
        db.put(batch, "meta", RocksDBCodec.utf8("a"), RocksDBCodec.utf8("one"))
        db.put(batch, "meta", RocksDBCodec.utf8("b"), new Array[Byte](8192))
      }
      val before   = db.currentVersion
      val complete = snapshot(spark, dir.getAbsolutePath)
      complete.path("available").asBoolean() shouldBe true
      complete.path("absent_column_families").elements().asScala.map(_.asText()).toSet shouldBe
        OpenIvmMetadataSnapshot.ColumnFamilies.filterNot(_ == "meta").toSet
      val countLimited =
        json.readTree(OpenIvmMetadataSnapshot.captureIfOpenJson(spark, dir.getAbsolutePath, 1, 16384L, 1000L))
      val byteLimited =
        json.readTree(OpenIvmMetadataSnapshot.captureIfOpenJson(spark, dir.getAbsolutePath, 10, 4L, 1000L))
      assertUnavailable(countLimited, "limit_exceeded")
      assertUnavailable(byteLimited, "limit_exceeded")
      db.currentVersion shouldBe before
      snapshot(spark, dir.getAbsolutePath).path("available").asBoolean() shouldBe true
      an[IllegalArgumentException] should be thrownBy
        OpenIvmMetadataSnapshot.captureIfOpenJson(spark, dir.getAbsolutePath, 0, 1024L, 1000L)
      an[IllegalArgumentException] should be thrownBy
        OpenIvmMetadataSnapshot.captureIfOpenJson(spark, dir.getAbsolutePath, 10, 16777217L, 1000L)
    }

    it("snapshot API refuses directly closed and foreign-owned handles without adopting or reopening them") {
      val spark = newSpark("registry-snapshot-ownership")
      val dir   = newDir("snapshot-ownership")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      val appId = spark.sparkContext.applicationId
      OpenIvmRocksDBRegistry.overrideAppIdsForTesting(dir.getAbsolutePath, Set("other-app"))
      assertUnavailable(snapshot(spark, dir.getAbsolutePath), "not_owned")
      OpenIvmRocksDBRegistry.closeAllForSparkContext(appId)
      db.currentVersion shouldBe 0L
      OpenIvmRocksDBRegistry.overrideAppIdsForTesting(dir.getAbsolutePath, Set(appId))
      db.close()
      db.setAfterRawOpenHookForTesting(() => fail("snapshot reopened a directly closed handle"))
      assertUnavailable(snapshot(spark, dir.getAbsolutePath), "not_open")
      spark.stop()
      assertUnavailable(snapshot(spark, dir.getAbsolutePath), "application_stopped")
    }

    it("snapshot API never opens a multi-process wrapper, even inside an existing native session") {
      val spark = newSpark("registry-snapshot-multi-process", Seq("spark.openivm.rocksdb.multiProcess" -> "true"))
      val dir   = newDir("snapshot-multi-process")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      db.conf.multiProcess shouldBe true
      val observer = Thread.currentThread()
      db.setAfterRawOpenHookForTesting(() => {
        if (Thread.currentThread() eq observer) fail("snapshot opened an idle multi-process wrapper")
      })
      assertUnavailable(snapshot(spark, dir.getAbsolutePath), "not_open")
      db.setAfterRawOpenHookForTesting(() => ())
      db.withSession {
        assertUnavailable(snapshot(spark, dir.getAbsolutePath), "multi_process")
      }
    }

    it("snapshot API does not expose a reentrant in-progress logical write") {
      val spark = newSpark("registry-snapshot-writing")
      val dir   = newDir("snapshot-writing")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      db.withBatch { batch =>
        db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value"))
        assertUnavailable(snapshot(spark, dir.getAbsolutePath), "write_in_progress")
      }
      snapshot(spark, dir.getAbsolutePath).path("version").asLong() shouldBe 1L
    }

    it("snapshot API leases exclude registry close/delete and direct close but never serialize unrelated paths") {
      val spark = newSpark("registry-snapshot-lifetime")
      val other = newDir("snapshot-independent")
      OpenIvmRocksDBRegistry.getOrOpen(spark, other.getAbsolutePath, Seq("meta"))
      Seq(false, true).foreach { directClose =>
        val dir = newDir(s"snapshot-close-$directClose")
        val db  = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
        db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
        val leased       = new CountDownLatch(1)
        val release      = new CountDownLatch(1)
        val closeStarted = new CountDownLatch(1)
        val closed       = new CountDownLatch(1)
        db.setBeforeMetadataSnapshotHookForTesting(() => {
          leased.countDown()
          awaitLatch(release, "snapshot lease release")
        })
        withPool(3) { ec =>
          val inspecting = Future(snapshot(spark, dir.getAbsolutePath, 5000L))(ec)
          try {
            awaitLatch(leased, "snapshot native lifetime lease")
            assertUnavailable(snapshot(spark, dir.getAbsolutePath, 50L), "busy")
            val closing = Future {
              closeStarted.countDown()
              if (directClose) db.close()
              else OpenIvmRocksDBRegistry.closeAndDelete(dir.getAbsolutePath)(path => deleteRecursively(new File(path)))
              closed.countDown()
            }(ec)
            awaitLatch(closeStarted, "close attempted during inspection")
            closed.await(150L, TimeUnit.MILLISECONDS) shouldBe false
            val independent = Future(snapshot(spark, other.getAbsolutePath))(ec)
            Await.result(independent, 2.seconds).path("available").asBoolean() shouldBe true
            release.countDown()
            val result = Await.result(inspecting, RegistryRaceTimeout)
            Await.result(closing, RegistryRaceTimeout)
            result.path("available").asBoolean() shouldBe true
            result.path("version").asLong() shouldBe 1L
            RocksDBCodec.fromUtf8(capturedRows(result, "meta")("key")) shouldBe "value"
            assertUnavailable(snapshot(spark, dir.getAbsolutePath), if (directClose) "not_open" else "absent")
            if (!directClose) dir.exists() shouldBe false
          } finally {
            release.countDown()
            db.setBeforeMetadataSnapshotHookForTesting(() => ())
          }
        }
      }
    }

    it("snapshot API has a bounded wait for an occupied native session and releases its registry lease") {
      val spark   = newSpark("registry-snapshot-busy")
      val dir     = newDir("snapshot-busy")
      val db      = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      withPool(2) { ec =>
        val writing = Future {
          db.withSession {
            entered.countDown()
            awaitLatch(release, "busy session release")
          }
        }(ec)
        try {
          awaitLatch(entered, "busy native session")
          val reading = Future(snapshot(spark, dir.getAbsolutePath, 50L))(ec)
          assertUnavailable(Await.result(reading, 2.seconds), "busy")
        } finally release.countDown()
        Await.result(writing, RegistryRaceTimeout)
      }
      snapshot(spark, dir.getAbsolutePath).path("available").asBoolean() shouldBe true
      OpenIvmRocksDBRegistry.close(dir.getAbsolutePath)
    }

    it("finishes a staging stamp and a delete ahead of a queued capture") {
      val spark = newSpark("staging-stamp-order", Seq(FeatureGate.StatePathKey -> newDir("stamps").getAbsolutePath))
      val root  = OpenIvmStateBarrier.root(spark)
      val table = "default.stamp_order"
      StagingCatalog.record(spark, StagingDelta(table, "INSERT", "old", new Timestamp(1), Nil))
      val stamping = new CountDownLatch(1)
      val release  = new CountDownLatch(1)
      val paused = new Timestamp(2) {
        override def getTime: Long = {
          stamping.countDown()
          awaitLatch(release, "release stamp")
          super.getTime
        }
      }
      withPool(3) { ec =>
        val writing = Future(StagingCatalog.record(spark, StagingDelta(table, "INSERT", "new", paused, Nil)))(ec)
        try {
          awaitLatch(stamping, "writer inside stamp lock")
          val worker = Promise[Thread]()
          val deleting = Future {
            OpenIvmStateBarrier.withMutationRootForTesting(root) {
              worker.success(Thread.currentThread())
              StagingCatalog.removeStagingPathEverywhere(spark, "old")
            }
          }(ec)
          val thread = Await.result(worker.future, 5.seconds)
          waitUntil(5.seconds)(
            thread.getState == Thread.State.BLOCKED && thread.getStackTrace.exists(_.getMethodName.contains("Stamp"))
          )
          val capturing = Future(OpenIvmStateBarrier.withCaptureRootForTesting(root)(()))(ec)
          waitUntil(5.seconds)(OpenIvmStateBarrier.captureQueuedForTesting(root))
          release.countDown()
          Await.result(writing, 5.seconds)
          Await.result(deleting, 5.seconds)
          Await.result(capturing, 5.seconds)
          StagingCatalog.referencedStagingPaths(spark) shouldBe Set("new")
        } finally release.countDown()
      }
    }

    it("orders abandoned recovery before a queued capture without holding the ledger slot") {
      val spark = newSpark("registry-recovery-order", Seq(OpenIvmRocksDBConf.LockTimeoutKey -> "2s"))
      val root  = newDir("recovery-order").getCanonicalFile.toPath
      val path  = root.resolve("rocksdb").toString
      val conf  = OpenIvmRocksDBConf.fromSpark(spark)
      putRow(spark, root, path, "before")

      withPool(2) { ec =>
        val capturing  = Promise[Unit]()
        val worker     = Promise[Thread]()
        var recovering = Option.empty[Future[Boolean]]
        OpenIvmStateBarrier.withMutationRootForTesting(root) {
          Future(OpenIvmStateBarrier.withCaptureRootForTesting(root) { capturing.success(()); () })(ec)
          waitUntil(5.seconds)(OpenIvmStateBarrier.captureQueuedForTesting(root))
          val recovery = Future {
            worker.success(Thread.currentThread())
            OpenIvmRocksDBRegistry.recoverAbandoned(path, conf, 10.seconds.fromNow.time.toNanos)
          }(ec)
          recovering = Some(recovery)
          val thread = Await.result(worker.future, 5.seconds)
          waitUntil(5.seconds)(thread.getState == Thread.State.WAITING && !recovery.isCompleted)
          OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"), bounded = true) { db =>
            db.withBatch { batch =>
              OpenIvmRocksDBBatchOps.put(db, batch, "meta", RocksDBCodec.utf8("during"), Array[Byte](1))
            }
          }
        }
        Await.result(capturing.future, 5.seconds)
        Await.result(recovering.get, 5.seconds) shouldBe true
        hasRow(spark, path, "during") shouldBe true
      }
    }

    it("snapshot API waits for the checkpoint root without holding the registry slot") {
      val spark       = newSpark("registry-snapshot-checkpoint-order")
      val root        = newDir("snapshot-checkpoint-order").getCanonicalFile.toPath
      val path        = root.resolve("rocksdb").toString
      val destination = newDir("snapshot-checkpoint-copy").toPath.resolve("rocksdb")
      val db          = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
      db.setAfterRawOpenHookForTesting(() => fail("snapshot reopened RocksDB"))
      val started = new CountDownLatch(1)
      withPool(1) { ec =>
        var inspecting = Option.empty[Future[JsonNode]]
        try {
          OpenIvmStateBarrier.withCaptureRootForTesting(root) {
            inspecting = Some(Future {
              started.countDown()
              snapshot(spark, path, 5000L)
            }(ec))
            awaitLatch(started, "inspection attempted during checkpoint capture")
            waitUntil(2.seconds)(OpenIvmStateBarrier.captureQueuedForTesting(root))
            // Probe the checkpoint's slot acquisition with a budget, so the old
            // lock inversion fails deterministically instead of wedging the JVM.
            withClue("checkpoint root owner cannot lease the registry slot: ") {
              snapshot(spark, path).path("available").asBoolean() shouldBe true
            }
            OpenIvmStateBarrier.withRootForTesting(root) {
              OpenIvmStateBarrier.captureDatabases(spark, Vector(path -> destination), reuse = false)
            }
            Files.isRegularFile(destination.resolve("CURRENT")) shouldBe true
          }
          val result = Await.result(inspecting.get, RegistryRaceTimeout)
          result.path("available").asBoolean() shouldBe true
          result.path("version").asLong() shouldBe 1L
          RocksDBCodec.fromUtf8(capturedRows(result, "meta")("key")) shouldBe "value"
        } finally {
          inspecting.foreach(Await.ready(_, RegistryRaceTimeout))
          db.setAfterRawOpenHookForTesting(() => ())
        }
      }
    }

    it("publishes a closed store's last capture again, without opening the store, while it is unchanged") {
      val spark = newSpark("registry-closed-capture-replay")
      val root  = newDir("closed-capture-replay").getCanonicalFile.toPath
      val path  = root.resolve("rocksdb").toString
      putRow(spark, root, path, "key")
      val (opened, first) = captureClosed(spark, root, path)
      val files           = storeFiles(path)
      val (copied, again) = captureClosed(spark, root, path)
      Seq(first, again) shouldBe Seq("fresh", "closed")
      // An open would have written a new MANIFEST and write-ahead log into the store.
      storeFiles(path) shouldBe files
      published(copied) shouldBe published(opened)
      hasRow(spark, copied.toString, "key") shouldBe true
    }

    it("replays an empty closed retained family as V3 without claiming an open sequence") {
      val spark = newSpark("registry-closed-empty-retained")
      val root  = newDir("closed-empty-retained").getCanonicalFile.toPath
      val path  = root.resolve("rocksdb").toString
      val db    = new OpenIvmRocksDB(path, OpenIvmRocksDBConf.default, Seq(OpenIvmRocksDB.RetainedBlocks))
      try db.get(OpenIvmRocksDB.RetainedBlocks, Array[Byte](1)) shouldBe None
      finally db.close()
      captureClosed(spark, root, path)._2 shouldBe "fresh"
      val destination = newDir("empty-replay").toPath.resolve("rocksdb")
      OpenIvmStateBarrier.withCaptureRootForTesting(root) {
        OpenIvmStateBarrier.withRootForTesting(root) {
          val replay = OpenIvmStateBarrier
            .captureDatabases(spark, Vector(path -> destination), reuse = false, copyClosed = true)
            .head
          replay.outcome shouldBe "closed"
          replay.requiresV3 shouldBe true
          replay.sequence shouldBe None
        }
      }
    }

    it("opens a closed store again to capture it once it changed since its last capture") {
      val spark = newSpark("registry-closed-capture-changed")
      val root  = newDir("closed-capture-changed").getCanonicalFile.toPath
      val path  = root.resolve("rocksdb").toString
      putRow(spark, root, path, "first")
      captureClosed(spark, root, path)._2 shouldBe "fresh"
      captureClosed(spark, root, path)._2 shouldBe "closed"
      putRow(spark, root, path, "second")
      val (capture, outcome) = captureClosed(spark, root, path)
      outcome shouldBe "fresh"
      hasRow(spark, capture.toString, "second") shouldBe true
    }

    it("publishes a closed store's capture again only once its newest commit has its native head") {
      val spark = newSpark("registry-closed-capture-head")
      val root  = newDir("closed-capture-head").getCanonicalFile.toPath
      val path  = root.resolve("rocksdb").toString
      // Before any publication is verified, a commit has no head and a capture cannot seal it.
      putRow(spark, root, path, "key", verified = false)
      captureClosed(spark, root, path)._2 shouldBe "fresh"
      captureClosed(spark, root, path)._2 shouldBe "fresh"
      // Once one is, the next capture seals the commit, and the one after publishes that capture again.
      OpenIvmStateBarrier.withRootForTesting(root)(OpenIvmStateBarrier.verifiedPublication(null, Some("published")))
      val (sealing, opened) = captureClosed(spark, root, path)
      val (copied, again)   = captureClosed(spark, root, path)
      Seq(opened, again) shouldBe Seq("fresh", "closed")
      published(copied) shouldBe published(sealing)
    }

    it("snapshot API bounds registry and direct inspection waits at the checkpoint root") {
      val spark   = newSpark("registry-snapshot-checkpoint-timeout")
      val root    = newDir("snapshot-checkpoint-timeout").getCanonicalFile.toPath
      val path    = root.resolve("rocksdb").toString
      val db      = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      db.setAfterRawOpenHookForTesting(() => fail("snapshot reopened RocksDB"))
      withPool(3) { ec =>
        val capturing = Future {
          OpenIvmStateBarrier.withCaptureRootForTesting(root) {
            entered.countDown()
            awaitLatch(release, "checkpoint root release")
          }
        }(ec)
        try {
          awaitLatch(entered, "checkpoint root acquired")
          val registry = Future(snapshot(spark, path, 50L))(ec)
          val direct = Future {
            db.captureMetadataIfOpen(new OpenIvmMetadataSnapshot.Budget(8192, 8L * 1024 * 1024, 50L))
          }(ec)
          try {
            assertUnavailable(Await.result(registry, 2.seconds), "busy")
            Await.result(direct, 2.seconds) shouldBe Left("busy")
          } finally {
            release.countDown()
            Await.ready(registry, RegistryRaceTimeout)
            Await.ready(direct, RegistryRaceTimeout)
          }
        } finally {
          release.countDown()
          Await.result(capturing, RegistryRaceTimeout)
          db.setAfterRawOpenHookForTesting(() => ())
        }
      }
      snapshot(spark, path).path("available").asBoolean() shouldBe true
    }

    it("snapshot API returns no partial metadata when the scan budget expires") {
      val spark = newSpark("registry-snapshot-timeout")
      val dir   = newDir("snapshot-timeout")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dir.getAbsolutePath, Seq("meta"))
      db.setBeforeMetadataSnapshotHookForTesting(() => Thread.sleep(40L))
      try assertUnavailable(snapshot(spark, dir.getAbsolutePath, 5L), "timeout")
      finally db.setBeforeMetadataSnapshotHookForTesting(() => ())
      snapshot(spark, dir.getAbsolutePath).path("available").asBoolean() shouldBe true
    }

    it("returns the same instance for repeated opens of the same path") {
      val spark = newSpark("registry-same-instance")
      val dbDir = newDir("same-instance-db")

      val first  = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta", "props"))
      val second = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))

      first should be theSameInstanceAs second
    }

    it("allows column-family subsets and rejects missing column families with a clear message") {
      val spark = newSpark("registry-cf-subset")
      val dbDir = newDir("cf-subset-db")

      val first  = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta", "props"))
      val second = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))

      first should be theSameInstanceAs second

      val error = intercept[IllegalArgumentException] {
        OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta", "staging"))
      }
      error.getMessage should include("staging")
      error.getMessage should include("Registered column families")
    }

    it("prunes without waiting for a thread that uses the store") {
      val spark = newSpark("registry-prune-busy")
      val path  = newDir("prune-busy-db").getCanonicalPath
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"))(_ => ())

      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val user = Future(OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { _ =>
        entered.countDown()
        awaitLatch(release, "the store was not released")
      })
      try {
        awaitLatch(entered, "the store was not opened")
        // A prune that waits holds the registry's map bin, and with it other stores, until the user is done.
        Await.result(Future(OpenIvmRocksDBRegistry.pruneSlotIfEmpty(path)), 10.seconds)
      } finally release.countDown()
      Await.result(user, RegistryRaceTimeout)
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
    }

    it("hands a transient store to the threads that already wait for it and closes it after the last") {
      val spark = newSpark("registry-handover")
      val path  = newDir("handover-db").getCanonicalPath
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"))(_ => ())

      def put(db: OpenIvmRocksDB, key: String): Unit =
        db.withBatch(OpenIvmRocksDBBatchOps.put(db, _, "meta", RocksDBCodec.utf8(key), RocksDBCodec.utf8(key)))
      val used   = java.util.Collections.synchronizedList(new java.util.ArrayList[OpenIvmRocksDB]())
      val failed = new AtomicInteger(0)
      val waiters = (0 until 6).map { i =>
        new Thread(() =>
          try
            OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
              used.add(db)
              put(db, s"key$i")
              if (i == 3) throw new IllegalArgumentException("the body failed")
            }
          catch { case _: IllegalArgumentException => failed.incrementAndGet(); () }
        )
      }
      var first: OpenIvmRocksDB = null
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
        first = db
        waiters.foreach(_.start())
        waitUntil()(waiters.forall(_.getState == Thread.State.WAITING))
      }
      waiters.foreach(_.join(RegistryRaceTimeout.toMillis))
      failed.get() shouldBe 1
      used.size() shouldBe 6
      used.get(0) should be theSameInstanceAs first
      // Only the failed body closes the store before the queue is empty.
      used.asScala.map(System.identityHashCode).distinct.size should be <= 2
      used.asScala.foreach(db => db.isClosed shouldBe true)
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
        (0 until 6).foreach(i => db.get("meta", RocksDBCodec.utf8(s"key$i")).isDefined shouldBe true)
      }
    }

    it("keeps every write while transient users, kept handles and closes compete for one store") {
      val spark = newSpark("registry-handover-race")
      val path  = newDir("handover-race-db").getCanonicalPath
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"))(_ => ())
      withPool(8) { pool =>
        val work = (0 until 8).map { t =>
          Future {
            (0 until 15).foreach { i =>
              if (t == 0) OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
              else if (t == 1) OpenIvmRocksDBRegistry.close(path)
              else
                OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
                  val key = RocksDBCodec.utf8(s"$t-$i")
                  db.withBatch(OpenIvmRocksDBBatchOps.put(db, _, "meta", key, key))
                }
            }
          }(pool)
        }
        work.foreach(Await.result(_, 2.minutes))
      }
      OpenIvmRocksDBRegistry.close(path)
      OpenIvmRocksDBRegistry.handleSnapshotForTesting.liveHandleCount shouldBe 0
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta")) { db =>
        for (t <- 2 until 8; i <- 0 until 15) db.get("meta", RocksDBCodec.utf8(s"$t-$i")).isDefined shouldBe true
      }
    }

    it("closes only the databases associated with the given Spark application id") {
      val spark = newSpark("registry-app-id")
      val appId = spark.sparkContext.applicationId

      val dbOneDir = newDir("app-one-db")
      val dbTwoDir = newDir("app-two-db")

      val dbOne = OpenIvmRocksDBRegistry.getOrOpen(spark, dbOneDir.getAbsolutePath, Seq("meta"))
      val dbTwo = OpenIvmRocksDBRegistry.getOrOpen(spark, dbTwoDir.getAbsolutePath, Seq("meta"))

      OpenIvmRocksDBRegistry.overrideAppIdsForTesting(dbTwoDir.getAbsolutePath, Set("other-app"))
      OpenIvmRocksDBRegistry.closeAllForSparkContext(appId)

      an[IllegalStateException] should be thrownBy dbOne.currentVersion
      noException should be thrownBy dbTwo.currentVersion
    }

    it("closes everything idempotently") {
      val spark = newSpark("registry-close-all")
      val dbDir = newDir("close-all-db")
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))

      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmRocksDBRegistry.closeAll()

      an[IllegalStateException] should be thrownBy db.currentVersion
    }

    it("retires old manifests and compacts table files of a store opened for one operation at a time") {
      val spark  = newSpark("registry-transient-maintenance")
      val dbDir  = newDir("transient-maintenance-db")
      val writes = 2 * OpenIvmRocksDBConf.default.compactionThresholdSstCount
      (1 to writes).foreach { index =>
        OpenIvmRocksDBRegistry.withTransient(spark, dbDir.getAbsolutePath, Seq("meta")) { db =>
          db.withBatch(batch =>
            OpenIvmRocksDBBatchOps.put(db, batch, "meta", RocksDBCodec.utf8(s"k$index"), Array[Byte](1))
          )
        }
      }
      val manifests = new File(dbDir, "openivm-manifests").list().filter(_.startsWith("MANIFEST-"))
      manifests.length should be <= OpenIvmRocksDBConf.default.minVersionsToRetain + 1
      // Each write leaves a table file in each of its two families; compaction runs once they pass the threshold.
      dbDir.list().count(_.endsWith(".sst")) should be <= OpenIvmRocksDBConf.default.compactionThresholdSstCount + 2
      OpenIvmRocksDBRegistry.withTransient(spark, dbDir.getAbsolutePath, Seq("meta")) { db =>
        (1 to writes).forall(index => db.get("meta", RocksDBCodec.utf8(s"k$index")).isDefined) shouldBe true
      }
    }

    it("waits for same-path reopen while allowing other paths to open") {
      val spark    = newSpark("registry-reopen-race")
      val dbDir    = newDir("reopen-db")
      val otherDir = newDir("reopen-other-db")
      val db       = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))

      val closeEntered = new CountDownLatch(1)
      val releaseClose = new CountDownLatch(1)
      db.setBeforeCloseHookForTesting(() => {
        closeEntered.countDown()
        releaseClose.await(5, TimeUnit.SECONDS) shouldBe true
      })

      val closeFuture = Future {
        OpenIvmRocksDBRegistry.close(dbDir.getAbsolutePath)
      }
      closeEntered.await(5, TimeUnit.SECONDS) shouldBe true

      val reopened = new AtomicBoolean(false)
      val reopenFuture = Future {
        val reopenedDb = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))
        reopened.set(true)
        reopenedDb
      }

      Thread.sleep(100L)
      reopened.get() shouldBe false

      val otherDb = OpenIvmRocksDBRegistry.getOrOpen(spark, otherDir.getAbsolutePath, Seq("meta"))
      noException should be thrownBy otherDb.currentVersion

      releaseClose.countDown()
      Await.result(closeFuture, 10.seconds)
      val reopenedDb = Await.result(reopenFuture, 10.seconds)

      reopenedDb should not be theSameInstanceAs(db)
      noException should be thrownBy reopenedDb.currentVersion
    }

    it("does not shut down active users opened while closeAll is in progress") {
      val spark       = newSpark("registry-close-all-race")
      val closingDir  = newDir("close-all-race-db")
      val survivorDir = newDir("close-all-survivor-db")
      val closingDb   = OpenIvmRocksDBRegistry.getOrOpen(spark, closingDir.getAbsolutePath, Seq("meta"))

      val closeEntered = new CountDownLatch(1)
      val releaseClose = new CountDownLatch(1)
      closingDb.setBeforeCloseHookForTesting(() => {
        closeEntered.countDown()
        releaseClose.await(5, TimeUnit.SECONDS) shouldBe true
      })

      val closeAllFuture = Future {
        OpenIvmRocksDBRegistry.closeAll()
      }
      closeEntered.await(5, TimeUnit.SECONDS) shouldBe true

      val survivor = OpenIvmRocksDBRegistry.getOrOpen(spark, survivorDir.getAbsolutePath, Seq("meta"))
      survivor.withBatch { batch =>
        survivor.put(batch, "meta", RocksDBCodec.utf8("k"), RocksDBCodec.utf8("v"))
      }

      releaseClose.countDown()
      Await.result(closeAllFuture, 10.seconds)

      OpenIvmMaintenanceCoordinator.isRunning shouldBe true
      noException should be thrownBy survivor.currentVersion
    }

    it("keeps one canonical slot when a getOrOpen races a concurrent close+prune") {
      val spark = newSpark("registry-orphan-race")
      val dbDir = newDir("orphan-race-db")
      val db1   = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))

      val closeEntered = new CountDownLatch(1)
      val releaseClose = new CountDownLatch(1)
      db1.setBeforeCloseHookForTesting(() => {
        closeEntered.countDown()
        releaseClose.await(5, TimeUnit.SECONDS) shouldBe true
      })

      // Close pauses mid-flight while a concurrent getOrOpen fetches the slot
      // that is about to be pruned and blocks on the slot lock.
      val closeFuture = Future(OpenIvmRocksDBRegistry.close(dbDir.getAbsolutePath))
      closeEntered.await(5, TimeUnit.SECONDS) shouldBe true
      val reopenFuture =
        Future(OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta")))
      Thread.sleep(100L)

      releaseClose.countDown()
      Await.result(closeFuture, 10.seconds)
      val reopenedDb = Await.result(reopenFuture, 10.seconds)

      // A later getOrOpen must return the SAME instance as the raced reopen:
      // the retired slot was never re-populated into an orphan holding the
      // native LOCK (which a fresh slot would then fail to acquire with
      // "lock hold by current process").
      val afterDb = OpenIvmRocksDBRegistry.getOrOpen(spark, dbDir.getAbsolutePath, Seq("meta"))
      afterDb should be theSameInstanceAs reopenedDb
      reopenedDb should not be theSameInstanceAs(db1)
      noException should be thrownBy afterDb.currentVersion
    }

    it("never orphans a per-path RocksDB lock under concurrent getOrOpen + close") {
      // Reproduces the DROP-cleanup race: many threads open + write + close the
      // same small set of paths (as concurrent DROP MATERIALIZED VIEW / DROP
      // TABLE cleanups do). Before the retire-on-prune fix a pruned slot could
      // be re-populated into an orphan, and the next open of that path failed
      // with `RocksDBException: lock hold by current process`.
      //
      // `close(path)` invalidates the shared registry handle for ALL current
      // holders. A concurrent close racing another thread's getOrOpen+write
      // therefore produces IllegalStateException("already closed") — a
      // test-induced shared-handle use-after-close that is tolerated here as
      // distinct from an orphaned-lock failure. RocksDBException "lock hold by
      // current process" / "No locks available" and all other exceptions are
      // real failures and are surfaced unconditionally.
      //
      // After the stress: closeAll() drains remaining handles, the registry must
      // quiesce to HandleSnapshot(0,0,0), and a fresh getOrOpen of every path
      // must succeed — positively proving no native LOCK file is orphaned.
      val spark      = newSpark("registry-concurrent-cleanup")
      val paths      = (0 until 4).map(i => newDir(s"concurrent-$i").getAbsolutePath)
      val errors     = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
      val iterations = 300
      val workers    = 8
      val start      = new CountDownLatch(1)

      val futures = (0 until workers).map { w =>
        Future {
          start.await(5, TimeUnit.SECONDS)
          var i = 0
          while (i < iterations) {
            val p = paths((i + w) % paths.size)
            try {
              val db = OpenIvmRocksDBRegistry.getOrOpen(spark, p, Seq("meta"))
              db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8(s"k$w"), RocksDBCodec.utf8("v")))
              if ((i + w) % 3 == 0) OpenIvmRocksDBRegistry.close(p)
            } catch {
              case e: IllegalStateException if Option(e.getMessage).exists(_.contains("already closed")) =>
                // A concurrent close invalidated the shared handle between
                // getOrOpen and withBatch: tolerated, not an orphaned-lock signal.
                ()
              case t: Throwable =>
                errors.add(t)
            }
            i += 1
          }
        }
      }

      start.countDown()
      Await.result(Future.sequence(futures), 3.minutes)

      val errList = errors.asScala.toList
      withClue(errList.map(e => s"${e.getClass.getName}: ${e.getMessage}").mkString("\n")) {
        errList shouldBe empty
      }

      // Drain any live handles; registry must reach full quiescence.
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles

      // Positive orphan-lock probe: every path must reopen cleanly. An orphaned
      // native LOCK would cause RocksDBException("lock hold by current process")
      // or RocksDBException("No locks available") on the native open below.
      paths.foreach { p =>
        val db = OpenIvmRocksDBRegistry.getOrOpen(spark, p, Seq("meta"))
        noException should be thrownBy db.currentVersion
      }
    }

    it("does not orphan a live handle when a slot is retired between selection and open") {
      val spark = newSpark("registry-toctou-orphan")
      val dbDir = newDir("toctou-orphan-db")
      val path  = dbDir.getAbsolutePath
      val canon = new File(path).getCanonicalPath

      // Force the exact defect interleaving: an opener installs a fresh (empty)
      // slot via slotFor and parks BEFORE acquiring the slot lock; concurrently
      // close() retires and evicts that very slot; then the opener is released.
      val parked      = new CountDownLatch(1)
      val releaseOpen = new CountDownLatch(1)
      val armed       = new AtomicBoolean(true)
      OpenIvmRocksDBRegistry.setAfterSlotSelectionHookForTesting { hookedPath =>
        if (hookedPath == canon && armed.compareAndSet(true, false)) {
          parked.countDown()
          releaseOpen.await(10, TimeUnit.SECONDS)
          ()
        }
      }

      val openFuture = Future {
        OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      }

      // The opener has published an empty slot and parked before opening it.
      parked.await(10, TimeUnit.SECONDS) shouldBe true
      OpenIvmRocksDBRegistry.liveHandleForTesting(path) shouldBe None

      // Concurrent close retires and evicts the empty slot the opener is holding.
      OpenIvmRocksDBRegistry.close(path)
      OpenIvmRocksDBRegistry.mappedSlotCountForTesting shouldBe 0

      // Release the opener: it must detect the slot was retired and retry into a
      // fresh, reachable slot instead of stranding a native handle.
      releaseOpen.countDown()
      val opened = Await.result(openFuture, 10.seconds)

      // The opened handle is live, reachable and unique — no orphan holding LOCK.
      opened.isClosed shouldBe false
      OpenIvmRocksDBRegistry.liveHandleForTesting(path) shouldBe Some(opened)
      OpenIvmRocksDBRegistry.mappedSlotCountForTesting shouldBe 1
      OpenIvmRocksDBRegistry.openEntryCountForTesting shouldBe 1

      // Same-process reuse hits the reachable slot (no second native open, so no
      // "lock hold by current process"): it is the very same instance.
      OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta")) should be theSameInstanceAs opened

      // Closing releases the LOCK; a subsequent fresh native open of the SAME
      // path then succeeds, proving nothing still holds <path>/LOCK.
      OpenIvmRocksDBRegistry.close(path)
      OpenIvmRocksDBRegistry.mappedSlotCountForTesting shouldBe 0
      OpenIvmRocksDBRegistry.openEntryCountForTesting shouldBe 0
      opened.isClosed shouldBe true

      val reopened = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      reopened should not be theSameInstanceAs(opened)
      noException should be thrownBy reopened.currentVersion
    }

    it("holds per-path exclusion across close and a caller-supplied delete") {
      val spark = newSpark("registry-close-and-delete")
      val dbDir = newDir("close-and-delete-db")
      val path  = dbDir.getAbsolutePath

      val original = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      original.withBatch { batch =>
        original.put(batch, "meta", RocksDBCodec.utf8("k"), RocksDBCodec.utf8("v"))
      }

      val deleteEntered         = new CountDownLatch(1)
      val releaseDelete         = new CountDownLatch(1)
      val deleteRan             = new AtomicBoolean(false)
      val closedDuringDelete    = new AtomicBoolean(false)
      val reachableDuringDelete = new AtomicBoolean(true)

      val deleteFuture = Future {
        OpenIvmRocksDBRegistry.closeAndDelete(path) { canonical =>
          deleteRan.set(true)
          // The handle is closed (LOCK released) and unreachable before delete runs.
          closedDuringDelete.set(original.isClosed)
          reachableDuringDelete.set(OpenIvmRocksDBRegistry.liveHandleForTesting(path).isDefined)
          deleteEntered.countDown()
          releaseDelete.await(10, TimeUnit.SECONDS)
          deleteRecursively(new File(canonical))
        }
      }

      deleteEntered.await(10, TimeUnit.SECONDS) shouldBe true

      // Exclusion: a concurrent open must NOT proceed while the delete is in-flight.
      val reopenObserved = new AtomicBoolean(false)
      val reopenFuture = Future {
        val db = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
        reopenObserved.set(true)
        db
      }
      Thread.sleep(200L)
      reopenObserved.get() shouldBe false

      releaseDelete.countDown()
      Await.result(deleteFuture, 10.seconds)
      val reopened = Await.result(reopenFuture, 10.seconds)

      deleteRan.get() shouldBe true
      closedDuringDelete.get() shouldBe true
      reachableDuringDelete.get() shouldBe false
      original.isClosed shouldBe true

      // The reopen produced a distinct, working handle over a freshly recreated DB.
      reopened should not be theSameInstanceAs(original)
      reopened.currentVersion shouldBe 0L
      OpenIvmRocksDBRegistry.liveHandleForTesting(path) shouldBe Some(reopened)
    }

    it("surfaces a caller delete failure while keeping the handle closed and the path retryable") {
      val spark = newSpark("registry-close-and-delete-failure")
      val dbDir = newDir("close-and-delete-failure-db")
      val path  = dbDir.getAbsolutePath

      val original = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      original.withBatch { batch =>
        original.put(batch, "meta", RocksDBCodec.utf8("k"), RocksDBCodec.utf8("v"))
      }

      // The DB directory is still present when the caller-supplied delete fails.
      val boom = new RuntimeException("delete failed while DB present")
      val thrown = intercept[RuntimeException] {
        OpenIvmRocksDBRegistry.closeAndDelete(path)(_ => throw boom)
      }
      thrown should be theSameInstanceAs boom

      // No silent partial success: the handle is closed (LOCK released) and the
      // dead slot is evicted, so nothing is orphaned even though delete failed.
      original.isClosed shouldBe true
      OpenIvmRocksDBRegistry.liveHandleForTesting(path) shouldBe None
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
      OpenIvmStatePaths.isExistingDb(new File(path).getCanonicalPath) shouldBe true

      // The path stays retryable: a fresh getOrOpen reopens the still-present DB
      // as a new, working handle (no "lock hold by current process").
      val reopened = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
      reopened should not be theSameInstanceAs(original)
      noException should be thrownBy reopened.currentVersion
    }

    it("keeps the first open reachable when DROP cleanup retires its selected empty slot") {
      val spark  = newSpark("registry-drop-open-race")
      val dbPath = newDir("drop-open-race-db").getCanonicalPath

      withParkedSlotSelections(Set(dbPath)) { (selected, release) =>
        val opening = Future {
          OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
        }
        awaitLatch(selected, "opener never selected its registry slot")

        OpenIvmRocksDBRegistry.close(dbPath)
        release.countDown()

        val opened = Await.result(opening, RegistryRaceTimeout)
        val retry  = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
        retry should be theSameInstanceAs opened

        OpenIvmRocksDBRegistry.close(dbPath)
        OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
      }
    }

    it("retries in the same process after closeAll races the first open and quiesces cleanly") {
      val spark  = newSpark("registry-close-all-open-race")
      val dbPath = newDir("close-all-open-race-db").getCanonicalPath

      withParkedSlotSelections(Set(dbPath)) { (selected, release) =>
        val opening = Future {
          OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
        }
        awaitLatch(selected, "opener never selected its registry slot")

        OpenIvmRocksDBRegistry.closeAll()
        release.countDown()

        val opened = Await.result(opening, RegistryRaceTimeout)
        val retry  = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
        retry should be theSameInstanceAs opened

        OpenIvmRocksDBRegistry.closeAll()
        OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
      }
    }

    it("runs timed operations in order, and fails none while the queue before it keeps moving") {
      val spark = newSpark("registry-long-queue", Seq(OpenIvmRocksDBConf.LockTimeoutKey -> "2s"))
      val path  = newDir("long-queue-db").getCanonicalPath
      // From the fourth on, each arrives while the third still waits, past its own timeout.
      val pauses   = Seq(0L, 200L, 200L, 1100L, 1200L, 1200L)
      val ran      = java.util.Collections.synchronizedList(new java.util.ArrayList[Int]())
      val failures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
      val queued = pauses.zipWithIndex.map { case (pause, i) =>
        Thread.sleep(pause)
        val thread = new Thread(() =>
          try
            OpenIvmRocksDBRegistry.withTransient(spark, path, Seq("meta"), bounded = true) { _ =>
              ran.add(i)
              Thread.sleep(1200)
            }
          catch { case error: Throwable => failures.add(error) }
        )
        thread.start()
        eventually(timeout(30.seconds), interval(5.millis)) {
          assert(ran.contains(i) || !failures.isEmpty || thread.getStackTrace.exists(_.getMethodName == "timedWait"))
        }
        thread
      }
      queued.foreach(_.join(60000L))
      failures.asScala shouldBe empty
      ran.asScala shouldBe pauses.indices
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
    }

    it("serializes 48 shared CREATEs, bounds contention and preserves every edge across concurrent reads") {
      val spark  = newSpark("dependency-contention")
      val source = SourceSharingSource
      val path   = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
      val seed   = sourceSharingMeta(0, "seed")
      MvCatalog.upsert(spark, seed)
      val views = (1 to 48).map(sourceSharingMeta(_, "new"))
      withPool(views.size + 2) { pool =>
        val entered = new CountDownLatch(1)
        val release = new CountDownLatch(1)
        val holder = Future {
          OpenIvmRocksDBRegistry.withTransient(
            spark,
            path,
            OpenIvmStatePaths.SourceDependencyColumnFamilies,
            bounded = true
          ) { _ =>
            entered.countDown()
            awaitLatch(release, "release dependency")
          }
        }(pool)
        try {
          awaitLatch(entered, "hold dependency")
          val short = spark.newSession()
          short.conf.set(OpenIvmRocksDBConf.LockTimeoutKey, "25ms")
          val timeout = intercept[OpenIvmStateLockedException] {
            MvCatalog.prepareCreateAsync(short, views.head.name, Seq(source)).await()
          }
          timeout.condition shouldBe OpenIvmStateLockedException.Busy
          timeout.retryable shouldBe true
          RocksDbMvCatalogBackend.indexedDependents(spark, source) shouldBe Seq(seed.name.unquotedString)
        } finally {
          release.countDown()
          Await.result(holder, RegistryRaceTimeout)
        }

        // The two refresh readers race each other and the 48 writers, including the timed-out CREATE's retry.
        val start = new CyclicBarrier(views.size + 2)
        val writes = views.map { meta =>
          Future {
            start.await(30, TimeUnit.SECONDS)
            MvCatalog.prepareCreateAsync(spark, meta.name, meta.sourceTables).await()
            MvCatalog.upsert(spark, meta)
          }(pool)
        }
        val reads = Seq.fill(2)(Future {
          start.await(30, TimeUnit.SECONDS)
          MvCatalog.viewsForSource(spark, source).map(_.name) should contain(seed.name)
          ()
        }(pool))
        Await.result(Future.sequence(writes ++ reads), 120.seconds)
      }
      OpenIvmRocksDBRegistry.holds(spark, path) shouldBe false
      MvCatalog.viewsForSource(spark, source).map(_.name).toSet shouldBe (seed +: views).map(_.name).toSet
    }

    it("waits for another driver's dependency publication, not for that application to stop") {
      val root  = newDir("shared-drivers")
      val spark = newSpark("local-publisher", Seq(FeatureGate.StatePathKey -> root.getAbsolutePath))
      val meta  = sourceSharingMeta(1, "local")
      val log   = new File(root, "publisher.log")
      val child = forkDriver(log, DependencyPublisher, root.getAbsolutePath, SourceSharingSource)
      def signal(n: Int): Unit = {
        child.getOutputStream.write(n)
        child.getOutputStream.flush()
      }
      def edges = RocksDbMvCatalogBackend.indexedDependents(spark, SourceSharingSource).toSet
      try {
        waitUntil(60.seconds)(new File(root, "published").isFile || !child.isAlive)
        if (!child.isAlive) fail(RocksDBCodec.fromUtf8(Files.readAllBytes(log.toPath)).takeRight(2048))
        val short = spark.newSession()
        short.conf.set(OpenIvmRocksDBConf.LockTimeoutKey, "100ms")
        val started = System.nanoTime()
        val failure = intercept[OpenIvmStateLockedException] {
          MvCatalog.prepareCreateAsync(short, meta.name, meta.sourceTables).await()
        }
        (System.nanoTime() - started) should be >= 100.millis.toNanos
        failure.condition shouldBe OpenIvmStateLockedException.Locked
        failure.retryable shouldBe true
        failure.getMessage should include(OpenIvmRocksDBConf.LockTimeoutKey)
        edges shouldBe Set("other_driver")
        val preparation = MvCatalog.prepareCreateAsync(spark, meta.name, meta.sourceTables)
        val result      = Future(preparation.await())
        intercept[java.util.concurrent.TimeoutException](Await.ready(result, 3.seconds))
        signal(1)
        Await.result(result, RegistryRaceTimeout)
        child.isAlive shouldBe true
        MvCatalog.protectsLoad(spark, TableIdentifier("other_driver"), meta.sourceTables, "first") shouldBe true
        edges shouldBe Set("other_driver", meta.name.unquotedString)
        signal(2)
        child.waitFor(30, TimeUnit.SECONDS) shouldBe true
        child.exitValue() shouldBe 0
      } finally
        if (child.isAlive) {
          child.destroyForcibly()
          child.waitFor(30, TimeUnit.SECONDS) shouldBe true
        }
    }

    it("keeps 18 source-sharing DROP and CREATE replacements lock-free and consistent") {
      val spark          = newSpark("registry-source-sharing-fanout")
      val originalMvs    = (1 to SourceSharingAdmissionWidth).map(sourceSharingMeta(_, "before"))
      val replacementMvs = (1 to SourceSharingAdmissionWidth).map(sourceSharingMeta(_, "after"))
      MvCatalog.ensureTables(spark)
      originalMvs.foreach(MvCatalog.upsert(spark, _))
      val sharedSourceDbPath = new File(
        OpenIvmStatePaths.sourceDependencyDbPath(spark, SourceSharingSource)
      ).getCanonicalPath
      OpenIvmRocksDBRegistry.closeAll()

      withParkedSlotSelections(Set(sharedSourceDbPath), SourceSharingAdmissionWidth) { (selected, release) =>
        withPool(SourceSharingAdmissionWidth) { implicit ec =>
          val drops = originalMvs.map { meta =>
            Future {
              MvCatalog.remove(spark, meta.name)
            }(ec)
          }
          awaitLatch(selected, s"not all $SourceSharingAdmissionWidth DROP cleanups selected the shared source slot")

          OpenIvmRocksDBRegistry.close(sharedSourceDbPath)
          release.countDown()
          drops.foreach(drop => Await.result(drop, RegistryRaceTimeout))
          OpenIvmRocksDBRegistry.clearAfterSlotSelectionHookForTesting()

          val creates = replacementMvs.map { meta =>
            Future {
              MvCatalog.upsert(spark, meta)
            }(ec)
          }
          creates.foreach(create => Await.result(create, RegistryRaceTimeout))
        }
      }

      MvCatalog.viewsForSource(spark, SourceSharingSource).map(_.name).toSet shouldBe replacementMvs.map(_.name).toSet
      MvCatalog.list(spark).map(_.properties("generation")).toSet shouldBe Set("after")
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmRocksDBRegistry.handleSnapshotForTesting shouldBe NoLiveOrReachableRocksDbHandles
    }
  }

  describe("OpenIvmStateSync") {
    final class Lineage {
      val state  = newDir("lineage-local")
      val local  = new File(state, "_openivm").getCanonicalFile
      val remote = newDir("lineage-remote")
      val spark = newSpark(
        "state-lineage",
        Seq(FeatureGate.StatePathKey -> state.getAbsolutePath, FeatureGate.StateSyncUriKey -> remote.toURI.toString)
      )
      val root = new org.apache.hadoop.fs.Path(remote.toURI)
      def published =
        OpenIvmStateSync.latestCommittedSnapshot(root.getFileSystem(spark.sessionState.newHadoopConf()), root)
      def restart(): Unit = {
        OpenIvmRocksDBRegistry.closeAll()
        OpenIvmStateSync.resetForTesting()
      }
      def park(directory: File): File = {
        restart()
        Files.move(directory.toPath, new File(newDir("lineage-parked"), "copy").toPath).toFile
      }
      def reject(): Unit = {
        val before = published
        intercept[java.io.IOException](MvCatalog.list(spark)).getMessage should include("incomplete local state")
        intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark))
        published shouldBe before
      }
    }

    def preWitnessSnapshot(f: Lineage, layout: String, meta: MvMetadata): Unit = {
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => None)
      MvCatalog.upsert(f.spark, meta)
      val original = f.park(f.local)
      if (layout == "flat") {
        Files.delete(f.remote.toPath)
        Files.move(original.toPath, f.remote.toPath)
      } else {
        // Pack the closed, pre-sync stores without letting today's checkpoint writer seal them.
        val generation = s"0000000000000000001-${UUID.randomUUID()}"
        val control    = f.remote.toPath.resolve(".openivm-state-sync")
        val snapshot   = Files.createDirectories(control.resolve(s"snapshots/$generation"))
        val archive    = snapshot.resolve("snapshot.zip").toFile
        val paths      = Files.walk(original.toPath)
        val files =
          try paths.iterator().asScala.map(_.toFile).filter(_.isFile).toVector
          finally paths.close()
        val sha    = OpenIvmSnapshotArchive.pack(original, files, archive, _ => ())
        val commit = Files.createDirectories(control.resolve("commits")).resolve(s"$generation.commit")
        Files.write(commit, RocksDBCodec.utf8(s"OPENIVM_STATE_SNAPSHOT_V2\n$generation\n${archive.length()}\n$sha\n"))
      }
    }

    for (layout <- Seq("packed", "flat"); stop <- Seq("read", "crash")) {
      it(s"restarts before backup after a $layout pre-witness restore ($stop)") {
        val f    = new Lineage
        val meta = sourceSharingMeta(1, "original")
        preWitnessSnapshot(f, layout, meta)
        val before = f.published
        val mv     = OpenIvmStatePaths.perMvDbPath(f.spark, meta.name.unquotedString)
        if (stop == "read") {
          MvCatalog.lookup(f.spark, meta.name) shouldBe Some(meta)
          f.restart()
        } else {
          val log = new File(f.state, "reader.log")
          val process = forkDriver(
            log,
            OpenIvmRestoreCrashReader,
            f.state.getAbsolutePath,
            f.remote.toURI.toString,
            SourceSharingSource,
            mv
          )
          try {
            process.waitFor(120, TimeUnit.SECONDS) shouldBe true
            if (process.exitValue() != OpenIvmRestoreCrashReader.MidReadExit)
              fail(
                s"Reader exited ${process.exitValue()}: ${RocksDBCodec.fromUtf8(Files.readAllBytes(log.toPath)).takeRight(2048)}"
              )
          } finally if (process.isAlive) process.destroyForcibly()
        }
        new File(mv, "CURRENT").isFile shouldBe true
        MvCatalog.viewsForSource(f.spark, SourceSharingSource) shouldBe Seq(meta)
        f.published shouldBe before
        OpenIvmStateSync.backupNow(f.spark)
        f.park(f.local)
        MvCatalog.viewsForSource(f.spark, SourceSharingSource) shouldBe Seq(meta)
      }
    }

    it("leaves the root empty when a restored shard lacks a required modern head") {
      val f    = new Lineage
      val meta = sourceSharingMeta(1, "original")
      preWitnessSnapshot(f, "flat", meta)
      val edge    = new File(OpenIvmStatePaths.sourceDependencyDbPath(f.spark, SourceSharingSource))
      val remote  = f.remote.toPath.resolve(f.local.toPath.relativize(edge.toPath))
      val marker  = remote.resolve("openivm-manifests/MANIFEST-1")
      val invalid = RocksDBCodec.utf8(s"""{"version":1,"txnId":"${UUID.randomUUID()}"}""")
      Files.write(marker, invalid)
      val refused = intercept[StateSyncWriterException](MvCatalog.list(f.spark))
      refused.errorClass shouldBe StateSyncWriterException.UnprovenStore
      refused.getMessage should include("incomplete local state")
      f.local.exists() shouldBe false
      f.state.list().exists(_.startsWith(".openivm-state-restore-")) shouldBe false
      Files.readAllBytes(marker) shouldBe invalid
    }

    Seq("local", "restored").foreach { origin =>
      it(s"reopens unchanged $origin shards after the first synchronized checkpoint") {
        val f       = new Lineage
        val first   = sourceSharingMeta(1, "first")
        val sibling = sourceSharingMeta(2, "sibling")
        val updated = first.copy(properties = Map("generation" -> "next"))
        val edge    = OpenIvmStatePaths.sourceDependencyDbPath(f.spark, SourceSharingSource)
        val old     = new File(newDir("before-sync"), "edge")
        OpenIvmStateSync.setStateSyncUriHookForTesting(_ => None)
        Seq(first, sibling).foreach(MvCatalog.upsert(f.spark, _))
        OpenIvmRocksDBRegistry.getOrOpen(f.spark, edge, Seq.empty).checkpointTo(old.toPath)
        f.restart()
        if (origin == "restored") {
          Files.delete(f.remote.toPath)
          Files.move(f.local.toPath, f.remote.toPath)
        }

        MvCatalog.lookup(f.spark, first.name) shouldBe Some(first)
        MvCatalog.updateProperties(f.spark, first.name, updated.properties)
        OpenIvmStateSync.backupNow(f.spark)
        def check(): Unit = MvCatalog.viewsForSource(f.spark, SourceSharingSource).toSet shouldBe Set(updated, sibling)
        f.restart()
        check()
        f.park(f.local)
        check()
        f.restart()
        check()

        // The same logical manifest without the published native head is still untrusted.
        f.park(new File(edge))
        Files.move(old.toPath, new File(edge).toPath)
        f.reject()
      }
    }

    Seq("dependency", "MV").foreach { kind =>
      it(s"admits a rolled back or interrupted first $kind batch without recovering the live store in preflight") {
        val f      = new Lineage
        val first  = sourceSharingMeta(1, "one")
        val latest = first.copy(properties = Map("generation" -> "unpublished"))
        val added  = sourceSharingMeta(2, "two").copy(sourceTables = Seq("lineage_fresh_source"))
        MvCatalog.upsert(f.spark, first)
        OpenIvmStateSync.backupNow(f.spark)
        MvCatalog.updateProperties(f.spark, first.name, latest.properties)
        val (path, families) =
          if (kind == "dependency")
            OpenIvmStatePaths.sourceDependencyDbPath(f.spark, added.sourceTables.head) ->
              OpenIvmStatePaths.SourceDependencyColumnFamilies
          else
            OpenIvmStatePaths.perMvDbPath(f.spark, added.name.unquotedString) -> OpenIvmStatePaths.PerMvColumnFamilies
        val db      = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, families)
        val durable = new File(newDir("lineage-pre-commit"), "checkpoint")
        val failure = new java.io.IOException("stop before first manifest")
        db.setBeforeSyncWalHookForTesting { () =>
          // Checkpoint the data and undo together, before the first logical commit.
          db.checkpointTo(durable.toPath)
          throw failure
        }
        intercept[java.io.IOException](MvCatalog.upsert(f.spark, added)) shouldBe failure
        db.manifestVersions shouldBe empty
        f.restart()
        def check(): Unit = {
          MvCatalog.list(f.spark) shouldBe Seq(latest)
          MvCatalog.viewsForSource(f.spark, added.sourceTables.head) shouldBe empty
        }
        check()
        val live = new File(path)
        f.park(live)
        Files.move(durable.toPath, live.toPath)
        def image =
          live.listFiles().filter(_.isFile).map(file => file.getName -> OpenIvmSnapshotArchive.sha256(file)).toMap
        val before = image
        OpenIvmStateSync.maybeRestore(f.spark)
        image shouldBe before
        check()
        val retry = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, families)
        retry.setAfterManifestHookForTesting(() => throw failure)
        intercept[java.io.IOException](MvCatalog.upsert(f.spark, added)) shouldBe failure
        f.restart()
        if (kind == "dependency") {
          // The edge committed first. It cannot expose the unfinished registration.
          check()
          MvCatalog.upsert(f.spark, added)
        }
        MvCatalog.viewsForSource(f.spark, added.sourceTables.head) shouldBe Seq(added)
        OpenIvmStateSync.backupNow(f.spark)
        f.park(f.local)
        MvCatalog.list(f.spark).toSet shouldBe Set(latest, added)
        MvCatalog.viewsForSource(f.spark, added.sourceTables.head) shouldBe Seq(added)
      }
    }

    it("rejects a markerless local-only registration with no rollback proof") {
      val f       = new Lineage
      val dropped = sourceSharingMeta(2, "dropped").copy(sourceTables = Nil, querySql = "SELECT 2 AS id")
      MvCatalog.upsert(f.spark, sourceSharingMeta(1, "one"))
      MvCatalog.upsert(f.spark, dropped)
      val path = OpenIvmStatePaths.perMvDbPath(f.spark, dropped.name.unquotedString)
      val db   = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, Seq.empty)
      val rows = db.prefixScan("meta", Array.emptyByteArray).toVector
      MvCatalog.remove(f.spark, dropped.name)
      OpenIvmStateSync.backupNow(f.spark)
      val fresh = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
      fresh.appendUnsynced("meta", rows)
      f.restart()
      f.reject()
    }

    Seq("single", "multiple", "uncommitted").foreach { shape =>
      it(s"checks every reverse edge of a local addition after logical recovery ($shape)") {
        val f       = new Lineage
        val sources = if (shape == "single") Seq(SourceSharingSource) else Seq(SourceSharingSource, "other_source")
        val first   = sourceSharingMeta(1, "one").copy(sourceTables = sources)
        val added   = sourceSharingMeta(2, "two").copy(sourceTables = sources)
        MvCatalog.upsert(f.spark, first)
        OpenIvmStateSync.backupNow(f.spark)
        val path  = OpenIvmStatePaths.sourceDependencyDbPath(f.spark, sources.last)
        val db    = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, OpenIvmStatePaths.SourceDependencyColumnFamilies)
        val saved = new File(newDir("lineage-reverse"), "checkpoint")
        if (shape == "uncommitted") db.setBeforeSyncWalHookForTesting(() => db.checkpointTo(saved.toPath))
        else db.checkpointTo(saved.toPath)
        MvCatalog.upsert(f.spark, added)
        f.restart()
        sources.foreach(s => MvCatalog.viewsForSource(f.spark, s).toSet shouldBe Set(first, added))
        f.park(new File(path))
        Files.move(saved.toPath, new File(path).toPath)
        f.reject()
      }
    }

    it("rejects a deleted whole shard but keeps a new local registration from the shared generation") {
      val f     = new Lineage
      val first = sourceSharingMeta(1, "one").copy(sourceTables = Nil, querySql = "SELECT 1 AS id")
      val added = sourceSharingMeta(2, "new").copy(sourceTables = Nil, querySql = "SELECT 2 AS id")
      MvCatalog.upsert(f.spark, first)
      OpenIvmStateSync.backupNow(f.spark)
      MvCatalog.upsert(f.spark, added)
      f.restart()
      MvCatalog.list(f.spark).toSet shouldBe Set(first, added)
      MvCatalog.remove(f.spark, added.name)
      val stale = f.park(f.local)
      MvCatalog.list(f.spark) shouldBe Seq(first)
      MvCatalog.remove(f.spark, first.name)
      OpenIvmStateSync.backupNow(f.spark)
      f.park(f.local)
      Files.move(stale.toPath, f.local.toPath)
      f.reject()
    }

    it("rejects a leftover MV store beside a current dependency index after DROP") {
      val f     = new Lineage
      val old   = sourceSharingMeta(1, "old")
      val other = sourceSharingMeta(2, "also")
      Seq(old, other).foreach(MvCatalog.upsert(f.spark, _))
      OpenIvmStateSync.backupNow(f.spark)
      val shard = new File(OpenIvmStatePaths.perMvDbPath(f.spark, old.name.unquotedString))
      val stale = f.park(f.local)
      MvCatalog.lookup(f.spark, old.name) shouldBe Some(old)
      MvCatalog.remove(f.spark, old.name)
      OpenIvmStateSync.backupNow(f.spark)
      f.restart()
      val saved = stale.toPath.resolve(f.local.toPath.relativize(shard.toPath))
      Files.createDirectories(shard.toPath.getParent)
      Files.move(saved, shard.toPath)
      f.reject()
    }

    Seq("dependency", "MV").foreach { kind =>
      it(s"rejects an older native $kind store paired with current transaction manifests") {
        val f     = new Lineage
        val first = sourceSharingMeta(1, "old")
        val other = sourceSharingMeta(2, "new")
        MvCatalog.upsert(f.spark, first)
        OpenIvmStateSync.backupNow(f.spark)
        val (store, families) =
          if (kind == "dependency")
            OpenIvmStatePaths.sourceDependencyDbPath(f.spark, SourceSharingSource) ->
              OpenIvmStatePaths.SourceDependencyColumnFamilies
          else
            OpenIvmStatePaths.perMvDbPath(f.spark, first.name.unquotedString) -> OpenIvmStatePaths.PerMvColumnFamilies
        val live  = new File(store)
        val older = new File(newDir("native-old"), "checkpoint")
        OpenIvmRocksDBRegistry.getOrOpen(f.spark, store, families).checkpointTo(older.toPath)
        if (kind == "dependency") MvCatalog.upsert(f.spark, other)
        else MvCatalog.updateProperties(f.spark, first.name, other.properties)
        OpenIvmStateSync.backupNow(f.spark)
        val latest = f.park(live)
        deleteRecursively(new File(older, "openivm-manifests"))
        Files.move(new File(latest, "openivm-manifests").toPath, new File(older, "openivm-manifests").toPath)
        Files.move(older.toPath, live.toPath)
        f.reject()
      }
    }

    it("rejects a pruned higher local version from a different publication branch") {
      val f     = new Lineage
      val first = sourceSharingMeta(1, "one")
      MvCatalog.upsert(f.spark, first)
      OpenIvmStateSync.backupNow(f.spark)
      val path                    = OpenIvmStatePaths.perMvDbPath(f.spark, first.name.unquotedString)
      def change(v: String): Unit = MvCatalog.updateProperties(f.spark, first.name, Map("generation" -> v))
      change("local-2")
      change("local-3")
      val db = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, Seq.empty)
      db.cleanup(0)
      db.manifestVersions shouldBe Seq(3L)
      val fork = f.park(f.local)
      MvCatalog.lookup(f.spark, first.name) shouldBe Some(first)
      change("published-2")
      OpenIvmStateSync.backupNow(f.spark)
      f.park(f.local)
      Files.move(fork.toPath, f.local.toPath)
      f.reject()
    }

    it("recovers a native transaction interrupted after its manifest and before undo cleanup") {
      val f    = new Lineage
      val meta = sourceSharingMeta(1, "before")
      MvCatalog.upsert(f.spark, meta)
      OpenIvmStateSync.backupNow(f.spark)
      val path  = OpenIvmStatePaths.perMvDbPath(f.spark, meta.name.unquotedString)
      val db    = OpenIvmRocksDBRegistry.getOrOpen(f.spark, path, Seq.empty)
      val error = new java.io.IOException("after manifest")
      db.setAfterManifestHookForTesting(() => throw error)
      val next = meta.copy(properties = Map("generation" -> "after"))
      intercept[java.io.IOException](MvCatalog.updateProperties(f.spark, meta.name, next.properties)) shouldBe error
      f.restart()
      MvCatalog.lookup(f.spark, meta.name) shouldBe Some(next)
      f.restart()
      MvCatalog.lookup(f.spark, meta.name) shouldBe Some(next)
    }

    it("retries an interrupted first publication from the intact local catalog after restart") {
      val f     = new Lineage
      val first = sourceSharingMeta(1, "local")
      MvCatalog.upsert(f.spark, first)
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new java.io.IOException("first upload"))
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(f.spark)).getMessage shouldBe "first upload"
      f.published shouldBe None
      f.restart()
      MvCatalog.viewsForSource(f.spark, SourceSharingSource) shouldBe Seq(first)
      OpenIvmStateSync.backupNow(f.spark)
      f.published should not be empty
      f.park(f.local)
      MvCatalog.lookup(f.spark, first.name) shouldBe Some(first)
    }

    def writerRefusal(failure: Throwable): StateSyncWriterException =
      Iterator
        .iterate(failure)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case refused: StateSyncWriterException => refused }
        .getOrElse(fail("expected a state-sync writer refusal", failure))

    for (taken <- Seq(false, true)) {
      val when = if (taken) "after it took the lease" else "before it takes the lease"
      it(s"refuses to write from an adopted first upload once another generation is committed $when") {
        val f     = new Lineage
        val first = sourceSharingMeta(1, "adopted")
        MvCatalog.upsert(f.spark, first)
        OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new java.io.IOException("first upload"))
        intercept[java.io.IOException](OpenIvmStateSync.backupNow(f.spark)).getMessage shouldBe "first upload"
        // A cold application adopts the recorded upload.
        f.park(f.local)
        MvCatalog.lookup(f.spark, first.name) shouldBe Some(first)
        if (taken) {
          OpenIvmStateSync.requireWriter(f.spark)
          OpenIvmStateSync.writerToken(f.spark) should not be empty
        }
        // Then another writer's generation, named below that upload, is committed.
        val control = f.remote.toPath.resolve(".openivm-state-sync")
        val adopted = Option(control.resolve("commits").toFile.listFiles()).toSeq.flatten
          .map(_.getName)
          .collectFirst {
            case name if name.startsWith(".") && name.endsWith(".pending") =>
              name.stripPrefix(".").stripSuffix(".pending")
          }
          .getOrElse(fail("no recorded upload"))
        val below    = f"${adopted.takeWhile(_ != '-').toLong - 1L}%019d-${UUID.randomUUID()}"
        val snapshot = Files.createDirectories(control.resolve("snapshots").resolve(below))
        Files.copy(control.resolve(s"snapshots/$adopted/snapshot.zip"), snapshot.resolve("snapshot.zip"))
        val record = new String(Files.readAllBytes(control.resolve(s"commits/.$adopted.pending")), "UTF-8")
        Files.write(control.resolve(s"commits/$below.commit"), RocksDBCodec.utf8(record.replace(adopted, below)))
        val refused = writerRefusal(intercept[Throwable] {
          MvCatalog.upsert(f.spark, sourceSharingMeta(2, "next"))
          OpenIvmStateSync.backupNow(f.spark)
        })
        refused.errorClass shouldBe StateSyncWriterException.StaleState
        refused.getMessage should include(below)
        f.published.map(_.getName) shouldBe Some(below)
      }
    }
    it("commits a generation only under the writer lease tenure that named it") {
      val f = new Lineage
      MvCatalog.upsert(f.spark, sourceSharingMeta(1, "named"))
      OpenIvmStateSync.backupNow(f.spark)
      val before = f.published
      // Another application took the lease over and released it, and this one took it again, before the commit.
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
        val lease = OpenIvmStateSync.writerLeaseForTesting(f.spark).getOrElse(fail("no writer lease"))
        lease.release()
        lease.acquire(None)
      }
      val refused =
        try writerRefusal(intercept[Throwable](OpenIvmStateSync.backupNow(f.spark)))
        finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      refused.errorClass shouldBe StateSyncWriterException.LeaseLost
      f.published shouldBe before
      Option(f.remote.toPath.resolve(".openivm-state-sync/commits").toFile.listFiles()).toSeq.flatten
        .map(_.getName)
        .filter(_.endsWith(".pending")) shouldBe empty
      OpenIvmStateSync.backupNow(f.spark)
      f.published should not be before
    }

    it("honours an explicit synchronous command backup and propagates upload failure") {
      val spark = newSpark(
        "state-sync-command-override",
        Seq(
          FeatureGate.StateSyncUriKey          -> "file:/state-sync-command-override",
          FeatureGate.StateSyncAsyncEnabledKey -> "false"
        )
      )
      FeatureGate.stateSyncAsyncEnabled(spark) shouldBe false
      val caller   = Thread.currentThread()
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        Thread.currentThread() shouldBe caller
        throw new java.io.IOException("injected synchronous command backup failure")
      }
      intercept[java.io.IOException] {
        OpenIvmStateSync.backupForCommand(spark, () => { cleanups.incrementAndGet(); () })
      }.getMessage shouldBe "injected synchronous command backup failure"
      cleanups.get() shouldBe 0

      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) => Thread.currentThread() shouldBe caller }
      OpenIvmStateSync.backupForCommand(spark, () => { cleanups.incrementAndGet(); () })
      cleanups.get() shouldBe 1
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
      FeatureGate.stateSyncAsyncEnabled(spark) shouldBe true
      spark.conf.unset(FeatureGate.StateSyncAsyncEnabledKey)
      FeatureGate.stateSyncAsyncEnabled(spark) shouldBe false
    }

    it("runs local command cleanup inline when asynchronous remote sync has no URI") {
      val spark = newSpark("state-sync-local-command")
      spark.conf.getOption(FeatureGate.StateSyncAsyncEnabledKey) shouldBe None
      FeatureGate.stateSyncAsyncEnabled(spark) shouldBe true
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.backupForCommand(spark, () => { cleanups.incrementAndGet(); () })
      cleanups.get() shouldBe 1
      OpenIvmStateSync.backupStateSnapshotForTesting(spark) shouldBe None
    }

    it("retries a failed asynchronous pass and runs its cleanup only after a covering publication") {
      val spark = newSpark(
        "state-sync-async-command",
        Seq(FeatureGate.StateSyncUriKey -> "file:/state-sync-async-command")
      )
      val session = newStateSyncSession(spark, "async-command")
      session.conf.getOption(FeatureGate.StateSyncAsyncEnabledKey) shouldBe None
      FeatureGate.stateSyncAsyncEnabled(session) shouldBe true
      val entered           = Array.fill(2)(new CountDownLatch(1))
      val release           = Array.fill(2)(new CountDownLatch(1))
      val passes            = new AtomicInteger(0)
      val failedCleanup     = new AtomicInteger(0)
      val successfulCleanup = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((current, _) => current.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val pass = passes.getAndIncrement()
        entered(pass).countDown()
        release(pass).await(10, TimeUnit.SECONDS) shouldBe true
        if (pass == 0) throw new java.io.IOException("injected asynchronous upload failure")
      }
      try {
        OpenIvmStateSync.backupForCommand(session, () => { failedCleanup.incrementAndGet(); () })
        entered(0).await(5, TimeUnit.SECONDS) shouldBe true
        failedCleanup.get() shouldBe 0
        OpenIvmStateSync.backupForCommand(session, () => { successfulCleanup.incrementAndGet(); () })
        release(0).countDown()
        entered(1).await(5, TimeUnit.SECONDS) shouldBe true
        failedCleanup.get() shouldBe 0
        successfulCleanup.get() shouldBe 0
        release(1).countDown()
        waitForStateSyncIdle(session)
        failedCleanup.get() shouldBe 1
        successfulCleanup.get() shouldBe 1
        passes.get() shouldBe 2
      } finally {
        release.foreach(_.countDown())
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    def guardedSession(incremental: Boolean): (SparkSession, GuardedSnapshotDecisionProbe.LocalStore) = {
      val remote = newDir("guarded-remote").toPath
      Files.write(remote.resolve("format"), Seq("guarded-v1").asJava, StandardCharsets.UTF_8)
      val store = new GuardedSnapshotDecisionProbe.LocalStore(remote)
      val spark = newSpark(
        "guarded-incremental",
        Seq(
          FeatureGate.StatePathKey                   -> newDir("guarded-local").getAbsolutePath,
          FeatureGate.GuardedStateSyncUriKey         -> store.canonicalRoot,
          FeatureGate.GcEnabledKey                   -> "false",
          FeatureGate.StateSyncAsyncEnabledKey       -> "false",
          FeatureGate.StateSyncIncrementalEnabledKey -> incremental.toString
        )
      )
      spark -> store
    }

    it("rejects V3 opt-in before attaching the sealed V2 transport") {
      val (spark, store) = guardedSession(incremental = true)
      intercept[java.io.IOException](OpenIvmStateSync.attachGuarded(spark, store)).getMessage should include(
        "requires V2"
      )
    }

    it("does not seal a V3 retained layout inside a guarded V2 archive") {
      val (spark, store) = guardedSession(incremental = false)
      OpenIvmStateSync.attachGuarded(spark, store)
      OpenIvmStateSync.maybeRestore(spark)
      val path = OpenIvmStatePaths.openIvmRoot(spark).resolve("example/rocksdb")
      val db   = new OpenIvmRocksDB(path.toString, OpenIvmRocksDBConf.default, Seq(OpenIvmRocksDB.RetainedBlocks))
      try db.withBatch(batch => db.put(batch, OpenIvmRocksDB.RetainedBlocks, Array[Byte](1), Array[Byte](2)))
      finally db.close()
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark)).getMessage should include(
        "cannot publish V3 retained state"
      )
      new GuardedSnapshotDecisions(store).latestPublished() shouldBe None
    }

    it("retries a V3 root write without acknowledging or cleaning up the failed attempt") {
      val stateRoot = newDir("incremental-async-local")
      val remote    = newDir("incremental-async-remote")
      val spark = newSpark(
        "state-sync-async-incremental",
        Seq(
          FeatureGate.StatePathKey                   -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey                -> remote.toURI.toString,
          FeatureGate.StateSyncIncrementalEnabledKey -> "true",
          FeatureGate.StateSyncAsyncRetryBackoffKey  -> "10ms"
        )
      )
      val dir = Files.createDirectories(stateRoot.toPath.resolve("_openivm"))
      Files.write(dir.resolve("stable"), new Array[Byte](16384))
      val attempts = new AtomicInteger(0)
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, file, path) =>
        path.getName shouldBe OpenIvmIncrementalSnapshot.ManifestName
        cleanups.get() shouldBe 0
        OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe false
        if (attempts.incrementAndGet() == 1) throw new java.io.IOException("injected first root failure")
        fs.copyFromLocalFile(false, true, new org.apache.hadoop.fs.Path(file.getAbsolutePath), path)
      }
      OpenIvmStateSync.backupForCommand(spark, () => { cleanups.incrementAndGet(); () })
      waitForStateSyncIdle(spark)
      attempts.get() shouldBe 2
      cleanups.get() shouldBe 1
      OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true
    }

    it("parks repeatedly failing asynchronous passes without dropping their requests") {
      val spark = newSpark(
        "state-sync-async-park",
        Seq(FeatureGate.StateSyncUriKey -> "file:/state-sync-async-park")
      )
      val session = newStateSyncSession(spark, "async-park")
      session.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "2")
      session.conf.set(FeatureGate.StateSyncAsyncRetryBackoffKey, "10ms")
      val failing  = new AtomicBoolean(true)
      val passes   = new AtomicInteger(0)
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((current, _) => current.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        passes.incrementAndGet()
        if (failing.get()) throw new java.io.IOException("injected storage outage")
      }
      try {
        OpenIvmStateSync.backupForCommand(session, () => { cleanups.incrementAndGet(); () })
        waitForStateSyncIdle(session)
        passes.get() shouldBe 2
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 1
        cleanups.get() shouldBe 0
        failing.set(false)
        OpenIvmStateSync.backupForCommand(session, () => { cleanups.incrementAndGet(); () })
        waitForStateSyncIdle(session)
        passes.get() shouldBe 3
        cleanups.get() shouldBe 2
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 0
      } finally {
        failing.set(false)
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("publishes parked requests at session end and reports those a bounded drain cannot publish") {
      val spark = newSpark(
        "state-sync-async-drain",
        Seq(FeatureGate.StateSyncUriKey -> "file:/state-sync-async-drain")
      )
      val session = newStateSyncSession(spark, "async-drain")
      session.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
      session.conf.set(FeatureGate.StateSyncAsyncRetryBackoffKey, "10ms")
      val appId    = Some(spark.sparkContext.applicationId)
      val failing  = new AtomicBoolean(true)
      val passes   = new AtomicInteger(0)
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((current, _) => current.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        passes.incrementAndGet()
        if (failing.get()) throw new java.io.IOException("injected storage outage")
      }
      try {
        OpenIvmStateSync.backupForCommand(session, () => { cleanups.incrementAndGet(); () })
        waitForStateSyncIdle(session)
        passes.get() shouldBe 1
        OpenIvmStateSync.drainAtSessionEnd(appId, 300L) shouldBe false
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
        passes.get() should be > 1
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 1
        cleanups.get() shouldBe 0

        OpenIvmStateSync.backupForCommand(session, () => { cleanups.incrementAndGet(); () })
        waitForStateSyncIdle(session)
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 1
        failing.set(false)
        OpenIvmStateSync.drainAtSessionEnd(appId, 10000L) shouldBe true
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 0
        cleanups.get() shouldBe 1
      } finally {
        failing.set(false)
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("cuts a retry backoff short when the session-end drain begins during the failing pass") {
      val spark = newSpark(
        "state-sync-async-drain-race",
        Seq(FeatureGate.StateSyncUriKey -> "file:/state-sync-async-drain-race")
      )
      val session = newStateSyncSession(spark, "async-drain-race")
      session.conf.set(FeatureGate.StateSyncAsyncRetryBackoffKey, "1h")
      val appId    = Some(spark.sparkContext.applicationId)
      val drain    = Promise[Boolean]()
      val passes   = new AtomicInteger(0)
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((current, _) => current.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        if (passes.incrementAndGet() == 1) {
          drain.completeWith(Future(OpenIvmStateSync.drainAtSessionEnd(appId, 30000L)))
          waitUntil(10.seconds) { OpenIvmStateSync.drainingForTesting }
          throw new java.io.IOException("injected storage outage")
        }
      }
      try {
        OpenIvmStateSync.backupForCommand(session, () => { cleanups.incrementAndGet(); () })
        Await.result(drain.future, 20.seconds) shouldBe true
        passes.get() shouldBe 2
        cleanups.get() shouldBe 1
        OpenIvmStateSync.pendingPublicationCountForTesting shouldBe 0
      } finally waitUntil(40.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
    }

    it("runs a pending DROP's cleanup when the replacement of its stopped state publishes the DROP") {
      val stateRoot  = newDir("state-sync-drop-replaced-local")
      val remoteRoot = newDir("state-sync-drop-replaced-remote")
      val spark = newSpark(
        "state-sync-drop-replaced",
        Seq(
          FeatureGate.StatePathKey                      -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey                   -> remoteRoot.toURI.toString,
          FeatureGate.StateSyncAsyncRetryMaxAttemptsKey -> "1",
          FeatureGate.StateSyncAsyncRetryBackoffKey     -> "10ms"
        )
      )
      val directory = new File(stateRoot, "_openivm/mvs/dropped/rocksdb")
      val db        = OpenIvmRocksDBRegistry.getOrOpen(spark, directory.getAbsolutePath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
      val cleanups = new AtomicInteger(0)
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (_, _, _) =>
        throw new java.io.IOException("injected storage outage")
      }
      try {
        val (record, publish) = OpenIvmStateSync.prepareCascadeBackup(spark)
        record(Some(() => { cleanups.incrementAndGet(); () }))
        publish()
        waitForStateSyncIdle(spark)
        OpenIvmStateSync.drainAtSessionEnd(Some(spark.sparkContext.applicationId), 300L) shouldBe false
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
        cleanups.get() shouldBe 0
        OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
        OpenIvmStateSync.backupNow(spark)
        cleanups.get() shouldBe 1
      } finally OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
    }

    it("admits a waiting synchronous barrier before an asynchronous follow-up pass") {
      val spark = newSpark(
        "state-sync-fair-admission",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val session = newStateSyncSession(spark, "fair-admission")
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val passes  = new AtomicInteger(0)
      val order   = new java.util.concurrent.ConcurrentLinkedQueue[String]()
      OpenIvmStateSync.setStateSyncKeyHookForTesting((current, _) => current.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val background = Thread.currentThread().getName == "openivm-state-sync"
        order.add(if (background) "async" else "sync")
        if (passes.incrementAndGet() == 1) {
          entered.countDown()
          release.await(10, TimeUnit.SECONDS) shouldBe true
        }
      }
      try {
        OpenIvmStateSync.backupAsync(session)
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        val synchronous = Future(OpenIvmStateSync.backupNow(session))
        waitUntil(5.seconds) { OpenIvmStateSync.destinationQueueLengthForTesting(session) == 1 }
        (1 to 64).foreach(_ => OpenIvmStateSync.backupAsync(session))
        release.countDown()
        Await.result(synchronous, RegistryRaceTimeout)
        waitForStateSyncIdle(session)
        order.iterator().asScala.toSeq shouldBe Seq("async", "sync", "async")
      } finally {
        release.countDown()
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("uploads one packed data object for many RocksDB roots and waits for remote completion") {
      val stateRoot  = newDir("state-sync-packed-local")
      val remoteRoot = newDir("state-sync-packed-remote")
      val spark = newSpark(
        "state-sync-packed",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      (1 to 100).foreach { index =>
        val directory = new File(stateRoot, s"_openivm/mvs/root-$index/rocksdb")
        val db        = OpenIvmRocksDBRegistry.getOrOpen(spark, directory.getAbsolutePath, Seq("meta"))
        db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(index.toString)))
      }
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val uploads = new AtomicInteger(0)
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, file, remote) =>
        uploads.incrementAndGet()
        remote.getName shouldBe "snapshot.zip"
        entered.countDown()
        release.await(10, TimeUnit.SECONDS) shouldBe true
        fs.copyFromLocalFile(false, true, new org.apache.hadoop.fs.Path(file.getAbsolutePath), remote)
      }
      try {
        val backup = Future(OpenIvmStateSync.backupNow(spark))
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        backup.isCompleted shouldBe false
        release.countDown()
        Await.result(backup, RegistryRaceTimeout)
        uploads.get() shouldBe 1
        val root     = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
        val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
        val snapshot = OpenIvmStateSync.latestCommittedSnapshot(fs, root).get
        fs.listStatus(snapshot).map(_.getPath.getName).toSeq.sorted shouldBe Seq("snapshot.zip", "writer")
        val zip = new java.util.zip.ZipFile(new File(new org.apache.hadoop.fs.Path(snapshot, "snapshot.zip").toUri))
        try zip.entries().asScala.count(_.getName.endsWith("/CURRENT")) shouldBe 100
        finally zip.close()
      } finally release.countDown()
    }

    it("propagates packed upload failure without committing and permits explicit retry") {
      val stateRoot  = newDir("state-sync-packed-failure-local")
      val remoteRoot = newDir("state-sync-packed-failure-remote")
      val spark = newSpark(
        "state-sync-packed-failure",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val directory = new File(stateRoot, "_openivm/mvs/failure/rocksdb")
      val db        = OpenIvmRocksDBRegistry.getOrOpen(spark, directory.getAbsolutePath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (_, _, _) =>
        throw new java.io.IOException("packed upload failed")
      }
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark)).getMessage shouldBe "packed upload failed"
      val root = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) shouldBe None
      OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
      OpenIvmStateSync.backupNow(spark)
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) should not be empty
      stateRoot.listFiles().exists(_.getName.startsWith(".openivm-state-snapshot")) shouldBe false
    }

    it("reads V1 committed generation trees before publishing V2 archives") {
      val stateRoot  = newDir("state-sync-v1-local")
      val remoteRoot = newDir("state-sync-v1-remote")
      val spark = newSpark(
        "state-sync-v1",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/v1/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("v1")))
      OpenIvmStateSync.backupNow(spark)
      val root     = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
      val snapshot = OpenIvmStateSync.latestCommittedSnapshot(fs, root).get
      val archive  = new org.apache.hadoop.fs.Path(snapshot, "snapshot.zip")
      OpenIvmSnapshotArchive.extract(new File(archive.toUri), new File(snapshot.toUri))
      fs.delete(archive, false) shouldBe true
      val commit = new org.apache.hadoop.fs.Path(root, s".openivm-state-sync/commits/${snapshot.getName}.commit")
      val output = fs.create(commit, true)
      try output.write(s"OPENIVM_STATE_SNAPSHOT_V1\n${snapshot.getName}\n".getBytes("UTF-8"))
      finally output.close()
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      val restored = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      restored.get("meta", RocksDBCodec.utf8("key")).map(RocksDBCodec.fromUtf8) shouldBe Some("v1")
      restored.withBatch(batch => restored.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("v2")))
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", RocksDBCodec.utf8("key"))
        .map(RocksDBCodec.fromUtf8) shouldBe Some("v2")
    }

    it("fails closed on same-length archive corruption instead of restoring older state") {
      val stateRoot  = newDir("state-sync-corrupt-archive-local")
      val remoteRoot = newDir("state-sync-corrupt-archive-remote")
      val spark = newSpark(
        "state-sync-corrupt-archive",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/corrupt/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("before")))
      OpenIvmStateSync.backupNow(spark)
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("after")))
      OpenIvmStateSync.backupNow(spark)
      val root     = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
      val snapshot = OpenIvmStateSync.latestCommittedSnapshot(fs, root).get
      val archive  = new org.apache.hadoop.fs.Path(snapshot, "snapshot.zip")
      val bytes    = java.nio.file.Files.readAllBytes(new File(archive.toUri).toPath)
      bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 1).toByte
      val output = fs.create(archive, true)
      try output.write(bytes)
      finally output.close()
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark)).getMessage should include("checksum mismatch")
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) shouldBe Some(snapshot)
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      intercept[java.io.IOException] {
        OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      }.getMessage should include("checksum mismatch")
      new File(dbPath, "CURRENT").exists() shouldBe false
      stateRoot.listFiles().exists(_.getName.startsWith(".openivm-state-restore")) shouldBe false
      val truncated = fs.create(archive, true)
      try truncated.write(bytes.take(8))
      finally truncated.close()
      OpenIvmStateSync.resetForTesting()
      intercept[java.io.IOException] {
        OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      }.getMessage should include("length mismatch")
    }

    it("publishes the captured generation while later writes proceed during upload") {
      val stateRoot  = newDir("state-sync-packed-mutation-local")
      val remoteRoot = newDir("state-sync-packed-mutation-remote")
      val spark = newSpark(
        "state-sync-packed-mutation",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/mutation/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      val key    = RocksDBCodec.utf8("key")
      db.withBatch(batch => db.put(batch, "meta", key, RocksDBCodec.utf8("before")))
      val copies = new AtomicInteger(0)
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, file, remote) =>
        fs.copyFromLocalFile(false, true, new org.apache.hadoop.fs.Path(file.getAbsolutePath), remote)
        copies.incrementAndGet()
        db.withBatch(batch => db.put(batch, "meta", key, RocksDBCodec.utf8("after")))
      }
      OpenIvmStateSync.backupNow(spark)
      copies.get() shouldBe 1
      db.get("meta", key).map(RocksDBCodec.fromUtf8) shouldBe Some("after")
      db.cleanup(0)
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", key)
        .map(RocksDBCodec.fromUtf8) shouldBe Some("after")
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", key)
        .map(RocksDBCodec.fromUtf8) shouldBe Some("before")
    }

    it("refuses to publish interrupted packed generation and permits a later request") {
      val stateRoot  = newDir("state-sync-packed-interrupt-local")
      val remoteRoot = newDir("state-sync-packed-interrupt-remote")
      val spark = newSpark(
        "state-sync-packed-interrupt",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val directory = new File(stateRoot, "_openivm/mvs/interrupt/rocksdb")
      val db        = OpenIvmRocksDBRegistry.getOrOpen(spark, directory.getAbsolutePath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => Thread.currentThread().interrupt())
      try {
        intercept[java.io.InterruptedIOException](OpenIvmStateSync.backupNow(spark))
        Thread.currentThread().isInterrupted shouldBe true
      } finally Thread.interrupted()
      val root = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) shouldBe None
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      OpenIvmStateSync.backupNow(spark)
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) should not be empty
    }

    it("fails closed when a RocksDB shard cannot be checkpointed") {
      val stateRoot  = newDir("state-sync-packed-unstable-local")
      val remoteRoot = newDir("state-sync-packed-unstable-remote")
      val spark = newSpark(
        "state-sync-packed-unstable",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val directory = new File(stateRoot, "_openivm/mvs/unstable/rocksdb")
      directory.mkdirs()
      val current = new File(directory, "CURRENT")
      java.nio.file.Files.write(current.toPath, "MANIFEST-1\n".getBytes("UTF-8"))
      val uploads = new AtomicInteger(0)
      OpenIvmStateSync.setCopyLocalFileHookForTesting((_, _, _) => { uploads.incrementAndGet(); () })
      intercept[Exception](OpenIvmStateSync.backupNow(spark))
      uploads.get() shouldBe 0
      val root = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      OpenIvmStateSync.latestCommittedSnapshot(fs, root) shouldBe None
    }

    it("reads legacy flat snapshots without rewriting or repairing them") {
      val stateRoot  = newDir("state-sync-legacy-local")
      val remoteRoot = newDir("state-sync-legacy-remote")
      val spark = newSpark(
        "state-sync-legacy",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/legacy/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("legacy")))
      OpenIvmStateSync.backupNow(spark)
      val root     = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
      val snapshot = OpenIvmStateSync.latestCommittedSnapshot(fs, root).get
      OpenIvmSnapshotArchive.extract(
        new File(new org.apache.hadoop.fs.Path(snapshot, "snapshot.zip").toUri),
        remoteRoot
      )
      fs.delete(new org.apache.hadoop.fs.Path(root, ".openivm-state-sync"), true) shouldBe true
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", RocksDBCodec.utf8("key"))
        .map(RocksDBCodec.fromUtf8) shouldBe Some("legacy")
    }

    it("restores a first generation that was uploaded and recorded but never committed") {
      val f = new FirstPublication("state-sync-pending")
      f.put("value")
      f.publishInterruptedBeforeCommit()
      f.commits shouldBe empty
      f.pendings should have size 1
      f.freshDriver()
      val published = f.remoteDigests
      f.value shouldBe Some("value")
      f.remoteDigests shouldBe published

      f.put("later")
      OpenIvmStateSync.backupNow(f.spark)
      f.commits should have size 1
      f.pendings shouldBe empty
      f.snapshots shouldBe f.commits.map(_.stripSuffix(".commit"))
      f.freshDriver()
      f.value shouldBe Some("later")
    }

    it("restores the newest of several uploaded but uncommitted generations") {
      val f = new FirstPublication("state-sync-pending-newest")
      f.put("first")
      f.publishInterruptedBeforeCommit()
      f.put("second")
      f.publishInterruptedBeforeCommit()
      f.pendings should have size 2
      f.freshDriver()
      f.value shouldBe Some("second")
    }

    it("starts empty beside a partial first upload and publishes the next generation") {
      val f = new FirstPublication("state-sync-partial")
      f.put("lost")
      f.publishInterruptedDuringUpload()
      f.commits shouldBe empty
      f.pendings shouldBe empty
      f.snapshots should have size 1
      f.freshDriver()
      val published = f.remoteDigests
      f.value shouldBe None
      f.remoteDigests shouldBe published

      f.put("kept")
      OpenIvmStateSync.backupNow(f.spark)
      f.commits should have size 1
      f.snapshots shouldBe f.commits.map(_.stripSuffix(".commit"))
      f.freshDriver()
      f.value shouldBe Some("kept")
    }

    it("ignores an uploaded generation beside an earlier commit") {
      val f = new FirstPublication("state-sync-pending-control")
      f.put("committed")
      OpenIvmStateSync.backupNow(f.spark)
      f.put("unpublished")
      f.publishInterruptedBeforeCommit()
      f.pendings should have size 1
      f.freshDriver()
      val published = f.remoteDigests
      f.value shouldBe Some("committed")
      f.remoteDigests shouldBe published
    }

    it("restores legacy flat state ahead of an uploaded generation") {
      val f = new FirstPublication("state-sync-pending-legacy")
      f.put("legacy")
      OpenIvmStateSync.backupNow(f.spark)
      val root     = new org.apache.hadoop.fs.Path(f.remoteRoot.toURI)
      val fs       = root.getFileSystem(f.spark.sessionState.newHadoopConf())
      val snapshot = OpenIvmStateSync.latestCommittedSnapshot(fs, root).get
      OpenIvmSnapshotArchive.extract(
        new File(new org.apache.hadoop.fs.Path(snapshot, "snapshot.zip").toUri),
        f.remoteRoot
      )
      fs.delete(new org.apache.hadoop.fs.Path(root, ".openivm-state-sync"), true) shouldBe true
      f.freshDriver()
      f.value shouldBe Some("legacy")
      f.put("newer")
      f.publishInterruptedBeforeCommit()
      f.pendings should have size 1
      f.freshDriver()
      f.value shouldBe Some("legacy")
    }

    Seq[(String, FirstPublication => Unit)](
      "a truncated archive" -> (f => f.overwrite(f.archive, Files.readAllBytes(f.archive.toPath).take(10))),
      "a corrupted archive" -> { f =>
        val bytes = Files.readAllBytes(f.archive.toPath)
        bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 0x5a).toByte
        f.overwrite(f.archive, bytes)
      },
      "a missing archive"          -> (f => Files.delete(f.archive.toPath)),
      "an empty completion record" -> (f => f.overwrite(f.pendingRecord, Array.emptyByteArray)),
      "a torn completion record" -> { f =>
        val record = Files.readAllBytes(f.pendingRecord.toPath)
        f.overwrite(f.pendingRecord, record.take(record.length - 20))
      }
    ).foreach { case (damage, corrupt) =>
      it(s"fails closed and changes nothing for an uploaded generation with $damage") {
        val f = new FirstPublication("state-sync-pending-damaged")
        f.put("value")
        f.publishInterruptedBeforeCommit()
        val record  = Files.readAllBytes(f.pendingRecord.toPath)
        val archive = Files.readAllBytes(f.archive.toPath)
        corrupt(f)
        f.freshDriver()
        val damaged = f.remoteDigests
        val error   = intercept[java.io.IOException](f.value)
        error.getMessage should include("never committed and cannot be verified")
        error.getMessage should include(s".${f.generation}.pending")
        f.localStateFiles shouldBe empty
        f.remoteDigests shouldBe damaged

        f.overwrite(f.pendingRecord, record)
        f.overwrite(f.archive, archive)
        f.freshDriver()
        f.value shouldBe Some("value")
      }
    }

    it("fails closed on a corrupted published commit instead of falling back") {
      val stateRoot  = newDir("state-sync-corrupt-commit-local")
      val remoteRoot = newDir("state-sync-corrupt-commit-remote")
      val spark = newSpark(
        "state-sync-corrupt-commit",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/corrupt-commit/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("value")))
      OpenIvmStateSync.backupNow(spark)
      OpenIvmStateSync.backupNow(spark)
      val root       = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
      val fs         = root.getFileSystem(spark.sessionState.newHadoopConf())
      val commitRoot = new org.apache.hadoop.fs.Path(root, ".openivm-state-sync/commits")
      val latest =
        fs.listStatus(commitRoot).filter(_.getPath.getName.endsWith(".commit")).sortBy(_.getPath.getName).last
      fs.create(latest.getPath, true).close()
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      intercept[java.io.IOException] {
        OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      }.getMessage should include("invalid snapshot commit")
    }

    Seq[(String, FirstPublication => File)](
      "a published generation" -> { f =>
        OpenIvmStateSync.backupNow(f.spark)
        new File(f.control, s"commits/${f.commits.last}")
      },
      "an uploaded first generation" -> { f =>
        f.publishInterruptedBeforeCommit()
        f.pendingRecord
      }
    ).foreach { case (kind, publish) =>
      it(s"refuses $kind in a newer state format by name and changes nothing") {
        val f = new FirstPublication("state-sync-newer-format")
        f.put("value")
        val record = publish(f)
        val text   = new String(Files.readAllBytes(record.toPath), StandardCharsets.UTF_8)
        f.overwrite(record, ("OPENIVM_STATE_SNAPSHOT_V4" + text.dropWhile(_ != '\n')).getBytes(StandardCharsets.UTF_8))
        f.freshDriver()
        val remote = f.remoteDigests
        val error  = intercept[StateSyncWriterException](f.value)
        error.errorClass shouldBe StateSyncWriterException.UnsupportedFormat
        error.getMessage should include("state format V4")
        f.localStateFiles shouldBe empty
        f.remoteDigests shouldBe remote
      }
    }
    it("does not cover mutations requested after a synchronous pass starts") {
      val spark = newSpark(
        "state-sync-barrier-arrival",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val stateSession = newStateSyncSession(spark, "barrier-arrival")
      val entered      = Array.fill(3)(new CountDownLatch(1))
      val release      = Array.fill(3)(new CountDownLatch(1))
      val generation   = new AtomicInteger(1)
      val passes       = new AtomicInteger(0)
      val copied       = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val index = passes.getAndIncrement()
        copied.add(generation.get())
        entered(index).countDown()
        release(index).await(10, TimeUnit.SECONDS) shouldBe true
      }
      try {
        val first = Future(OpenIvmStateSync.backupNow(stateSession))
        entered(0).await(5, TimeUnit.SECONDS) shouldBe true
        generation.set(2)
        val second = Future(OpenIvmStateSync.backupNow(stateSession))
        waitUntil(5.seconds) { OpenIvmStateSync.synchronousRequestCountForTesting(stateSession) == 2L }
        release(0).countDown()
        entered(1).await(5, TimeUnit.SECONDS) shouldBe true
        Await.result(first, RegistryRaceTimeout)
        second.isCompleted shouldBe false
        generation.set(3)
        val third = Future(OpenIvmStateSync.backupNow(stateSession))
        waitUntil(5.seconds) { OpenIvmStateSync.synchronousRequestCountForTesting(stateSession) == 3L }
        release(1).countDown()
        entered(2).await(5, TimeUnit.SECONDS) shouldBe true
        Await.result(second, RegistryRaceTimeout)
        third.isCompleted shouldBe false
        release(2).countDown()
        Await.result(third, RegistryRaceTimeout)
        copied.iterator().asScala.toSeq shouldBe Seq(1, 2, 3)
      } finally release.foreach(_.countDown())
    }

    it("fails every covered synchronous waiter and permits a later explicit retry") {
      val spark = newSpark(
        "state-sync-barrier-failure",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val stateSession = newStateSyncSession(spark, "barrier-failure")
      val entered      = new CountDownLatch(1)
      val release      = new CountDownLatch(1)
      val passes       = new AtomicInteger(0)
      val failure      = new java.io.IOException("snapshot upload failed")
      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        passes.incrementAndGet() match {
          case 1 =>
            entered.countDown()
            release.await(10, TimeUnit.SECONDS) shouldBe true
          case 2 => throw failure
          case _ => ()
        }
      }
      try {
        val first = Future(OpenIvmStateSync.backupNow(stateSession))
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        val second = Future(scala.util.Try(OpenIvmStateSync.backupNow(stateSession)))
        val third  = Future(scala.util.Try(OpenIvmStateSync.backupNow(stateSession)))
        waitUntil(5.seconds) { OpenIvmStateSync.synchronousRequestCountForTesting(stateSession) == 3L }
        release.countDown()
        Await.result(first, RegistryRaceTimeout)
        Await.result(second, RegistryRaceTimeout).failed.get shouldBe failure
        Await.result(third, RegistryRaceTimeout).failed.get shouldBe failure
        OpenIvmStateSync.backupNow(stateSession)
        passes.get() shouldBe 3
      } finally release.countDown()
    }

    it("allows different synchronous destinations to publish concurrently") {
      val stateRoot   = newDir("state-sync-independent-local")
      val leftRemote  = newDir("state-sync-independent-left")
      val rightRemote = newDir("state-sync-independent-right")
      val spark = newSpark(
        "state-sync-synchronous-namespaces",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> leftRemote.toURI.toString
        )
      )
      val left  = newStateSyncSession(spark, "sync-left")
      val right = newStateSyncSession(spark, "sync-right")
      val root  = OpenIvmStateBarrier.root(spark)
      Files.createDirectories(root)
      Files.write(root.resolve("marker"), Array[Byte](1))
      val entered = new CountDownLatch(2)
      val release = new CountDownLatch(1)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setStateSyncUriHookForTesting { session =>
        Some(
          if (session.conf.get(TestStateSyncKey) == "sync-left") leftRemote.toURI.toString
          else rightRemote.toURI.toString
        )
      }
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, file, remote) =>
        entered.countDown()
        release.await(10, TimeUnit.SECONDS) shouldBe true
        fs.copyFromLocalFile(false, true, new org.apache.hadoop.fs.Path(file.getAbsolutePath), remote)
      }
      try {
        val pending = Seq(left, right).map(session => Future(OpenIvmStateSync.backupNow(session)))
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        pending.forall(!_.isCompleted) shouldBe true
        release.countDown()
        Await.result(Future.sequence(pending), RegistryRaceTimeout)
        Seq(leftRemote, rightRemote).foreach { dir =>
          val remote = new org.apache.hadoop.fs.Path(dir.toURI)
          val fs     = remote.getFileSystem(spark.sessionState.newHadoopConf())
          OpenIvmStateSync.latestCommittedSnapshot(fs, remote) should not be empty
        }
      } finally release.countDown()
    }

    it("serializes real publications to the same destination across state-sync keys") {
      val stateRoot  = newDir("state-sync-shared-destination-local")
      val remoteRoot = newDir("state-sync-shared-destination-remote")
      val spark = newSpark(
        "state-sync-shared-destination",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val left  = newStateSyncSession(spark, "shared-left")
      val right = newStateSyncSession(spark, "shared-right")
      val root  = OpenIvmStateBarrier.root(spark)
      Files.createDirectories(root)
      Files.write(root.resolve("marker"), Array[Byte](1))
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val uploads = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, file, remote) =>
        if (uploads.incrementAndGet() == 1) {
          entered.countDown()
          release.await(10, TimeUnit.SECONDS) shouldBe true
        }
        fs.copyFromLocalFile(false, true, new org.apache.hadoop.fs.Path(file.getAbsolutePath), remote)
      }
      try {
        val first = Future(OpenIvmStateSync.backupNow(left))
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        val second = Future(OpenIvmStateSync.backupNow(right))
        waitUntil(5.seconds) { OpenIvmStateSync.destinationQueueLengthForTesting(right) == 1 }
        uploads.get() shouldBe 1
        second.isCompleted shouldBe false
        release.countDown()
        Await.result(Future.sequence(Seq(first, second)), RegistryRaceTimeout)
        uploads.get() shouldBe 2
        val remote  = new org.apache.hadoop.fs.Path(remoteRoot.toURI)
        val fs      = remote.getFileSystem(spark.sessionState.newHadoopConf())
        val commits = new org.apache.hadoop.fs.Path(remote, ".openivm-state-sync/commits")
        fs.listStatus(commits).count(_.getPath.getName.endsWith(".commit")) shouldBe 2
        val latest = OpenIvmStateSync.latestCommittedSnapshot(fs, remote).get
        fs.exists(new org.apache.hadoop.fs.Path(latest, "snapshot.zip")) shouldBe true
      } finally release.countDown()
    }

    it("distinguishes captured, transferred, verified and reused bytes on a V3 publication") {
      val stateRoot = newDir("incremental-local")
      val spark = newSpark(
        "state-sync-incremental-counts",
        Seq(
          FeatureGate.StatePathKey                   -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey                -> newDir("incremental-remote").toURI.toString,
          FeatureGate.StateSyncIncrementalEnabledKey -> "true",
          FeatureGate.OneLakeTelemetryDirKey         -> newDir("incremental-telemetry").toURI.toString
        )
      )
      val evidence = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val dir     = Files.createDirectories(stateRoot.toPath.resolve("_openivm"))
      val payload = new Array[Byte](32768)
      new java.util.Random(510L).nextBytes(payload)
      Files.write(dir.resolve("stable"), payload)
      OpenIvmStateSync.backupNow(spark)
      Files.write(dir.resolve("changed"), Array[Byte](1))
      OpenIvmStateSync.backupNow(spark)
      val publications = evidence.synchronized(evidence.toVector.flatMap(_.publications))
      publications should have length 2
      val first  = publications.head.counts
      val second = publications.last.counts
      first("uploaded_bytes").get should be > payload.length.toLong
      second("snapshot_version") shouldBe Some(3L)
      second("captured_bytes") shouldBe Some(payload.length + 1L)
      second("archive_bytes") shouldBe Some(OpenIvmIncrementalSnapshot.RootBytes.toLong)
      second("reused_bytes") shouldBe Some(payload.length.toLong)
      second("uploaded_objects") shouldBe Some(1L)
      second("uploaded_bytes").get should be < payload.length.toLong
      // The first publication's generation names the unchanged object, so it is reused without a read-back.
      second("object_read_back_bytes").get should be < payload.length.toLong
    }

    it("ignores unpublished generations and restores the newest committed snapshot") {
      val stateRoot    = newDir("state-sync-commit-local")
      val remoteRoot   = newDir("state-sync-commit-remote")
      val telemetryDir = newDir("state-sync-commit-telemetry")
      val spark = newSpark(
        "state-sync-commit",
        Seq(
          FeatureGate.StatePathKey           -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey        -> remoteRoot.toURI.toString,
          FeatureGate.OneLakeTelemetryDirKey -> telemetryDir.toURI.toString
        )
      )
      val evidence = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val dbPath = new File(stateRoot, "_openivm/mvs/commit/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      def write(value: String): Unit =
        db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("generation"), RocksDBCodec.utf8(value)))
      write("before")
      OpenIvmExecutionSpan.hasCurrentSpan shouldBe false
      OpenIvmStateSync.backupNow(spark)
      val telemetryFiles = Files.walk(telemetryDir.toPath)
      val receiptFiles =
        try telemetryFiles.iterator().asScala.filter(_.getFileName.toString.endsWith(".jsonl")).toVector
        finally telemetryFiles.close()
      receiptFiles should not be empty
      val receiptLine = new String(Files.readAllBytes(receiptFiles.head), StandardCharsets.UTF_8).trim
      val receipt     = json.readTree(receiptLine.stripPrefix("OPENIVM_EXECUTION_SPAN "))
      receipt.path("operation").asText() shouldBe "state_sync_backup"
      receipt.path("scope").asText() shouldBe "run"
      receipt.path("state_sync").path("publications").get(0).path("clock_domain_id").asText() should not be empty
      write("after")
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new java.io.IOException("commit interrupted"))
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark)).getMessage shouldBe "commit interrupted"
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      OpenIvmStateSync.setBeforeCaptureHookForTesting(() => throw new java.io.IOException("capture interrupted"))
      intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark)).getMessage shouldBe "capture interrupted"
      OpenIvmStateSync.setBeforeCaptureHookForTesting(null)

      val publications = evidence.synchronized(evidence.toVector.flatMap(_.publications))
      publications should have length 3
      publications.head.status shouldBe "success"
      publications.head.captured shouldBe true
      publications.head.published shouldBe true
      publications.head.counts("captured_files").get should be > 0L
      publications.head.counts("captured_bytes").get should be > 0L
      publications.head.counts("archive_bytes").get should be > 0L
      publications.head.counts("uploaded_bytes") shouldBe publications.head.counts("archive_bytes")
      publications.head.snapshotGenerationId should not be empty
      publications.head.phases.map(_.operation) should contain allOf (
        "spark.backup.barrier_wait",
        "spark.backup.capture",
        "spark.backup.capture.databases",
        "spark.backup.pack_hash",
        "spark.backup.upload",
        "spark.backup.commit",
        "spark.backup.prune"
      )
      val capture   = publications.head.phases.find(_.operation == "spark.backup.capture").get
      val databases = publications.head.phases.find(_.operation == "spark.backup.capture.databases").get
      databases.status shouldBe "success"
      databases.startUtc should not be empty
      databases.startMonotonicNs should be >= capture.startMonotonicNs
      (databases.startMonotonicNs + databases.durationNs) should be <= (capture.startMonotonicNs + capture.durationNs)
      publications.head.phases.find(_.operation == "spark.backup.commit").map(_.status) shouldBe Some("success")
      publications(1).status shouldBe "failed"
      publications(1).captured shouldBe true
      publications(1).published shouldBe false
      publications(1).snapshotGenerationId shouldBe None
      publications(1).counts("captured_files").get should be > 0L
      publications(1).counts("captured_bytes").get should be > 0L
      publications(1).phases.find(_.operation == "spark.backup.commit").map(_.status) shouldBe Some("failed")
      publications.last.status shouldBe "failed"
      publications.last.captured shouldBe false
      publications.last.counts("captured_files") shouldBe None
      publications.last.counts("captured_bytes") shouldBe None
      val requests = evidence.synchronized(evidence.toVector.flatMap(_.requests))
      requests should have length 3
      requests.head.publicationId shouldBe publications.head.publicationId
      requests.head.acknowledgedSnapshotGenerationId shouldBe publications.head.snapshotGenerationId
      requests.last.acknowledgedSnapshotGenerationId shouldBe None
      requests.foreach { request =>
        publications.find(_.publicationId == request.publicationId).map(_.published) shouldBe Some(request.published)
      }
      val marker = new File(dbPath, s"openivm-manifests/MANIFEST-${db.currentVersion}").toPath
      db.cleanup(minVersionsToRetain = 0)
      OpenIvmRocksDBRegistry.closeAll()
      val valid = Files.readAllBytes(marker)
      Seq("""{"version":2,"txnId":false}""", RocksDBCodec.fromUtf8(valid) + " garbage").foreach { corrupt =>
        Files.write(marker, RocksDBCodec.utf8(corrupt))
        OpenIvmStateSync.resetForTesting()
        intercept[java.io.IOException](OpenIvmStateSync.backupNow(spark))
      }
      Files.write(marker, valid)
      OpenIvmStateSync.resetForTesting()
      val ahead = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      ahead.get("meta", RocksDBCodec.utf8("generation")).map(RocksDBCodec.fromUtf8) shouldBe Some("after")

      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      val restored = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      restored.get("meta", RocksDBCodec.utf8("generation")).map(RocksDBCodec.fromUtf8) shouldBe Some("before")
      restored.withBatch(batch =>
        restored.put(batch, "meta", RocksDBCodec.utf8("generation"), RocksDBCodec.utf8("retry"))
      )
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", RocksDBCodec.utf8("generation"))
        .map(RocksDBCodec.fromUtf8) shouldBe Some("retry")
    }

    it("retains only the newest committed generations and drops abandoned uploads") {
      val stateRoot  = newDir("state-sync-retain-local")
      val remoteRoot = newDir("state-sync-retain-remote")
      val spark = newSpark(
        "state-sync-retain",
        Seq(
          FeatureGate.StatePathKey                  -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey               -> remoteRoot.toURI.toString,
          FeatureGate.StateSyncRetainGenerationsKey -> "3"
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/retain/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      def publish(value: String): Unit = {
        db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("generation"), RocksDBCodec.utf8(value)))
        OpenIvmStateSync.backupNow(spark)
      }
      publish("1")
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, _, remote) =>
        fs.create(remote, true).close()
        throw new java.io.IOException("abandoned upload")
      }
      intercept[java.io.IOException](publish("abandoned")).getMessage shouldBe "abandoned upload"
      OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
      (2 to 5).foreach(index => publish(index.toString))

      val control   = new File(remoteRoot, ".openivm-state-sync")
      val committed = new File(control, "commits").list().filter(_.endsWith(".commit")).map(_.stripSuffix(".commit"))
      committed should have length 3
      new File(control, "snapshots").list().toSet shouldBe committed.toSet
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmRocksDBRegistry
        .getOrOpen(spark, dbPath, Seq("meta"))
        .get("meta", RocksDBCodec.utf8("generation"))
        .map(RocksDBCodec.fromUtf8) shouldBe Some("5")
    }

    it("preserves the previous committed snapshot after interrupted packed upload") {
      val stateRoot  = newDir("state-sync-interrupted-local")
      val remoteRoot = newDir("state-sync-interrupted-remote")
      val spark = newSpark(
        "state-sync-interrupted",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbPath = new File(stateRoot, "_openivm/mvs/interrupted/rocksdb").getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("generation"), RocksDBCodec.utf8("before")))
      OpenIvmStateSync.backupNow(spark)
      db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("generation"), RocksDBCodec.utf8("after")))
      OpenIvmStateSync.setCopyLocalFileHookForTesting { (fs, _, remote) =>
        fs.create(remote, true).close()
        throw new java.io.IOException("interrupted packed upload")
      }
      intercept[java.io.IOException] {
        OpenIvmStateSync.backupNow(spark)
      }.getMessage shouldBe "interrupted packed upload"
      OpenIvmStateSync.setCopyLocalFileHookForTesting(null)
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      val restored = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      restored.get("meta", RocksDBCodec.utf8("generation")).map(RocksDBCodec.fromUtf8) shouldBe Some("before")
      restored.currentVersion shouldBe 1L
    }

    it("bounds sixty-four synchronous request-barrier backups") {
      val spark = newSpark(
        "state-sync-request-barrier",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val stateSession                = newStateSyncSession(spark, "request-barrier")
      val executor                    = Executors.newFixedThreadPool(64)
      val execution: ExecutionContext = ExecutionContext.fromExecutorService(executor)
      val entered                     = new CountDownLatch(1)
      val release                     = new CountDownLatch(1)
      val submitted                   = new CountDownLatch(63)
      val passes                      = new AtomicInteger(0)
      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        if (passes.incrementAndGet() == 1) {
          entered.countDown()
          release.await(10, TimeUnit.SECONDS) shouldBe true
        }
      }
      try {
        val first = Future(OpenIvmStateSync.backupNow(stateSession))(execution)
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        val rest = (1 to 63).map { _ =>
          Future {
            submitted.countDown()
            OpenIvmStateSync.backupNow(stateSession)
          }(execution)
        }
        submitted.await(5, TimeUnit.SECONDS) shouldBe true
        waitUntil(5.seconds) { OpenIvmStateSync.synchronousRequestCountForTesting(stateSession) == 64L }
        rest.forall(!_.isCompleted) shouldBe true
        release.countDown()
        Await.result(Future.sequence(first +: rest), RegistryRaceTimeout)
        passes.get() shouldBe 2
      } finally {
        release.countDown()
        executor.shutdownNow()
      }
    }

    it("restores MV metadata when the local state root contains only empty directories") {
      val stateRoot  = newDir("state-sync-empty-local")
      val remoteRoot = newDir("state-sync-empty-remote")
      val spark = newSpark(
        "state-sync-empty-local",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val meta = sourceSharingMeta(99, "restored")

      MvCatalog.upsert(spark, meta)
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.closeAll()
      deleteRecursively(new File(stateRoot, "_openivm"))
      new File(stateRoot, "_openivm/mvs").mkdirs() shouldBe true
      new File(stateRoot, "_openivm/sources").mkdirs() shouldBe true
      OpenIvmStateSync.resetForTesting()

      MvCatalog.lookup(spark, meta.name) shouldBe Some(meta)
    }

    it("restores a committed batch backed up before deferred transaction cleanup is flushed") {
      val stateRoot  = newDir("state-sync-local")
      val remoteRoot = newDir("state-sync-remote")
      val spark = newSpark(
        "state-sync-restore",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val dbDir  = new File(stateRoot, "_openivm/mvs/restore-test/rocksdb")
      val dbPath = dbDir.getAbsolutePath
      val db     = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))

      db.withBatch { batch =>
        db.put(batch, "meta", RocksDBCodec.utf8("delta-key"), RocksDBCodec.utf8("delta-value"))
      }
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.close(dbPath)
      deleteRecursively(new File(stateRoot, "_openivm"))
      OpenIvmStateSync.resetForTesting()

      val restored = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, Seq("meta"))
      restored.currentVersion shouldBe 1L
      restored.get("meta", RocksDBCodec.utf8("delta-key")).map(RocksDBCodec.fromUtf8) shouldBe Some("delta-value")
      restored
        .prefixScan(OpenIvmRocksDB.InternalTxnColumnFamilyName, Array.emptyByteArray)
        .map(row => RocksDBCodec.fromUtf8(row._1))
        .toList shouldBe List("state-sync-head")
    }

    it("captures a complete cross-shard mutation and permits writes while packing") {
      val stateRoot  = newDir("state-sync-rotating-local")
      val remoteRoot = newDir("state-sync-rotating-remote")
      val spark = newSpark(
        "state-sync-rotating-file",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val paths = Seq("left", "right").map(name => new File(stateRoot, s"_openivm/mvs/$name/rocksdb").getAbsolutePath)
      val databases = paths.map(path => OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta")))
      val key       = RocksDBCodec.utf8("key")
      def write(db: OpenIvmRocksDB, value: String): Unit =
        db.withBatch(batch => db.put(batch, "meta", key, RocksDBCodec.utf8(value)))
      databases.foreach(write(_, "zero"))
      val halfway        = new CountDownLatch(1)
      val finishMutation = new CountDownLatch(1)
      val captureStarted = new CountDownLatch(1)
      val packing        = new CountDownLatch(1)
      val finishPacking  = new CountDownLatch(1)
      val firstFile      = new AtomicBoolean(true)
      OpenIvmStateSync.setBeforeCaptureHookForTesting(() => captureStarted.countDown())
      OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting { _ =>
        if (firstFile.compareAndSet(true, false)) {
          packing.countDown()
          awaitLatch(finishPacking, "release immutable archive packing")
        }
      }
      try {
        val first = Future {
          OpenIvmStateBarrier.withMutation(spark) {
            write(databases.head, "one")
            halfway.countDown()
            awaitLatch(finishMutation, "finish cross-shard mutation")
            write(databases.last, "one")
          }
        }
        awaitLatch(halfway, "first shard update")
        val backup = Future(OpenIvmStateSync.backupNow(spark))
        awaitLatch(captureStarted, "capture admission")
        backup.isCompleted shouldBe false
        finishMutation.countDown()
        Await.result(first, RegistryRaceTimeout)
        awaitLatch(packing, "immutable archive packing")
        val second = Future {
          OpenIvmStateBarrier.withMutation(spark) {
            databases.foreach(write(_, "two"))
          }
        }
        Await.result(second, RegistryRaceTimeout)
        finishPacking.countDown()
        Await.result(backup, RegistryRaceTimeout)
        OpenIvmRocksDBRegistry.closeAll()
        deleteRecursively(new File(stateRoot, "_openivm"))
        OpenIvmStateSync.resetForTesting()
        paths.foreach { path =>
          OpenIvmRocksDBRegistry
            .getOrOpen(spark, path, Seq("meta"))
            .get("meta", key)
            .map(RocksDBCodec.fromUtf8) shouldBe Some("one")
        }
      } finally {
        finishMutation.countDown()
        finishPacking.countDown()
        OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
        OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(null)
      }
    }

    it("restores coherent shards after backup under sustained concurrent writes") {
      val stateRoot  = newDir("state-sync-concurrent-local")
      val remoteRoot = newDir("state-sync-concurrent-remote")
      val spark = newSpark(
        "state-sync-concurrent-writers",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      val paths = Seq("left", "right").map(name => new File(stateRoot, s"_openivm/mvs/$name/rocksdb").getAbsolutePath)
      val databases = paths.map(path => OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta")))
      val running   = new AtomicBoolean(true)
      val started   = new CountDownLatch(8)
      withPool(8) { execution =>
        val workers = (0 until 8).map { index =>
          Future {
            val key     = RocksDBCodec.utf8(s"writer-$index")
            var version = 0
            while (running.get()) {
              version += 1
              OpenIvmStateBarrier.withMutation(spark) {
                databases.foreach { db =>
                  db.withBatch(batch => db.put(batch, "meta", key, RocksDBCodec.utf8(version.toString)))
                }
              }
              if (version == 1) started.countDown()
            }
          }(execution)
        }
        try {
          awaitLatch(started, "concurrent writers")
          OpenIvmStateSync.backupNow(spark)
        } finally {
          running.set(false)
          workers.foreach(worker => Await.result(worker, RegistryRaceTimeout))
        }
      }
      OpenIvmRocksDBRegistry.closeAll()
      val oldApplicationId = spark.sparkContext.applicationId
      spark.stop()
      deleteRecursively(new File(stateRoot, "_openivm"))
      val fresh = newSpark(
        "state-sync-concurrent-restore",
        Seq(
          FeatureGate.StatePathKey    -> stateRoot.getAbsolutePath,
          FeatureGate.StateSyncUriKey -> remoteRoot.toURI.toString
        )
      )
      fresh.sparkContext.applicationId should not be oldApplicationId
      val restored = paths.map(path => OpenIvmRocksDBRegistry.getOrOpen(fresh, path, Seq("meta")))
      (0 until 8).foreach { index =>
        val key    = RocksDBCodec.utf8(s"writer-$index")
        val values = restored.map(_.get("meta", key).map(RocksDBCodec.fromUtf8))
        values.head should not be empty
        values.head shouldBe values.last
      }
    }

    it("retains unparented requests in a mixed coalesced publication without duplicating the pass") {
      val telemetryDir = newDir("state-sync-mixed-coalesce-telemetry")
      val spark = newSpark(
        "state-sync-mixed-coalesce",
        Seq(
          FeatureGate.StateSyncUriKey        -> "abfss://state-sync@onelake/lh/_openivm",
          FeatureGate.OneLakeTelemetryDirKey -> telemetryDir.toURI.toString
        )
      )
      val stateSession = newStateSyncSession(spark, "mixed-coalesce")
      val passCount    = new AtomicInteger(0)
      val evidence     = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val firstEntered = new CountDownLatch(1)
      val releaseFirst = new CountDownLatch(1)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        if (passCount.incrementAndGet() == 1) {
          firstEntered.countDown()
          releaseFirst.await(10, TimeUnit.SECONDS)
        }
      }

      try {
        OpenIvmStateSync.backupAsync(stateSession)
        firstEntered.await(5, TimeUnit.SECONDS) shouldBe true

        val parentSpan = OpenIvmExecutionSpan.start(
          "benchmark.mixed_parent",
          "refresh",
          requestId = Some("refresh-parent"),
          dbtNodeId = Some("model.mixed_parent")
        )
        OpenIvmStateSync.backupAsync(stateSession)
        parentSpan.complete("refresh_done", "driver-mixed")
        OpenIvmExecutionSpan.finishActive("refresh_done", "driver-mixed")
        OpenIvmStateSync.backupAsync(stateSession)
        releaseFirst.countDown()
        waitForStateSyncIdle(stateSession)

        passCount.get() shouldBe 2
        val events     = evidence.synchronized(evidence.toVector)
        val shared     = events.flatMap(_.publications).find(_.requestedRequests == 2).get
        val associated = events.flatMap(_.requests).filter(_.publicationId == shared.publicationId)
        associated.map(_.requestId).distinct should have length 2
        associated.filter(_.parentRequestId.nonEmpty).map(_.requestId).distinct should have length 1
        associated.filter(_.parentRequestId.isEmpty).map(_.requestId).distinct should have length 1
        events.flatMap(_.publications).count(_.publicationId == shared.publicationId) shouldBe 1
        events.exists(event =>
          event.publications.isEmpty && event.requests.exists(_.parentRequestId.contains("refresh-parent"))
        ) shouldBe true

        val files = Files.walk(telemetryDir.toPath)
        val receipts =
          try files.iterator().asScala.filter(_.getFileName.toString.endsWith(".jsonl")).toVector
          finally files.close()
        val trees = receipts.map { file =>
          val line = new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim
          json.readTree(line.stripPrefix("OPENIVM_EXECUTION_SPAN "))
        }
        val publicationReceipts = trees.filter { tree =>
          tree
            .path("state_sync")
            .path("publications")
            .elements()
            .asScala
            .exists(_.path("publication_id").asText() == shared.publicationId)
        }
        publicationReceipts should have size 1
        publicationReceipts.head.path("scope").asText() shouldBe "run"
        publicationReceipts.head
          .path("state_sync")
          .path("requests")
          .elements()
          .asScala
          .exists(_.path("parent_request_id").asText() == "refresh-parent") shouldBe true
      } finally {
        releaseFirst.countDown()
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("links a coalesced publication to a sink-backed parent instead of an earlier log-only parent") {
      val telemetryDir = newDir("state-sync-parent-sink-telemetry")
      val spark = newSpark(
        "state-sync-parent-sink",
        Seq(
          FeatureGate.StateSyncUriKey   -> "abfss://state-sync@onelake/lh/_openivm",
          FeatureGate.ProfileRefreshKey -> "true"
        )
      )
      val stateSession = newStateSyncSession(spark, "parent-sink")
      val evidence     = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val firstEntered = new CountDownLatch(1)
      val releaseFirst = new CountDownLatch(1)
      val passCount    = new AtomicInteger(0)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        if (passCount.incrementAndGet() == 1) {
          firstEntered.countDown()
          releaseFirst.await(10, TimeUnit.SECONDS)
        }
      }

      try {
        OpenIvmStateSync.backupAsync(stateSession)
        firstEntered.await(5, TimeUnit.SECONDS) shouldBe true

        val logOnlyParent = OpenIvmExecutionSpan.start(
          "benchmark.log_only_parent",
          "refresh",
          requestId = Some("refresh-log-only-parent"),
          dbtNodeId = Some("model.log_only_parent")
        )
        OpenIvmStateSync.backupAsync(stateSession)
        logOnlyParent.complete("refresh_done", "driver-log-only-parent")
        OpenIvmExecutionSpan.finishActive("refresh_done", "driver-log-only-parent")

        spark.conf.set(FeatureGate.OneLakeTelemetryDirKey, telemetryDir.toURI.toString)
        spark.sparkContext.setLocalProperty("openivm.request_id", "refresh-sink-parent")
        val sinkBackedParent = OpenIvmExecutionSpan.start(spark, "benchmark.sink_parent", "refresh")
        OpenIvmStateSync.backupAsync(stateSession)
        sinkBackedParent.complete("refresh_done", "driver-sink-parent")
        OpenIvmExecutionSpan.finishActive("refresh_done", "driver-sink-parent")
        spark.sparkContext.setLocalProperty("openivm.request_id", null)

        releaseFirst.countDown()
        waitForStateSyncIdle(stateSession)

        val publication =
          evidence.synchronized(evidence.toVector.flatMap(_.publications)).find(_.requestedRequests == 2).get
        publication.parentRequestIds should contain("refresh-log-only-parent")
        publication.parentRequestIds should contain("refresh-sink-parent")

        val files = Files.walk(telemetryDir.toPath)
        val receipts =
          try files.iterator().asScala.filter(_.getFileName.toString.endsWith(".jsonl")).toVector
          finally files.close()
        val persisted = receipts.map { file =>
          val line = new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim
          json.readTree(line.stripPrefix("OPENIVM_EXECUTION_SPAN "))
        }
        persisted.exists { tree =>
          tree
            .path("state_sync")
            .path("publications")
            .elements()
            .asScala
            .exists(_.path("publication_id").asText() == publication.publicationId)
        } shouldBe true
      } finally {
        spark.sparkContext.setLocalProperty("openivm.request_id", null)
        releaseFirst.countDown()
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("bounds coalesced publication request links and reports omitted IDs") {
      val telemetryDir = newDir("state-sync-link-limit-telemetry")
      val spark = newSpark(
        "state-sync-link-limit",
        Seq(
          FeatureGate.StateSyncUriKey        -> "abfss://state-sync@onelake/lh/_openivm",
          FeatureGate.OneLakeTelemetryDirKey -> telemetryDir.toURI.toString
        )
      )
      val stateSession = newStateSyncSession(spark, "link-limit")
      val evidence     = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val firstEntered = new CountDownLatch(1)
      val releaseFirst = new CountDownLatch(1)
      val passCount    = new AtomicInteger(0)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        if (passCount.incrementAndGet() == 1) {
          firstEntered.countDown()
          releaseFirst.await(10, TimeUnit.SECONDS)
        }
      }

      try {
        OpenIvmStateSync.backupAsync(stateSession)
        firstEntered.await(5, TimeUnit.SECONDS) shouldBe true
        (1 to 130).foreach { index =>
          spark.sparkContext.setLocalProperty("openivm.request_id", s"refresh-$index")
          OpenIvmStateSync.backupAsync(stateSession)
        }
        spark.sparkContext.setLocalProperty("openivm.request_id", null)
        releaseFirst.countDown()
        waitForStateSyncIdle(stateSession)

        val publication = evidence
          .synchronized(evidence.toVector.flatMap(_.publications))
          .find(_.requestedRequests == 130)
          .get
        publication.requestIds should have length OpenIvmExecutionSpan.MaxStateSyncRequests
        publication.parentRequestIds should have length OpenIvmExecutionSpan.MaxStateSyncRequests
        publication.droppedRequestIds shouldBe 2L
        publication.droppedParentRequestIds shouldBe 2L

        val files = Files.walk(telemetryDir.toPath)
        val receipts =
          try files.iterator().asScala.filter(_.getFileName.toString.endsWith(".jsonl")).toVector
          finally files.close()
        val mixedReceipt = receipts.iterator
          .map { file =>
            val line = new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim
            json.readTree(line.stripPrefix("OPENIVM_EXECUTION_SPAN "))
          }
          .find(
            _.path("state_sync")
              .path("publications")
              .elements()
              .asScala
              .exists(
                _.path("publication_id").asText() == publication.publicationId
              )
          )
          .get
        val linkedPublication = mixedReceipt
          .path("state_sync")
          .path("publications")
          .elements()
          .asScala
          .find(_.path("publication_id").asText() == publication.publicationId)
          .get
        linkedPublication.path("request_ids").size() shouldBe OpenIvmExecutionSpan.MaxStateSyncRequests
        linkedPublication.path("parent_request_ids").size() shouldBe OpenIvmExecutionSpan.MaxStateSyncRequests
        linkedPublication.path("dropped_request_ids").asLong() shouldBe 2L
        linkedPublication.path("dropped_parent_request_ids").asLong() shouldBe 2L
      } finally {
        spark.sparkContext.setLocalProperty("openivm.request_id", null)
        releaseFirst.countDown()
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("coalesces in-flight requests into one follow-up pass and stays bounded while eventually becoming idle") {
      val spark = newSpark(
        "state-sync-coalesce",
        Seq(
          FeatureGate.StateSyncUriKey   -> "abfss://state-sync@onelake/lh/_openivm",
          FeatureGate.ProfileRefreshKey -> "true"
        )
      )
      val stateSession = newStateSyncSession(spark, "coalesce")
      val passCount    = new AtomicInteger(0)
      val evidence     = ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncEvidence]
      OpenIvmExecutionSpan.setStateSyncEvidenceHookForTesting(value => evidence.synchronized(evidence += value))
      val entered = Array.fill(3)(new CountDownLatch(1))
      val release = Array.fill(3)(new CountDownLatch(1))

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val pass = passCount.incrementAndGet()
        if (pass <= entered.length) {
          entered(pass - 1).countDown()
          release(pass - 1).await(10, TimeUnit.SECONDS)
        }
      }

      try {
        OpenIvmStateSync.backupAsync(stateSession)
        entered(0).await(5, TimeUnit.SECONDS) shouldBe true

        OpenIvmStateSync.backupAsync(stateSession)
        release(0).countDown()

        entered(1).await(5, TimeUnit.SECONDS) shouldBe true
        passCount.get() shouldBe 2

        (1 to 64).foreach(_ => OpenIvmStateSync.backupAsync(stateSession))
        release(1).countDown()

        entered(2).await(5, TimeUnit.SECONDS) shouldBe true
        passCount.get() shouldBe 3

        release(2).countDown()
        waitForStateSyncIdle(stateSession)
        OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
        passCount.get() shouldBe 3
        val requestEvidence = evidence.synchronized(evidence.toVector.flatMap(_.requests))
        requestEvidence should have length 66
        requestEvidence.map(_.requestId).distinct should have length 66
        requestEvidence.foreach { request =>
          request.effectiveMode shouldBe "asynchronous"
          request.requested shouldBe true
          request.captured shouldBe false
          request.published shouldBe false
          request.acknowledgedSnapshotGenerationId shouldBe None
        }
        val passEvidence = evidence.synchronized(evidence.toVector.flatMap(_.publications))
        passEvidence should have length 3
        passEvidence.map(_.requestedRequests) shouldBe Vector(1, 1, 64)
        requestEvidence.map(_.publicationId).distinct.toSet shouldBe passEvidence.map(_.publicationId).toSet
      } finally {
        release.foreach(_.countDown())
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }

    it("serializes synchronous backup with an in-flight asynchronous pass") {
      val spark = newSpark(
        "state-sync-synchronous-serialization",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val stateSession = newStateSyncSession(spark, "synchronous-serialization")
      val entered      = new CountDownLatch(1)
      val release      = new CountDownLatch(1)
      val passCount    = new AtomicInteger(0)
      val active       = new AtomicInteger(0)
      val maxActive    = new AtomicInteger(0)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val current = active.incrementAndGet()
        maxActive.updateAndGet(existing => math.max(existing, current))
        val pass = passCount.incrementAndGet()
        try {
          if (pass == 1) {
            entered.countDown()
            release.await(10, TimeUnit.SECONDS)
          }
        } finally {
          active.decrementAndGet()
        }
      }

      try {
        OpenIvmStateSync.backupAsync(stateSession)
        entered.await(5, TimeUnit.SECONDS) shouldBe true

        val synchronous = Future {
          OpenIvmStateSync.backupNow(stateSession)
        }
        Thread.sleep(100L)
        synchronous.isCompleted shouldBe false

        release.countDown()
        Await.result(synchronous, RegistryRaceTimeout)
        waitForStateSyncIdle(stateSession)
        passCount.get() should be >= 2
        maxActive.get() shouldBe 1
      } finally {
        release.countDown()
        waitUntil(10.seconds) {
          OpenIvmStateSync.allBackupStatesIdleForTesting
        }
      }
    }

    it("serializes concurrent synchronous backup passes") {
      val spark = newSpark(
        "state-sync-concurrent-synchronous",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val stateSession = newStateSyncSession(spark, "concurrent-synchronous")
      val firstEntered = new CountDownLatch(1)
      val releaseFirst = new CountDownLatch(1)
      val passCount    = new AtomicInteger(0)
      val active       = new AtomicInteger(0)
      val maxActive    = new AtomicInteger(0)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        val current = active.incrementAndGet()
        maxActive.updateAndGet(existing => math.max(existing, current))
        val pass = passCount.incrementAndGet()
        try {
          if (pass == 1) {
            firstEntered.countDown()
            releaseFirst.await(10, TimeUnit.SECONDS)
          }
        } finally {
          active.decrementAndGet()
        }
      }

      try {
        val first = Future {
          OpenIvmStateSync.backupNow(stateSession)
        }
        firstEntered.await(5, TimeUnit.SECONDS) shouldBe true

        val second = Future {
          OpenIvmStateSync.backupNow(stateSession)
        }
        Thread.sleep(100L)
        second.isCompleted shouldBe false

        releaseFirst.countDown()
        Await.result(Future.sequence(Seq(first, second)), RegistryRaceTimeout)
        passCount.get() shouldBe 2
        maxActive.get() shouldBe 1
      } finally {
        releaseFirst.countDown()
      }
    }

    it("allows different state-sync destinations to overlap and eventually returns both to idle") {
      val spark = newSpark(
        "state-sync-overlap",
        Seq(FeatureGate.StateSyncUriKey -> "abfss://state-sync@onelake/lh/_openivm")
      )
      val leftSession  = newStateSyncSession(spark, "overlap-left")
      val rightSession = newStateSyncSession(spark, "overlap-right")
      val leftEntered  = new CountDownLatch(1)
      val rightEntered = new CountDownLatch(1)
      val releaseLeft  = new CountDownLatch(1)
      val releaseRight = new CountDownLatch(1)
      val active       = new AtomicInteger(0)
      val maxActive    = new AtomicInteger(0)

      OpenIvmStateSync.setStateSyncKeyHookForTesting((session, _) => session.conf.get(TestStateSyncKey))
      OpenIvmStateSync.setStateSyncUriHookForTesting(session =>
        Some(s"abfss://state-sync@onelake/lh/_openivm/${session.conf.get(TestStateSyncKey)}")
      )
      OpenIvmStateSync.setBackupPassHookForTesting { (key, _, _) =>
        val current = active.incrementAndGet()
        maxActive.updateAndGet(existing => math.max(existing, current))
        try {
          key match {
            case "overlap-left" =>
              leftEntered.countDown()
              releaseLeft.await(10, TimeUnit.SECONDS)
            case "overlap-right" =>
              rightEntered.countDown()
              releaseRight.await(10, TimeUnit.SECONDS)
            case _ => ()
          }
        } finally {
          active.decrementAndGet()
        }
      }

      try {
        OpenIvmStateSync.backupAsync(leftSession)
        OpenIvmStateSync.backupAsync(rightSession)

        leftEntered.await(5, TimeUnit.SECONDS) shouldBe true
        rightEntered.await(5, TimeUnit.SECONDS) shouldBe true
        maxActive.get() shouldBe 2

        releaseLeft.countDown()
        releaseRight.countDown()

        waitForStateSyncIdle(leftSession)
        waitForStateSyncIdle(rightSession)
        OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
      } finally {
        releaseLeft.countDown()
        releaseRight.countDown()
        waitUntil(10.seconds) { OpenIvmStateSync.allBackupStatesIdleForTesting }
      }
    }
  }
}
