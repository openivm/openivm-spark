package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FSDataInputStream, FileStatus, LocalFileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, StagingCatalog, StagingDelta}
import org.openivm.spark.common.rocksdb.GuardedSnapshotDecisions._
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.locks.LockSupport
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Counts remote state reads, fails them while armed, and can hold the next one until released. */
private[rocksdb] object RestoreFault {
  val Message      = "injected transient state-sync read failure"
  val armed        = new AtomicBoolean(false)
  val reads        = new AtomicInteger(0)
  private val held = new AtomicReference[(CountDownLatch, CountDownLatch)]()

  def holdNextRead(): (CountDownLatch, CountDownLatch) = {
    val latches = (new CountDownLatch(1), new CountDownLatch(1))
    held.set(latches)
    latches
  }

  def read(): Unit = {
    reads.incrementAndGet()
    Option(held.getAndSet(null)).foreach { case (entered, release) =>
      entered.countDown()
      release.await(60, TimeUnit.SECONDS)
    }
    if (armed.get) throw new IOException(Message)
  }

  def reset(): Unit = {
    armed.set(false)
    reads.set(0)
    held.set(null)
  }
}

/** Local file system that routes reads of the legacy state-sync control tree through [[RestoreFault]]. */
final class RestoreFaultFileSystem extends LocalFileSystem {
  private def read(path: HadoopPath): Unit =
    if (path.toUri.getPath.contains("/.openivm-state-sync")) RestoreFault.read()

  override def getFileStatus(path: HadoopPath): FileStatus = { read(path); super.getFileStatus(path) }

  override def listStatus(path: HadoopPath): Array[FileStatus] = { read(path); super.listStatus(path) }

  override def open(path: HadoopPath, bufferSize: Int): FSDataInputStream = {
    read(path)
    super.open(path, bufferSize)
  }
}

/** Guarded store that routes its reads through [[RestoreFault]]. */
private[rocksdb] final class RestoreFaultStore(inner: ArchiveStore) extends ArchiveStore {
  val canonicalRoot: String                            = inner.canonicalRoot
  def verifyNamespace(): Unit                          = { RestoreFault.read(); inner.verifyNamespace() }
  def readFinished(g: Generation): Option[Finished]    = { RestoreFault.read(); inner.readFinished(g) }
  def readDecision(g: Generation): Option[Decision]    = { RestoreFault.read(); inner.readDecision(g) }
  def listDecisionGenerations(): Seq[Generation]       = { RestoreFault.read(); inner.listDecisionGenerations() }
  def installIfAbsent(decision: Decision): Unit        = inner.installIfAbsent(decision)
  def requireArchiveVersion(artifact: Finished): Unit  = { RestoreFault.read(); inner.requireArchiveVersion(artifact) }
  def deleteExactArchive(artifact: Finished): Deletion = inner.deleteExactArchive(artifact)
  def sealUpload(g: Generation, file: File, bytes: Long, sha256: String): Finished =
    inner.sealUpload(g, file, bytes, sha256)
  def copyExactArchive(artifact: Finished, destination: File): Unit = {
    RestoreFault.read()
    inner.copyExactArchive(artifact, destination)
  }
}

class OpenIvmStateSyncRestoreRetrySpec extends AnyFunSpec with BeforeAndAfterEach with Matchers {
  private val location   = "restore-retry-published"
  private var root: Path = _
  private var active     = Option.empty[SparkSession]

  override def beforeEach(): Unit = {
    super.beforeEach()
    OpenIvmStateSync.resetForTesting()
    RestoreFault.reset()
    root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "state-sync-restore-retry-")
    Files.write(Files.createDirectory(root.resolve("archive")).resolve("format"), Seq("guarded-v1").asJava, UTF_8)
  }

  override def afterEach(): Unit =
    try stop()
    finally {
      RestoreFault.reset()
      OpenIvmStateSync.resetForTesting()
      super.afterEach()
    }

  private def stop(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    active.foreach(_.stop())
    active = None
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
  }

  private def start(app: String, conf: Seq[(String, String)]): SparkSession = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"state-sync-restore-retry-$app")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", root.resolve(s"warehouse-$app").toString)
      .config(FeatureGate.StatePathKey, root.resolve(s"state-$app").toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
    conf.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    active = Some(spark)
    spark
  }

  private final class Transport(val name: String, val open: (String, Boolean) => SparkSession)

  private val legacy = new Transport(
    "legacy state-sync URI",
    (app, faulty) =>
      start(
        app,
        Seq(FeatureGate.StateSyncUriKey -> root.resolve("remote").toUri.toString) ++ (
          if (faulty)
            Seq(
              "spark.hadoop.fs.file.impl"               -> classOf[RestoreFaultFileSystem].getName,
              "spark.hadoop.fs.file.impl.disable.cache" -> "true"
            )
          else Nil
        )
      )
  )

  private val guarded = new Transport(
    "guarded checkpoint transport",
    { (app, faulty) =>
      val store = new GuardedSnapshotDecisionProbe.LocalStore(root.resolve("archive"))
      val spark =
        start(app, Seq(FeatureGate.GcEnabledKey -> "false", FeatureGate.GuardedStateSyncUriKey -> store.canonicalRoot))
      OpenIvmStateSync.attachGuarded(spark, if (faulty) new RestoreFaultStore(store) else store)
      spark
    }
  )

  /** One application publishes a staging record; the next starts with an empty local root. */
  private def restartAfterPublication(transport: Transport): SparkSession = {
    val first = transport.open("a", false)
    StagingCatalog.record(
      first,
      StagingDelta("default.restore_retry_source", "INSERT", location, new Timestamp(1000L), Nil)
    )
    OpenIvmStateSync.backupNow(first)
    stop()
    transport.open("b", true)
  }

  private def localStateFiles(app: String): Seq[Path] = {
    val state = root.resolve(s"state-$app")
    if (Files.notExists(state)) Nil
    else {
      val files = Files.walk(state)
      try files.iterator().asScala.filter(Files.isRegularFile(_)).toVector
      finally files.close()
    }
  }

  private def restoreOn(spark: SparkSession): (Thread, AtomicReference[Try[Unit]]) = {
    val outcome = new AtomicReference[Try[Unit]]()
    val thread  = new Thread(() => outcome.set(Try(OpenIvmStateSync.maybeRestore(spark))))
    thread.start()
    (thread, outcome)
  }

  private def awaitParkedOnRestore(thread: Thread): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
    def parked =
      Option(LockSupport.getBlocker(thread))
        .exists(_.getClass.getName.startsWith("java.util.concurrent.CompletableFuture"))
    while (!parked && System.nanoTime() < deadline) Thread.sleep(5)
    withClue("the concurrent caller must wait for the in-flight restore: ")(parked shouldBe true)
  }

  Seq(legacy, guarded).foreach { transport =>
    describe(transport.name) {
      it("retries a restore that failed on a transient storage error once storage recovers") {
        val spark = restartAfterPublication(transport)
        RestoreFault.armed.set(true)
        (the[IOException] thrownBy OpenIvmStateSync.maybeRestore(spark)).getMessage shouldBe RestoreFault.Message
        val failedReads = RestoreFault.reads.get
        (the[IOException] thrownBy OpenIvmStateSync.maybeRestore(spark)).getMessage shouldBe RestoreFault.Message
        withClue("a later call must retry the restore, not rethrow the cached failure: ") {
          RestoreFault.reads.get should be > failedReads
        }
        localStateFiles("b") shouldBe empty

        RestoreFault.armed.set(false)
        OpenIvmStateSync.maybeRestore(spark)
        StagingCatalog.referencedStagingPaths(spark) shouldBe Set(location)
        val restoredReads = RestoreFault.reads.get
        OpenIvmStateSync.maybeRestore(spark)
        RestoreFault.reads.get shouldBe restoredReads
        OpenIvmStateSync.backupNow(spark)
      }

      it("shares a failing restore with concurrent callers, then retries it") {
        val spark = restartAfterPublication(transport)
        RestoreFault.armed.set(true)
        val (entered, release) = RestoreFault.holdNextRead()
        val (owner, owned)     = restoreOn(spark)
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        val (waiter, waited) = restoreOn(spark)
        try awaitParkedOnRestore(waiter)
        finally release.countDown()
        Seq(owner, waiter).foreach { thread =>
          thread.join(TimeUnit.SECONDS.toMillis(60))
          thread.isAlive shouldBe false
        }
        owned.get.failed.get.getMessage shouldBe RestoreFault.Message
        waited.get.failed.get should be theSameInstanceAs owned.get.failed.get
        RestoreFault.reads.get shouldBe 1

        RestoreFault.armed.set(false)
        OpenIvmStateSync.maybeRestore(spark)
        StagingCatalog.referencedStagingPaths(spark) shouldBe Set(location)
      }
    }
  }
}
