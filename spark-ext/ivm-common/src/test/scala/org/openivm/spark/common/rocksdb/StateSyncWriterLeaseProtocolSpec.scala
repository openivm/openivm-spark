package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FilterFileSystem, Path => HadoopPath, RawLocalFileSystem}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._

/** A local filesystem whose rename refuses an existing destination, as ABFS's `If-None-Match: *` rename does. */
final class ExclusiveRenameFileSystem extends RawLocalFileSystem {
  override def getUri: URI = URI.create("exclusive-rename:///")

  override def rename(src: HadoopPath, dst: HadoopPath): Boolean =
    !exists(dst) && super.rename(src, dst) && !ExclusiveRenameFileSystem.loseNextSuccess.getAndSet(false)
}

object ExclusiveRenameFileSystem {

  /** Reports the next successful rename as failed, as a retried ABFS rename can. */
  val loseNextSuccess = new AtomicBoolean(false)
}

class StateSyncWriterLeaseProtocolSpec extends AnyFunSpec with Matchers {
  import StateSyncWriterException._

  private final class Clock {
    @volatile var now = 0L
  }

  private def newRoot(): Path = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "writer-lease-")

  private def recordDir(root: Path): Path = root.resolve(".openivm-state-sync").resolve(StateSyncWriterLease.Folder)

  private def lease(root: Path, app: String, clock: Clock, ttlMs: Long = 1000L): StateSyncWriterLease =
    new StateSyncWriterLease(
      root.toString,
      new StateSyncWriterLease.LocalStore(recordDir(root)),
      StateSyncWriterLease.owner(app, s"$app-name", "localhost", root.resolve(app).toString),
      ttlMs,
      () => clock.now
    )

  private def records(root: Path): Seq[StateSyncWriterLease.Record] = {
    val store = new StateSyncWriterLease.LocalStore(recordDir(root))
    store.sequences().sorted.map(sequence => StateSyncWriterLease.decode(store.read(sequence).get, sequence, "test"))
  }

  private def listing(root: Path): Seq[String] = {
    val entries = Files.list(recordDir(root))
    try entries.iterator().asScala.map(_.getFileName.toString).toVector.sorted
    finally entries.close()
  }

  it("lets one application write a root and refuses a second one, naming the holder and writing nothing") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)
    val before = listing(root)

    val refused = intercept[StateSyncWriterException](b.acquire(None))
    refused.errorClass shouldBe WriterConflict
    refused.sqlState shouldBe "55P03"
    refused.retryable shouldBe true
    refused.root shouldBe root.toString
    refused.holder.map(holder => holder.applicationId -> holder.token) shouldBe Some("app-a" -> a.tenure)
    refused.getMessage should startWith(s"[$WriterConflict] Another Spark application writes the OpenIVM state-sync")
    refused.getMessage should include(root.toString)
    refused.getMessage should endWith("SQLSTATE: 55P03")
    intercept[StateSyncWriterException](b.requireAvailable()).errorClass shouldBe WriterConflict
    b.held shouldBe false
    listing(root) shouldBe before
  }

  it("takes over a crashed holder only after its lease expires, with a higher token that fences the old holder") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)

    // Expired at 1000, but a challenger waits a quarter TTL more for clock skew.
    clock.now = 1250L
    intercept[StateSyncWriterException](b.acquire(None)).errorClass shouldBe WriterConflict
    clock.now = 1251L
    b.acquire(None)
    b.tenure should be > a.tenure
    records(root).last.holder.applicationId shouldBe "app-b"

    // The old holder resumes: neither its commit check nor its renewal goes through.
    val commit = intercept[StateSyncWriterException](a.beforeCommit())
    commit.errorClass shouldBe LeaseLost
    commit.sqlState shouldBe "40001"
    commit.holder.map(_.applicationId) shouldBe Some("app-b")
    commit.getMessage should include("Nothing was published.")
    intercept[StateSyncWriterException](a.renew()).errorClass shouldBe LeaseLost
    intercept[StateSyncWriterException](a.requireAvailable()).errorClass shouldBe WriterConflict
  }

  it("keeps a renewing holder's lease, so no challenger takes over a live writer") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)
    val token = a.tenure

    (1 to 20).foreach { step =>
      clock.now = step * 250L
      a.renew()
      intercept[StateSyncWriterException](b.acquire(None)).errorClass shouldBe WriterConflict
    }
    a.tenure shouldBe token
    a.beforeCommit()
    a.afterCommit("generation")
    records(root).last.sequence shouldBe 21L
    records(root).size should be <= 9
  }

  it("reports a commit that lands after another application took the lease over") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    a.acquire(None)
    a.beforeCommit()

    // The rename stalls past the lease; a successor whose clock reads the lease as expired takes over.
    val late = new Clock
    late.now = 10000L
    lease(root, "app-b", late).acquire(None)

    val refused = intercept[StateSyncWriterException](a.afterCommit("0000000000000000001-generation"))
    refused.errorClass shouldBe LeaseLost
    refused.getMessage should include("Generation 0000000000000000001-generation was committed after the lease ended")
  }

  it("lets the next writer start at once after a release") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    a.acquire(None)
    a.release()
    a.held shouldBe false
    records(root).last.held shouldBe false

    val b = lease(root, "app-b", clock)
    b.acquire(Some("0000000000000000001-generation"))
    b.tenure should be > a.tenure
    records(root).last.fence shouldBe Some("0000000000000000001-generation")
  }

  it("names a takeover to every later holder once a tenure ended without a release or while a command still wrote") {
    val root  = newRoot()
    val clock = new Clock
    def next(app: String): StateSyncWriterLease = {
      val holder = lease(root, app, clock)
      holder.acquire(None)
      holder
    }
    val a = next("app-a")
    a.release()
    val b = next("app-b")
    b.takeover shouldBe None

    clock.now = 10000L
    val c    = next("app-c")
    val lost = c.takeover
    lost.map(_.takeWhile(_ != '-')) shouldBe Some("10000")
    c.renew()
    c.takeover shouldBe lost
    c.release()
    val d = next("app-d")
    d.takeover shouldBe lost
    d.release(writing = true)
    val e = next("app-e")
    e.takeover should not be empty
    e.takeover should not be lost
  }

  it("lets a command write tables only under the tenure it started with") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    a.acquire(None)
    val token = a.tenure
    a.beforeWrite(token)
    // Nobody took the expired lease over, so the holder extends it.
    clock.now = 2000L
    a.beforeWrite(token)
    a.tenure shouldBe token

    clock.now = 10000L
    val b = lease(root, "app-b", clock)
    b.acquire(None)
    val lost = intercept[StateSyncWriterException](a.beforeWrite(token))
    lost.errorClass shouldBe LeaseLost
    lost.holder.map(_.applicationId) shouldBe Some("app-b")
    b.release()
    a.acquire(None)
    intercept[StateSyncWriterException](a.beforeWrite(token)).errorClass shouldBe LeaseLost
    a.beforeWrite(a.tenure)
  }

  it("takes its own lease again after its records were replaced, but not one another application took over") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    a.acquire(None)
    clock.now = 250L
    a.renew()
    // Restoring an older copy of the root replaces this lease's newest record with an earlier one.
    Files.delete(recordDir(root).resolve(StateSyncWriterLease.fileName(2L)))
    a.confirm()
    a.held shouldBe false
    a.takenOver("Its state was not published.") shouldBe None
    a.acquire(None)
    a.tenure shouldBe 2L

    val late = new Clock
    late.now = 100000L
    lease(root, "app-b", late).acquire(None)
    a.confirm()
    a.takenOver("Its state was not published.").map(_.errorClass) shouldBe Some(LeaseLost)
  }

  it("refuses to guess the holder from a corrupt newest record") {
    val root  = newRoot()
    val clock = new Clock
    lease(root, "app-a", clock).acquire(None)
    Files.write(recordDir(root).resolve(StateSyncWriterLease.fileName(2L)), "garbage".getBytes(UTF_8))

    intercept[IOException](lease(root, "app-b", clock).acquire(None)).getMessage should include(
      "invalid writer lease record"
    )
  }

  it("creates a record once on an exclusive-rename filesystem, even when a successful rename reports failure") {
    val root = newRoot()
    val fs   = new ExclusiveRenameFileSystem
    fs.initialize(URI.create("exclusive-rename:///"), new Configuration())
    val dir   = root.resolve("records")
    val store = new StateSyncWriterLease.HadoopStore(fs, new HadoopPath(dir.toString))

    ExclusiveRenameFileSystem.loseNextSuccess.set(true)
    store.createIfAbsent(1L, "first".getBytes(UTF_8)) shouldBe true
    store.createIfAbsent(1L, "second".getBytes(UTF_8)) shouldBe false
    store.read(1L).map(new String(_, UTF_8)) shouldBe Some("first")
    store.sequences() shouldBe Seq(1L)
    val entries = Files.list(dir)
    try entries.iterator().asScala.map(_.getFileName.toString).filter(_.startsWith(".tmp-")).toVector shouldBe empty
    finally entries.close()
  }

  it("fails closed on a filesystem without an atomic exclusive create") {
    val fs = new FilterFileSystem(new RawLocalFileSystem) {
      override def getUri: URI = URI.create("s3a://bucket/")
    }
    val refused = intercept[StateSyncWriterException](
      StateSyncWriterLease.storeFor(fs, new HadoopPath("s3a://bucket/state"), "s3a://bucket/state")
    )
    refused.errorClass shouldBe Unsupported
    refused.sqlState shouldBe "0A000"
    refused.retryable shouldBe false
    refused.getMessage should include("spark.openivm.stateSync.writerLease.enabled=false")
  }
}
