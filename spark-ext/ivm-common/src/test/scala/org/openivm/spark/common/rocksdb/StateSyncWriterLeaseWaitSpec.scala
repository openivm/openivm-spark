package org.openivm.spark.common.rocksdb

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

/** A command's wait for the writer lease of an application that stopped renewing it. */
class StateSyncWriterLeaseWaitSpec extends AnyFunSpec with Matchers {
  import StateSyncWriterException._

  private final class Clock {
    @volatile var now = 0L
  }

  private def newRoot(): Path = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "writer-lease-wait-")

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

  /** Runs `step` on another thread after `delayMs`. */
  private def after(delayMs: Long)(step: => Unit): Thread = {
    val thread = new Thread(new Runnable {
      override def run(): Unit = {
        Thread.sleep(delayMs)
        step
      }
    })
    thread.setDaemon(true)
    thread.start()
    thread
  }

  private def millisSince(start: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)

  it("waits for a holder that stopped renewing, then lets the next acquire take over once its lease expires") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)

    // a's driver is gone: its lease, valid until 1000, may be taken over after 1250.
    val start  = System.nanoTime()
    val expiry = after(300L)(clock.now = 1251L)
    b.requireAvailable(waitMs = 30000L)
    expiry.join()
    millisSince(start) should be >= 250L
    b.acquire(None)
    b.tenure shouldBe a.tenure + 1L
    records(root).last.holder.applicationId shouldBe "app-b"
  }

  it("ends the wait at once when the holder releases its lease") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock, ttlMs = 60000L)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)

    val start   = System.nanoTime()
    val release = after(300L)(a.release())
    b.requireAvailable(waitMs = 60000L)
    release.join()
    millisSince(start) should be < 10000L
    b.acquire(None)
    records(root).last.holder.applicationId shouldBe "app-b"
  }

  it("refuses a holder that renews its lease while the command waits, and later commands at once") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock, ttlMs = 8000L)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)

    // a renews every 2 s; b may wait a minute, but a renewal shows that a is running.
    val start   = System.nanoTime()
    val renewal = after(300L) { clock.now = 2000L; a.renew() }
    val refused = intercept[StateSyncWriterException](b.requireAvailable(waitMs = 60000L))
    renewal.join()
    millisSince(start) should be < 10000L
    refused.errorClass shouldBe WriterConflict
    refused.holder.map(_.applicationId) shouldBe Some("app-a")
    refused.getMessage should include("still running")

    // Seen renewing within its renewal interval and a half, a is refused without another wait.
    val again = System.nanoTime()
    intercept[StateSyncWriterException](b.requireAvailable(waitMs = 60000L)).getMessage should include(
      "still running"
    )
    millisSince(again) should be < 1000L
    b.held shouldBe false
    records(root).map(_.holder.applicationId).distinct shouldBe Seq("app-a")
  }

  it("refuses once the wait runs out, naming the holder, when its lease expires and how long the command waited") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock, ttlMs = 60000L)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)
    val written = records(root)

    val start   = System.nanoTime()
    val refused = intercept[StateSyncWriterException](b.requireAvailable(waitMs = 500L))
    millisSince(start) should be >= 500L
    refused.errorClass shouldBe WriterConflict
    refused.sqlState shouldBe "55P03"
    refused.retryable shouldBe true
    refused.holder.map(holder => holder.applicationId -> holder.token) shouldBe Some("app-a" -> a.tenure)
    refused.getMessage should include(s"valid until ${refused.holder.get.validUntil}")
    refused.getMessage should include("as spark.openivm.stateSync.writerLease.wait allows")
    refused.getMessage should not include ("still running")
    records(root) shouldBe written

    // Without a wait, a refusal is immediate, as before.
    intercept[StateSyncWriterException](b.requireAvailable()).getMessage should not include ("waited")
  }

  it("converges the waiting threads of one application on a single takeover") {
    val root  = newRoot()
    val clock = new Clock
    val a     = lease(root, "app-a", clock)
    val b     = lease(root, "app-b", clock)
    a.acquire(None)
    val threads = 32
    val waiting = new CountDownLatch(threads)
    val pool    = Executors.newFixedThreadPool(threads)
    try {
      // Each of b's threads runs a command: it waits for the lease, then its first change takes it, as a command does.
      val commands = (1 to threads).map { _ =>
        pool.submit(new Callable[Long] {
          override def call(): Long = {
            waiting.countDown()
            b.synchronized {
              if (!b.usable && !b.held) b.requireAvailable(waitMs = 30000L)
              if (!b.held) {
                b.requireAvailable()
                b.acquire(None)
              }
            }
            b.tenure
          }
        })
      }
      waiting.await(30L, TimeUnit.SECONDS) shouldBe true
      Thread.sleep(300L)
      clock.now = 1251L
      commands.map(_.get(60L, TimeUnit.SECONDS)).distinct shouldBe Seq(a.tenure + 1L)
    } finally pool.shutdownNow()
    val mine = records(root).filter(_.owner == b.owner.id)
    mine.map(_.tenure).distinct shouldBe Seq(a.tenure + 1L)
    mine.count(record => record.sequence == record.tenure) shouldBe 1
  }
}
