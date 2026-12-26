package org.openivm.spark.common.rocksdb

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

/** A statement can still be reading a prefix scan when another closes the store, as a DROP or shutdown does. No
  * native iterator or handle may outlive the store's lock: one that does reads freed memory, which crashed a Spark
  * driver in RocksDB's range tombstone iterator under concurrent CREATEs.
  */
class OpenIvmRocksDBScanLifetimeSpec extends AnyFunSpec with Matchers {
  private val Family  = "rows"
  private val Rows    = 2000
  private val Deleted = 100 until 200
  private val Readers = 4
  private val Value   = Array.fill(1024)(7.toByte)

  private def key(i: Int): Array[Byte] = RocksDBCodec.utf8(f"row:$i%06d")

  private val expected = (0 until Rows).filterNot(Deleted.contains).map(i => f"row:$i%06d").toVector

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    file.delete()
    ()
  }

  private def keys(rows: Iterator[(Array[Byte], Array[Byte])]): Vector[String] =
    rows.map { case (k, _) => new String(k, UTF_8) }.toVector

  /** A store whose rows sit in table files, with a range tombstone in the family that is scanned. */
  private def withStore(name: String)(body: OpenIvmRocksDB => Unit): Unit = {
    val dir = new File(s"target/test-rocksdb-scan-$name-${UUID.randomUUID().toString.take(8)}")
    dir.mkdirs()
    try {
      val writer = new OpenIvmRocksDB(dir.getAbsolutePath, OpenIvmRocksDBConf.default, Seq(Family))
      try {
        writer.load()
        writer.withBatch(batch => (0 until Rows).foreach(i => writer.put(batch, Family, key(i), Value)))
        writer.withBatch(batch => writer.deleteRange(batch, Family, key(Deleted.start), key(Deleted.end)))
      } finally writer.close()
      val db = new OpenIvmRocksDB(dir.getAbsolutePath, OpenIvmRocksDBConf.default, Seq(Family))
      try {
        db.load()
        body(db)
      } finally db.close()
    } finally deleteRecursively(dir)
  }

  it("keeps the rows of a prefix scan readable after the store closes") {
    withStore("closed") { db =>
      val rows = db.prefixScan(Family, RocksDBCodec.utf8("row:"))
      db.close()
      keys(rows) shouldBe expected
    }
  }

  it("returns every live row to scans that a concurrent close overtakes") {
    withStore("concurrent") { db =>
      val pool = Executors.newFixedThreadPool(Readers)
      try {
        val scanned = new CountDownLatch(Readers)
        val scans = (1 to Readers).map { _ =>
          pool.submit(new Callable[Vector[String]] {
            override def call(): Vector[String] = {
              val rows = db.prefixScan(Family, RocksDBCodec.utf8("row:"))
              scanned.countDown()
              keys(rows)
            }
          })
        }
        scanned.await(60, TimeUnit.SECONDS) shouldBe true
        db.close()
        scans.foreach(_.get(120, TimeUnit.SECONDS) shouldBe expected)
      } finally pool.shutdownNow()
      ()
    }
  }

  it("counts table files only under the store's lock") {
    withStore("count") { db =>
      val held    = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val holder  = new Thread(() => db.withWriteLock { held.countDown(); release.await() })
      holder.start()
      held.await(60, TimeUnit.SECONDS) shouldBe true
      val pool = Executors.newSingleThreadExecutor()
      try {
        val count = pool.submit(new Callable[Int] { override def call(): Int = db.sstFileCount })
        Thread.sleep(200)
        count.isDone shouldBe false
        release.countDown()
        count.get(60, TimeUnit.SECONDS) should be > 0
      } finally {
        release.countDown()
        holder.join()
        pool.shutdownNow()
        ()
      }
    }
  }

  it("keeps a prefix scan closeable, as callers closed the live iterator") {
    withStore("closeable") { db =>
      val rows = db.prefixScan(Family, RocksDBCodec.utf8("row:"))
      rows shouldBe an[AutoCloseable]
      rows.asInstanceOf[AutoCloseable].close()
      keys(rows) shouldBe expected
    }
  }
}
