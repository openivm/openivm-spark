package org.openivm.spark.common.rocksdb

import org.rocksdb.{
  ColumnFamilyDescriptor,
  ColumnFamilyHandle,
  ColumnFamilyOptions,
  DBOptions,
  FlushOptions,
  RocksDB,
  RocksDBException,
  WriteBatch
}
import org.scalatest.concurrent.Eventually
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.io.{File, IOException}
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.jdk.CollectionConverters._
import scala.util.Random

class OpenIvmRocksDBMemorySpec extends AnyFunSpec with Matchers with Eventually {
  private val Families = Seq("meta", "properties")
  private val All = OpenIvmRocksDB.DefaultColumnFamilyName +: OpenIvmRocksDB.InternalTxnColumnFamilyName +: Families

  private def newDir(prefix: String): String = {
    val dir = new File(s"target/test-rocksdb-memory-$prefix-${UUID.randomUUID().toString.take(8)}")
    dir.mkdirs()
    dir.getAbsolutePath
  }

  private def withMemory[A](capacity: Long)(body: OpenIvmRocksDBMemory => A): A = {
    val memory = new OpenIvmRocksDBMemory(capacity)
    try body(memory)
    finally memory.close()
  }

  private def open(path: String, memory: OpenIvmRocksDBMemory): OpenIvmRocksDB = {
    val db = new OpenIvmRocksDB(path, OpenIvmRocksDBConf.default, Families, memory = memory)
    db.load()
    db
  }

  private def key(i: Int): Array[Byte] = RocksDBCodec.utf8(f"k$i%05d")

  private def value(bytes: Int, seed: Int): Array[Byte] = {
    val out = new Array[Byte](bytes)
    new Random(seed.toLong).nextBytes(out)
    out
  }

  private def put(db: OpenIvmRocksDB, rows: Seq[(Array[Byte], Array[Byte])]): Unit =
    db.withBatch(batch => rows.foreach { case (k, v) => db.put(batch, "meta", k, v) })

  private def assertRows(db: OpenIvmRocksDB, rows: Seq[(Array[Byte], Array[Byte])]): Unit =
    rows.foreach { case (k, v) => db.get("meta", k).map(_.toSeq) shouldBe Some(v.toSeq) }

  it("keeps a dispatched native batch alive until an interrupted caller's write finishes") {
    withMemory(8L << 20) { memory =>
      val entered     = new CountDownLatch(1)
      val release     = new CountDownLatch(1)
      val finished    = new CountDownLatch(1)
      val closed      = new AtomicBoolean()
      val interrupted = new AtomicBoolean()
      val failure     = new AtomicReference[Throwable]()
      val caller = new Thread(new Runnable {
        override def run(): Unit = {
          val batch = new WriteBatch()
          try {
            memory.executeNativeWrite("interrupted-writer") {
              entered.countDown()
              release.await(10, TimeUnit.SECONDS) shouldBe true
              closed.get() shouldBe false
              batch.put(key(0), value(64, 0))
            }
            batch.count() shouldBe 1
          } catch {
            case error: Throwable => failure.set(error)
          } finally {
            interrupted.set(Thread.currentThread().isInterrupted)
            closed.set(true)
            batch.close()
            finished.countDown()
          }
        }
      })
      try {
        caller.start()
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        caller.interrupt()
        finished.await(100, TimeUnit.MILLISECONDS) shouldBe false
        release.countDown()
        caller.join(10000)
        caller.isAlive shouldBe false
        failure.get() shouldBe null
        interrupted.get() shouldBe true
      } finally {
        release.countDown()
        caller.join(10000)
      }
    }
  }

  it("preserves native write failures without poisoning the writer's next batch") {
    withMemory(8L << 20) { memory =>
      val failure = new RocksDBException("native write failed")
      intercept[RocksDBException] {
        memory.executeNativeWrite("failed-writer") { throw failure }
      } shouldBe failure
      val batch = new WriteBatch()
      try {
        memory.executeNativeWrite("failed-writer") { batch.put(key(0), value(64, 0)) }
        batch.count() shouldBe 1
      } finally batch.close()
    }
  }

  /** The store at `path` opened as RocksDB's defaults open it, as a build without shared memory did. */
  private def withDefaults[A](path: String, readOnly: Boolean)(
      body: (RocksDB, Map[String, ColumnFamilyHandle]) => A
  ): A = {
    val options     = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)
    val family      = new ColumnFamilyOptions()
    val handles     = new java.util.ArrayList[ColumnFamilyHandle]()
    val descriptors = All.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), family)).asJava
    val db =
      if (readOnly) RocksDB.openReadOnly(options, path, descriptors, handles)
      else RocksDB.open(options, path, descriptors, handles)
    try body(db, All.zip(handles.asScala).toMap)
    finally {
      handles.asScala.foreach(_.close())
      db.close()
      family.close()
      options.close()
    }
  }

  it("reads every column family of every store through one block cache") {
    withMemory(8L << 20) { memory =>
      val first  = newDir("one")
      val writer = open(first, memory)
      val rows   = (0 until 64).map(i => key(i) -> value(1024, i))
      try put(writer, rows)
      finally writer.close()
      val one   = open(first, memory)
      val other = open(newDir("other"), memory)
      try {
        for (db <- Seq(one, other); family <- All)
          db.propertyForTesting(family, "rocksdb.block-cache-capacity") shouldBe (8L << 20)
        assertRows(one, rows)
        val used = one.propertyForTesting("meta", "rocksdb.block-cache-usage")
        used should be >= (64L << 10)
        other.propertyForTesting("default", "rocksdb.block-cache-usage") shouldBe used
      } finally {
        one.close()
        other.close()
      }
    }
  }

  it("flushes the store being written once the write buffers pass the shared target") {
    withMemory(4L << 20) { memory =>
      val db   = open(newDir("buffers"), memory)
      val rows = (0 until 32).map(i => key(i) -> value(256 << 10, i))
      try {
        rows.grouped(4).foreach(put(db, _))
        eventually(timeout(Span(30, Seconds))) {
          db.sstFileCount should be > 0
          db.propertyForTesting("meta", "rocksdb.cur-size-all-mem-tables") should be <= (4L << 20)
        }
        assertRows(db, rows)
      } finally db.close()
    }
  }

  it("reads a value once without keeping its block in the shared cache") {
    withMemory(OpenIvmRocksDBMemory.DefaultCapacity) { memory =>
      val path   = newDir("uncached")
      val rows   = (0 until 2).map(i => key(i) -> value(1 << 20, 100 + i))
      val writer = open(path, memory)
      try put(writer, rows)
      finally writer.close()
      val db = open(path, memory)
      try {
        def used   = db.propertyForTesting("meta", "rocksdb.block-cache-usage")
        val before = used
        db.getUncached("meta", rows.head._1).map(_.toSeq) shouldBe Some(rows.head._2.toSeq)
        val uncached = used
        uncached - before should be < (64L << 10)
        db.get("meta", rows(1)._1).map(_.toSeq) shouldBe Some(rows(1)._2.toSeq)
        used - uncached should be >= (1L << 20)
      } finally db.close()
    }
  }

  it("reclaims aggregate memtable charges across idle stores and dynamically created families") {
    withMemory(256L << 20) { memory =>
      val stores = Array.tabulate(854)(i =>
        new OpenIvmRocksDB(
          newDir(s"pressure-$i"),
          OpenIvmRocksDBConf.default,
          Seq("meta", "properties", "consumed", "cdf_watermarks"),
          memory = memory
        )
      )
      val pool    = Executors.newFixedThreadPool(32)
      val flushes = new AtomicInteger()
      stores.foreach(_.setBeforeFlushHookForTesting(_ => flushes.incrementAndGet()))
      try {
        stores
          .map(db =>
            pool.submit(new Callable[Unit] {
              override def call(): Unit = { db.load(); () }
            })
          )
          .foreach(_.get(2, TimeUnit.MINUTES))
        val writes = stores.zipWithIndex.map { case (db, i) =>
          pool.submit(new Callable[Unit] {
            override def call(): Unit = {
              val rows = (0 until 16).map(k => key(k) -> value(16 << 10, i * 16 + k))
              db.withBatch { batch =>
                db.ensureColumnFamilyInBatch("dynamic")
                rows.foreach { case (k, bytes) =>
                  db.put(batch, "meta", k, bytes)
                  db.put(batch, "dynamic", k, bytes)
                }
              }
              Seq("meta", "dynamic").foreach { family =>
                db.propertyForTesting(family, "rocksdb.block-cache-capacity") shouldBe memory.capacity
                rows.foreach { case (k, bytes) =>
                  db.get(family, k).exists(java.util.Arrays.equals(_, bytes)) shouldBe true
                }
              }
            }
          })
        }
        writes.foreach(_.get(2, TimeUnit.MINUTES))
        eventually(timeout(Span(30, Seconds))) {
          withClue(s"pinned cache bytes: ${memory.cache.getPinnedUsage}; ") {
            memory.cache.getUsage should be <= memory.capacity
          }
        }
        flushes.get() shouldBe 0
      } finally {
        pool.shutdownNow()
        pool.awaitTermination(2, TimeUnit.MINUTES)
        stores.foreach(_.close())
      }
    }
  }

  it("charges read-only WAL replay to the same process-wide budget") {
    val memory = OpenIvmRocksDBMemory.shared
    val path   = newDir("readonly")
    val db     = open(path, memory)
    val rows   = (0 until 8).map(i => key(i) -> value(256 << 10, i))
    try {
      put(db, rows)
      val before = memory.cache.getPinnedUsage
      OpenIvmRocksDB.readCommitted(path, Set("meta")) { reader =>
        rows.foreach { case (k, v) => reader.get("meta", k).map(_.toSeq) shouldBe Some(v.toSeq) }
        memory.cache.getPinnedUsage should be > before
        ()
      } shouldBe OpenIvmRocksDB.CommittedRead.Read(())
      memory.cache.getPinnedUsage should be <= before
    } finally db.close()
  }

  it("opens state that RocksDB's defaults wrote, and RocksDB's defaults open what it writes") {
    val path    = newDir("compat")
    val written = (0 until 100).map(i => key(i) -> value(100, i))
    val fresh   = (100 until 200).map(i => key(i) -> value(100, i))
    withDefaults(path, readOnly = false) { (db, handles) =>
      written.foreach { case (k, v) => db.put(handles("meta"), k, v) }
      val flush = new FlushOptions().setWaitForFlush(true)
      try db.flush(flush, handles("meta"))
      finally flush.close()
    }
    withMemory(8L << 20) { memory =>
      val db = open(path, memory)
      try {
        assertRows(db, written)
        put(db, fresh)
      } finally db.close()
    }
    withDefaults(path, readOnly = true) { (db, handles) =>
      (written ++ fresh).foreach { case (k, v) =>
        Option(db.get(handles("meta"), k)).map(_.toSeq) shouldBe Some(v.toSeq)
      }
      val files = db.getPropertiesOfAllTables(handles("meta")).asScala.values.toSeq
      files.map(file => Option(file.getFilterPolicyName).exists(_.nonEmpty)).sorted shouldBe Seq(false, true)
      files.map(_.getFormatVersion).distinct should have size 1
    }
  }

  it("commits and cold-reopens a write when unrelated idle stores exhaust the write-buffer target") {
    val memory = new OpenIvmRocksDBMemory(64L << 10)
    val stores = Array.tabulate(12)(i => open(newDir(s"idle-$i"), memory))
    val path   = newDir("idle-target")
    val target = open(path, memory)
    val rows   = Seq(key(0) -> value(32, 0))
    val pool   = Executors.newSingleThreadExecutor()
    try {
      val idleBytes = stores.iterator
        .flatMap(db => All.map(family => db.propertyForTesting(family, "rocksdb.cur-size-all-mem-tables")))
        .sum
      idleBytes should be > (memory.capacity - memory.capacity / 4L)
      val write = pool.submit(new Callable[Unit] {
        override def call(): Unit = put(target, rows)
      })
      write.get(5, TimeUnit.SECONDS)
      target.manifestVersions shouldBe Seq(1L)
      assertRows(target, rows)
      target.close()
      val reopened = open(path, memory)
      try {
        reopened.manifestVersions shouldBe Seq(1L)
        assertRows(reopened, rows)
        reopened.prefixScan("meta", Array.emptyByteArray).size shouldBe rows.size
      } finally reopened.close()
    } finally {
      stores.foreach(_.close())
      pool.shutdownNow()
      pool.awaitTermination(5, TimeUnit.SECONDS)
      target.close()
      memory.close()
    }
  }

  it("rolls back an interrupted logical transaction after memory pressure flushes its physical writes") {
    withMemory(4L << 20) { memory =>
      val path = newDir("pressure-rollback")
      val db = new OpenIvmRocksDB(
        path,
        OpenIvmRocksDBConf.default.copy(maxWriteBatchBytes = 64L << 10),
        Families,
        memory = memory
      )
      db.load()
      val original = Seq(key(0) -> value(1024, 0))
      try {
        put(db, original)
        val originalFiles = db.sstFileCount
        intercept[IOException] {
          db.withBatch { batch =>
            (0 until 64).foreach(i => db.put(batch, "meta", key(i), value(64 << 10, i + 1)))
            eventually(timeout(Span(30, Seconds))) {
              db.sstFileCount should be > originalFiles
            }
            throw new IOException("interrupted before the logical manifest")
          }
        }.getMessage shouldBe "interrupted before the logical manifest"
        db.manifestVersions shouldBe Seq(1L)
      } finally db.close()
      val reopened = open(path, memory)
      try {
        assertRows(reopened, original)
        reopened.prefixScan("meta", Array.emptyByteArray).size shouldBe 1
      } finally reopened.close()
    }
  }
}
