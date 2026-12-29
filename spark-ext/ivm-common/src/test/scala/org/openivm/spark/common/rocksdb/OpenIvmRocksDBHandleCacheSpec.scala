package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ArrayBuffer

object OpenIvmHandleEvictionCrashWriter {
  def main(args: Array[String]): Unit = {
    val memory = new OpenIvmRocksDBMemory(64L << 20, 1)
    val conf   = OpenIvmRocksDBConf.default.copy(walEnabled = args(1).toBoolean)
    val stores = (0 until 4).map { index =>
      val store = new OpenIvmRocksDB(Paths.get(args(0), s"store-$index").toString, conf, Seq("meta"), memory = memory)
      store.load()
      store.withBatch(batch => store.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(s"value-$index")))
      store
    }
    stores.head.setAfterRawOpenHookForTesting(() => Runtime.getRuntime.halt(73))
    stores.head.get("meta", RocksDBCodec.utf8("key"))
    sys.error("evicted store did not reopen")
  }
}

class OpenIvmRocksDBHandleCacheSpec extends AnyFunSpec with Matchers {
  private val Families = Seq("meta", "properties")

  private def path(): String =
    new File(s"target/test-rocksdb-handles-${UUID.randomUUID()}").getAbsolutePath

  private def withStores(
      limit: Int,
      wal: Boolean = true,
      physicalBatchBytes: Long = OpenIvmRocksDBConf.default.maxWriteBatchBytes
  )(
      body: (OpenIvmRocksDBMemory, () => OpenIvmRocksDB) => Unit
  ): Unit = {
    val memory = new OpenIvmRocksDBMemory(64L << 20, limit)
    val stores = ArrayBuffer.empty[OpenIvmRocksDB]
    def create(): OpenIvmRocksDB = {
      val conf  = OpenIvmRocksDBConf.default.copy(walEnabled = wal, maxWriteBatchBytes = physicalBatchBytes)
      val store = new OpenIvmRocksDB(path(), conf, Families, memory = memory)
      stores += store
      store.load()
      store
    }
    try body(memory, () => create())
    finally {
      try stores.foreach(_.close())
      finally memory.close()
    }
  }

  private def write(store: OpenIvmRocksDB, value: String): Long =
    store.withBatch(batch => store.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(value)))

  private def rows(store: OpenIvmRocksDB): Vector[(String, String)] =
    store
      .prefixScan("meta", Array.emptyByteArray)
      .map { case (key, value) =>
        RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value)
      }
      .toVector

  it("keeps repeatedly used handles resident while one-use stores accumulate") {
    withStores(8) { (memory, create) =>
      val reopened = new AtomicInteger()
      val hot = Vector.fill(2) {
        val db = create()
        write(db, "hot")
        rows(db) shouldBe Vector("key" -> "hot")
        db.setAfterRawOpenHookForTesting(() => { reopened.incrementAndGet(); () })
        db
      }
      val cold = Vector.fill(20) {
        val db = create()
        db.withBatch { batch =>
          db.get("meta", RocksDBCodec.utf8("key")) shouldBe None
          db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("cold"))
        }
        db
      }
      memory.openStoreCount should be <= 3
      hot.foreach(db => rows(db) shouldBe Vector("key" -> "hot"))
      reopened.get() shouldBe 0
      rows(cold.head) shouldBe Vector("key" -> "cold")
      cold.head.manifestVersions shouldBe Seq(1L)
      cold.head.setAfterRawOpenHookForTesting(() => { reopened.incrementAndGet(); () })
      (0 until 20).foreach(_ => write(create(), "another"))
      rows(cold.head) shouldBe Vector("key" -> "cold")
      hot.foreach(db => rows(db) shouldBe Vector("key" -> "hot"))
      reopened.get() shouldBe 0
    }
  }

  Seq(true, false).foreach { wal =>
    it(s"reopens evicted stores with exact rows and manifests when WAL is $wal") {
      withStores(2, wal) { (memory, create) =>
        val first = create()
        write(first, "first") shouldBe 1L
        val reopens = new AtomicInteger()
        first.setAfterRawOpenHookForTesting(() => { reopens.incrementAndGet(); () })
        val flushes = new AtomicInteger()
        first.setBeforeFlushHookForTesting(_ => { flushes.incrementAndGet(); () })
        try {
          val second = create()
          write(second, "second") shouldBe 1L
          val third = create()
          write(third, "third") shouldBe 1L
          if (wal) flushes.get() shouldBe 0
          rows(first) shouldBe Vector("key" -> "first")
          reopens.get() shouldBe 1
          first.currentVersion shouldBe 1L
          first.manifestVersions shouldBe Seq(1L)
          first.familyNames should contain allElementsOf Families
          rows(second) shouldBe Vector("key" -> "second")
          rows(third) shouldBe Vector("key" -> "third")
          memory.openStoreCount shouldBe 2
        } finally first.setBeforeFlushHookForTesting(_ => ())
      }
    }
  }

  it("keeps a lazy iterator's native handle pinned until exhaustion") {
    withStores(1) { (_, create) =>
      val first = create()
      write(first, "original")
      val iterator = first.prefixScan("meta", Array.emptyByteArray)
      val error    = intercept[IOException](create())
      error.getMessage should include("native store limit 1")
      iterator.map { case (key, value) => RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value) }.toVector shouldBe
        Vector("key" -> "original")
      val next = create()
      write(next, "next")
      rows(first) shouldBe Vector("key" -> "original")
    }
  }

  it("rolls back an active transaction if a nested open cannot obtain a handle") {
    withStores(1, physicalBatchBytes = 1L) { (memory, create) =>
      val first = create()
      write(first, "original")
      intercept[IOException] {
        first.withBatch { batch =>
          first.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8("uncommitted"))
          create()
        }
      }
      rows(first) shouldBe Vector("key" -> "original")
      first.currentVersion shouldBe 1L
      val next = create()
      write(next, "next")
      rows(first) shouldBe Vector("key" -> "original")
      memory.openStoreCount shouldBe 1
    }
  }

  it("does not evict a handle while another thread is using its native session") {
    withStores(1) { (_, create) =>
      val first = create()
      write(first, "original")
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val pool    = Executors.newSingleThreadExecutor()
      val active = pool.submit(new Runnable {
        override def run(): Unit = first.withSession {
          entered.countDown()
          assert(release.await(30, TimeUnit.SECONDS))
        }
      })
      try {
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        intercept[IOException](create())
      } finally {
        release.countDown()
        try active.get(30, TimeUnit.SECONDS)
        finally pool.shutdownNow()
      }
      write(create(), "next")
      rows(first) shouldBe Vector("key" -> "original")
    }
  }

  it("releases a failed native-open reservation so another store can make progress") {
    withStores(1) { (memory, create) =>
      val first = create()
      write(first, "original")
      write(create(), "next")
      first.setAfterRawOpenHookForTesting(() => throw new IOException("injected reopen failure"))
      try {
        intercept[IOException](rows(first)).getMessage shouldBe "injected reopen failure"
        write(create(), "after-failure")
        memory.openStoreCount shouldBe 1
      } finally first.setAfterRawOpenHookForTesting(() => ())
      rows(first) shouldBe Vector("key" -> "original")
    }
  }

  Seq(true, false).foreach { wal =>
    it(s"recovers evicted stores after a process dies during reopen when WAL is $wal") {
      val root = Paths.get(path())
      Files.createDirectories(root)
      val process = new ProcessBuilder(
        Paths.get(System.getProperty("java.home"), "bin", "java").toString,
        "-cp",
        System.getProperty("java.class.path"),
        "org.openivm.spark.common.rocksdb.OpenIvmHandleEvictionCrashWriter",
        root.toString,
        wal.toString
      ).redirectErrorStream(true).redirectOutput(root.resolve("crash.log").toFile).start()
      try {
        process.waitFor(120, TimeUnit.SECONDS) shouldBe true
        process.exitValue() shouldBe 73
      } finally if (process.isAlive) process.destroyForcibly()
      val memory = new OpenIvmRocksDBMemory(64L << 20, 1)
      try {
        (0 until 4).foreach { index =>
          val store = new OpenIvmRocksDB(
            root.resolve(s"store-$index").toString,
            OpenIvmRocksDBConf.default.copy(walEnabled = wal),
            Seq("meta"),
            memory = memory
          )
          try {
            store.load() shouldBe 1L
            rows(store) shouldBe Vector("key" -> s"value-$index")
            store.manifestVersions shouldBe Seq(1L)
            write(store, "recovered") shouldBe 2L
          } finally store.close()
        }
      } finally memory.close()
    }
  }

  it("reopens an evicted store for a checkpoint that restores its exact committed version") {
    withStores(1) { (_, create) =>
      val first = create()
      write(first, "published")
      val next = create()
      write(next, "unrelated")
      val destination = new File(path()).toPath
      first.checkpointTo(destination)
      val restored = new OpenIvmRocksDB(destination.toString, OpenIvmRocksDBConf.default, Families)
      try {
        restored.load() shouldBe 1L
        rows(restored) shouldBe Vector("key" -> "published")
        restored.manifestVersions shouldBe Seq(1L)
      } finally restored.close()
    }
  }
}
