package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ArrayBuffer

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
