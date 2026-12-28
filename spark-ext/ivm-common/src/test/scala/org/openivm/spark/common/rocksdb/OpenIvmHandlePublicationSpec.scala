package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.SparkSession
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class OpenIvmHandlePublicationSpec extends AnyFunSpec with Matchers {
  Seq(false, true).foreach { parallel =>
    it(s"publishes exact checkpoints after idle eviction with parallel capture $parallel") {
      val root       = new File(s"target/test-handle-publication-${UUID.randomUUID()}").getCanonicalFile.toPath
      val storesRoot = root.resolve("stores")
      Files.createDirectories(storesRoot)
      val spark = SparkSession
        .builder()
        .master("local[1]")
        .appName("bounded-handle-publication")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
        .config(OpenIvmRocksDBConf.NativeStoreLimitKey, "2")
        .config("spark.openivm.rocksdb.multiProcess", "false")
        .config(OpenIvmStateBarrier.ParallelCaptureKey, parallel.toString)
        .config("spark.openivm.stateSync.checkpoint.enabled", "false")
        .getOrCreate()
      val paths    = Vector.tabulate(8)(i => storesRoot.resolve(s"store-$i").toString)
      val reopened = new AtomicInteger()
      try {
        require(OpenIvmRocksDBMemory.shared.maxOpenStores == 2, "publication fixture requires a two-handle budget")
        OpenIvmStateBarrier.withRootForTesting(storesRoot) {
          OpenIvmStateBarrier.register(spark)
          paths.zipWithIndex.foreach { case (path, index) =>
            val db = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
            db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(s"value-$index")))
            db.setAfterRawOpenHookForTesting(() => { reopened.incrementAndGet(); () })
          }
          val jobs = paths.zipWithIndex.map { case (path, index) =>
            path -> root.resolve(s"captured-$index")
          }
          OpenIvmStateBarrier.withCaptureRootForTesting(storesRoot) {
            OpenIvmStateBarrier.captureDatabases(spark, jobs, reuse = false).size shouldBe paths.size
          }
          reopened.get() should be > 0
          jobs.zipWithIndex.foreach { case ((_, checkpoint), index) =>
            val restored = new OpenIvmRocksDB(checkpoint.toString, OpenIvmRocksDBConf.default, Seq("meta"))
            try {
              restored.load() shouldBe 1L
              restored
                .prefixScan("meta", Array.emptyByteArray)
                .map { case (key, value) => RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value) }
                .toVector shouldBe Vector("key" -> s"value-$index")
              restored.manifestVersions shouldBe Seq(1L)
            } finally restored.close()
          }
        }
      } finally {
        try paths.foreach(OpenIvmRocksDBRegistry.close)
        finally {
          spark.stop()
          SparkSession.clearActiveSession()
          SparkSession.clearDefaultSession()
        }
      }
    }
  }
}
