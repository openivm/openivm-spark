package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.SparkSession
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

object OpenIvmHandlePublicationProbe extends Matchers {
  def main(args: Array[String]): Unit = {
    val parallel   = args(1).toBoolean
    val limit      = args(2).toInt
    val root       = new File(args(0)).getCanonicalFile.toPath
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
      .config(OpenIvmRocksDBConf.NativeStoreLimitKey, limit.toString)
      .config("spark.openivm.rocksdb.multiProcess", "false")
      .config(OpenIvmStateBarrier.ParallelCaptureKey, parallel.toString)
      .config("spark.openivm.stateSync.checkpoint.enabled", "false")
      .getOrCreate()
    val paths    = Vector.tabulate(8)(i => storesRoot.resolve(s"store-$i").toString)
    val reopened = new AtomicInteger()
    try {
      require(OpenIvmRocksDBMemory.shared.maxOpenStores == limit, "publication fixture requires its own handle budget")
      OpenIvmStateBarrier.withRootForTesting(storesRoot) {
        OpenIvmStateBarrier.register(spark)
        paths.zipWithIndex.foreach { case (path, index) =>
          val db = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta"))
          db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(s"value-$index")))
          db.get("meta", RocksDBCodec.utf8("key")).map(RocksDBCodec.fromUtf8) shouldBe Some(s"value-$index")
          db.setAfterRawOpenHookForTesting(() => { reopened.incrementAndGet(); () })
        }
        val jobs = paths.zipWithIndex.map { case (path, index) =>
          path -> root.resolve(s"captured-$index")
        }
        OpenIvmStateBarrier.withCaptureRootForTesting(storesRoot) {
          OpenIvmStateBarrier.captureDatabases(spark, jobs, reuse = false).size shouldBe paths.size
        }
        paths.foreach { path =>
          OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq("meta")).get("meta", RocksDBCodec.utf8("key"))
        }
        if (limit < paths.size) reopened.get() should be > 0
        else reopened.get() shouldBe 0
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

class OpenIvmHandlePublicationSpec extends AnyFunSpec with Matchers {
  Seq(false -> 2, true -> 2, true -> 16).foreach { case (parallel, limit) =>
    it(s"publishes exact checkpoints with $limit native handles and parallel capture $parallel") {
      val root = new File(s"target/test-handle-publication-${UUID.randomUUID()}").getCanonicalFile.toPath
      Files.createDirectories(root)
      val jvm = java.lang.management.ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
        .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
      val command = Seq(Paths.get(System.getProperty("java.home"), "bin", "java").toString) ++ jvm ++ Seq(
        "-Xmx1g",
        "-cp",
        System.getProperty("java.class.path"),
        "org.openivm.spark.common.rocksdb.OpenIvmHandlePublicationProbe",
        root.toString,
        parallel.toString,
        limit.toString
      )
      val log     = root.resolve("publication.log").toFile
      val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log).start()
      try {
        process.waitFor(120, TimeUnit.SECONDS) shouldBe true
        withClue(s"Publication child failed; see $log: ") { process.exitValue() shouldBe 0 }
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }
}
