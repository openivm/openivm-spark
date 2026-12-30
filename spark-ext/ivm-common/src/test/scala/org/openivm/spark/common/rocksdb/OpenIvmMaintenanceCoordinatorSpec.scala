package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.Random
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.UUID

class OpenIvmMaintenanceCoordinatorSpec extends AnyFunSpec with BeforeAndAfterEach with Matchers {

  override def afterEach(): Unit = {
    OpenIvmMaintenanceCoordinator.clearBeforeSleepHookForTesting()
    OpenIvmMaintenanceCoordinator.shutdown()
    super.afterEach()
  }

  private def newDbDir(prefix: String): File = {
    val dir = new File(s"target/test-rocksdb-maint-$prefix-${UUID.randomUUID().toString.take(8)}")
    dir.mkdirs()
    dir
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    }
    file.delete()
    ()
  }

  private def closeQuietly(db: OpenIvmRocksDB): Unit =
    try db.close()
    catch {
      case _: Throwable => ()
    }

  private def awaitCondition(timeoutMs: Long = 2000L, pollMs: Long = 25L)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + timeoutMs * 1000000L
    while (System.nanoTime() < deadline && !condition) {
      Thread.sleep(pollMs)
    }
    condition shouldBe true
  }

  private def populateUntilSst(db: OpenIvmRocksDB): Unit = {
    var commit = 0
    while (commit < 64 && db.sstFileCount == 0) {
      commit += 1
      db.withBatch { batch =>
        db.put(batch, "meta", RocksDBCodec.utf8(s"k$commit"), RocksDBCodec.utf8(s"v$commit"))
      }
    }
    db.sstFileCount should be > 0
  }

  private val mapper = new ObjectMapper()

  private def withSweepStore(countThreshold: Int = 0)(body: OpenIvmRocksDB => Unit): Unit = {
    val dir = newDbDir("telemetry")
    val conf = OpenIvmRocksDBConf.default.copy(
      maintenanceIntervalMs = 60000L,
      compactionThresholdSstCount = countThreshold,
      walEnabled = false
    )
    val db = new OpenIvmRocksDB(dir.getAbsolutePath, conf, Seq("meta"))
    try {
      db.load()
      OpenIvmMaintenanceCoordinator.register(db, conf)
      body(db)
    } finally {
      OpenIvmMaintenanceCoordinator.unregister(db)
      closeQuietly(db)
      deleteRecursively(dir)
    }
  }

  private def sweep(afterSnapshot: () => Unit = () => ()): JsonNode = {
    val records = Vector.newBuilder[String]
    OpenIvmMaintenanceCoordinator.sweep(line => { records += line; () }, afterSnapshot)
    val lines = records.result()
    lines.size shouldBe 1
    val record = mapper.readTree(lines.head)
    record.path("event_type").asText() shouldBe "rocksdb_maintenance_sweep"
    record
  }

  describe("maintenance sweep telemetry") {
    it("emits no store identity or inspection for an empty sweep") {
      val result = sweep()
      result.path("outcome").asText() shouldBe "empty_sweep"
      result.path("inspected").asBoolean(true) shouldBe false
      result.has("store_id") shouldBe false
    }

    it("records the count decision for a registered store even when it has zero SSTs") {
      withSweepStore(countThreshold = 32) { db =>
        db.sstFileCount shouldBe 0
        val result = sweep()
        result.path("outcome").asText() shouldBe "below_count_threshold"
        result.path("inspected").asBoolean() shouldBe true
        result.path("sst_count_before").asInt(-1) shouldBe 0
        result.path("effective_count_threshold").asInt() shouldBe 32
        result.path("lock_wait_ns").asLong(-1L) should be >= 0L
        result.path("sst_count_after").isNull shouldBe true
      }
    }

    it("records when large SSTs are left to automatic compaction") {
      withSweepStore() { db =>
        val bytes = new Array[Byte](12 * 1024 * 1024)
        new Random(688L).nextBytes(bytes)
        db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("large"), bytes))
        val result = sweep()
        result.path("outcome").asText() shouldBe "below_size_threshold"
        val sizeLimit = result.path("average_size_threshold_bytes").asLong()
        sizeLimit shouldBe 4L * 1024L * 1024L
        result.path("sst_bytes_before").asLong() should be >= (sizeLimit * result.path("sst_count_before").asInt())
        db.compactCallCount shouldBe 0L
      }
    }

    it("records counts and bytes around compaction and reports the next sweep's doubling guard") {
      withSweepStore() { db =>
        (1 to 12).foreach { i =>
          db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8(s"k$i"), RocksDBCodec.utf8(s"v$i")))
        }
        val before    = db.sstCensus
        val compacted = sweep()
        val after     = db.sstCensus
        compacted.path("outcome").asText() shouldBe "compacted"
        compacted.path("sst_count_before").asInt() shouldBe before.count
        compacted.path("sst_bytes_before").asLong() shouldBe before.bytes
        compacted.path("sst_count_after").asInt() shouldBe after.count
        compacted.path("sst_bytes_after").asLong() shouldBe after.bytes
        after.count should be < before.count

        val guarded = sweep()
        guarded.path("outcome").asText() shouldBe "doubling_guard"
        guarded.path("store_id").asText() shouldBe compacted.path("store_id").asText()
        guarded.path("sweep_id").asLong() should be > compacted.path("sweep_id").asLong()
        guarded.path("doubling_floor").asInt() shouldBe 2 * after.count
        guarded.path("effective_count_threshold").asInt() shouldBe 2 * after.count
        db.compactCallCount shouldBe 1L
      }
    }

    it("records a closed candidate without inspecting it or attempting the lock") {
      withSweepStore() { db =>
        val result = sweep(() => db.close())
        result.path("outcome").asText() shouldBe "closed"
        result.path("inspected").asBoolean(true) shouldBe false
        result.path("sst_count_before").isNull shouldBe true
        result.path("lock_wait_ns").isNull shouldBe true
      }
    }

    it("distinguishes a stale registration snapshot from an empty sweep without inspecting the store") {
      withSweepStore() { db =>
        populateUntilSst(db)
        val result = sweep(() => OpenIvmMaintenanceCoordinator.unregister(db))
        result.path("outcome").asText() shouldBe "registration_race"
        result.path("store_id").asText() should not be empty
        result.path("inspected").asBoolean(true) shouldBe false
        result.path("sst_count_before").isNull shouldBe true
        db.compactCallCount shouldBe 0L
      }
    }

    it("waits for a contended write lock and still inspects the store") {
      withSweepStore(countThreshold = 32) { db =>
        val record = new AtomicReference[String]()
        val worker = new Thread(() => OpenIvmMaintenanceCoordinator.sweep(line => record.set(line)))
        db.withWriteLock {
          worker.start()
          awaitCondition()(worker.getState == Thread.State.WAITING)
          Thread.sleep(25L)
          record.get() shouldBe null
        }
        worker.join(2000L)
        worker.isAlive shouldBe false
        val result = mapper.readTree(record.get())
        result.path("outcome").asText() shouldBe "below_count_threshold"
        result.path("inspected").asBoolean() shouldBe true
        result.path("lock_wait_ns").asLong() should be >= TimeUnit.MILLISECONDS.toNanos(25L)
      }
    }
  }

  describe("OpenIvmMaintenanceCoordinator") {
    it("recalculates a shorter interval without running an immediate maintenance sweep") {
      val firstDir  = newDbDir("registration-first")
      val secondDir = newDbDir("registration-second")
      val thirdDir  = newDbDir("registration-third")
      val conf = OpenIvmRocksDBConf.default.copy(
        maintenanceIntervalMs = 60000L,
        compactionThresholdSstCount = 0,
        walEnabled = false
      )
      val first      = new OpenIvmRocksDB(firstDir.getAbsolutePath, conf, Seq("meta"))
      val second     = new OpenIvmRocksDB(secondDir.getAbsolutePath, conf, Seq("meta"))
      val third      = new OpenIvmRocksDB(thirdDir.getAbsolutePath, conf, Seq("meta"))
      val sleepCount = new AtomicInteger(0)
      val sleeps     = Array.fill(3)(new CountDownLatch(1))

      OpenIvmMaintenanceCoordinator.setBeforeSleepHookForTesting(() => {
        val index = sleepCount.getAndIncrement()
        if (index < sleeps.length) sleeps(index).countDown()
      })

      try {
        first.load()
        second.load()
        third.load()
        populateUntilSst(first)

        OpenIvmMaintenanceCoordinator.register(first, conf)
        sleeps(0).await(10L, TimeUnit.SECONDS) shouldBe true
        first.compactCallCount shouldBe 0L

        OpenIvmMaintenanceCoordinator.register(second, conf.copy(maintenanceIntervalMs = 30000L))
        sleeps(1).await(10L, TimeUnit.SECONDS) shouldBe true
        first.compactCallCount shouldBe 0L

        // Registering another shard at the current interval must leave the
        // daemon asleep. The old behavior interrupted it for every new shard.
        OpenIvmMaintenanceCoordinator.register(third, conf.copy(maintenanceIntervalMs = 30000L))
        sleeps(2).await(200L, TimeUnit.MILLISECONDS) shouldBe false
        first.compactCallCount shouldBe 0L
      } finally {
        OpenIvmMaintenanceCoordinator.unregister(third)
        OpenIvmMaintenanceCoordinator.unregister(second)
        OpenIvmMaintenanceCoordinator.unregister(first)
        closeQuietly(third)
        closeQuietly(second)
        closeQuietly(first)
        deleteRecursively(thirdDir)
        deleteRecursively(secondDir)
        deleteRecursively(firstDir)
      }
    }

    it("starts the daemon on first register") {
      val dir = newDbDir("start")
      val db  = new OpenIvmRocksDB(dir.getAbsolutePath, OpenIvmRocksDBConf.default, Seq("meta"))

      try {
        db.load()
        OpenIvmMaintenanceCoordinator.register(db, OpenIvmRocksDBConf.default.copy(maintenanceIntervalMs = 50L))

        awaitCondition() {
          OpenIvmMaintenanceCoordinator.isRunning
        }
      } finally {
        closeQuietly(db)
        deleteRecursively(dir)
      }
    }

    it("cleans up old manifests on the maintenance interval") {
      val dir = newDbDir("cleanup")
      val db  = new OpenIvmRocksDB(dir.getAbsolutePath, OpenIvmRocksDBConf.default, Seq("meta"))
      val conf = OpenIvmRocksDBConf.default.copy(
        minVersionsToRetain = 1,
        maintenanceIntervalMs = 50L,
        compactionThresholdSstCount = Int.MaxValue
      )

      try {
        db.load()
        (1 to 3).foreach { version =>
          db.withBatch { batch =>
            db.put(batch, "meta", RocksDBCodec.utf8(s"k$version"), RocksDBCodec.utf8(s"v$version"))
          }
        }

        db.manifestVersions shouldBe Seq(1L, 2L, 3L)
        OpenIvmMaintenanceCoordinator.register(db, conf)

        awaitCondition() {
          db.manifestVersions.size <= 2
        }
        db.manifestVersions shouldBe Seq(2L, 3L)
      } finally {
        closeQuietly(db)
        deleteRecursively(dir)
      }
    }

    it("merges small SSTs in registered named families without changing their rows") {
      val dir = newDbDir("compact")
      val conf = OpenIvmRocksDBConf.default.copy(
        minVersionsToRetain = 64,
        maintenanceIntervalMs = 50L,
        compactionThresholdSstCount = 0,
        walEnabled = false
      )
      val families = Seq("staging", "gc")
      val db       = new OpenIvmRocksDB(dir.getAbsolutePath, conf, families)
      def rows = families.map { family =>
        db.withSession(db.reader.scan(family, Array.emptyByteArray)).map { case (k, v) =>
          RocksDBCodec.fromUtf8(k) -> RocksDBCodec.fromUtf8(v)
        }
      }

      try {
        db.load()
        (1 to 64).foreach { i =>
          db.withBatch { batch =>
            families.foreach(f => db.put(batch, f, RocksDBCodec.utf8(f"$i%04d"), RocksDBCodec.utf8(s"$f:$i")))
          }
        }
        val expected = rows
        val before   = db.sstFileCount
        OpenIvmMaintenanceCoordinator.register(db, conf)
        awaitCondition(timeoutMs = 10000L)(db.compactCallCount > 0L)
        db.sstFileCount should be < (before / 2)
        rows shouldBe expected
      } finally {
        closeQuietly(db)
        deleteRecursively(dir)
      }
    }

    it("compacts a store again only after its SST count doubles") {
      val dir = newDbDir("compact-again")
      val conf = OpenIvmRocksDBConf.default.copy(
        minVersionsToRetain = 64,
        maintenanceIntervalMs = 50L,
        compactionThresholdSstCount = 0,
        walEnabled = false
      )
      val db = new OpenIvmRocksDB(dir.getAbsolutePath, conf, Seq("meta"))

      try {
        db.load()
        populateUntilSst(db)
        OpenIvmMaintenanceCoordinator.register(db, conf)
        awaitCondition()(db.compactCallCount == 1L)

        // A compacted store keeps its files, so later passes leave it alone until it grows.
        Thread.sleep(500L)
        db.compactCallCount shouldBe 1L

        var commit = 0
        while (db.compactCallCount < 2L && commit < 256) {
          commit += 1
          db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8(s"more$commit"), RocksDBCodec.utf8("v")))
          Thread.sleep(10L)
        }
        db.compactCallCount should be >= 2L
      } finally {
        OpenIvmMaintenanceCoordinator.unregister(db)
        closeQuietly(db)
        deleteRecursively(dir)
      }
    }

    it("stops cleanly and idempotently") {
      val dir = newDbDir("shutdown")
      val db  = new OpenIvmRocksDB(dir.getAbsolutePath, OpenIvmRocksDBConf.default, Seq("meta"))

      try {
        db.load()
        OpenIvmMaintenanceCoordinator.register(db, OpenIvmRocksDBConf.default.copy(maintenanceIntervalMs = 50L))
        awaitCondition() {
          OpenIvmMaintenanceCoordinator.isRunning
        }

        OpenIvmMaintenanceCoordinator.shutdown()
        OpenIvmMaintenanceCoordinator.shutdown()

        Thread.sleep(100L)
        OpenIvmMaintenanceCoordinator.isRunning shouldBe false
      } finally {
        closeQuietly(db)
        deleteRecursively(dir)
      }
    }
  }
}
