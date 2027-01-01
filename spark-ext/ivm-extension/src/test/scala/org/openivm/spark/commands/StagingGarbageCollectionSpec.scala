package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmGarbageCollector, StagingCatalog, StagingDelta}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.File
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.jdk.CollectionConverters._

/** Staging storage is reclaimed once no durable state references it, and never before. */
class StagingGarbageCollectionSpec extends AnyFunSpec with BeforeAndAfterAll with Matchers with Eventually {
  private var spark: SparkSession = _
  private val warehouse           = new File(s"target/test-warehouse-gc-${UUID.randomUUID().toString.take(8)}")
  private val DayMs               = 24L * 60L * 60L * 1000L

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-StagingGarbageCollectionSpec")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    if (warehouse.exists()) {
      val paths = Files.walk(warehouse.toPath)
      try paths.iterator().asScala.toSeq.reverse.foreach(Files.delete)
      finally paths.close()
    }
  }

  private def stagedPaths(table: String): Seq[String] =
    StagingCatalog.collectFor(spark, "__probe__", Seq(s"default.$table")).map(_.stagingPath)

  private def localPath(location: String): File =
    if (location.startsWith("file:")) new File(new java.net.URI(location).getPath) else new File(location)

  /** Write a small Delta table at `location` and age it and its direct children by `ageMs`. */
  private def writeLocation(location: String, ageMs: Long): Unit = {
    spark.range(1).write.format("delta").save(location)
    val stamp = System.currentTimeMillis() - ageMs
    val dir   = localPath(location)
    (dir +: Option(dir.listFiles()).toSeq.flatten).foreach(_.setLastModified(stamp))
  }

  describe("staging garbage collection") {
    it("keeps GC telemetry off by default") {
      val events = scala.collection.mutable.ArrayBuffer.empty[String]
      try {
        spark.sparkContext.getConf.getBoolean("spark.openivm.telemetry.queue.enabled", false) shouldBe false
        OpenIvmGarbageCollector.setTelemetryOfferForTesting(line => { events += line; () })
        OpenIvmGarbageCollector.prepare(spark)
        events shouldBe empty
      } finally OpenIvmGarbageCollector.resetTelemetryOfferForTesting()
    }

    it("defers an idle plan across the sweep deadline and lets a later refresh sweep with references") {
      OpenIvmGarbageCollector.setSweepClockForTesting(System.currentTimeMillis())
      OpenIvmGarbageCollector.prepareForRefresh(spark) shouldBe None
      OpenIvmGarbageCollector.setSweepClockForTesting(0L)
      val source = "default.gc_preflight"
      val root   = new File(warehouse, "_ivm/staging/default_gc_preflight/INSERT")
      val live   = new File(root, "live")
      val orphan = new File(root, "orphan")
      Seq(live, orphan).foreach { dir =>
        dir.mkdirs() shouldBe true
        dir.setLastModified(System.currentTimeMillis() - 2 * DayMs) shouldBe true
      }
      StagingCatalog.record(
        spark,
        StagingDelta(source, "INSERT", live.getAbsolutePath, new java.sql.Timestamp(0L), Seq.empty)
      )
      val telemetry = new File(warehouse, "gc-preflight-telemetry")
      telemetry.mkdirs() shouldBe true
      val expired = new File(telemetry, "old__span.jsonl")
      Files.write(expired.toPath, Array.emptyByteArray)
      expired.setLastModified(System.currentTimeMillis() - 8 * DayMs) shouldBe true
      spark.conf.set(FeatureGate.OneLakeTelemetryDirKey, telemetry.toURI.toString)
      try {
        val idle = OpenIvmGarbageCollector.prepareForRefresh(spark, nowMs = 0L)
        idle shouldBe None
        OpenIvmGarbageCollector.prepare(spark).get.referenced should contain(live.getAbsolutePath)

        // The real collection clock is already past the deadline. The delayed callback from the
        // idle refresh must not claim the sweep, nor use an incomplete reference set.
        OpenIvmGarbageCollector.collect(spark, idle)
        val due = OpenIvmGarbageCollector.prepareForRefresh(spark).get
        due.tombstoned shouldBe empty
        due.referenced should contain(live.getAbsolutePath)
        val next = OpenIvmGarbageCollector.prepareForRefresh(spark).get
        next.tombstoned shouldBe due.tombstoned
        next.referenced shouldBe due.referenced
        next.scanStartedMs should be >= due.scanStartedMs
        OpenIvmGarbageCollector.collect(spark, Some(due))
        eventually(timeout(Span(30, Seconds)), interval(Span(20, Millis))) {
          orphan.exists() shouldBe false
          expired.exists() shouldBe false
        }
        live.exists() shouldBe true
        OpenIvmGarbageCollector.prepareForRefresh(spark) shouldBe None
      } finally spark.conf.unset(FeatureGate.OneLakeTelemetryDirKey)
    }

    it("lets 32 simultaneous refreshes finish before the first garbage scan returns") {
      spark.sql("CREATE TABLE gc_cold_src (id INT) USING delta")
      spark.sql("CREATE MATERIALIZED VIEW gc_cold_mv AS SELECT id FROM gc_cold_src")
      val orphan = new File(warehouse, "_ivm/staging/default_gc_cold_src/INSERT/orphan")
      orphan.mkdirs() shouldBe true
      orphan.setLastModified(System.currentTimeMillis() - 2 * DayMs) shouldBe true
      val scans   = OpenIvmGarbageCollector.catalogScanCountForTesting
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val start   = new CountDownLatch(1)
      val workers = Executors.newFixedThreadPool(32)
      OpenIvmGarbageCollector.setSweepClockForTesting(0L)
      OpenIvmGarbageCollector.beforeCatalogScanForTesting = () => {
        entered.countDown()
        require(release.await(120, TimeUnit.SECONDS), "garbage scan was not released")
      }
      try {
        val refreshes = (1 to 32).map { _ =>
          workers.submit(new Runnable {
            override def run(): Unit = {
              require(start.await(30, TimeUnit.SECONDS), "refresh was not released")
              spark.sql("REFRESH MATERIALIZED VIEW gc_cold_mv").collect()
              ()
            }
          })
        }
        start.countDown()
        entered.await(60, TimeUnit.SECONDS) shouldBe true
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        refreshes.foreach(_.get(math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
        OpenIvmGarbageCollector.catalogScanCountForTesting - scans shouldBe 1L
        orphan.exists() shouldBe true
        release.countDown()
        eventually(timeout(Span(30, Seconds)), interval(Span(20, Millis))) {
          orphan.exists() shouldBe false
        }
      } finally {
        release.countDown()
        OpenIvmGarbageCollector.beforeCatalogScanForTesting = () => ()
        workers.shutdownNow()
        workers.awaitTermination(60, TimeUnit.SECONDS) shouldBe true
      }
    }

    it("does not restart a cold garbage scan on the next refresh after staging invalidates it") {
      spark.sql("CREATE TABLE gc_retry_src (id INT) USING delta")
      spark.sql("CREATE MATERIALIZED VIEW gc_retry_mv AS SELECT id FROM gc_retry_src")
      val orphan = new File(warehouse, "_ivm/staging/default_gc_retry_src/INSERT/orphan")
      orphan.mkdirs() shouldBe true
      orphan.setLastModified(System.currentTimeMillis() - 2 * DayMs) shouldBe true
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      OpenIvmGarbageCollector.setSweepClockForTesting(0L)
      OpenIvmGarbageCollector.beforeCatalogScanForTesting = () => {
        entered.countDown()
        require(release.await(60, TimeUnit.SECONDS), "garbage scan was not released")
      }
      try {
        spark.sql("REFRESH MATERIALIZED VIEW gc_retry_mv").collect()
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        spark.sql("INSERT INTO gc_retry_src VALUES (9)").collect()
        release.countDown()
        eventually(timeout(Span(30, Seconds)), interval(Span(20, Millis))) {
          OpenIvmGarbageCollector.warmupRunningForTesting shouldBe false
        }
        orphan.exists() shouldBe true
        val scans = OpenIvmGarbageCollector.catalogScanCountForTesting
        spark.sql("REFRESH MATERIALIZED VIEW gc_retry_mv").collect()
        OpenIvmGarbageCollector.warmupRunningForTesting shouldBe false
        OpenIvmGarbageCollector.catalogScanCountForTesting shouldBe scans
        orphan.exists() shouldBe true
      } finally {
        release.countDown()
        OpenIvmGarbageCollector.beforeCatalogScanForTesting = () => ()
        OpenIvmGarbageCollector.setSweepClockForTesting(System.currentTimeMillis())
      }
    }

    it("deletes a staging location once every dependent consumed it") {
      spark.sql("CREATE TABLE gc_src (id INT, name STRING) USING delta")
      spark.sql("INSERT INTO gc_src VALUES (1, 'a')")
      spark.sql("CREATE MATERIALIZED VIEW gc_proj AS SELECT id, name FROM gc_src")
      spark.sql("CREATE MATERIALIZED VIEW gc_agg AS SELECT name, count(*) AS n FROM gc_src GROUP BY name")
      spark.sql("INSERT INTO gc_src VALUES (2, 'b'), (3, 'a')")
      val staged = stagedPaths("gc_src")
      staged should not be empty
      all(staged.map(localPath(_).exists())) shouldBe true

      spark.sql("REFRESH MATERIALIZED VIEW gc_proj")
      all(staged.map(localPath(_).exists())) shouldBe true

      spark.sql("REFRESH MATERIALIZED VIEW gc_agg")
      staged.filter(localPath(_).exists()) shouldBe empty
      StagingCatalog.pendingGarbage(spark) shouldBe empty
      spark.table("gc_agg").where("name = 'a'").select("n").head().getLong(0) shouldBe 2L
    }

    it("keeps consumed staging files until the default asynchronous backup succeeds") {
      spark.sql("CREATE TABLE gc_async_src (id INT) USING delta")
      spark.sql("CREATE MATERIALIZED VIEW gc_async_mv AS SELECT id FROM gc_async_src")
      spark.sql("INSERT INTO gc_async_src VALUES (1)")
      val staged = stagedPaths("gc_async_src")
      staged should not be empty
      val entered  = new CountDownLatch(1)
      val release  = new CountDownLatch(1)
      val finished = new CountDownLatch(1)
      spark.conf.getOption(FeatureGate.StateSyncAsyncEnabledKey) shouldBe None
      FeatureGate.stateSyncAsyncEnabled(spark) shouldBe true
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some("file:/state-sync-gc-async"))
      OpenIvmStateSync.setBackupPassHookForTesting { (_, _, _) =>
        entered.countDown()
        try release.await(60, TimeUnit.SECONDS) shouldBe true
        finally finished.countDown()
      }
      try {
        spark.sql("REFRESH MATERIALIZED VIEW gc_async_mv").collect()
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        all(staged.map(localPath(_).exists())) shouldBe true
        spark.table("gc_async_mv").count() shouldBe 1L
        release.countDown()
        eventually(timeout(Span(30, Seconds)), interval(Span(20, Millis))) {
          staged.filter(localPath(_).exists()) shouldBe empty
          StagingCatalog.pendingGarbage(spark).intersect(staged.toSet) shouldBe empty
        }
      } finally {
        release.countDown()
        try finished.await(60, TimeUnit.SECONDS) shouldBe true
        finally {
          OpenIvmStateSync.setBackupPassHookForTesting(null)
          OpenIvmStateSync.setStateSyncUriHookForTesting(null)
        }
      }
    }

    it("deletes the view deltas of a view without consumers") {
      spark.sql("CREATE TABLE gc_leaf_src (id INT, name STRING) USING delta")
      spark.sql("INSERT INTO gc_leaf_src VALUES (1, 'a')")
      spark.sql("CREATE MATERIALIZED VIEW gc_leaf AS SELECT name, count(*) AS n FROM gc_leaf_src GROUP BY name")
      Seq("(2, 'b')", "(3, 'a')").foreach { rows =>
        spark.sql(s"INSERT INTO gc_leaf_src VALUES $rows")
        spark.sql("REFRESH MATERIALIZED VIEW gc_leaf")
      }
      val namespaces = Option(new File(warehouse, "_ivm/view_deltas").listFiles()).toSeq.flatten
      namespaces
        .filter(_.getName.contains("gc_leaf"))
        .flatMap(dir => Option(dir.listFiles()).toSeq.flatten) shouldBe empty
      StagingCatalog.pendingGarbage(spark) shouldBe empty
      spark.table("gc_leaf").where("name = 'a'").select("n").head().getLong(0) shouldBe 2L
    }

    it("plans tombstoned and referenced staging paths from the same shard inventory") {
      val timestamp    = new java.sql.Timestamp(System.currentTimeMillis())
      val activePath   = s"${warehouse.getAbsolutePath}/_ivm/staging/gc_plan_active/${UUID.randomUUID()}"
      val prunedPath   = s"${warehouse.getAbsolutePath}/_ivm/staging/gc_plan_pruned/${UUID.randomUUID()}"
      val activeSource = "default.gc_plan_active"
      val prunedSource = "default.gc_plan_pruned"
      StagingCatalog.record(spark, StagingDelta(activeSource, "INSERT", activePath, timestamp, Seq.empty))
      StagingCatalog.record(spark, StagingDelta(prunedSource, "INSERT", prunedPath, timestamp, Seq.empty))
      StagingCatalog.pruneUnconsumed(spark, prunedSource)

      val plan = OpenIvmGarbageCollector.prepareForRefresh(spark, nowMs = 0L).get
      plan.referenced should contain(activePath)
      plan.tombstoned should contain(prunedPath)
      plan.referenced should not contain prunedPath
      plan.tombstoned should not contain activePath
    }

    it("does not act on a tombstone after another record claims the same location") {
      val location = s"${warehouse.getAbsolutePath}/_ivm/staging/gc_reclaimed/INSERT/${UUID.randomUUID()}"
      writeLocation(location, 2 * DayMs)
      val delta = StagingDelta("default.gc_reclaimed", "INSERT", location, new java.sql.Timestamp(1000L), Nil)
      StagingCatalog.record(spark, delta)
      StagingCatalog.pruneUnconsumed(spark, delta.baseTable)
      val plan = OpenIvmGarbageCollector.prepare(spark).get
      plan.tombstoned should contain(location)
      StagingCatalog.record(spark, delta)
      OpenIvmGarbageCollector.collect(spark, Some(plan))
      localPath(location).exists() shouldBe true
      StagingCatalog.pruneUnconsumed(spark, delta.baseTable)
      OpenIvmGarbageCollector.collect(spark, OpenIvmGarbageCollector.prepare(spark))
      localPath(location).exists() shouldBe false
    }

    it("sweeps unreferenced staging locations only after the grace period") {
      val root       = s"${warehouse.getAbsolutePath}/_ivm/staging/default_gc_orphan/INSERT"
      val abandoned  = s"$root/abandoned-${UUID.randomUUID()}"
      val inFlight   = s"$root/in-flight-${UUID.randomUUID()}"
      val viewDelta  = s"${warehouse.getAbsolutePath}/_ivm/view_deltas/default_gc_orphan/${UUID.randomUUID()}"
      val consumable = s"${warehouse.getAbsolutePath}/_openivm/triggers/default_gc_orphan/${UUID.randomUUID()}"
      writeLocation(abandoned, 2 * DayMs)
      writeLocation(inFlight, 0L)
      writeLocation(viewDelta, 2 * DayMs)
      writeLocation(consumable, 2 * DayMs)
      val plan = OpenIvmGarbageCollector.prepare(spark).get
      OpenIvmGarbageCollector.sweepNow(
        spark,
        plan.copy(referenced = plan.referenced + consumable),
        System.currentTimeMillis()
      )
      localPath(abandoned).exists() shouldBe false
      localPath(viewDelta).exists() shouldBe false
      localPath(inFlight).exists() shouldBe true
      localPath(consumable).exists() shouldBe true
    }

    it("keeps locations that published staging records reference") {
      spark.sql("CREATE TABLE gc_held (id INT) USING delta")
      spark.sql("CREATE MATERIALIZED VIEW gc_held_mv AS SELECT id FROM gc_held")
      spark.sql("INSERT INTO gc_held VALUES (1)")
      val staged = stagedPaths("gc_held")
      staged.foreach { location =>
        val stamp = System.currentTimeMillis() - 2 * DayMs
        val dir   = localPath(location)
        (dir +: Option(dir.listFiles()).toSeq.flatten).foreach(_.setLastModified(stamp))
      }
      OpenIvmGarbageCollector.sweepNow(spark, OpenIvmGarbageCollector.prepare(spark).get, System.currentTimeMillis())
      all(staged.map(localPath(_).exists())) shouldBe true
      spark.sql("REFRESH MATERIALIZED VIEW gc_held_mv")
      spark.table("gc_held_mv").count() shouldBe 1L
    }

    it("expires mirrored telemetry spans") {
      val telemetry = new File(warehouse, s"telemetry-${UUID.randomUUID().toString.take(8)}")
      telemetry.mkdirs()
      val expired = new File(telemetry, "old__span.jsonl")
      val current = new File(telemetry, "new__span.jsonl")
      Files.write(expired.toPath, "{}".getBytes)
      Files.write(current.toPath, "{}".getBytes)
      expired.setLastModified(System.currentTimeMillis() - 8 * DayMs)
      spark.conf.set(FeatureGate.OneLakeTelemetryDirKey, telemetry.toURI.toString)
      try
        OpenIvmGarbageCollector.sweepNow(
          spark,
          OpenIvmGarbageCollector.Plan(Set.empty, Set.empty),
          System.currentTimeMillis()
        )
      finally spark.conf.unset(FeatureGate.OneLakeTelemetryDirKey)
      expired.exists() shouldBe false
      current.exists() shouldBe true
    }
  }
}
