package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDB, OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Paths
import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.CyclicBarrier
import java.util.{TimeZone, UUID}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class StagingCatalogSpec extends AnyFunSpec with BeforeAndAfterAll with Matchers {

  private val MvDbColumnFamilies = OpenIvmStatePaths.PerMvColumnFamilies

  private var spark: SparkSession = _

  private val warehouseDir: String = {
    val d = new File(s"target/test-warehouse-staging-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }

  override def beforeAll(): Unit = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-StagingCatalogSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir))
    }
  }

  private def deleteDir(f: File): Unit = {
    if (f.isDirectory) Option(f.listFiles()).foreach(_.foreach(deleteDir))
    f.delete()
    ()
  }

  private def ts(epochMs: Long): Timestamp = new Timestamp(epochMs)

  private def delta(
      baseTable: String,
      opType: String,
      path: String,
      epochMs: Long,
      consumedBy: Seq[String] = Seq.empty
  ): StagingDelta =
    StagingDelta(baseTable, opType, path, ts(epochMs), consumedBy)

  private def trackedMvDbPath(viewName: String): String =
    Paths
      .get(warehouseDir, "_openivm", "mvs", RocksDBCodec.safePathSegment(viewName), "rocksdb")
      .toString

  private def openTrackedMvDb(viewName: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, trackedMvDbPath(viewName), MvDbColumnFamilies)

  private def registerTrackedView(viewName: String): Unit = {
    openTrackedMvDb(viewName)
    ()
  }

  private def consumedPaths(viewName: String): Seq[String] =
    openTrackedMvDb(viewName)
      .prefixScan("consumed", Array.emptyByteArray)
      .map { case (key, _) => RocksDBCodec.fromUtf8(key) }
      .toVector

  describe("StagingCatalog.ensureTables") {
    it("is idempotent — calling twice does not throw") {
      StagingCatalog.ensureTables(spark)
      StagingCatalog.ensureTables(spark)
    }
  }

  describe("StagingCatalog.record + collectFor") {
    it("returns only unconsumed deltas for the given sources, ordered by txn_ts") {
      StagingCatalog.ensureTables(spark)
      registerTrackedView("mv_a")

      val ordersBase   = "orders_record_collect"
      val productsBase = "products_record_collect"
      val d1           = delta(ordersBase, "INSERT", s"$warehouseDir/stg/orders/ins/1", 1000L)
      val d2           = delta(ordersBase, "DELETE", s"$warehouseDir/stg/orders/del/2", 2000L)
      val d3           = delta(productsBase, "INSERT", s"$warehouseDir/stg/products/ins/3", 500L)
      val d4           = delta(ordersBase, "INSERT", s"$warehouseDir/stg/orders/ins/4", 800L)

      Seq(d1, d2, d3, d4).foreach(StagingCatalog.record(spark, _))
      StagingCatalog.markConsumed(spark, "mv_a", Seq(d4.stagingPath))

      val result = StagingCatalog.collectFor(spark, "mv_a", Seq(ordersBase))
      result.map(_.stagingPath) shouldBe Seq(d1.stagingPath, d2.stagingPath)
      result.map(_.txnTs.getTime) shouldBe Seq(1000L, 2000L)

      val watermarks = StagingCatalog
        .currentWatermarks(spark, Seq(ordersBase, productsBase, "unused_base_table"))
        .map { case (table, timestamp) => table -> timestamp.getTime }
      watermarks shouldBe Map(ordersBase -> 2001L, productsBase -> 500L)
    }
  }

  private def withZone[T](zone: String)(body: => T): T = {
    val previous = TimeZone.getDefault
    TimeZone.setDefault(TimeZone.getTimeZone(zone))
    try body
    finally TimeZone.setDefault(previous)
  }

  private def legacyCollect(view: String, cuts: Map[String, String]): Set[String] = {
    val properties = cuts.map { case (source, text) => MvMetadata.WatermarkKeyPrefix + source -> text }
    val meta =
      MvMetadata(
        TableIdentifier(view),
        "SELECT 1",
        0,
        "SIMPLE_PROJECTION",
        0L,
        cuts.keys.toSeq,
        "",
        "",
        ts(0L),
        properties
      )
    InterceptChangePropagation
      .consumedPaths(
        new InterceptChangePropagation().collectChanges(spark, view, meta.sourceTables, meta.changeWatermarks)
      )
      .toSet
  }

  describe("StagingCatalog cuts") {
    it("stamps a record after every earlier stamp when the wall clock steps back, across pruning and restart") {
      val source = "orders_clock_step"
      val view   = "mv_clock_step"
      registerTrackedView(view)
      StagingCatalog.record(spark, delta(source, "INSERT", s"$warehouseDir/stg/clock/newer", 50000L))
      val cut   = StagingCatalog.currentWatermarks(spark, Seq(source))
      val older = delta(source, "INSERT", s"$warehouseDir/stg/clock/older", 20000L)
      StagingCatalog.record(spark, older)
      StagingCatalog.collectFor(spark, view, Seq(source), cut).map(_.stagingPath) shouldBe Seq(older.stagingPath)

      StagingCatalog.pruneUnconsumed(spark, source)
      OpenIvmRocksDBRegistry.closeAllForSparkContext(spark.sparkContext.applicationId)
      StagingCatalog.record(spark, delta(source, "INSERT", s"$warehouseDir/stg/clock/restarted", 30000L))
      StagingCatalog.currentWatermarks(spark, Seq(source)).map { case (table, at) => table -> at.getTime } shouldBe
        Map(source -> 50002L)
    }

    it("proves a legacy cut written in UTC when a fresh driver reads it in another zone") {
      val source = "orders_legacy_zone"
      val view   = "mv_legacy_zone"
      registerTrackedView(view)
      val cut    = Instant.parse("2025-01-01T12:00:00Z").toEpochMilli
      val loaded = delta(source, "INSERT", s"$warehouseDir/stg/legacy-zone/loaded", cut)
      val later  = delta(source, "INSERT", s"$warehouseDir/stg/legacy-zone/later", cut + 5 * 60 * 1000L)
      Seq(loaded, later).foreach(StagingCatalog.record(spark, _))
      val text = withZone("UTC")(ts(cut).toString)
      Seq("GMT-08:00", "Asia/Tokyo", "UTC").foreach { zone =>
        withZone(zone)(legacyCollect(view, Map(source -> text))) shouldBe Set(later.stagingPath)
      }
    }

    it("proves a legacy cut written in the repeated hour of a DST change") {
      val view   = "mv_legacy_dst"
      val minute = 60 * 1000L
      registerTrackedView(view)
      def stage(source: String, name: String, at: Long): StagingDelta =
        delta(source, "INSERT", s"$warehouseDir/stg/legacy-dst/$source/$name", at)
      val cuts = Seq(
        "orders_dst_daylight" -> Instant.parse("2026-11-01T08:30:00Z").toEpochMilli,
        "orders_dst_standard" -> Instant.parse("2026-11-01T09:30:00Z").toEpochMilli
      ).map { case (source, at) =>
        StagingCatalog.record(spark, stage(source, "loaded", at))
        StagingCatalog.record(spark, stage(source, "later", at + 10 * minute))
        source -> withZone("America/Los_Angeles")(ts(at).toString)
      }.toMap
      cuts.values.toSet shouldBe Set("2026-11-01 01:30:00.0")
      withZone("America/Los_Angeles")(legacyCollect(view, cuts)) shouldBe
        cuts.keySet.map(stage(_, "later", 0L).stagingPath)
    }

    it("refuses a legacy cut the staged records cannot place and reads one no staged change depends on") {
      val view = "mv_legacy_refused"
      val hour = 60 * 60 * 1000L
      val noon = Instant.parse("2025-03-01T12:00:00Z").toEpochMilli
      val text = withZone("UTC")(ts(noon).toString)
      registerTrackedView(view)
      Seq(noon, noon + hour).foreach { at =>
        StagingCatalog.record(spark, delta("orders_legacy_ambiguous", "INSERT", s"$warehouseDir/stg/ambiguous/$at", at))
      }
      withZone("UTC") {
        intercept[IllegalStateException](legacyCollect(view, Map("orders_legacy_ambiguous" -> text))).getMessage
      } should include("SET REFRESH POLICY FULL")

      val later = delta("orders_legacy_settled", "INSERT", s"$warehouseDir/stg/settled/later", noon + 72 * hour)
      StagingCatalog.record(spark, later)
      withZone("Asia/Kolkata")(legacyCollect(view, Map("orders_legacy_settled" -> text))) shouldBe
        Set(later.stagingPath)
    }
  }

  describe("StagingCatalog.markConsumed") {
    it("creates missing consumption state and clears only its markers") {
      val viewName  = "mv_missing_consumption"
      val baseTable = "orders_missing_consumption"
      val d         = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/missing", 2500L)
      val session   = spark.newSession()
      session.conf.set("spark.openivm.catalog.backend", "delta")
      session.conf.set("spark.openivm.catalog.path", s"$warehouseDir/delta-catalog")
      val name = TableIdentifier(viewName)
      val meta =
        MvMetadata(name, "SELECT 1", 0, "SIMPLE_PROJECTION", 0L, Seq(baseTable), "", warehouseDir, ts(0L), Map.empty)
      StagingCatalog.record(session, d)
      intercept[IllegalStateException] {
        StagingCatalog.markConsumed(session, viewName, Seq(d.stagingPath))
      }
      java.nio.file.Files.exists(Paths.get(trackedMvDbPath(viewName)).resolve("CURRENT")) shouldBe false
      MvCatalog.upsert(session, meta)
      StagingCatalog.markConsumed(session, viewName, Seq(d.stagingPath))
      StagingCatalog.collectFor(session, viewName, Seq(baseTable)) shouldBe empty

      val db  = openTrackedMvDb(viewName)
      val key = RocksDBCodec.utf8("unrelated")
      db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, "properties", key, RocksDBCodec.utf8("keep")))
      DeltaMvCatalogBackend.remove(session, name)
      intercept[IllegalStateException] {
        StagingCatalog.markConsumed(session, viewName, Seq(d.stagingPath))
      }
      MvCatalog.prepareCreate(session, name)
      StagingCatalog.collectFor(session, viewName, Seq(baseTable)).map(_.stagingPath) shouldBe Seq(d.stagingPath)
      db.get("properties", key).map(RocksDBCodec.fromUtf8) shouldBe Some("keep")
      MvCatalog.upsert(session, meta)
      implicit val executionContext: ExecutionContext = ExecutionContext.global
      val start                                       = new CyclicBarrier(2)
      val consume = Future {
        SparkSession.setActiveSession(session)
        try {
          start.await()
          try StagingCatalog.markConsumed(session, viewName, Seq(d.stagingPath))
          catch {
            case e: IllegalStateException if e.getMessage.contains("untracked materialized view") => ()
          }
        } finally SparkSession.clearActiveSession()
      }
      val remove = Future {
        SparkSession.setActiveSession(session)
        try {
          start.await()
          MvCatalog.remove(session, name)
        } finally SparkSession.clearActiveSession()
      }
      Await.result(Future.sequence(Seq(consume, remove)), 60.seconds)
      StagingCatalog.collectFor(session, viewName, Seq(baseTable)).map(_.stagingPath) shouldBe Seq(d.stagingPath)
    }

    it("records per-MV consumed paths idempotently") {
      StagingCatalog.ensureTables(spark)
      registerTrackedView("mv_x")

      val baseTable = "orders_mark_consumed"
      val d         = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/mc", 3000L)
      StagingCatalog.record(spark, d)

      StagingCatalog.markConsumed(spark, "mv_x", Seq(d.stagingPath))
      StagingCatalog.markConsumed(spark, "mv_x", Seq(d.stagingPath))

      val remaining = StagingCatalog.collectFor(spark, "mv_x", Seq(baseTable))
      remaining.filter(_.stagingPath == d.stagingPath) shouldBe empty

      val consumed = consumedPaths("mv_x")
      consumed.count(_ == d.stagingPath) shouldBe 1
    }
  }

  describe("StagingCatalog.pruneFullyConsumed") {
    it("deletes rows consumed by all dependent MVs; leaves partially-consumed rows") {
      StagingCatalog.ensureTables(spark)
      registerTrackedView("mv_p")
      registerTrackedView("mv_q")

      val baseTable = "orders_prune"
      val dFull     = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/full", 5000L)
      val dPartial  = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/partial", 6000L)
      val dNone     = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/none", 7000L)

      Seq(dFull, dPartial, dNone).foreach(StagingCatalog.record(spark, _))

      StagingCatalog.markConsumed(spark, "mv_p", Seq(dFull.stagingPath, dPartial.stagingPath))
      StagingCatalog.markConsumed(spark, "mv_q", Seq(dFull.stagingPath))
      StagingCatalog.pruneFullyConsumed(spark, Map(baseTable -> Seq("mv_p", "mv_q")))

      val remaining =
        StagingCatalog.collectFor(spark, "__probe_remaining__", Seq(baseTable)).map(_.stagingPath).toSet

      remaining shouldBe Set(dPartial.stagingPath, dNone.stagingPath)
    }

    it("retains a parent delta for an unpublished child only while its load is running or recoverable") {
      val parent   = "default.orders_prune_parent"
      val child    = TableIdentifier("mv_pending_child", Some("default"))
      val location = s"$warehouseDir/pending_child_load"
      val loadId   = UUID.randomUUID().toString
      spark.sql(
        s"CREATE TABLE delta.`$location` USING DELTA TBLPROPERTIES (" +
          s"'${InterceptLoadEdge.RecoveryMarkerKey}' = 'true', '${InterceptLoadEdge.LoadKey}' = '$loadId') " +
          "AS SELECT 1 AS id"
      )
      def retained(edge: String, txnTsMillis: Long): Boolean = {
        val path  = s"$warehouseDir/stg/orders/child-$txnTsMillis"
        val stage = delta(parent, StagingDelta.OpTypes.MvViewDelta, path, txnTsMillis)
        MvCatalog.prepareCreateAsync(spark, child, Seq(parent), edge).await()
        StagingCatalog.record(spark, stage)
        StagingCatalog.pruneAfterRefresh(spark, parent, Seq.empty, pruneOwnDelta = true)
        !StagingCatalog.pendingGarbage(spark).contains(path)
      }
      def edge(id: String, at: String = location, sources: Seq[String] = Seq(parent), adoptable: Boolean = true) =
        InterceptLoadEdge.encode("proof", id, at, sources, adoptable)
      retained(edge(loadId), 4000L) shouldBe true
      retained(edge("reclaimed"), 4001L) shouldBe false
      retained(edge(loadId, at = s"$warehouseDir/restored"), 4002L) shouldBe false
      retained(edge(loadId, sources = Seq(parent, "default.orders_prune_dropped")), 4003L) shouldBe false
      retained(edge(loadId, adoptable = false), 4004L) shouldBe false
      val running = CreateLoadLease.acquire(spark, "running")
      try retained(edge("running", at = s"$warehouseDir/unwritten"), 4005L) shouldBe true
      finally running.release()
      retained(edge("running", at = s"$warehouseDir/unwritten"), 4006L) shouldBe false
      retained("", 4007L) shouldBe false
      retained(UUID.randomUUID().toString, 4008L) shouldBe false
    }

    it("prunes only through the tagged CREATE instant across JVM time zones and preserves legacy text on rewrite") {
      StagingCatalog.ensureTables(spark)
      val slowMv    = "mv_prune_zone_slow"
      val fastMv    = "mv_prune_zone_fast"
      val baseTable = "orders_prune_zone"
      registerTrackedView(slowMv)
      registerTrackedView(fastMv)

      val baseline = ts(1000000L)
      val covered  = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/covered", baseline.getTime)
      val staged   = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/zone", baseline.getTime + 1)
      Seq(covered, staged).foreach(StagingCatalog.record(spark, _))
      StagingCatalog.markConsumed(spark, fastMv, Seq(covered.stagingPath, staged.stagingPath))

      val previousZone = TimeZone.getDefault
      try {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
        val encoded = MvMetadata.changeWatermarkProperties(Map(baseTable -> ChangeWatermark.TxnTs(baseline)))
        val legacy  = Map(MvMetadata.WatermarkKeyPrefix + baseTable -> baseline.toString)
        TimeZone.setDefault(TimeZone.getTimeZone("GMT-08:00"))
        val metadata = MvMetadata(
          TableIdentifier(slowMv),
          "SELECT 1",
          0,
          "SIMPLE_PROJECTION",
          0L,
          Seq(baseTable),
          "",
          warehouseDir,
          baseline,
          MvMetadata.committedWatermarks(encoded, "original")
        )
        metadata.sourceWatermarks(baseTable) shouldBe baseline
        val copied = metadata.copy(properties = metadata.properties.updated(MvMetadata.TargetDeltaTableIdKey, "other"))
        copied.changeWatermarks shouldBe empty
        StagingCatalog.pruneAfterRefresh(spark, slowMv, Seq(copied), pruneOwnDelta = false)
        StagingCatalog.referencedStagingPaths(spark) should contain(covered.stagingPath)
        val old = metadata.copy(properties = legacy)
        MvMetadata.changeWatermarkProperties(old.changeWatermarks) shouldBe legacy
        old.sourceWatermarks shouldBe empty
        val fast = metadata.copy(name = TableIdentifier(fastMv), properties = Map.empty)

        StagingCatalog.pruneAfterRefresh(spark, fastMv, Seq(metadata, fast), pruneOwnDelta = false)
        StagingCatalog.collectFor(spark, slowMv, Seq(baseTable)) shouldBe Seq(staged)
        StagingCatalog.pendingGarbage(spark) should contain(covered.stagingPath)
      } finally TimeZone.setDefault(previousZone)
    }
  }

  describe("StagingCatalog concurrent MV consumers") {
    it("keeps per-MV consumed markers isolated under synchronized starts") {
      implicit val executionContext: ExecutionContext = ExecutionContext.global
      StagingCatalog.ensureTables(spark)
      val leftMv    = "mv_concurrent_left"
      val rightMv   = "mv_concurrent_right"
      val baseTable = "orders_concurrent_consumers"
      val barrier   = new CyclicBarrier(2)

      registerTrackedView(leftMv)
      registerTrackedView(rightMv)

      val staged = delta(baseTable, "INSERT", s"$warehouseDir/stg/orders/ins/concurrent", 9000L)
      StagingCatalog.record(spark, staged)

      Await.result(
        Future.sequence(
          Seq(leftMv, rightMv).map { mvName =>
            Future {
              barrier.await()
              StagingCatalog.markConsumed(spark, mvName, Seq(staged.stagingPath))
            }
          }
        ),
        30.seconds
      )

      consumedPaths(leftMv) shouldBe Seq(staged.stagingPath)
      consumedPaths(rightMv) shouldBe Seq(staged.stagingPath)

      StagingCatalog.pruneFullyConsumed(spark, Map(baseTable -> Seq(leftMv, rightMv)))

      StagingCatalog.collectFor(spark, "__probe_concurrent__", Seq(baseTable)) shouldBe empty
    }
  }
}
