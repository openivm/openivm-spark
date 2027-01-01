package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDB, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.sql.Timestamp
import java.util.UUID

class RefreshProfileCatalogSpec extends AnyFunSpec with BeforeAndAfterAll with Matchers {

  private var spark: SparkSession = _

  private val warehouseDir: String = {
    val d = new File(s"target/test-warehouse-refresh-profile-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-RefreshProfileCatalogSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      // The fixture rows carry fixed past timestamps.
      .config(FeatureGate.ProfileRetentionKey, "0")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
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

  private def row(
      refreshId: String,
      viewName: String,
      epochMs: Long,
      stepOrder: Int,
      stepName: String,
      durationMs: Long,
      detail: String
  ): RefreshProfileRow =
    RefreshProfileRow(refreshId, viewName, ts(epochMs), stepOrder, stepName, durationMs, detail)

  private def assertRowRoundTrips(actual: RefreshProfileRow, expected: RefreshProfileRow): Unit = {
    actual.refreshId shouldBe expected.refreshId
    actual.viewName shouldBe expected.viewName
    actual.stepOrder shouldBe expected.stepOrder
    actual.stepName shouldBe expected.stepName
    actual.durationMs shouldBe expected.durationMs
    actual.detail shouldBe expected.detail
    actual.profileTimestamp.getTime shouldBe expected.profileTimestamp.getTime
  }

  describe("RefreshProfileCatalog.ensureTables") {
    it("is idempotent — calling twice does not throw, no rows added") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.ensureTables(spark)

      RefreshProfileCatalog.scanAll(spark) shouldBe Seq.empty
    }
  }

  describe("RefreshProfileCatalog.scanAll") {
    it("on empty catalog returns Seq.empty") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      RefreshProfileCatalog.scanAll(spark) shouldBe Seq.empty
    }

    it("orders multiple refreshes by profileTimestamp, refreshId, stepOrder") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val refreshes = Seq(
        ("view_a_older", "default.view_a", 1700000001000L),
        ("view_b_middle", "default.view_b", 1700000002000L),
        ("view_c_newer", "default.view_c", 1700000003000L)
      )
      val rows = refreshes.flatMap { case (refreshId, viewName, epochMs) =>
        Seq(
          row(refreshId, viewName, epochMs, 2, "stmt", 30L, "step=2"),
          row(refreshId, viewName, epochMs, 1, "compile", 20L, "step=1"),
          row(refreshId, viewName, epochMs, 0, "acquire_locks", 10L, "step=0")
        )
      }

      RefreshProfileCatalog.record(spark, rows)

      val out      = RefreshProfileCatalog.scanAll(spark)
      val expected = rows.sortBy(r => (r.profileTimestamp.getTime, r.refreshId, r.stepOrder))
      out.map(r => (r.profileTimestamp.getTime, r.refreshId, r.stepOrder)) shouldBe expected.map(r =>
        (r.profileTimestamp.getTime, r.refreshId, r.stepOrder)
      )
    }
  }

  describe("RefreshProfileCatalog.record + scanAll") {
    it("records without a WAL sync or catalog version and keeps rows across a reopen") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val db =
        OpenIvmRocksDBRegistry.getOrOpen(
          spark,
          RefreshProfileCatalog.dbPath(spark),
          RefreshProfileCatalog.ColumnFamilies
        )
      val version = db.currentVersion
      val syncs   = new java.util.concurrent.atomic.AtomicInteger(0)
      val rows = Seq(
        row("view_u_1", "default.view_u", 1700000020000L, 0, "acquire_locks", 1L, ""),
        row("view_u_1", "default.view_u", 1700000020001L, 1, "total_refresh", 9L, "outcome=ok")
      )
      try {
        db.setBeforeSyncWalHookForTesting(() => syncs.incrementAndGet())
        RefreshProfileCatalog.record(spark, rows)
      } finally db.setBeforeSyncWalHookForTesting(() => ())
      syncs.get() shouldBe 0
      db.currentVersion shouldBe version

      OpenIvmRocksDBRegistry.close(RefreshProfileCatalog.dbPath(spark))
      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 2
      out.zip(rows).foreach { case (actual, expected) => assertRowRoundTrips(actual, expected) }
      RefreshProfileCatalog.removeAll(spark)
      RefreshProfileCatalog.scanAll(spark) shouldBe Seq.empty
    }

    it("round-trips a single refresh field-for-field") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val rows = Seq(
        row("view_a_12345", "default.view_a", 1700000010000L, 0, "acquire_locks", 3L, "locks=2"),
        row("view_a_12345", "default.view_a", 1700000010001L, 1, "compile", 11L, "key1=v1;key2=v2"),
        row("view_a_12345", "default.view_a", 1700000010002L, 2, "stmt", 17L, "statement=1"),
        row("view_a_12345", "default.view_a", 1700000010003L, 3, "stmt", 23L, ""),
        row("view_a_12345", "default.view_a", 1700000010004L, 4, "total_refresh", 54L, "rows=10")
      )

      RefreshProfileCatalog.record(spark, rows)

      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 5
      out.zip(rows).foreach { case (actual, expected) => assertRowRoundTrips(actual, expected) }
    }

    it("round-trips detail KV strings with semicolons exactly") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val detail = "refresh_type=INCR_SP;adaptive_recompute=false;sql_bytes=1234"
      val in     = row("view_detail_12345", "default.view_detail", 1700000020000L, 0, "compile", 42L, detail)
      RefreshProfileCatalog.record(spark, Seq(in))

      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 1
      out.head.detail shouldBe detail
      assertRowRoundTrips(out.head, in)
    }

    it("round-trips an empty detail string as empty, not null") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val in = row("view_empty_12345", "default.view_empty", 1700000030000L, 0, "stmt", 9L, "")
      RefreshProfileCatalog.record(spark, Seq(in))

      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 1
      out.head.detail shouldBe ""
      out.head.detail should not be null
      assertRowRoundTrips(out.head, in)
    }

    it("round-trips a long 4096-character detail string") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val detail = "x" * 4096
      val in     = row("view_long_12345", "default.view_long", 1700000040000L, 0, "stmt", 99L, detail)
      RefreshProfileCatalog.record(spark, Seq(in))

      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 1
      out.head.detail.length shouldBe 4096
      out.head.detail shouldBe detail
      assertRowRoundTrips(out.head, in)
    }

    it("round-trips a negative durationMs sentinel without corrupting the sign bit") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val in = row("view_negative_12345", "default.view_negative", 1700000050000L, 0, "stmt", -1L, "sentinel")
      RefreshProfileCatalog.record(spark, Seq(in))

      val out = RefreshProfileCatalog.scanAll(spark)
      out should have size 1
      out.head.durationMs shouldBe -1L
      assertRowRoundTrips(out.head, in)
    }

    it("round-trips step orders greater than 100 without truncation") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val rows = Seq(
        row("view_step_12345", "default.view_step", 1700000060000L, 0, "step_0", 1L, "order=0"),
        row("view_step_12345", "default.view_step", 1700000060000L, 1000, "step_1000", 2L, "order=1000"),
        row(
          "view_step_12345",
          "default.view_step",
          1700000060000L,
          Int.MaxValue,
          "step_int_max",
          3L,
          "order=int_max"
        )
      )

      RefreshProfileCatalog.record(spark, rows)

      val out = RefreshProfileCatalog.scanAll(spark)
      out.map(_.stepOrder) shouldBe Seq(0, 1000, Int.MaxValue)
      out.zip(rows).foreach { case (actual, expected) => assertRowRoundTrips(actual, expected) }
    }
  }

  describe("RefreshProfileCatalog retention") {
    val day = 86400000L

    def evidence(refreshId: String, view: String, epochMs: Long): RefreshProfileRow =
      row(refreshId, view, epochMs, 9, RefreshProfileCatalog.EvidenceStep, 0L, s"""{"view":"$view"}""")

    def withRetention[A](value: String)(body: => A): A = {
      spark.conf.set(FeatureGate.ProfileRetentionKey, value)
      RefreshProfileCatalog.resetExpiryForTesting()
      try body
      finally spark.conf.set(FeatureGate.ProfileRetentionKey, "0")
    }

    // Writes `rows` as an engine before views' latest evidence did: into the profile family only.
    def writeLegacy(rows: Seq[RefreshProfileRow]): OpenIvmRocksDB = {
      val db = OpenIvmRocksDBRegistry.getOrOpen(
        spark,
        RefreshProfileCatalog.dbPath(spark),
        RefreshProfileCatalog.ColumnFamilies
      )
      db.appendUnsynced(
        RefreshProfileCatalog.CfName,
        rows.map { r =>
          RocksDBCodec.compositeKey(
            Seq(
              RocksDBCodec.encodeLongBE(r.profileTimestamp.getTime * 1000L),
              RocksDBCodec.utf8(r.refreshId),
              RocksDBCodec.encodeLongBE(r.stepOrder.toLong)
            )
          ) -> RocksDBCodec.compositeKey(
            Seq(
              RocksDBCodec.utf8(r.viewName),
              RocksDBCodec.utf8(r.stepName),
              RocksDBCodec.encodeLongBE(r.durationMs),
              RocksDBCodec.utf8(r.detail)
            )
          )
        }
      )
      db
    }

    it("drops rows older than the retention on a later write, but keeps each view's latest evidence") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val now        = System.currentTimeMillis()
      val idleLatest = evidence("idle_latest", "default.idle", now - 2 * day)
      val busy       = evidence("busy_new", "default.busy", now - 3600000L)
      val busyStep   = row("busy_new", "default.busy", now - 3600000L, 0, "compile", 5L, "")
      RefreshProfileCatalog.record(
        spark,
        Seq(
          evidence("idle_old", "default.idle", now - 3 * day),
          idleLatest,
          evidence("busy_old", "default.busy", now - 3 * day),
          row("busy_old", "default.busy", now - 3 * day, 0, "compile", 5L, "")
        )
      )
      RefreshProfileCatalog.record(spark, Seq(busy, busyStep))

      val tail = row("busy_tail", "default.busy", now, 0, "compile", 1L, "")
      withRetention("1d")(RefreshProfileCatalog.record(spark, Seq(tail)))

      val out = RefreshProfileCatalog.scanAll(spark)
      out.map(r => r.refreshId -> r.stepName) shouldBe Seq(
        "idle_latest" -> RefreshProfileCatalog.EvidenceStep,
        "busy_new"    -> "compile",
        "busy_new"    -> RefreshProfileCatalog.EvidenceStep,
        "busy_tail"   -> "compile"
      )
      out.zip(Seq(idleLatest, busyStep, busy, tail)).foreach { case (actual, expected) =>
        assertRowRoundTrips(actual, expected)
      }
      RefreshProfileCatalog.evidence(spark, "default.idle").map(_.refreshId) shouldBe Seq("idle_latest")
      RefreshProfileCatalog.evidence(spark, "default.busy").map(_.refreshId) shouldBe Seq("busy_new")
      RefreshProfileCatalog.latestEvidence(spark, "default.busy").map(_.refreshId) shouldBe Some("busy_new")
    }

    it("keeps the evidence the latest write recorded as a view's latest, even from a clock that ran behind") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val now = System.currentTimeMillis()
      RefreshProfileCatalog.record(spark, Seq(evidence("ahead", "default.skew", now)))
      RefreshProfileCatalog.record(spark, Seq(evidence("behind", "default.skew", now - 3600000L)))

      RefreshProfileCatalog.latestEvidence(spark, "default.skew").map(_.refreshId) shouldBe Some("behind")
      RefreshProfileCatalog.evidence(spark, "default.skew").map(_.refreshId) shouldBe Seq("behind", "ahead")
    }

    it("keeps the newest evidence of each view in a store written before it, durably, before dropping rows") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val now     = System.currentTimeMillis()
      val written = evidence("legacy_new", "default.legacy", now - 2 * day)
      val db      = writeLegacy(Seq(evidence("legacy_old", "default.legacy", now - 3 * day), written))
      RefreshProfileCatalog.latestEvidence(spark, "default.legacy") shouldBe None

      val syncs = new java.util.concurrent.atomic.AtomicInteger(0)
      try {
        db.setBeforeSyncWalHookForTesting(() => syncs.incrementAndGet())
        withRetention("1d")(
          RefreshProfileCatalog.record(spark, Seq(row("later", "default.other", now, 0, "x", 1L, "")))
        )
      } finally db.setBeforeSyncWalHookForTesting(() => ())
      syncs.get() should be > 0

      OpenIvmRocksDBRegistry.close(RefreshProfileCatalog.dbPath(spark))
      assertRowRoundTrips(
        RefreshProfileCatalog.latestEvidence(spark, "default.legacy").getOrElse(fail("no latest evidence")),
        written
      )
      RefreshProfileCatalog.scanAll(spark).map(_.refreshId) shouldBe Seq("legacy_new", "later")
    }

    it("applies the byte budget with age expiry disabled, preserving even oversized and legacy latest receipts") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val idle = evidence("legacy", "default.idle", 1000L)
      val busy =
        evidence("large", "default.busy", 3000L).copy(detail = s"""{"view":"default.busy","padding":"${"x" * 2048}"}""")
      val tail = row("tail", "default.busy", 4000L, 0, "compile", 1L, "")
      writeLegacy(Seq(idle, evidence("superseded", "default.busy", 2000L)))
      spark.conf.set(FeatureGate.DiagnosticHistoryMaxBytesKey, "1k")
      try withRetention("0")(RefreshProfileCatalog.record(spark, Seq(busy, tail)))
      finally spark.conf.unset(FeatureGate.DiagnosticHistoryMaxBytesKey)
      OpenIvmRocksDBRegistry.close(RefreshProfileCatalog.dbPath(spark))
      RefreshProfileCatalog.scanAll(spark) shouldBe Seq(idle, busy, tail)
      RefreshProfileCatalog.latestEvidence(spark, "default.idle") shouldBe Some(idle)
      RefreshProfileCatalog.latestEvidence(spark, "default.busy") shouldBe Some(busy)
    }

    it("forgets a dropped view's latest evidence and leaves its profile rows to the retention") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val now      = System.currentTimeMillis()
      val recorded = evidence("gone_1", "default.gone", now - 2 * day)
      RefreshProfileCatalog.record(spark, Seq(recorded))
      RefreshProfileCatalog.latestEvidence(spark, "default.gone").map(_.refreshId) shouldBe Some("gone_1")

      RefreshProfileCatalog.forgetView(spark, "default.gone")

      RefreshProfileCatalog.latestEvidence(spark, "default.gone") shouldBe None
      RefreshProfileCatalog.evidence(spark, "default.gone").map(_.refreshId) shouldBe Seq("gone_1")

      // The first write that drops rows indexes the store's earlier evidence, which must not bring the view back.
      withRetention("1d")(RefreshProfileCatalog.record(spark, Seq(evidence("fresh_1", "default.fresh", now))))
      RefreshProfileCatalog.evidence(spark, "default.gone") shouldBe empty
      RefreshProfileCatalog.scanAll(spark).map(_.refreshId) shouldBe Seq("fresh_1")
    }

    it("forgets a view dropped first in a store written before it, and keeps the newest evidence of the others") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)
      val now  = System.currentTimeMillis()
      val kept = evidence("kept_1", "default.kept", now - 2 * day)
      writeLegacy(Seq(evidence("dropped_1", "default.dropped", now - 2 * day), kept))

      RefreshProfileCatalog.forgetView(spark, "default.dropped")
      withRetention("1d")(
        RefreshProfileCatalog.record(spark, Seq(row("later", "default.other", now, 0, "x", 1L, "")))
      )

      RefreshProfileCatalog.evidence(spark, "default.dropped") shouldBe empty
      assertRowRoundTrips(
        RefreshProfileCatalog.latestEvidence(spark, "default.kept").getOrElse(fail("no latest evidence")),
        kept
      )
      RefreshProfileCatalog.scanAll(spark).map(_.refreshId) shouldBe Seq("kept_1", "later")
    }
  }

  describe("RefreshProfileCatalog.removeAll") {
    it("wipes all rows") {
      RefreshProfileCatalog.ensureTables(spark)
      RefreshProfileCatalog.removeAll(spark)

      val rows = (0 until 10).map { i =>
        val refreshId = if (i < 5) "view_wipe_a_12345" else "view_wipe_b_12345"
        row(refreshId, s"default.view_wipe_${i % 2}", 1700000070000L + i, i % 5, "stmt", i.toLong, s"i=$i")
      }
      RefreshProfileCatalog.record(spark, rows)
      RefreshProfileCatalog.scanAll(spark) should have size 10

      RefreshProfileCatalog.removeAll(spark)

      RefreshProfileCatalog.scanAll(spark) shouldBe Seq.empty
    }
  }
}
