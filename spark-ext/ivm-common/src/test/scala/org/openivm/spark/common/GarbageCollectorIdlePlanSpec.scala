package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBConf, OpenIvmRocksDBRegistry, OpenIvmStateSync}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.sql.Timestamp
import java.util.UUID

/** A refresh plans no collection while nothing durable changed since a plan that left nothing to delete. */
class GarbageCollectorIdlePlanSpec extends AnyFunSpec with Matchers with BeforeAndAfterEach {
  private val dirs                = scala.collection.mutable.ArrayBuffer.empty[File]
  private var spark: SparkSession = _
  private var warehouse: File     = _

  private def newDir(prefix: String): File = {
    val dir = new File(s"target/test-gc-idle-$prefix-${UUID.randomUUID().toString.take(8)}").getAbsoluteFile
    dir.mkdirs()
    dirs += dir
    dir
  }

  private def start(extra: (String, String)*): Unit = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    warehouse = newDir("warehouse")
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-gc-idle-plan")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", warehouse.getPath)
      .config(FeatureGate.StatePathKey, newDir("state").getPath)
      .config(FeatureGate.StateSyncUriKey, newDir("remote").toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
    extra.foreach { case (key, value) => builder.config(key, value) }
    spark = builder.getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    OpenIvmGarbageCollector.setSweepClockForTesting(System.currentTimeMillis())
  }

  override def afterEach(): Unit =
    try {
      OpenIvmRocksDBRegistry.closeAll()
      if (spark != null) spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      OpenIvmStateSync.resetForTesting()
      def delete(file: File): Unit = {
        if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(delete))
        file.delete()
        ()
      }
      dirs.reverse.foreach(delete)
      dirs.clear()
    } finally super.afterEach()

  private def view(name: String, properties: Map[String, String]): Unit =
    MvCatalog.upsert(
      spark,
      MvMetadata(
        TableIdentifier(s"mv_$name", Some("default")),
        "SELECT 1",
        0,
        "SIMPLE_PROJECTION",
        0L,
        Seq(s"default.$name"),
        "",
        warehouse.getPath,
        new Timestamp(0L),
        properties
      )
    )

  /** A staging location its only consumer has consumed, whose view's metadata still names it. */
  private def referencedTombstone(name: String): File = {
    val location = new File(warehouse, s"_ivm/staging/default_$name/INSERT/kept")
    location.mkdirs() shouldBe true
    view(name, Map("kept" -> location.getAbsolutePath))
    StagingCatalog.record(
      spark,
      StagingDelta(s"default.$name", "INSERT", location.getAbsolutePath, new Timestamp(1000L), Seq.empty)
    )
    StagingCatalog.markConsumed(spark, s"default.mv_$name", Seq(location.getAbsolutePath))
    StagingCatalog.pruneFullyConsumed(spark, Map(s"default.$name" -> Seq(s"default.mv_$name")))
    StagingCatalog.pendingGarbage(spark) should contain(location.getAbsolutePath)
    location
  }

  private def scans[A](body: => A): (A, Long) = {
    val before = OpenIvmGarbageCollector.catalogScanCountForTesting
    val result = body
    result -> (OpenIvmGarbageCollector.catalogScanCountForTesting - before)
  }

  it("reads the catalog once, then not again until something durable changes, and keeps referenced garbage") {
    start()
    val kept          = referencedTombstone("gc_idle")
    val (first, read) = scans(OpenIvmGarbageCollector.prepareForRefresh(spark))
    val plan          = first.get
    plan.tombstoned should contain(kept.getAbsolutePath)
    plan.referenced should contain(kept.getAbsolutePath)
    read shouldBe 1L
    OpenIvmGarbageCollector.collect(spark, first)
    kept.exists() shouldBe true

    scans(OpenIvmGarbageCollector.prepareForRefresh(spark)) shouldBe (None -> 0L)
    scans(OpenIvmGarbageCollector.prepareForRefresh(spark)) shouldBe (None -> 0L)
    kept.exists() shouldBe true

    view("gc_idle_other", Map.empty)
    scans(OpenIvmGarbageCollector.prepareForRefresh(spark))._2 shouldBe 1L
    scans(OpenIvmGarbageCollector.prepareForRefresh(spark)) shouldBe (None -> 0L)

    // A new tombstone is a durable change of its own.
    val second        = referencedTombstone("gc_idle_second")
    val (next, again) = scans(OpenIvmGarbageCollector.prepareForRefresh(spark))
    again shouldBe 1L
    next.get.tombstoned should contain(second.getAbsolutePath)
  }

  it("plans a due orphan sweep even while nothing durable changed") {
    start()
    referencedTombstone("gc_sweep")
    OpenIvmGarbageCollector.prepareForRefresh(spark) should not be empty
    OpenIvmGarbageCollector.prepareForRefresh(spark) shouldBe None
    scans(OpenIvmGarbageCollector.prepareForRefresh(spark, nowMs = Long.MaxValue / 2))._2 shouldBe 1L
  }

  it("plans every refresh without covered acknowledgment or with several processes") {
    Seq(
      FeatureGate.StateSyncCheckpointEnabledKey -> "false",
      OpenIvmRocksDBConf.MultiProcessKey        -> "true"
    ).foreach { setting =>
      start(setting)
      referencedTombstone("gc_full")
      (1 to 3).foreach(_ => scans(OpenIvmGarbageCollector.prepareForRefresh(spark))._2 shouldBe 1L)
      afterEach()
    }
  }
}
