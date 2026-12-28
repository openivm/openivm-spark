package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.io.{File, IOException}
import java.util.UUID

/** The first publication to a new state-sync root stops after its archive and completion record
  * are written, before the commit rename. Each fresh driver is emulated in process: RocksDB
  * handles closed, local `_openivm` deleted, state sync reset, Spark session and catalog kept.
  */
abstract class FirstPublicationProbeBase(slug: String, async: Boolean, publishFirst: Boolean)
    extends AnyFunSpec
    with Matchers
    with BeforeAndAfterAll {

  private val warehouseDir = {
    val d = new File(s"target/test-warehouse-fpw-$slug-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }
  private val remote              = new File(warehouseDir, "state-sync-remote")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName(s"fpw-$slug")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StateSyncUriKey, remote.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, async.toString)
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    CdfWatermarkCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def sql(q: String): DataFrame = spark.sql(q)

  private def deleteDir(f: File): Unit = {
    if (f.isDirectory) Option(f.listFiles()).foreach(_.foreach(deleteDir))
    f.delete()
    ()
  }

  private def waitIdle(): Unit =
    if (async) eventually(timeout(Span(60, Seconds))) { OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true }

  private def freshDriver(): Unit = {
    waitIdle()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  private def registered: Set[String] = MvCatalog.list(spark).map(_.name.table).toSet

  private def assertMvCorrect(mv: String, expectedSql: String): Unit = {
    val actual   = spark.table(mv)
    val expected = sql(expectedSql)
    actual.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(actual).count() shouldBe 0
  }

  private val interruptedBody =
    if (publishFirst) "SELECT id, amt FROM fpw_src" else "SELECT id, sum(amt) AS s FROM fpw_src GROUP BY id"

  describe(s"first publication interrupted (async=$async, earlier committed generation=$publishFirst)") {
    it("lets two successive fresh drivers use OpenIVM state") {
      sql("CREATE TABLE fpw_src (id INT, amt INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql("INSERT INTO fpw_src VALUES (1, 10), (2, 20)")
      if (publishFirst) {
        sql("CREATE MATERIALIZED VIEW fpw_ctrl AS SELECT id, amt FROM fpw_src").collect()
        waitIdle()
      }
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
        throw new IOException("publication interrupted before the commit rename")
      )
      // One asynchronous pass fails and parks its request; discarding it models a driver lost before any retry or
      // session-end drain could publish it.
      if (async) spark.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
      try {
        val create = () => sql(s"CREATE MATERIALIZED VIEW fpw_mv AS $interruptedBody").collect()
        if (async) create() else intercept[Exception](create())
        waitIdle()
        if (async) OpenIvmStateSync.pendingPublicationCountForTesting should be > 0
      } finally {
        if (async) OpenIvmStateSync.discardPendingPublicationsForTesting()
        OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
        spark.conf.unset(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey)
      }

      freshDriver()
      sql("CREATE MATERIALIZED VIEW fpw_new AS SELECT id FROM fpw_src").collect()
      sql("INSERT INTO fpw_src VALUES (1, 5)")
      if (publishFirst) {
        // An earlier commit exists, so the uploaded generation is not adopted.
        registered shouldBe Set("fpw_ctrl", "fpw_new")
        sql("REFRESH MATERIALIZED VIEW fpw_ctrl").collect()
        assertMvCorrect("fpw_ctrl", "SELECT id, amt FROM fpw_src")
      } else {
        registered shouldBe Set("fpw_mv", "fpw_new")
        sql("REFRESH MATERIALIZED VIEW fpw_mv").collect()
        assertMvCorrect("fpw_mv", interruptedBody)
        sql("DROP MATERIALIZED VIEW IF EXISTS fpw_mv").collect()
        registered shouldBe Set("fpw_new")
      }

      freshDriver()
      sql("CREATE MATERIALIZED VIEW fpw_new2 AS SELECT id FROM fpw_src").collect()
      registered should contain allOf ("fpw_new", "fpw_new2")
      if (publishFirst) {
        sql("REFRESH MATERIALIZED VIEW fpw_ctrl").collect()
        assertMvCorrect("fpw_ctrl", "SELECT id, amt FROM fpw_src")
      } else registered should not contain "fpw_mv"
    }
  }
}

class FirstPublicationSyncProbeSpec extends FirstPublicationProbeBase("sync", async = false, publishFirst = false)

class FirstPublicationAsyncProbeSpec extends FirstPublicationProbeBase("async", async = true, publishFirst = false)

class FirstPublicationControlProbeSpec extends FirstPublicationProbeBase("control", async = false, publishFirst = true)
