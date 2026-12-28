package org.openivm.spark.common.rocksdb

import java.io.File
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmStatePaths, StagingCatalog, StagingDelta}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Try

/** A parent refresh fails right after its view-delta record is durable, under asynchronous state sync, a Hive
  * metastore and plain REFRESH. Its consumers never read a deleted stage and stay exact.
  */
class DanglingViewDeltaSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val warehouse           = new File(s"target/test-warehouse-dvd-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    val root = warehouse.getAbsoluteFile
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("dvd")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", new File(root, "warehouse").toString)
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.delta.autoCompact", "false")
      .config(FeatureGate.ChangeFeedModeKey, "intercept")
      .config(FeatureGate.CatalogBackendKey, "rocksdb")
      .config(FeatureGate.StatePathKey, new File(root, "state").toString)
      .config(FeatureGate.StateSyncUriKey, new File(root, "remote").toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "true")
      .config(FeatureGate.GcEnabledKey, "true")
      .getOrCreate()
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def sql(q: String): Unit = { spark.sql(q).collect(); () }

  private def refresh(view: String): Try[Unit] = Try(sql(s"REFRESH MATERIALIZED VIEW $view"))

  private def requireRefreshed(view: String): Unit = {
    val refreshed = refresh(view)
    withClue(refreshed)(refreshed.isSuccess shouldBe true)
  }

  private def staged(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  // Every record pending under the keys the consumers read the parent by, whoever consumed it.
  private def pending(keys: Seq[String]): Seq[StagingDelta] =
    keys.flatMap(key => StagingCatalog.collectFor(spark, "dvd_observer", Seq(key)))

  private def requireExact(db: String): Unit =
    Seq("p", "c1", "c2").foreach { view =>
      val expected = spark.sql(s"SELECT id, amt FROM $db.orders")
      val actual   = spark.table(s"$db.$view")
      withClue(view)((actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L)))
    }

  private def setup(db: String): Seq[String] = {
    sql(s"CREATE DATABASE $db")
    sql(s"USE $db")
    sql("CREATE TABLE orders (id INT, amt INT) USING DELTA")
    sql("CREATE MATERIALIZED VIEW p AS SELECT id, amt FROM orders")
    sql("CREATE MATERIALIZED VIEW c1 AS SELECT id, amt FROM p")
    sql(s"CREATE MATERIALIZED VIEW c2 AS SELECT id, amt FROM $db.p")
    val keys = Seq("c1", "c2").flatMap { child =>
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"$db.$child")).get.sourceTables
    }.distinct
    sql("INSERT INTO orders VALUES (1, 10)")
    Seq("p", "c1", "c2").foreach(requireRefreshed)
    requireExact(db)
    keys
  }

  it("keeps every consumer exact without a failure") {
    setup("dvd_control")
    sql("INSERT INTO orders VALUES (2, 20)")
    Seq("p", "c1", "c2").foreach(requireRefreshed)
    requireExact("dvd_control")
  }

  it("never leaves a consumer a pending record whose data a failed parent refresh deleted") {
    val db    = "dvd_failed"
    val keys  = setup(db)
    val armed = new AtomicBoolean(false)
    val fired = new AtomicInteger(0)
    val dbs = keys.map { key =>
      OpenIvmRocksDBRegistry.getOrOpen(
        spark,
        OpenIvmStatePaths.baseTableDbPath(spark, key),
        OpenIvmStatePaths.BaseTableColumnFamilies
      )
    }
    dbs.foreach(_.setAfterManifestHookForTesting { () =>
      val stack = Thread.currentThread().getStackTrace
      val record =
        stack.exists(f => f.getClassName.contains("StagingCatalog") && f.getMethodName == "record") &&
          stack.exists(_.getClassName.contains("RefreshMaterializedViewCommand"))
      if (record && armed.compareAndSet(true, false)) {
        fired.incrementAndGet()
        throw new org.rocksdb.RocksDBException("IO error: simulated storage failure after commit")
      }
    })
    try {
      sql("INSERT INTO orders VALUES (2, 20)")
      armed.set(true)
      refresh("p").isFailure shouldBe true
      fired.get() shouldBe 1
      pending(keys).filterNot(stage => staged(stage.stagingPath)) shouldBe empty

      requireRefreshed("p")
      Seq("c1", "c1", "c2").foreach(requireRefreshed)
      sql("INSERT INTO orders VALUES (3, 30)")
      Seq("p", "c1", "c2").foreach(requireRefreshed)
      requireExact(db)
      pending(keys).filterNot(stage => staged(stage.stagingPath)) shouldBe empty
    } finally dbs.foreach(_.setAfterManifestHookForTesting(() => ()))
  }
}
