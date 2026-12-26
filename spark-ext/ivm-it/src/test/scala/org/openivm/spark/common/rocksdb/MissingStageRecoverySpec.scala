package org.openivm.spark.common.rocksdb

import java.io.File
import java.sql.Timestamp
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  FeatureGate,
  MvCatalog,
  OpenIvmStatePaths,
  StagingCatalog,
  StagingDelta
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Try

/** A parent refresh fails after recording the view delta its consumers read, and pending records lose their staged
  * data, as earlier releases left them by deleting a failed refresh's view delta but keeping its record. A consumer
  * never reads a record without its data and never drops its rows.
  *
  * @param retry outcome of the parent refresh after the failure; the RocksDB catalog publishes the stopped refresh,
  *              which marked its final write, without writing again (#389), and the Delta catalog recovers through
  *              the intercept witness instead of a restore
  */
abstract class MissingStageBase(prefix: String, catalog: String, retry: String)
    extends AnyFunSpec
    with Matchers
    with BeforeAndAfterAll {

  private val Hash                = "0123456789abcdef0123456789abcdef"
  private val warehouse           = new File(s"target/test-warehouse-$prefix-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(prefix)
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "intercept")
      .config(FeatureGate.CatalogBackendKey, catalog)
      .config(FeatureGate.StateSyncUriKey, new File(warehouse, "state-sync-remote").getAbsoluteFile.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.GcEnabledKey, "true")
      .config("spark.openivm.delta.autoCompact", "false")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    CdfWatermarkCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def sql(q: String): Unit = { spark.sql(q).collect(); () }

  private def attempt[A](body: => A): Either[String, A] =
    Try(body).fold(
      error => Left(Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")),
      Right(_)
    )

  private def create(view: String, body: String, policy: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$Hash') " +
        s"$policy AS $body"
    )

  // (outcome, reason)
  private def refresh(view: String): Either[String, (String, String)] =
    attempt(spark.sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head())
      .map(row => (row.getAs[String]("outcome"), Option(row.getAs[String]("reason")).getOrElse("")))

  private def outcome(view: String): Either[String, String] = refresh(view).map(_._1)

  private def recorded(view: String): Long =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.lastVersion

  private def staged(location: String): Boolean = {
    val log = new Path(location, "_delta_log")
    log.getFileSystem(spark.sessionState.newHadoopConf()).exists(log)
  }

  private def deleteStage(location: String): Unit = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
    ()
  }

  // Every record pending under the keys the consumers read the parent by, whoever consumed it.
  private def pending(keys: Seq[String]): Seq[StagingDelta] =
    StagingCatalog.collectFor(spark, s"${prefix}_observer", keys)

  private def exact(db: String, view: String): (Long, Long) = {
    val expected = spark.sql(s"SELECT id, amt FROM $db.orders")
    val actual   = spark.table(s"$db.$view").select("id", "amt")
    (actual.exceptAll(expected).count(), expected.exceptAll(actual).count())
  }

  private def requireExact(db: String): Unit =
    Seq("p", "c1", "c2").foreach(view => withClue(view)(exact(db, view) shouldBe ((0L, 0L))))

  private def setup(name: String, childPolicy: String = ""): (String, Seq[String]) = {
    val db = s"${prefix}_$name"
    sql(s"CREATE DATABASE $db")
    sql(s"USE $db")
    sql("CREATE TABLE orders (id INT, amt INT) USING DELTA")
    sql("INSERT INTO orders VALUES (1, 10)")
    create("p", "SELECT id, amt FROM orders")
    create("c1", "SELECT id, amt FROM p", childPolicy)
    create("c2", s"SELECT id, amt FROM $db.p")
    val keys = Seq("c1", "c2").flatMap { child =>
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"$db.$child")).get.sourceTables
    }.distinct
    requireExact(db)
    (db, keys)
  }

  private def appendAndRefresh(db: String, rows: String): Unit = {
    sql(s"INSERT INTO $db.orders VALUES $rows")
    Seq("p", "c1", "c2").map(view => outcome(s"$db.$view")) shouldBe Seq.fill(3)(Right("incremental_executed"))
    requireExact(db)
    Seq("c1", "c2").map(view => outcome(s"$db.$view")) shouldBe Seq.fill(2)(Right("no_pending_deltas"))
  }

  // The parent's next view-delta record fails after RocksDB made it durable, as a storage error in the commit tail.
  private def failNextRecord[A](keys: Seq[String])(body: => A): (A, Int) = {
    val armed = new AtomicBoolean(true)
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
      val result = body
      (result, fired.get())
    } finally dbs.foreach(_.setAfterManifestHookForTesting(() => ()))
  }

  private def requireMissingStageRecompute(db: String, view: String): Unit =
    refresh(s"$db.$view") shouldBe Right(("full_refresh_executed", "missing_staged_changes"))

  it("withdraws the records of a parent refresh that fails after recording them") {
    val (db, keys) = setup("failed")
    sql(s"INSERT INTO $db.orders VALUES (2, 20)")
    val (failed, fired) = failNextRecord(keys)(outcome(s"$db.p"))
    fired shouldBe 1
    withClue(failed)(failed.swap.exists(_.contains("simulated storage failure")) shouldBe true)
    pending(keys) shouldBe empty
    val child = outcome(s"$db.c1")
    // The upstream acknowledgement check runs before the unpublished-changes check; either refusal is correct.
    withClue(child)(
      child.swap.exists(e => e.contains("does not acknowledge") || e.contains("has unpublished changes")) shouldBe true
    )
    outcome(s"$db.p") shouldBe Right(retry)
    Seq("c1", "c2").map(view => outcome(s"$db.$view")) shouldBe Seq.fill(2)(Right("incremental_executed"))
    requireExact(db)
    pending(keys).filterNot(d => staged(d.stagingPath)) shouldBe empty
    appendAndRefresh(db, "(3, 30)")
  }

  it("recomputes consumers past a record an earlier release left without its data") {
    val (db, keys) = setup("legacy")
    sql(s"INSERT INTO $db.orders VALUES (2, 20)")
    outcome(s"$db.p") shouldBe Right("incremental_executed")
    val gone = new File(warehouse, s"_ivm/view_deltas/${db}_p/${UUID.randomUUID()}").toURI.toString
    keys.foreach { key =>
      StagingCatalog.record(
        spark,
        StagingDelta(key, StagingDelta.OpTypes.MvViewDelta, gone, new Timestamp(System.currentTimeMillis()), Nil)
      )
    }
    Seq("c1", "c2").foreach(requireMissingStageRecompute(db, _))
    requireExact(db)
    appendAndRefresh(db, "(3, 30)")
  }

  it("never drops the rows of a pending record whose data is gone") {
    val (db, keys) = setup("lost")
    sql(s"INSERT INTO $db.orders VALUES (2, 20), (3, 30)")
    outcome(s"$db.p") shouldBe Right("incremental_executed")
    val locations = pending(keys).map(_.stagingPath).distinct
    locations should have size 1
    deleteStage(locations.head)
    Seq("c1", "c2").foreach(requireMissingStageRecompute(db, _))
    requireExact(db)
    appendAndRefresh(db, "(4, 40)")
  }

  it("refuses an INCREMENTAL STRICT consumer past a record without data until it is rebuilt") {
    val (db, keys) = setup("strict", "REFRESH POLICY INCREMENTAL STRICT")
    sql(s"INSERT INTO $db.orders VALUES (2, 20)")
    outcome(s"$db.p") shouldBe Right("incremental_executed")
    val locations = pending(keys).map(_.stagingPath).distinct
    locations should have size 1
    deleteStage(locations.head)
    val before = (recorded(s"$db.c1"), spark.table(s"$db.c1").count())
    Seq.fill(2)(outcome(s"$db.c1")).foreach { refused =>
      withClue(refused) {
        refused.swap.exists(message =>
          message.contains("missing_staged_changes") && message.contains(locations.head) &&
            message.contains("SET REFRESH POLICY FULL")
        ) shouldBe true
      }
    }
    (recorded(s"$db.c1"), spark.table(s"$db.c1").count()) shouldBe before
    pending(keys).map(_.stagingPath) should contain(locations.head)
    sql(s"ALTER MATERIALIZED VIEW $db.c1 SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $db.c1 SET REFRESH POLICY INCREMENTAL STRICT")
    requireMissingStageRecompute(db, "c2")
    requireExact(db)
    appendAndRefresh(db, "(3, 30)")
  }

  it("keeps every consumer incremental without a failure") {
    val (db, _) = setup("control")
    appendAndRefresh(db, "(2, 20)")
  }
}

class MissingStageRecoverySpec     extends MissingStageBase("msr", "rocksdb", "no_pending_deltas")
class MissingStageDeltaCatalogSpec extends MissingStageBase("msd", "delta", "full_refresh_executed")
