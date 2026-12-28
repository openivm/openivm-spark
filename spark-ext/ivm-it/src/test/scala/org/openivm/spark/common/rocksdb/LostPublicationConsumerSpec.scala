package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.util.UUID

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Try

/** A driver whose state publications were lost restarts from the last published state while its view targets already
  * hold the unpublished refreshes. A consumer that took in those rows before its upstream recovered them would receive
  * them again from the recovery's replay.
  *
  * @param recovery outcome of a lagging view's recovering refresh; the Delta catalog keeps the recorded versions and
  *                 recovers through the intercept witness instead of a restore, and a change-feed view whose stopped
  *                 refresh marked its final commit publishes that refresh instead of replaying it (#389)
  */
abstract class LostPublicationConsumerBase(mode: String, prefix: String, catalog: String, recovery: String)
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
      .config(FeatureGate.ChangeFeedModeKey, mode)
      .config(FeatureGate.CatalogBackendKey, catalog)
      .config(FeatureGate.StateSyncUriKey, new File(warehouse, "state-sync-remote").getAbsoluteFile.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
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
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def sql(q: String): Unit = { spark.sql(q).collect(); () }

  private def deleteDir(f: File): Unit = {
    if (f.isDirectory) Option(f.listFiles()).foreach(_.foreach(deleteDir))
    f.delete()
    ()
  }

  // The local state is gone; state sync restores the last publication.
  private def freshDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    Option(new File(warehouse, "_openivm").listFiles()).toSeq.flatten
      .filterNot(_.getName == "triggers")
      .foreach(deleteDir)
    OpenIvmStateSync.resetForTesting()
  }

  private def unpublished[A](body: => A): A = {
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("publication lost"))
    try body
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  private def create(view: String, body: String): Either[String, Unit] =
    attempt(
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$Hash') AS $body"
      )
    )

  private def refresh(view: String): Either[String, String] =
    attempt(spark.sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head())
      .map(_.getAs[String]("outcome"))

  private def attempt[A](body: => A): Either[String, A] =
    Try(body).fold(
      error => Left(Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")),
      Right(_)
    )

  private def meta(view: String) = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))

  // (recorded version, target head)
  private def versions(view: String): (Long, Long) = {
    val m = meta(view).get
    (m.lastVersion, DeltaTableVersion.requireLatest(spark, m.location))
  }

  // Rows past the recorded version. The Delta catalog records them, and only its intercept witness tells them apart.
  private def requireLagging(view: String): Unit =
    if (catalog == "rocksdb") {
      val (recorded, head) = versions(view)
      withClue(view)(head should be > recorded)
    }

  private def bag(view: String, body: String): (Long, Long) = {
    val expected = spark.sql(body)
    val actual   = spark.table(view).select(expected.columns.map(org.apache.spark.sql.functions.col).toSeq: _*)
    (actual.exceptAll(expected).count(), expected.exceptAll(actual).count())
  }

  private val parentBody = (src: String) => s"SELECT k, sum(v) AS s, count(*) AS n FROM $src GROUP BY k"
  private val childBody  = (p: String) => s"SELECT k, s FROM $p WHERE s > 0"

  private def setup(name: String): (String, String, String) = {
    val db = s"${prefix}_$name"
    sql(s"CREATE DATABASE $db")
    val src = s"$db.src"
    val cdf = if (mode == "cdf") " TBLPROPERTIES ('delta.enableChangeDataFeed'='true')" else ""
    sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA$cdf")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    val p = s"$db.p"
    val c = s"$db.c"
    create(p, parentBody(src)) shouldBe Right(())
    create(c, childBody(p)) shouldBe Right(())
    (src, p, c)
  }

  private def requireExact(src: String, p: String, c: String): Unit = {
    bag(p, parentBody(src)) shouldBe ((0L, 0L))
    bag(c, childBody(p)) shouldBe ((0L, 0L))
  }

  private def requireLost(outcome: Either[String, String]): Unit =
    withClue(outcome)(outcome.swap.exists(_.contains("publication lost")) shouldBe true)

  // A CDF consumer's dependency map refuses an unacknowledged upstream before the unpublished-refresh fence does.
  private def requireUnpublishedUpstream(outcome: Either[String, Any]): Unit =
    withClue(outcome)(
      outcome.swap.exists(error =>
        error.contains("has unpublished changes") || error.contains("does not acknowledge; refresh it before")
      ) shouldBe true
    )

  private def appendAndRefresh(src: String, p: String, c: String): Unit = {
    sql(s"INSERT INTO $src VALUES (4, 40)")
    Seq(refresh(p), refresh(c)) shouldBe Seq(Right("incremental_executed"), Right("incremental_executed"))
    requireExact(src, p, c)
  }

  it("keeps a consumer off unpublished upstream rows until the upstream recovers them") {
    val (src, p, c) = setup("child_first")
    unpublished {
      sql(s"INSERT INTO $src VALUES (1, 5), (3, 30)")
      requireLost(refresh(p))
      requireLost(refresh(c))
    }
    freshDriver()
    Seq(p, c).foreach(requireLagging)
    val lagged = versions(p)
    // The consumer may restore its own unpublished refresh before it reads its upstream.
    requireUnpublishedUpstream(refresh(c))
    versions(p) shouldBe lagged
    Seq(refresh(p), refresh(c)) shouldBe Seq(Right(recovery), Right(recovery))
    requireExact(src, p, c)
    refresh(c) shouldBe Right("no_pending_deltas")
    appendAndRefresh(src, p, c)
  }

  it("refuses to create a consumer over unpublished upstream rows until the upstream recovers them") {
    val (src, p, c) = setup("recreate")
    unpublished {
      sql(s"INSERT INTO $src VALUES (1, 5), (3, 30)")
      requireLost(refresh(p))
    }
    freshDriver()
    sql(s"DROP MATERIALIZED VIEW $c")
    requireLagging(p)
    val lagged = versions(p)
    requireUnpublishedUpstream(create(c, childBody(p)))
    meta(c) shouldBe None
    spark.catalog.tableExists(c) shouldBe false
    versions(p) shouldBe lagged
    refresh(p) shouldBe Right(recovery)
    create(c, childBody(p)) shouldBe Right(())
    refresh(c) shouldBe Right("no_pending_deltas")
    requireExact(src, p, c)
    appendAndRefresh(src, p, c)
  }

  it("leaves published views to an ordinary restart") {
    val (src, p, c) = setup("published")
    sql(s"INSERT INTO $src VALUES (1, 5), (3, 30)")
    Seq(refresh(p), refresh(c)) shouldBe Seq(Right("incremental_executed"), Right("incremental_executed"))
    freshDriver()
    Seq(refresh(c), refresh(p), refresh(c)) shouldBe Seq.fill(3)(Right("no_pending_deltas"))
    requireExact(src, p, c)
    appendAndRefresh(src, p, c)
  }
}

class LostPublicationInterceptConsumerSpec
    extends LostPublicationConsumerBase("intercept", "lpi", "rocksdb", "incremental_executed")
class LostPublicationCdfConsumerSpec extends LostPublicationConsumerBase("cdf", "lpc", "rocksdb", "no_pending_deltas")
class LostPublicationWitnessConsumerSpec
    extends LostPublicationConsumerBase("intercept", "lpw", "delta", "full_refresh_executed")
