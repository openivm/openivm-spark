package org.openivm.spark.commands

import io.delta.storage.HDFSLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{FeatureGate, MvCatalog, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

/** The Delta log store of the suites below: records each listing of a table's log, and whether the listing thread
  * held the watched lifecycle guard, and makes the listings of chosen tables slow, as an object store makes them.
  */
class DropScanLogStore(conf: Configuration) extends HDFSLogStore(conf) {
  override def listFrom(path: Path, hadoopConf: Configuration): java.util.Iterator[FileStatus] = {
    DropScanLogStore.listed(path.getParent.getParent.toUri.getPath)
    super.listFrom(path, hadoopConf)
  }
}

object DropScanLogStore {
  final case class Listing(table: String, guarded: Boolean)

  @volatile var guard: () => Boolean    = () => false
  @volatile var slow: String => Boolean = (_: String) => false
  @volatile var delayMillis: Long       = 0L
  private val listings                  = new ConcurrentLinkedQueue[Listing]()

  def listed(table: String): Unit = {
    listings.add(Listing(table, guard()))
    if (slow(table)) Thread.sleep(delayMillis)
  }

  def reset(): Unit = {
    listings.clear()
    guard = () => false
    slow = (_: String) => false
    delayMillis = 0L
  }

  def all: Seq[Listing] = listings.toArray(Array.empty[Listing]).toSeq
}

/** DROP MATERIALIZED VIEW finds the views to drop with it from OpenIVM's records of what each view read. It reads the
  * Delta logs of the views it drops and of the relations their readers name, never that of every source of every view
  * in the lakehouse, and none it does not drop while it holds the cascade's lifecycle guards. Planning does not spend
  * the time it may wait for those guards, and concurrent DROPs of views that one view reads all complete.
  */
abstract class DropDependentScanScenarios extends IvmParitySpecBase("drop-dependent-scan") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map("spark.delta.logStore.file.impl" -> classOf[DropScanLogStore].getName)

  override protected def sparkMaster: String = "local[2]"

  private val unrelated = s"dds_${modeLabel}_unrelated"

  private def body(src: String): String = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $src GROUP BY k"

  private def source(table: String): Unit = {
    sql(s"CREATE TABLE $table (k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES ('a', 1), ('a', 2), ('b', 3)")
  }

  private def location(view: String): String =
    new Path(
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    ).toUri.getPath

  private def guarded(view: String): () => Boolean = {
    val row = MvCatalog.lookup(spark, TableIdentifier(view)).get.name
    val identity =
      StreamingDependencyCatalog.materializedIdentity(row.database.fold(row.table)(db => s"$db.${row.table}"))
    () => RefreshMutex.heldByCurrentThread(identity)
  }

  private def gone(views: String*): Unit = views.foreach { view =>
    spark.catalog.tableExists(view) shouldBe false
    MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))) shouldBe empty
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Views of another project in the same lakehouse, which no DROP below reaches.
    sql(s"CREATE DATABASE $unrelated")
    (1 to 6).foreach { index =>
      source(s"$unrelated.src_$index")
      sql(s"CREATE MATERIALIZED VIEW $unrelated.mv_$index AS ${body(s"$unrelated.src_$index")}")
    }
    sql(
      s"CREATE MATERIALIZED VIEW $unrelated.mv_both AS SELECT k, s FROM $unrelated.mv_1 UNION ALL " +
        s"SELECT k, s FROM $unrelated.mv_2"
    )
  }

  override def afterAll(): Unit =
    try DropScanLogStore.reset()
    finally super.afterAll()

  private def unrelatedIntact(): Unit = {
    (1 to 6).foreach(index => assertMvCorrect(s"$unrelated.mv_$index", body(s"$unrelated.src_$index")))
    assertMvCorrect(
      s"$unrelated.mv_both",
      s"SELECT k, s FROM (${body(s"$unrelated.src_1")}) UNION ALL SELECT k, s FROM (${body(s"$unrelated.src_2")})"
    )
  }

  it("drops a view and its reader without reading the Delta log of any unrelated table") {
    source("dds_base")
    sql(s"CREATE MATERIALIZED VIEW dds_parent AS ${body("dds_base")}")
    sql("CREATE MATERIALIZED VIEW dds_reader AS SELECT k, s FROM dds_parent WHERE s > 1")
    val dropped = Set(location("dds_parent"), location("dds_reader"))
    DropScanLogStore.reset()
    DropScanLogStore.guard = guarded("dds_reader")
    try {
      sql("DROP MATERIALIZED VIEW dds_parent CASCADE").collect().map(_.getString(0)).toSeq shouldBe
        Seq("spark_catalog.default.dds_reader")
      val listings = DropScanLogStore.all
      val foreign  = listings.filter(_.table.contains(unrelated))
      withClue(
        s"${foreign.size} of ${listings.size} listings read unrelated logs: ${foreign.distinct.mkString(", ")}"
      ) {
        foreign shouldBe empty
      }
      val held = listings.filter(_.guarded).map(_.table).filterNot(dropped).filter(_.contains("dds_"))
      withClue(s"Listings under the cascade's guard: ${listings.filter(_.guarded).mkString(", ")}")(held shouldBe empty)
    } finally DropScanLogStore.reset()
    gone("dds_parent", "dds_reader")
    unrelatedIntact()
  }

  it("waits the whole lock budget after a slow plan, not what the plan left of it") {
    source("dds_slow_base")
    sql(s"CREATE MATERIALIZED VIEW dds_slow AS ${body("dds_slow_base")}")
    sql("CREATE MATERIALIZED VIEW dds_slow_reader AS SELECT k, s FROM dds_slow")
    val slow = location("dds_slow")
    spark.conf.set(FeatureGate.StreamingLifecycleAdmissionTimeoutKey, "1s")
    DropScanLogStore.slow = _ == slow
    DropScanLogStore.delayMillis = 1500L
    try
      sql("DROP MATERIALIZED VIEW dds_slow CASCADE").collect().map(_.getString(0)).toSeq shouldBe Seq(
        "spark_catalog.default.dds_slow_reader"
      )
    finally {
      DropScanLogStore.reset()
      spark.conf.unset(FeatureGate.StreamingLifecycleAdmissionTimeoutKey)
    }
    gone("dds_slow", "dds_slow_reader")
    unrelatedIntact()
  }

  it("completes concurrent DROPs of the views that one view reads, which only one of them drops") {
    Seq("dds_left", "dds_right").foreach { view =>
      source(s"${view}_base")
      sql(s"CREATE MATERIALIZED VIEW $view AS ${body(s"${view}_base")}")
    }
    sql("CREATE MATERIALIZED VIEW dds_shared AS SELECT k, s FROM dds_left UNION ALL SELECT k, s FROM dds_right")
    val parents = Set(location("dds_left"), location("dds_right"))
    // Slow parent logs keep both DROPs planning while neither holds the shared view's guard.
    DropScanLogStore.slow = parents
    DropScanLogStore.delayMillis = 400L
    val start = new CountDownLatch(1)
    val results =
      Seq("dds_left", "dds_right").map(view => view -> new AtomicReference[Either[Throwable, Seq[String]]]())
    val threads = results.map { case (view, result) =>
      val session = SparkSessionAccess.cloneSession(spark)
      val thread = new Thread(
        () =>
          result.set(
            try {
              start.await()
              Right(session.sql(s"DROP MATERIALIZED VIEW $view CASCADE").collect().map(_.getString(0)).toSeq)
            } catch { case error: Throwable => Left(error) }
          ),
        s"dds-drop-$view"
      )
      thread.start()
      thread
    }
    try {
      start.countDown()
      threads.foreach(_.join(TimeUnit.MINUTES.toMillis(5)))
      threads.exists(_.isAlive) shouldBe false
      val outcomes = results.map { case (view, result) => view -> result.get() }
      withClue(outcomes.mkString("\n")) {
        outcomes.collect { case (_, Left(error)) => error } shouldBe empty
        outcomes.flatMap(_._2.toOption.toSeq.flatten) shouldBe Seq("spark_catalog.default.dds_shared")
      }
    } finally DropScanLogStore.reset()
    gone("dds_left", "dds_right", "dds_shared")
    unrelatedIntact()
  }
}

class DropDependentScanSpec    extends DropDependentScanScenarios with InterceptMode
class DropDependentScanCdfSpec extends DropDependentScanScenarios with CdfMode
