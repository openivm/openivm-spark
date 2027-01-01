package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/** A REFRESH ... FULL that retypes a view's table, stopped with its driver, as a new application finds it. */
private[commands] object RetypeStopRestart {
  val Hash = "6b1e3c5a7d9f2b4e6c8a0d2f4b6e8a1c"

  /** The source, the view, which a backing table holds or its own table does, and its reader of unchanged columns. The
    * source's column `a` widens to `widened`, and `wide` and `wider` need the new type.
    */
  final case class Subject(
      source: String,
      column: String,
      widened: String,
      wide: String,
      wider: String,
      view: String,
      query: String,
      reader: String,
      read: String
  )

  def subject(backing: Boolean): Subject =
    if (backing)
      Subject(
        "default.rsr_b_src",
        "DECIMAL(10,2)",
        "DECIMAL(12,2)",
        "1234567890.12",
        "9876543210.98",
        "default.rsr_b_sums",
        "SELECT g, SUM(a) AS s, AVG(a) AS m, COUNT(*) AS n FROM default.rsr_b_src GROUP BY g",
        "default.rsr_b_reader",
        "SELECT g, n FROM default.rsr_b_sums"
      )
    else
      Subject(
        "default.rsr_o_src",
        "SMALLINT",
        "INT",
        "40000",
        "50000",
        "default.rsr_o_rows",
        "SELECT id, g, a FROM default.rsr_o_src",
        "default.rsr_o_reader",
        "SELECT id, g FROM default.rsr_o_rows"
      )

  def start(
      root: Path,
      epoch: Int,
      extraExtensions: Seq[String] = Nil,
      incrementalSync: Option[Boolean] = None,
      localState: Boolean = false
  ): SparkSession = {
    val builder = SparkSession
      .builder()
      .master("local[2]")
      .appName("retype-stop-restart")
      .config(
        "spark.sql.extensions",
        (Seq("io.delta.sql.DeltaSparkSessionExtension", "org.openivm.spark.OpenIvmSparkExtensions") ++
          extraExtensions).mkString(",")
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.CatalogBackendKey, "rocksdb")
      .config(FeatureGate.StatePathKey, root.resolve(s"state-$epoch").toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .config(FeatureGate.StreamingCheckpointArchiveUriKey, root.resolve("archive").toUri.toString)
    sys.props.get("spark.sql.ansi.enabled").foreach(builder.config("spark.sql.ansi.enabled", _))
    if (localState) builder.config("spark.openivm.rocksdb.multiProcess", "true")
    else builder.config(FeatureGate.StateSyncUriKey, root.resolve("sync").toString)
    incrementalSync.foreach(builder.config(FeatureGate.StateSyncIncrementalEnabledKey, _))
    val spark = builder.getOrCreate()
    OpenIvmStateSync.maybeRestore(spark)
    MvCatalog.ensureTables(spark)
    spark
  }

  def create(spark: SparkSession, view: String, query: String, ifNotExists: Boolean = false): Unit =
    spark
      .sql(
        s"CREATE MATERIALIZED VIEW ${if (ifNotExists) "IF NOT EXISTS " else ""}$view " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$Hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      .collect()

  /** Creates `args(1)`'s view and reader, widens their source and stops the view's REFRESH ... FULL at `args(2)`. */
  def main(args: Array[String]): Unit = {
    val spark = start(Paths.get(args(0)), 0)
    val s     = subject(args(1) == "backing")
    spark
      .sql(
        s"CREATE TABLE ${s.source} (id INT, g STRING, a ${s.column}) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    spark.sql(s"INSERT INTO ${s.source} VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)").collect()
    create(spark, s.view, s.query)
    create(spark, s.reader, s.read)
    // Delta 3.2 widens no DECIMAL in place, so the source is replaced with its new type, as a reload does.
    if (s.column.startsWith("DECIMAL"))
      spark
        .table(s.source)
        .selectExpr("id", "g", s"CAST(a AS ${s.widened}) AS a")
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(s.source)
    else {
      spark.sql(s"ALTER TABLE ${s.source} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')").collect()
      spark.sql(s"ALTER TABLE ${s.source} ALTER COLUMN a TYPE ${s.widened}").collect()
    }
    spark.sql(s"INSERT INTO ${s.source} VALUES (4, 'b', ${s.wide})").collect()
    val halt    = () => Runtime.getRuntime.halt(73)
    val stopped = () => spark.sql(s"REFRESH MATERIALIZED VIEW ${s.view} FULL").collect()
    args(2) match {
      case "publication" => CommandConcurrencyInjection.withBeforeRefreshPublication(halt())(stopped())
      case step =>
        CommandConcurrencyInjection.withAfterSchemaRewrite(reached => if (reached == step) halt())(stopped())
    }
    sys.exit(0)
  }
}

abstract class StoppedDriverFixture extends AnyFunSpec with Matchers {
  protected def driverOptions: Seq[String] = Nil

  protected def stopDriver(root: Path, driver: String, args: String*): Unit = {
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    // The stopped application runs with this one's Spark settings, so both record the views' SQL settings alike.
    val settings = sys.props.toSeq.collect { case (key, value) if key.startsWith("spark.") => s"-D$key=$value" }
    val javaBin  = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val log      = root.resolve("stopped.log")
    val process = new ProcessBuilder(
      (Seq(javaBin, "-Xmx2g") ++ modules ++ settings ++ driverOptions ++ Seq(
        "-cp",
        System.getProperty("java.class.path"),
        driver,
        root.toString
      ) ++ args): _*
    ).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try
      withClue(s"driver stopped at $args, see $log: ") {
        process.waitFor(300, TimeUnit.SECONDS) shouldBe true
        process.exitValue() shouldBe 73
      }
    finally if (process.isAlive) process.destroyForcibly()
  }
}

/** A driver lost during a REFRESH ... FULL that retypes a view's table, at any step after its journal is published,
  * leaves the view's readers typed in the next application: each refuses naming the view's FULL and keeps its rows. The
  * view's next statement, dbt's CREATE IF NOT EXISTS, restores it and rebuilds it with its sources' new types (#500),
  * and its reader then follows its rows without a FULL of its own (#494).
  */
abstract class RetypeStopRestartScenarios(backing: Boolean) extends StoppedDriverFixture {
  import RetypeStopRestart._

  /** Runs the stopped application of `step` in another JVM, then this one on its published state. */
  protected def stoppedAt(step: String): Unit = {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "rsr-")
    stopDriver(root, "org.openivm.spark.commands.RetypeStopRestart", if (backing) "backing" else "own", step)
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark                       = start(root, 1)
    val s                           = subject(backing)
    def refresh(view: String): Unit = spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    def correct(view: String, query: String): Unit = withClue(s"$view after a stop at $step: ") {
      val actual   = spark.table(view)
      val expected = spark.sql(query)
      (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))
    }
    def rows(view: String) = spark.table(view).collect().map(_.toString).sorted.toList
    try
      withClue(s"stopped at $step: ") {
        val before = rows(s.reader)
        // Its reader refreshes first, as a dbt selection of only the reader does.
        val refused = intercept[AnalysisException](refresh(s.reader)).getMessage
        refused should include("MATERIALIZED_VIEW_UPSTREAM_REBUILD_INTERRUPTED")
        refused should include(s"`${s.view.stripPrefix("default.")}` FULL")
        rows(s.reader) shouldBe before
        // dbt then restates the view, which restores the stopped rebuild from its journal and, since a column it reads
        // changed type, completes it with its sources' new types, as the REFRESH ... FULL its refusal names would (#500).
        create(spark, s.view, s.query, ifNotExists = true)
        spark.table(s.view).schema.map(_.dataType) shouldBe spark.sql(s.query).schema.map(_.dataType)
        correct(s.view, s.query)
        // The restatement rebuilt it once, so its next refresh has nothing left to recompute.
        spark
          .sql(s"REFRESH MATERIALIZED VIEW ${s.view} EXPECT QUERY HASH '$Hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "no_pending_deltas"
        refresh(s.reader)
        correct(s.reader, s.read)
        spark.sql(s"INSERT INTO ${s.source} VALUES (5, 'c', ${s.wider})").collect()
        refresh(s.view)
        refresh(s.reader)
        correct(s.view, s.query)
        correct(s.reader, s.read)
      }
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}

class RetypeStopRestartBackingCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  Seq("journal", "table", "view", "publication").foreach { step =>
    it(s"keeps a backing table view's reader typed after its driver stops at $step (#494)")(stoppedAt(step))
  }
}

class RetypeStopRestartOwnCdfSpec extends RetypeStopRestartScenarios(backing = false) {
  Seq("journal", "table", "publication").foreach { step =>
    it(s"keeps an own-table view's reader typed after its driver stops at $step (#494)")(stoppedAt(step))
  }
}
