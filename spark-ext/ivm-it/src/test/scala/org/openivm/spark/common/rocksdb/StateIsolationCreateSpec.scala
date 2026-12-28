package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  OpenIvmStatePaths,
  RefreshProfileCatalog,
  RefreshSqlLogCatalog,
  RocksDbMvCatalogBackend
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** The second application of [[StateIsolationCreateSpec]], over the same warehouse and state root. It creates `views`
  * views over its own source, refreshes them until `creator-stop` appears, then creates one more, profiling and
  * logging every statement. It records every statement that failed and every store it keeps open of the first
  * application's views or of the shared refresh logs.
  */
private[rocksdb] object StateIsolationCreator {

  /** Each view `include` accepts, and each shared refresh log, whose store this JVM keeps open. */
  def held(spark: SparkSession, include: String => Boolean): Seq[String] = {
    val views = MvCatalog.list(spark).filter(meta => include(meta.name.table)).map { meta =>
      meta.name.table -> OpenIvmStatePaths.perMvDbPath(spark, RocksDbMvCatalogBackend.serializeName(meta.name))
    }
    val logs = Seq(
      "refresh_profile" -> RefreshProfileCatalog.dbPath(spark),
      "refresh_sql_log" -> RefreshSqlLogCatalog.dbPath(spark)
    )
    (views ++ logs).collect {
      case (name, store) if OpenIvmRocksDBRegistry.liveHandleForTesting(store).isDefined => name
    }
  }

  def main(args: Array[String]): Unit = {
    val Array(root, views) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("state-isolation-creator")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", root)
      .config("spark.sql.ansi.enabled", "false")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.ProfileRefreshKey, "true")
      .config(FeatureGate.QueryLogEnabledKey, "true")
      .getOrCreate()
    val failures = Seq.newBuilder[String]
    def run(statement: String): Unit =
      try { spark.sql(statement).collect(); () }
      catch { case NonFatal(error) => failures += s"$statement -> ${String.valueOf(error).replace('\n', ' ')}" }
    val query  = "SELECT id, SUM(v) AS s FROM sic_b_src GROUP BY id"
    val names  = (1 to views.toInt).map(i => s"sic_b_mv_$i")
    var rounds = 0
    try {
      run("CREATE TABLE sic_b_src (id INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      run("INSERT INTO sic_b_src VALUES (1, 10), (2, 20)")
      names.foreach(view => run(s"CREATE MATERIALIZED VIEW $view AS $query"))
      Files.write(Paths.get(root, "creator-ready"), Array.emptyByteArray)
      val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(4)
      while (!Files.exists(Paths.get(root, "creator-stop")) && System.nanoTime() < deadline) {
        rounds += 1
        run(s"INSERT INTO sic_b_src VALUES ($rounds, $rounds)")
        names.foreach(view => run(s"REFRESH MATERIALIZED VIEW $view"))
      }
      run(s"CREATE MATERIALIZED VIEW sic_b_late AS $query")
      (names :+ "sic_b_late").foreach { view =>
        val stored   = spark.table(view).select("id", "s")
        val expected = spark.sql(query)
        if (!stored.exceptAll(expected).isEmpty || !expected.exceptAll(stored).isEmpty)
          failures += s"$view differs from its query"
      }
    } finally {
      val held    = StateIsolationCreator.held(spark, !_.startsWith("sic_b_"))
      val outcome = Seq(s"rounds=$rounds", s"held=${held.mkString(",")}") ++ failures.result().map("failure=" + _)
      Files.write(Paths.get(root, "creator-outcome"), outcome.mkString("\n").getBytes(UTF_8))
      spark.stop()
    }
  }
}

/** Two applications share one warehouse and state root without `spark.openivm.rocksdb.multiProcess`, as parallel dbt
  * projects do. In CDF mode every CREATE lists all views to decide whether each input is a view's table, while each
  * application keeps its own views' stores open. Listing them must neither take nor keep the other application's.
  * Both applications profile and log every statement into the same refresh logs, which neither may keep either.
  */
class StateIsolationCreateSpec extends IvmParitySpecBase("state-isolation-create") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.ansi.enabled"       -> "false",
    FeatureGate.ProfileRefreshKey  -> "true",
    FeatureGate.QueryLogEnabledKey -> "true"
  )

  private val query = "SELECT id, SUM(v) AS s FROM sic_a_src GROUP BY id"

  private def launch(args: String*): (Process, Path) = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    // The second application runs with this JVM's module opens and Spark defaults.
    val inherited = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(flag => flag.startsWith("--add-") || flag.startsWith("-Dspark."))
    val log     = Paths.get(warehouseDir, "creator.log")
    val main    = StateIsolationCreator.getClass.getName.stripSuffix("$")
    val command = Seq(java, "-Xmx2g") ++ inherited ++ Seq("-cp", System.getProperty("java.class.path"), main) ++ args
    new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start() -> log
  }

  private def tail(log: Path): String = Files.readAllLines(log).asScala.takeRight(40).mkString("\n")

  /** The second application's views, and the shared refresh logs, whose stores this application keeps open. */
  private def held(): Seq[String] = StateIsolationCreator.held(spark, _.startsWith("sic_b_"))

  it("creates and refreshes views while another application creates and refreshes its own over the same root") {
    sql("CREATE TABLE sic_a_src (id INT, v INT) USING DELTA")
    sql("INSERT INTO sic_a_src VALUES (1, 1), (2, 2)")
    sql(s"CREATE MATERIALIZED VIEW sic_a_mv_0 AS $query")
    val (process, log) = launch(warehouseDir, "3")
    try {
      val ready = System.nanoTime() + TimeUnit.MINUTES.toNanos(4)
      while (!Files.exists(Paths.get(warehouseDir, "creator-ready")) && process.isAlive && System.nanoTime() < ready)
        Thread.sleep(200L)
      withClue(s"second application (see $log):\n${tail(log)}\n") {
        Files.exists(Paths.get(warehouseDir, "creator-ready")) shouldBe true
      }
      val others = MvCatalog.list(spark).filter(_.name.table.startsWith("sic_b_"))
      others.map(_.name.table) should contain allOf ("sic_b_mv_1", "sic_b_mv_2", "sic_b_mv_3")

      // VERIFY reads the shared refresh profile, which the other application keeps writing.
      val verified = (1 to 3).map { round =>
        sql(s"CREATE MATERIALIZED VIEW sic_a_mv_$round AS $query")
        sql(s"INSERT INTO sic_a_src VALUES ($round, $round)")
        (0 to round).foreach(i => refreshMv(s"sic_a_mv_$i"))
        held() shouldBe empty
        sql(s"VERIFY MATERIALIZED VIEW sic_a_mv_$round").head().getAs[String]("status")
      }
      // A profile write that meets another application's is dropped with a warning, never failing the command.
      verified should not contain "FAIL"
      verified should contain("PASS")
      val profiled = RefreshProfileCatalog.scanAll(spark).map(_.viewName)
      profiled.exists(_.contains("sic_a_mv_")) shouldBe true
      profiled.exists(_.contains("sic_b_mv_")) shouldBe true
      // The managed-input check CREATE makes, and the read of another view's definition STRICT makes. The second
      // application's views are not in this application's session catalog, so the backend reads them by name.
      val source = DeltaLog.forTable(spark, TableIdentifier("sic_a_src", Some("default")))
      DeltaSourcePolicy.isManaged(spark, source.dataPath.toString, source.update().metadata.id) shouldBe false
      others.foreach { meta =>
        RocksDbMvCatalogBackend.lookupPublished(spark, meta.name).map(_.querySql) shouldBe Some(meta.querySql)
      }
      held() shouldBe empty
    } finally Files.write(Paths.get(warehouseDir, "creator-stop"), Array.emptyByteArray)

    try {
      val finished = process.waitFor(300, TimeUnit.SECONDS)
      withClue(s"second application (see $log):\n${tail(log)}\n") {
        finished shouldBe true
        process.exitValue() shouldBe 0
      }
    } finally if (process.isAlive) process.destroyForcibly()
    val outcome = Files.readAllLines(Paths.get(warehouseDir, "creator-outcome"), UTF_8).asScala
    withClue(s"second application outcome:\n${outcome.mkString("\n")}\n") {
      outcome.filter(_.startsWith("failure=")) shouldBe empty
      outcome should contain("held=")
      outcome.collectFirst {
        case line if line.startsWith("rounds=") => line.stripPrefix("rounds=").toInt
      }.get should be > 0
    }
    (0 to 3).foreach(i => assertMvCorrect(s"sic_a_mv_$i", query))
  }
}
