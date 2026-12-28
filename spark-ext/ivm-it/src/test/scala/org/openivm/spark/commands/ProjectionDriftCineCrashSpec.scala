package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{IntegerType, LongType}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshPolicy, StagingCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBConf
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.Try

/** Stops a driver inside the rebuild a CREATE IF NOT EXISTS runs for a STRICT view an earlier build typed apart, then
  * runs the next CREATE IF NOT EXISTS and REFRESH in a new driver.
  */
private[commands] object ProjectionDriftCineDriver {
  private val Hash   = "0123456789abcdef0123456789abcdef"
  private val Streak = "seq - ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY seq, STRUCT(*))"
  val Stopped        = 73

  def main(args: Array[String]): Unit = {
    val (root, phase, cut) = (Paths.get(args(0)), args(1), args(2))
    val result             = root.resolve(s"$phase.result")
    try Files.write(result, run(root, phase, cut).getBytes(UTF_8))
    catch {
      case t: Throwable =>
        Files.write(result, s"${t.getClass.getName}: ${t.getMessage}".getBytes(UTF_8))
        throw t
    }
  }

  private def run(root: Path, phase: String, cut: String): String = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"pdk-$cut-$phase")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
      .config(FeatureGate.GcEnabledKey, "false")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(OpenIvmRocksDBConf.MultiProcessKey, "false")
      .getOrCreate()
    try {
      MvCatalog.ensureTables(spark)
      StagingCatalog.ensureTables(spark)
      CdfWatermarkCatalog.ensureTables(spark)
      new Phase(spark).run(phase, cut)
    } finally spark.stop()
  }

  private final class Phase(spark: SparkSession) {
    private val src    = "pdk_runs"
    private val view   = "pdk_streak"
    private val reader = "pdk_streak_r"
    private val query =
      s"SELECT a, b, grp, COUNT(*) AS n, MIN(seq) AS `first-seq` FROM (SELECT a, b, seq, $Streak AS grp FROM $src) " +
        "GROUP BY a, b, grp"
    private val readerQuery = s"SELECT a, grp, n FROM $view WHERE n > 0"

    private def sql(text: String)   = spark.sql(text)
    private def ident(name: String) = spark.sessionState.sqlParser.parseTableIdentifier(name)
    private def meta(name: String)  = MvCatalog.lookup(spark, ident(name)).get
    private def backing(name: String) =
      DeltaLog.forTable(spark, new HadoopPath(meta(name).location)).update()

    private def cine(name: String, body: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name TBLPROPERTIES " +
          s"('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
      )

    private def refresh(name: String): String =
      sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

    private def exact(name: String, body: String, at: String): Unit = {
      val expected         = spark.sql(body)
      val stored           = spark.table(name).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      val (extra, missing) = (stored.exceptAll(expected).count(), expected.exceptAll(stored).count())
      require(extra == 0L && missing == 0L, s"$at: $name differs from its query (extra $extra, missing $missing)")
    }

    // Each view's CREATE IF NOT EXISTS, then its REFRESH.
    private def restateAndRefresh(at: String): Seq[String] = {
      cine(view, query)
      val outcomes = Seq(refresh(view))
      cine(reader, readerQuery)
      val all = outcomes :+ refresh(reader)
      exact(view, query, at)
      exact(reader, readerQuery, at)
      all
    }

    def run(phase: String, cut: String): String = phase match {
      case "crash" =>
        sql(
          s"CREATE TABLE $src (a STRING, b STRING, seq INT, v INT) USING DELTA TBLPROPERTIES " +
            "('delta.enableChangeDataFeed'='true')"
        )
        sql(s"INSERT INTO $src VALUES ('x','p',1,10),('x','p',2,11),('x','p',4,12),('x','q',1,13),('y','p',3,14)")
        restateAndRefresh("created")
        // As a build before #480 left it: its table stores grp in BIGINT, and its public view casts it back.
        val current = meta(view)
        val visible = spark.table(view).schema
        spark.read
          .format("delta")
          .load(current.location)
          .withColumn("grp", col("grp").cast(LongType))
          .write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(current.location)
        val older = current.copy(lastVersion = backing(view).version)
        MvCatalog.upsert(spark, older)
        RefreshPolicyTransition.publishView(spark, ident(view), older, visible)
        require(RecordedProjection.rederived(spark, ident(view), meta(view)).nonEmpty, "No projection drift")
        sql(s"INSERT INTO $src VALUES ('x','p',3,15),('y','p',4,16)")
        def stop(): Unit = Runtime.getRuntime.halt(Stopped)
        cut match {
          case "k1" => CommandConcurrencyInjection.withBeforeRefreshFinalize(stop())(cine(view, query))
          case _    => CommandConcurrencyInjection.withBeforeRefreshPublication(stop())(cine(view, query))
        }
        "not reached"
      case "recover" =>
        // Until a run rebuilds the view again, its reader refreshes or refuses naming why, never fails raw (#494).
        Try(refresh(reader)).failed.foreach { failure =>
          val message = Option(failure.getMessage).getOrElse("")
          require(
            Seq(
              "MATERIALIZED_VIEW_",
              "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
              "Upstream materialized view",
              "INCREMENTAL STRICT"
            )
              .exists(message.contains),
            s"$reader failed raw before $view was rebuilt again: $failure"
          )
        }
        restateAndRefresh("recovered")
        require(meta(view).refreshPolicy == RefreshPolicy.IncrementalStrict, s"$view left STRICT")
        require(backing(view).schema("grp").dataType == IntegerType, s"$view still stores grp in BIGINT")
        require(RecordedProjection.rederived(spark, ident(view), meta(view)).isEmpty, s"$view still drifts")
        // Recovered once: the next run's restatement leaves the table alone and both views refresh incrementally.
        sql(s"INSERT INTO $src VALUES ('x','p',5,17)")
        sql(s"DELETE FROM $src WHERE b = 'q'")
        val version = backing(view).version
        cine(view, query)
        require(backing(view).version == version, s"$view was rebuilt again")
        val outcomes = Seq(refresh(view)) ++ { cine(reader, readerQuery); Seq(refresh(reader)) }
        require(outcomes.forall(_ == "incremental_executed"), s"Next run: $outcomes")
        exact(view, query, "after the next run")
        exact(reader, readerQuery, "after the next run")
        "ok"
    }
  }
}

/** A stop at each write and publication point of the rebuild leaves the view and its STRICT reader recoverable by
  * the next CREATE IF NOT EXISTS and REFRESH, rebuilt once and exact.
  */
class ProjectionDriftCineCrashSpec extends AnyFunSpec with Matchers {
  private val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
  private val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
    .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))

  /** Runs the crash and recover phases for `cut`, and returns the crash phase's exit code. */
  private def crashAndRecover(cut: String): Int = {
    val root = Paths.get("target").toAbsolutePath.resolve(s"pdk-$cut-${UUID.randomUUID().toString.take(8)}")
    Files.createDirectories(root)
    Seq("crash", "recover").map { phase =>
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.commands.ProjectionDriftCineDriver",
          root.toString,
          phase,
          cut
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        val finished = process.waitFor(600, TimeUnit.SECONDS)
        val exit     = if (finished) process.exitValue() else -1
        val result   = Try(new String(Files.readAllBytes(root.resolve(s"$phase.result")), UTF_8)).getOrElse("none")
        withClue(s"$phase at $cut; see $log; result $result: ") {
          finished shouldBe true
          exit shouldBe (if (phase == "crash") ProjectionDriftCineDriver.Stopped else 0)
        }
        exit
      } finally if (process.isAlive) process.destroyForcibly()
    }.head
  }

  it("recovers a rebuild stopped after its writes, before it finalizes") {
    crashAndRecover("k1") shouldBe ProjectionDriftCineDriver.Stopped
  }

  it("recovers a rebuild stopped before it publishes") {
    crashAndRecover("k2") shouldBe ProjectionDriftCineDriver.Stopped
  }
}
