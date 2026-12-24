package org.openivm.spark.commands

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata, StagingCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBConf
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.Try

/** Stops a driver while ALTER MATERIALIZED VIEW ... ADVANCE SOURCE VERSIONS writes a pinned view, then checks a new
  * driver after cleanup removed the version the advance journaled.
  */
private[commands] object InterruptedAdvanceDriver {
  private val Hash = "0123456789abcdef0123456789abcdef"

  private def query(version: Long) =
    s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM default.iac_src VERSION AS OF $version GROUP BY g"

  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val phase  = args(1)
    val result = root.resolve(s"$phase.result")
    try {
      run(root, phase, args(2))
      Files.write(result, "ok".getBytes(UTF_8))
    } catch {
      case t: Throwable =>
        Files.write(result, s"${t.getClass.getName}: ${t.getMessage}".getBytes(UTF_8))
        throw t
    }
  }

  private def run(root: Path, phase: String, cleanup: String): Unit = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"iac-$phase")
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
      .config(FeatureGate.CatalogBackendKey, "rocksdb")
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
      .config(FeatureGate.GcEnabledKey, "false")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(OpenIvmRocksDBConf.MultiProcessKey, "false")
      .getOrCreate()
    try {
      MvCatalog.ensureTables(spark)
      StagingCatalog.ensureTables(spark)
      if (phase == "crash") crash(spark) else recover(spark, cleanup)
    } finally spark.stop()
  }

  private def crash(spark: SparkSession): Unit = {
    spark.sql(
      "CREATE TABLE iac_src (id INT, g STRING, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    spark.sql("INSERT INTO iac_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
    val pinned = DeltaTableVersion.requireLatest(spark, "default.iac_src")
    // Every commit to the view's table writes a checkpoint, so log cleanup can follow any commit.
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    spark.conf.set(interval, "1")
    try
      spark.sql(
        s"CREATE MATERIALIZED VIEW iac_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') " +
          s"AS ${query(pinned)}"
      )
    finally spark.conf.unset(interval)
    spark.sql("INSERT INTO iac_src VALUES (4, 'b', 40)")
    spark.sql("UPDATE iac_src SET v = v + 1 WHERE id = 1")
    spark.sql("DELETE FROM iac_src WHERE id = 3")
    val target = DeltaTableVersion.requireLatest(spark, "default.iac_src")
    CommandConcurrencyInjection.withBeforeRefreshFinalize(Runtime.getRuntime.halt(73)) {
      spark.sql(s"ALTER MATERIALIZED VIEW iac_mv ADVANCE SOURCE VERSIONS (default.iac_src = $target)").collect()
    }
    throw new IllegalStateException("the advance finished without stopping")
  }

  private def recover(spark: SparkSession, cleanup: String): Unit = {
    val name     = spark.sessionState.sqlParser.parseTableIdentifier("iac_mv")
    val meta     = MvCatalog.lookup(spark, name).get
    val location = meta.location
    val journaled = meta.properties.get(MvMetadata.SourceVersionAdvancePreMvVersionKey).map(_.toLong).getOrElse {
      throw new IllegalStateException(s"the stopped advance left no journal: ${meta.properties}")
    }
    require(DeltaTableVersion.requireLatest(spark, location) > journaled, "the stopped advance wrote nothing")
    cleanup match {
      case "log" =>
        // A month without a commit: the next checkpoint lets log cleanup delete the journaled version.
        val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
        new File(new java.net.URI(s"$location/_delta_log"))
          .listFiles()
          .filter(f => f.isFile && f.getName.matches("\\d{20}\\..*") && f.getName.take(20).toLong <= journaled)
          .foreach(f => require(f.setLastModified(month)))
        DeltaLog.clearCache()
        spark.sql(s"VACUUM delta.`$location` RETAIN 168 HOURS").collect()
        DeltaLog.clearCache()
        require(
          Try(DeltaLog.forTable(spark, new HadoopPath(location)).getSnapshotAt(journaled)).isFailure,
          "log cleanup kept the journaled version"
        )
      case "vacuum" =>
        val check = "spark.databricks.delta.retentionDurationCheck.enabled"
        spark.conf.set(check, "false")
        try spark.sql(s"VACUUM delta.`$location` RETAIN 0 HOURS").collect()
        finally spark.conf.unset(check)
    }
    // Each refresh refuses with the typed repair-required error, whose DROP and CREATE then rebuild the view.
    (1 to 2).foreach { attempt =>
      val error = Try(spark.sql("REFRESH MATERIALIZED VIEW iac_mv").collect()).failed.toOption
      require(
        error.exists(e => e.getMessage.contains("repair-required") && e.getMessage.contains("dropped and recreated")),
        s"refresh $attempt: ${error.fold("succeeded")(e => s"${e.getClass.getName}: ${e.getMessage}")}"
      )
    }
    spark.sql("DROP MATERIALIZED VIEW iac_mv")
    val target = DeltaTableVersion.requireLatest(spark, "default.iac_src")
    spark.sql(
      s"CREATE MATERIALIZED VIEW iac_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') " +
        s"AS ${query(target)}"
    )
    val actual   = spark.table("iac_mv").select("g", "n", "s")
    val expected = spark.sql(query(target))
    require(actual.exceptAll(expected).isEmpty && expected.exceptAll(actual).isEmpty, "the recreated view is not exact")
  }
}

/** Cleanup can remove the version a stopped ADVANCE SOURCE VERSIONS journaled, so no RESTORE returns to it (#337). The
  * pinned view keeps the repair-required state that its stopped advance left, and refuses typed until DROP and CREATE.
  */
class InterruptedAdvanceCleanupSpec extends AnyFunSpec with Matchers {
  private val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
  private val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
    .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))

  private def stopThenClean(cleanup: String): Unit = {
    val root = Paths.get("target").toAbsolutePath.resolve(s"iac-$cleanup-${UUID.randomUUID().toString.take(8)}")
    Files.createDirectories(root)
    for ((phase, exit) <- Seq("crash" -> 73, "recover" -> 0)) {
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.commands.InterruptedAdvanceDriver",
          root.toString,
          phase,
          cleanup
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        val finished = process.waitFor(600, TimeUnit.SECONDS)
        val actual   = if (finished) Some(process.exitValue()) else None
        val result   = Try(new String(Files.readAllBytes(root.resolve(s"$phase.result")), UTF_8)).getOrElse("none")
        withClue(s"$phase with $cleanup cleanup; see $log; result $result: ") {
          finished shouldBe true
          actual.get shouldBe exit
        }
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }

  it("refuses a pinned view typed after log cleanup removed the version its stopped ADVANCE journaled") {
    stopThenClean("log")
  }

  it("refuses a pinned view typed after VACUUM deleted the files its stopped ADVANCE retired") {
    stopThenClean("vacuum")
  }
}
