package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.util.{Properties, UUID}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._
import scala.util.Try

/** One driver JVM per phase. `end` commits a REFRESH under asynchronous state sync, then ends the JVM;
  * `restore` is a fresh driver on an empty local root. Each phase records its observations in `<phase>.properties`.
  */
private[rocksdb] object SessionEndDrainDriver {
  def commits(root: Path): Long = {
    val dir = root.resolve("remote").resolve(".openivm-state-sync").resolve("commits")
    if (!Files.isDirectory(dir)) 0L
    else {
      val files = Files.list(dir)
      try files.iterator().asScala.count(_.getFileName.toString.endsWith(".commit")).toLong
      finally files.close()
    }
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val mode  = args(2)
    val src   = "default.sed_src"
    val mv    = "default.sed_mv"
    val query = s"SELECT k, SUM(v) AS s, COUNT(*) AS c FROM $src GROUP BY k"
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"session-end-drain-$phase-$mode")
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
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
      .config(FeatureGate.StateSyncUriKey, root.resolve("remote").toUri.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "true")
      .config(FeatureGate.GcEnabledKey, "false")
      .config("spark.openivm.stateSync.async.retry.backoff", "200ms")
    if (mode == "timeout") builder.config("spark.openivm.stateSync.drainTimeout", "3s")
    val spark                                 = builder.getOrCreate()
    val observed                              = new Properties()
    def record(key: String, value: Any): Unit = { observed.setProperty(key, value.toString); () }
    def save(): Unit = {
      val writer = Files.newBufferedWriter(root.resolve(s"$phase.properties"))
      try observed.store(writer, null)
      finally writer.close()
    }
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    def lastVersion(): String =
      MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv))
        .map(_.lastVersion.toString)
        .getOrElse("none")
    def awaitIdle(): Unit = {
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60L)
      while (!OpenIvmStateSync.allBackupStatesIdleForTesting && System.nanoTime() < deadline) Thread.sleep(20L)
    }
    def diff(): String = {
      val actual   = spark.sql(s"SELECT k, s, c FROM $mv")
      val expected = spark.sql(query)
      s"${actual.exceptAll(expected).count()},${expected.exceptAll(actual).count()}"
    }
    phase match {
      case "end" =>
        sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
        sql(s"INSERT INTO $src VALUES (1, 10), (2, 20), (2, 20)")
        sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
        awaitIdle()
        record("setupCommits", commits(root))
        record("setupVersion", lastVersion())
        sql(s"INSERT INTO $src VALUES (1, 5), (3, 30)")
        mode match {
          case "exit" =>
            OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => Thread.sleep(3000L))
            sql(s"REFRESH MATERIALIZED VIEW $mv")
            record("endVersion", lastVersion())
            save()
          case "timeout" =>
            OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
              throw new IOException("injected storage outage")
            )
            sql(s"REFRESH MATERIALIZED VIEW $mv")
            record("endVersion", lastVersion())
            val started = System.nanoTime()
            spark.stop()
            record("stopMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
            save()
        }
      case "restore" =>
        record("restoredVersion", lastVersion())
        record("refreshed", Try(sql(s"REFRESH MATERIALIZED VIEW $mv")).isSuccess)
        record("diff", diff())
        awaitIdle()
        save()
        spark.stop()
    }
    System.exit(0)
  }
}

/** Ending a driver JVM normally drains its asynchronous publications, or bounds the wait and leaves the next driver
  * able to recover exactly.
  */
class SessionEndDrainSpec extends AnyFunSpec with Matchers {

  private def deleteTree(path: Path): Unit =
    if (Files.exists(path)) {
      val paths = Files.walk(path)
      try paths.iterator().asScala.toSeq.reverse.foreach(entry => Files.delete(entry))
      finally paths.close()
    }

  private def newRoot(mode: String): Path = {
    val root =
      Paths.get("target").toAbsolutePath.resolve(s"session-end-drain-$mode-${UUID.randomUUID().toString.take(8)}")
    Files.createDirectories(root)
  }

  private def run(root: Path, phase: String, mode: String): Map[String, String] = {
    val javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val log = root.resolve(s"$phase.log")
    val process = new ProcessBuilder(
      (Seq(javaBin, "-Xmx2g") ++ modules ++ Seq(
        "-cp",
        System.getProperty("java.class.path"),
        "org.openivm.spark.common.rocksdb.SessionEndDrainDriver",
        root.toString,
        phase,
        mode
      )): _*
    ).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try withClue(s"$phase timed out (see $log): ")(process.waitFor(300, TimeUnit.SECONDS) shouldBe true)
    finally if (process.isAlive) process.destroyForcibly()
    withClue(s"$phase (see $log): ")(process.exitValue() shouldBe 0)
    val observed = new Properties()
    val reader   = Files.newBufferedReader(root.resolve(s"$phase.properties"))
    try observed.load(reader)
    finally reader.close()
    observed.asScala.toMap
  }

  private def restore(root: Path, mode: String): Map[String, String] = {
    deleteTree(root.resolve("state").resolve("_openivm"))
    run(root, "restore", mode)
  }

  it("publishes a pass still committing when the JVM exits without spark.stop()") {
    val root = newRoot("exit")
    val end  = run(root, "end", "exit")
    SessionEndDrainDriver.commits(root) shouldBe end("setupCommits").toLong + 1L
    val restored = restore(root, "exit")
    restored("restoredVersion") shouldBe end("endVersion")
    restored("refreshed") shouldBe "true"
    restored("diff") shouldBe "0,0"
  }

  it("bounds a drain that cannot publish, and the next driver recovers exactly") {
    val root = newRoot("timeout")
    val end  = run(root, "end", "timeout")
    end("stopMs").toLong should be < 60000L
    SessionEndDrainDriver.commits(root) shouldBe end("setupCommits").toLong
    val restored = restore(root, "timeout")
    restored("restoredVersion") shouldBe end("setupVersion")
    restored("refreshed") shouldBe "true"
    restored("diff") shouldBe "0,0"
  }
}
