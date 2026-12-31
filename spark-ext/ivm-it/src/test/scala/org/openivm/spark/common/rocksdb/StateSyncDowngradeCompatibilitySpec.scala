package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._

/** A root this build published as V3 goes back to V2 once an application starts with incremental publication off, and
  * an earlier build without V3 then restores it and maintains its views, as after a rollback to that build. Opt-in: set
  * `OPENIVM_DOWNGRADE_ASSEMBLY` to the earlier assembly built for this Spark line.
  */
class StateSyncDowngradeCompatibilitySpec extends IvmParitySpecBase("state-sync-downgrade") with CdfMode {
  private val earlier = sys.env.get("OPENIVM_DOWNGRADE_ASSEMBLY").map(new File(_)).filter(_.isFile)

  // This build's own classes, which an application of the earlier assembly must not load.
  private val ownModule = """[/\\]ivm-(common|compiler|extension|executor)[/\\]target[/\\]""".r

  /** Runs one Spark application on a new driver and returns its exit code and log. */
  private def launch(root: Path, phase: String, classpath: Seq[String], settings: Map[String, String])(
      statements: String*
  ): (Int, String) = {
    // Every application starts with an empty local state root at the same path, as each production run does.
    deleteDir(root.resolve("driver").toFile)
    val conf   = root.resolve(s"$phase.conf")
    val script = root.resolve(s"$phase.sql")
    val log    = root.resolve(s"$phase.log")
    Files.write(conf, settings.map { case (key, value) => s"$key=$value" }.mkString("\n").getBytes(UTF_8))
    Files.write(script, statements.mkString("\n;\n").getBytes(UTF_8))
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val command = Seq(java, "-Xmx2g") ++ modules ++ Seq(
      "-cp",
      classpath.mkString(File.pathSeparator),
      "org.openivm.spark.common.rocksdb.StateSyncDowngradeDriver",
      conf.toString,
      script.toString
    )
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try {
      withClue(s"$phase timed out: ")(process.waitFor(300, TimeUnit.SECONDS) shouldBe true)
      process.exitValue() -> new String(Files.readAllBytes(log), UTF_8)
    } finally if (process.isAlive) process.destroyForcibly()
  }

  private def run(root: Path, phase: String, classpath: Seq[String], settings: Map[String, String])(
      statements: String*
  ): Unit = {
    val (exit, text) = launch(root, phase, classpath, settings)(statements: _*)
    if (exit != 0) {
      val causes = text.linesIterator.filter(line => !line.trim.startsWith("at ") && line.contains("Exception"))
      fail(s"$phase failed:\n${causes.take(12).mkString("\n")}")
    }
  }

  private def commits(remote: Path): Vector[String] = {
    val listing = Files.list(remote.resolve(".openivm-state-sync/commits"))
    try listing.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".commit")).toVector.sorted
    finally listing.close()
  }

  private def newestFormat(remote: Path): String =
    Files.readAllLines(remote.resolve(s".openivm-state-sync/commits/${commits(remote).last}"), UTF_8).get(0)

  /** The rows of a view, as the earlier build copied them to `copy/<name>`. */
  private def copied(root: Path, name: String): DataFrame =
    spark.read.format("delta").load(root.resolve(s"copy/$name").toString)

  private def sameRows(actual: DataFrame, expected: String): Unit = {
    val rows = spark.sql(expected)
    actual.exceptAll(rows).count() shouldBe 0L
    rows.exceptAll(actual).count() shouldBe 0L
  }

  describe("a V3 root") {
    it("goes back to V2, which an earlier build without V3 restores and maintains") {
      assume(earlier.nonEmpty, "set OPENIVM_DOWNGRADE_ASSEMBLY to the earlier assembly of this Spark line")
      val root   = Files.createDirectories(new File(warehouseDir, "downgrade").toPath.toAbsolutePath)
      val remote = root.resolve("state-sync")
      val common = Map(
        "spark.ui.enabled"             -> "false",
        "spark.sql.shuffle.partitions" -> "1",
        "spark.sql.session.timeZone"   -> "UTC",
        "spark.sql.extensions" -> "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions",
        "spark.sql.catalog.spark_catalog"             -> "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.openivm.enabled"                       -> "true",
        "spark.sql.catalogImplementation"             -> "hive",
        "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$root/metastore;create=true",
        "spark.sql.warehouse.dir"                     -> s"$root/warehouse",
        FeatureGate.StateSyncUriKey                   -> remote.toUri.toString,
        FeatureGate.StateSyncAsyncEnabledKey          -> "false"
      )
      def settings(incremental: Option[Boolean] = None): Map[String, String] =
        common ++ Map(FeatureGate.StatePathKey -> s"$root/driver") ++
          incremental.map(FeatureGate.StateSyncIncrementalEnabledKey -> _.toString)
      val classpath        = System.getProperty("java.class.path").split(File.pathSeparator).toSeq
      val earlierClasspath = earlier.get.getPath +: classpath.filterNot(ownModule.findFirstIn(_).nonEmpty)
      val refresh          = Seq("REFRESH MATERIALIZED VIEW dg.agg_mv", "REFRESH MATERIALIZED VIEW dg.skip_mv")
      val feed             = "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"

      // A plain aggregate, and a skip-listed projection whose retained input lives in its own store.
      run(root, "v3", classpath, settings(Some(true)))(
        Seq(
          s"CREATE DATABASE dg LOCATION '${root.resolve("db/dg").toUri}'",
          s"CREATE TABLE dg.src (k INT, v INT) USING DELTA $feed",
          s"CREATE TABLE dg.events (id BIGINT, v STRING) USING DELTA $feed",
          "INSERT INTO dg.src VALUES (1, 10), (2, 20)",
          "INSERT INTO dg.events VALUES (1, 'a'), (2, 'b')",
          "CREATE MATERIALIZED VIEW dg.agg_mv AS SELECT k, SUM(v) AS s FROM dg.src GROUP BY k",
          "CREATE MATERIALIZED VIEW dg.skip_mv AS SELECT id, v FROM dg.events " +
            "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')",
          "INSERT INTO dg.src VALUES (1, 5)",
          "INSERT INTO dg.events VALUES (3, 'c')"
        ) ++ refresh: _*
      )
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V3"

      // Without going back first, the earlier build refuses the V3 root before it restores or publishes anything.
      val published = commits(remote)
      val (exit, output) = launch(root, "earlier-refused", earlierClasspath, settings())(
        refresh.head
      )
      exit should not be 0
      output should include("invalid snapshot commit")
      commits(remote) shouldBe published

      run(root, "v2", classpath, settings(Some(false)))(
        Seq("DELETE FROM dg.events WHERE id = 2", "INSERT INTO dg.src VALUES (3, 30)") ++ refresh: _*
      )
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V2"

      // The earlier build restores the V2 generation, maintains both views, and keeps publishing V2.
      run(root, "earlier", earlierClasspath, settings())(
        Seq(
          "INSERT INTO dg.src VALUES (2, 7)",
          "DELETE FROM dg.events WHERE id = 1",
          "INSERT INTO dg.events VALUES (4, 'd')"
        ) ++ refresh ++ Seq(
          s"CREATE TABLE dg.agg_copy USING DELTA LOCATION '${root.resolve("copy/agg").toUri}' " +
            "AS SELECT k, s FROM dg.agg_mv",
          s"CREATE TABLE dg.skip_copy USING DELTA LOCATION '${root.resolve("copy/skip").toUri}' " +
            "AS SELECT id, v FROM dg.skip_mv"
        ): _*
      )
      newestFormat(remote) shouldBe "OPENIVM_STATE_SNAPSHOT_V2"

      sameRows(copied(root, "agg"), "SELECT * FROM VALUES (1, 15L), (2, 27L), (3, 30L) AS t(k, s)")
      // A skipped change commit keeps the row it deleted.
      sameRows(
        copied(root, "skip"),
        "SELECT * FROM VALUES (1L, 'a'), (2L, 'b'), (3L, 'c'), (4L, 'd') AS t(id, v)"
      )
    }
  }
}
