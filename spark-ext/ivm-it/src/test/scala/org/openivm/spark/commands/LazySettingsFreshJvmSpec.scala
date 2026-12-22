package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, SqlSettingsDigestInput}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.Try

private[commands] object LazySettingsFreshJvmProbe {
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"lazy-settings-$phase")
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
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.ProfileRefreshKey, "true")
      .config(FeatureGate.GcEnabledKey, "false")
      .getOrCreate()
    val receipt                 = root.resolve("receipt")
    val recordedSettings        = root.resolve("settings")
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    def version(view: String): Long =
      DeltaTableVersion.requireLatest(
        spark,
        MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get.location
      )
    def sqlSettings(): Set[String] =
      SqlSettingsDigestInput(spark).collect { case (k, v) if k.startsWith("spark.sql.") => s"$k=$v" }.toSet
    try {
      if (phase == "record") {
        // Spark 4.1 registers its map-key collation default here, in this JVM only.
        sql("CREATE TABLE lsf_columns (k INT) USING DELTA")
        sql("ALTER TABLE lsf_columns ADD COLUMNS (v INT)")
        sql("CREATE TABLE lsf_orders (k INT, v BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        sql("INSERT INTO lsf_orders VALUES (1, 10), (2, 20)")
        sql(
          "CREATE MATERIALIZED VIEW lsf_totals REFRESH POLICY INCREMENTAL STRICT AS " +
            "SELECT k, SUM(v) AS total FROM lsf_orders GROUP BY k"
        )
        sql("CREATE MATERIALIZED VIEW lsf_full REFRESH POLICY FULL AS SELECT k, v FROM lsf_orders")
        sql(
          "CREATE MATERIALIZED VIEW lsf_static REFRESH POLICY INCREMENTAL STRICT AS " +
            "SELECT CAST(0 AS INT) AS id UNION ALL SELECT id FROM VALUES (1), (2) AS t(id)"
        )
        val written = Seq(
          FullSourceSnapshot.settings(spark),
          RefreshEvidence.createRefreshId(spark, "lsf_totals"),
          version("lsf_full").toString,
          version("lsf_static").toString
        )
        Files.write(receipt, written.asJava, UTF_8)
        Files.write(recordedSettings, sqlSettings().toSeq.sorted.asJava, UTF_8)
      } else {
        val Seq(settings, refreshId, full, static) = Files.readAllLines(receipt, UTF_8).asScala.toSeq
        // Nothing has run in this JVM yet, as in a new notebook that replays evidence first.
        val digests = SqlSettingsDigestInput
          .registrations(spark, SqlSettingsDigestInput(spark))
          .map(FullSourceSnapshot.settingsDigest(spark.version, _, false, false))
        val checks = Seq(
          "settings" -> Try {
            val recorded                             = Files.readAllLines(recordedSettings, UTF_8).asScala.toSet
            def only(a: Set[String], b: Set[String]) = (a -- b).toSeq.sorted.mkString(", ")
            require(
              digests.contains(settings),
              s"recorded only ${only(recorded, sqlSettings())}; here only ${only(sqlSettings(), recorded)}"
            )
          },
          "evidence" -> Try {
            val actual   = RefreshEvidence.actual(spark, "lsf_totals", refreshId)
            val expected = RefreshEvidence.expected(spark, "lsf_totals", refreshId)
            val replayed = expected.select(actual.columns.head, actual.columns.tail.toIndexedSeq: _*)
            require(actual.count() == 2L, "missing rows")
            require(replayed.exceptAll(actual).isEmpty && actual.exceptAll(replayed).isEmpty, "replay differs")
          },
          "full" -> Try {
            sql("REFRESH MATERIALIZED VIEW lsf_full")
            require(version("lsf_full") == full.toLong, "FULL view recomputed")
          },
          "static" -> Try {
            sql("REFRESH MATERIALIZED VIEW lsf_static")
            require(version("lsf_static") == static.toLong, "source-free view recomputed")
          }
        )
        val failed = checks.collect { case (name, scala.util.Failure(e)) => s"$name: ${e.getMessage}" }
        require(failed.isEmpty, failed.mkString("[", "; ", "]"))
      }
    } finally spark.stop()
  }
}

class LazySettingsFreshJvmSpec extends AnyFunSpec with Matchers {
  it("replays and keeps the settings records of another JVM before running a query") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "lazy-settings-")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    for (phase <- Seq("record", "check")) {
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.commands.LazySettingsFreshJvmProbe",
          root.toString,
          phase
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        val finished = process.waitFor(300, TimeUnit.SECONDS)
        def cause = Try(Files.readAllLines(log, UTF_8).asScala.find(_.contains("requirement failed"))).toOption.flatten
        withClue(s"$phase failed (${cause.getOrElse("see log")}); see $log: ") {
          finished shouldBe true
          process.exitValue() shouldBe 0
        }
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }
}
