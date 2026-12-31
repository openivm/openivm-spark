package org.openivm.spark.common.rocksdb

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.SparkSession
import org.openivm.spark.OpenIvmSparkExtensions
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, OpenIvmInputSignatureException}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

private[rocksdb] object DeltaScopeUpgrade {
  val inputs = Seq("dsu_land.dsu_log" -> "log", "dsu_cdf" -> "cdf", "dsu_stream" -> "cdf")
  val declarations =
    for ((input, mode) <- inputs; policy <- Seq("INCREMENTAL STRICT", "AUTO")) yield (input, mode, policy)

  def view(input: String, policy: String): String =
    input.split("\\.").last + (if (policy == "AUTO") "_auto" else "_strict")

  def create(input: String, mode: String, policy: String): String = {
    val source = if (input == "dsu_stream") "dsu_stream UNION ALL SELECT id FROM dsu_cdf" else input
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${view(input, policy)} REFRESH POLICY $policy AS " +
      s"SELECT id FROM $source WITH ('changeFeedMode'='$mode','skipChangeCommits'='${mode == "log"}')"
  }

  def drain(spark: SparkSession): Unit = {
    val id = spark
      .sql(
        "CREATE STREAMING TABLE dsu_stream TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
          "SELECT id FROM STREAM(dsu_cdf) WITH ('changeFeedMode'='log')"
      )
      .head()
      .getAs[String]("query_id")
    spark.streams.get(id).processAllAvailable()
    spark.sql("ALTER STREAMING TABLE dsu_stream STOP").collect()
  }

  def start(root: Path, state: String): SparkSession = {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("delta-scope-upgrade")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, "dsu_land")
      .config(FeatureGate.StatePathKey, root.resolve(state).toString)
      .config(FeatureGate.StateSyncUriKey, root.resolve("remote").toUri.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .config(FeatureGate.StreamingCheckpointArchiveUriKey, root.resolve("archive").toUri.toString)
      .getOrCreate()
    OpenIvmStateSync.maybeRestore(spark)
    MvCatalog.ensureTables(spark)
    spark
  }

  def main(args: Array[String]): Unit = {
    args.lift(1).foreach { jar =>
      val loaded = classOf[OpenIvmSparkExtensions].getProtectionDomain.getCodeSource.getLocation.toURI
      require(Files.isSameFile(Paths.get(loaded), Paths.get(jar)), s"Unexpected writer: $loaded")
    }
    val spark = start(Paths.get(args(0)), "writer")
    try {
      spark.sql("CREATE DATABASE dsu_land").collect()
      inputs.take(2).foreach { case (input, mode) =>
        spark
          .sql(
            s"CREATE TABLE $input (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='${mode == "cdf"}')"
          )
          .collect()
        spark.sql(s"INSERT INTO $input VALUES (1), (1), (2)").collect()
      }
      drain(spark)
      declarations.foreach { case (input, mode, policy) =>
        spark.sql(create(input, mode, policy)).collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW ${view(input, policy)}").collect()
      }
      OpenIvmStateSync.backupNow(spark)
    } finally spark.stop()
  }
}

class DeltaScopeUpgradeSpec extends AnyFunSpec with Matchers {
  import DeltaScopeUpgrade._

  it("maintains published STRICT and AUTO log, CDF and streaming views through three cold-upgrade refresh cycles") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "dsu-")
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg =>
        arg.startsWith("--add-opens=") || arg.startsWith("--add-exports=") || arg.startsWith("-Dspark.sql.")
      )
    val writer = sys.env.get("OPENIVM_UPGRADE_ASSEMBLY").map(p => Paths.get(p).toRealPath().toString).toSeq
    val cp     = (writer :+ System.getProperty("java.class.path")).mkString(File.pathSeparator)
    val command = Seq(Paths.get(System.getProperty("java.home"), "bin", "java").toString, "-Xmx3g") ++ modules ++
      Seq("-cp", cp, "org.openivm.spark.common.rocksdb.DeltaScopeUpgrade", root.toString) ++ writer
    val log     = root.resolve("writer.log")
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try
      withClue(s"writer log: $log: ") {
        process.waitFor(480, TimeUnit.SECONDS) shouldBe true
        process.exitValue() shouldBe 0
      }
    finally if (process.isAlive) process.destroyForcibly()
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("remote"))
    val spark = start(root, "reader")
    try {
      declarations.foreach { case (input, mode, policy) =>
        val name      = spark.sessionState.sqlParser.parseTableIdentifier(view(input, policy))
        def identity  = MvCatalog.lookup(spark, name).get.properties(MvMetadata.DefinitionIdentityKey)
        val before    = identity
        val statement = create(input, mode, policy)
        spark.sql(statement).collect()
        intercept[OpenIvmInputSignatureException](spark.sql(statement + " WHERE id > 1").collect()).getMessage should
          include("subscription query changed")
        identity shouldBe before
      }
      (3 to 5).foreach { value =>
        inputs.take(2).foreach { case (input, _) =>
          spark.sql(s"INSERT INTO $input VALUES ($value), ($value)").collect()
        }
        drain(spark)
        declarations.foreach { case (input, _, policy) =>
          val target = view(input, policy)
          spark.sql(s"REFRESH MATERIALIZED VIEW $target").collect()
          val rows     = spark.table(input).select("id")
          val expected = if (input == "dsu_stream") rows.union(spark.table("dsu_cdf").select("id")) else rows
          val actual   = spark.table(target).select("id")
          withClue(s"$target after append $value: ") {
            actual.exceptAll(expected).count() shouldBe 0L
            expected.exceptAll(actual).count() shouldBe 0L
          }
        }
        if (value < 5) inputs.take(2).foreach { case (input, _) =>
          spark.sql(s"OPTIMIZE $input").collect()
          spark.sql(s"VACUUM $input RETAIN 168 HOURS").collect()
        }
      }
      val name       = spark.sessionState.sqlParser.parseTableIdentifier(view("dsu_cdf", "INCREMENTAL STRICT"))
      val subscribed = MvCatalog.lookup(spark, name).get
      spark.sql("ALTER TABLE dsu_cdf SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')").collect()
      val refusal = intercept[IllegalStateException] {
        spark.sql(create("dsu_cdf", "cdf", "INCREMENTAL STRICT")).collect()
      }
      refusal.getMessage should include("change data feed of Delta input default.dsu_cdf")
      refusal.getMessage should include("SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      MvCatalog.lookup(spark, name) shouldBe Some(subscribed)
    } finally spark.stop()
  }
}
