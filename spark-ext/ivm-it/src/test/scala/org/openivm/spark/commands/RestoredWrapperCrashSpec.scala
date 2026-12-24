package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.openivm.spark.streaming.StreamingTableMetadata
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

private[commands] object RestoredWrapperCrash {
  val orders       = "default.rr13_orders"
  val view         = "default.rr13_parent"
  val first        = s"SELECT v, COUNT(*) AS Cnt FROM $orders GROUP BY v"
  val second       = s"SELECT v, COUNT(*) AS Cnt FROM $orders WHERE v = 1 GROUP BY v"
  val deployedHash = "b" * 32
  def declaration(query: String, hash: String): String =
    s"MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS $query"

  def start(root: Path, epoch: Int): SparkSession = {
    val spark = SparkSession
      .builder()
      .master("local[4]")
      .appName("restored-wrapper")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.changeFeed.mode", "intercept")
      .config(FeatureGate.CatalogBackendKey, "rocksdb")
      .config(FeatureGate.StatePathKey, root.resolve(s"state-$epoch").toString)
      .config(FeatureGate.StateSyncUriKey, root.resolve("sync").toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .config(FeatureGate.StreamingCheckpointArchiveUriKey, root.resolve("archive").toUri.toString)
      .getOrCreate()
    OpenIvmStateSync.maybeRestore(spark)
    MvCatalog.ensureTables(spark)
    spark
  }

  def main(args: Array[String]): Unit = {
    val spark = start(Paths.get(args(0)), 0)
    spark.sql(s"CREATE TABLE $orders (id INT, v INT) USING DELTA").collect()
    spark.sql(s"INSERT INTO $orders VALUES (1,1),(2,2)").collect()
    spark.sql(s"CREATE ${declaration(first, "a" * 32)}").collect()
    spark.sql(s"INSERT INTO $orders VALUES (3,1)").collect()
    CommandConcurrencyInjection.withAfterReplaceRegistration(Runtime.getRuntime.halt(73)) {
      spark.sql(s"CREATE OR REPLACE ${declaration(second, deployedHash)}").collect()
    }
  }
}

class RestoredWrapperCrashSpec extends AnyFunSpec with Matchers {
  import RestoredWrapperCrash._

  it("retires a swapped aggregate wrapper after a driver halt and empty-root restore without adopting either load") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "rr13-")
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val log     = root.resolve("phase1.log")
    val process = new ProcessBuilder(
      (Seq(javaBin, "-Xmx2g") ++ modules ++ Seq(
        "-cp",
        System.getProperty("java.class.path"),
        "org.openivm.spark.commands.RestoredWrapperCrash",
        root.toString
      )): _*
    ).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try
      withClue(s"halt at public registration, see $log: ") {
        process.waitFor(240, TimeUnit.SECONDS) shouldBe true
        process.exitValue() shouldBe 73
      }
    finally if (process.isAlive) process.destroyForcibly()
    Files.exists(root.resolve("state-1")) shouldBe false
    // The halted driver's writer lease must expire before this fresh driver may write its state-sync root.
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = start(root, 1)
    try {
      val other  = spark.newSession()
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val data   = MvCommandHelper.dataTableId(name)
      def stored = MvCatalog.lookupStored(spark, name)
      def generation(path: String): (String, Long) = {
        val target = DeltaTableVersion.requireSnapshot(spark, path)
        target.metadata.id -> target.version
      }
      def assertMvCorrect(table: String, query: String): Unit = {
        val actual   = spark.sql(s"SELECT v, Cnt FROM $table")
        val expected = spark.sql(query)
        (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))
      }
      val old = stored.get
      old.usesBackingDataTable shouldBe true
      old.properties.contains(MaterializedViewReplacement.JournalKey) shouldBe false
      val path        = spark.sessionState.catalog.getTableMetadata(data).location.toString
      val predecessor = generation(old.location)
      val deployed    = generation(path)
      predecessor._1 shouldBe old.properties(MvMetadata.TargetDeltaTableIdKey)
      deployed._1 should not be predecessor._1
      deployed._2 shouldBe 0L
      assertMvCorrect(view, second)
      val refresh     = s"REFRESH MATERIALIZED VIEW $view"
      val guarded     = s"$refresh EXPECT QUERY HASH '$deployedHash' IF EXISTS"
      val replacement = declaration(second, deployedHash)
      intercept[IllegalStateException](spark.sql(refresh).collect()).getMessage should include("nothing was modified")
      intercept[AnalysisException](other.sql(s"CREATE OR REPLACE $replacement").collect()).getMessage should include(
        "does not own"
      )
      intercept[IllegalStateException](spark.sql(guarded).collect()).getMessage should include(
        "not the registered live target"
      )
      stored shouldBe Some(old)
      generation(path) shouldBe deployed
      generation(old.location) shouldBe predecessor
      assertMvCorrect(view, second)
      other.sql(s"DROP MATERIALIZED VIEW $view").collect()
      stored shouldBe empty
      val archivePath = StreamingTableMetadata.normalizePath(spark, path)
      val index       = StreamingTableMetadata.resetIndexPath(spark, archivePath)
      val entry       = new org.apache.hadoop.fs.Path(index.getParent, s"mv-orphan-v1-${index.getName}")
      val in          = entry.getFileSystem(spark.sessionState.newHadoopConf()).open(entry)
      val record =
        try scala.io.Source.fromInputStream(in, "UTF-8").mkString
        finally in.close()
      record should include(deployed._1)
      record should include(archivePath)
      spark.sql(s"INSERT INTO $orders VALUES (4,1),(5,2)").collect()
      spark.sql(s"CREATE $replacement").collect()
      val current = stored.get
      current.refreshType should not be RefreshTypeCode.FullRefresh
      Set(predecessor._1, deployed._1) should not contain current.properties(MvMetadata.TargetDeltaTableIdKey)
      generation(spark.sessionState.catalog.getTableMetadata(data).location.toString)._1 shouldBe
        current.properties(MvMetadata.TargetDeltaTableIdKey)
      assertMvCorrect(view, second)
      spark.sql(s"INSERT INTO $orders VALUES (6,1),(7,1)").collect()
      spark.sql(guarded).collect()
      assertMvCorrect(view, second)
      generation(path) shouldBe deployed
      generation(old.location) shouldBe predecessor
      spark.read.format("delta").load(path).createOrReplaceTempView("rr13_retained")
      assertMvCorrect("rr13_retained", second.replace("WHERE v = 1", "WHERE v = 1 AND id <= 3"))
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
