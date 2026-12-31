package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmCreateNotAdoptedException
}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

private[commands] object ColdCreateProof {
  val view                       = "default.ccp717_view"
  def source(root: Path): String = s"delta.`${root.resolve("source")}`"
  def query(root: Path, backed: Boolean): String =
    if (backed) s"SELECT v, SUM(v) AS s, COUNT(*) AS n FROM ${source(root)} WHERE ok GROUP BY v"
    else s"SELECT v FROM ${source(root)} WHERE ok"
  def declaration(root: Path, hash: Boolean, backed: Boolean, body: Option[String] = None): String = {
    val properties =
      if (hash) s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa') "
      else ""
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view ${properties}REFRESH POLICY INCREMENTAL STRICT AS " +
      body.getOrElse(query(root, backed))
  }

  def start(root: Path, epoch: Int): SparkSession = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("cold-create-proof")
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
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.CatalogBackendKey, "rocksdb")
      .config(FeatureGate.StatePathKey, root.resolve(s"state-$epoch").toString)
      .config(FeatureGate.StateSyncUriKey, root.resolve("sync").toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    OpenIvmStateSync.maybeRestore(spark)
    MvCatalog.ensureTables(spark)
    spark
  }

  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val hash   = args(1).toBoolean
    val backed = args(2).toBoolean
    val spark  = start(root, 0)
    spark
      .sql(
        s"CREATE TABLE ${source(root)} (v INT, ok BOOLEAN) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      .collect()
    spark.sql(s"INSERT INTO ${source(root)} VALUES (7,true),(7,true),(8,false)").collect()
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path   = MvCommandHelper.mvLocation(spark, if (backed) MvCommandHelper.dataTableId(name) else name)
      val target = DeltaTableVersion.requireSnapshot(spark, path)
      Files.write(root.resolve("barrier"), Seq(path, target.metadata.id, target.version.toString).asJava, UTF_8)
      Runtime.getRuntime.halt(73)
    } {
      spark.sql(declaration(root, hash, backed)).collect()
    }
  }
}

class ColdCreateProofSpec extends AnyFunSpec with Matchers {
  import ColdCreateProof._

  private def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def cold(hash: Boolean, backed: Boolean)(run: (SparkSession, Path, String, String) => Unit): Unit = {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "ccp717-")
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val options = sys.props.toSeq.collect { case (key, value) if key.startsWith("spark.") => s"-D$key=$value" }
    val process = new ProcessBuilder(
      (Seq(
        Paths.get(sys.props("java.home"), "bin", "java").toString,
        "-Xmx2g"
      ) ++ modules ++ options ++ Seq(
        "-cp",
        sys.props("java.class.path"),
        "org.openivm.spark.commands.ColdCreateProof",
        root.toString,
        hash.toString,
        backed.toString
      )): _*
    )
      .redirectErrorStream(true)
      .redirectOutput(root.resolve("writer.log").toFile)
      .start()
    try {
      process.waitFor(300, TimeUnit.SECONDS) shouldBe true
      withClue(s"see ${root.resolve("writer.log")}: ") { process.exitValue() shouldBe 73 }
    } finally if (process.isAlive) process.destroyForcibly()
    val barrier = Files.readAllLines(root.resolve("barrier"), UTF_8).asScala
    barrier(2) shouldBe "0"
    Files.exists(root.resolve("state-1")) shouldBe false
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = start(root, 1)
    try run(spark, root, barrier(0), barrier(1))
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  for ((hash, backed) <- Seq(false -> false, true -> false, false -> true)) {
    it(s"adopts only its exact cold load and original cut (client hash=$hash, backing table=$backed)") {
      cold(hash, backed) { (spark, root, location, id) =>
        val unrelated = s"delta.`${root.resolve("unrelated")}`"
        spark.sql(s"CREATE TABLE $unrelated (id INT) USING DELTA").collect()
        spark.sql(s"ALTER TABLE $unrelated ADD COLUMNS (extra STRING)").collect()
        if (spark.version.startsWith("4.1.")) {
          val setting = "spark.sql.collation.allowInMapKeys"
          spark.conf.getAll.get(setting) shouldBe Some("false")
          spark.conf.set(setting, "true")
          intercept[OpenIvmCreateNotAdoptedException] {
            spark.sql(declaration(root, hash, backed)).collect()
          }
          spark.conf.set(setting, "false")
        }
        val before     = DeltaTableVersion.requireSnapshot(spark, location)
        val properties = before.metadata.configuration
        val proof      = CreateRecoveryProof.stagedPath(spark, location, properties(CreateCommitReceipt.TokenKey), 0)
        val fs         = proof.getFileSystem(spark.sessionState.newHadoopConf())
        val parked     = new HadoopPath(proof.getParent, "withheld-proof")
        fs.rename(proof, parked) shouldBe true
        try {
          intercept[OpenIvmCreateNotAdoptedException] {
            spark.sql(declaration(root, hash, backed)).collect()
          }.getMessage should include("proof")
        } finally fs.rename(parked, proof) shouldBe true
        intercept[OpenIvmCreateNotAdoptedException] {
          spark
            .sql(declaration(root, hash, backed, Some(query(root, backed).replace("WHERE ok", "WHERE ok AND v > 7"))))
            .collect()
        }
        val original = spark.read.format("delta").load(location)
        val visible  = if (backed) Seq("v", "s", "n") else Seq("v")
        sameBag(original.selectExpr(visible: _*), spark.sql(query(root, backed)))
        spark.sql(s"INSERT INTO ${source(root)} VALUES (9,true)").collect()
        val sourceSnapshot = DeltaTableVersion.requireSnapshot(spark, root.resolve("source").toString)
        val dataFs         = sourceSnapshot.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
        val files = sourceSnapshot.allFiles.collect().toSeq.map { add =>
          val file = new HadoopPath(sourceSnapshot.deltaLog.dataPath, add.path)
          file -> new HadoopPath(file.getParent, file.getName + ".withheld")
        }
        files.foreach { case (file, parkedFile) => dataFs.rename(file, parkedFile) shouldBe true }
        try spark.sql(declaration(root, hash, backed)).collect()
        finally files.foreach { case (file, parkedFile) => dataFs.rename(parkedFile, file) shouldBe true }
        val after = DeltaTableVersion.requireSnapshot(spark, location)
        (after.metadata.id, after.version, after.metadata.configuration) shouldBe ((id, 0L, properties))
        val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
        val meta = MvCatalog.lookup(spark, name).get
        meta.lastVersion shouldBe 0L
        val watermarks = properties.filter(_._1.startsWith(MvMetadata.WatermarkKeyPrefix))
        watermarks should not be empty
        watermarks.foreach { case (key, value) =>
          meta.properties.get(key) shouldBe Some(value)
        }
        sameBag(spark.table(view).selectExpr(visible: _*), original.selectExpr(visible: _*))
        spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        sameBag(spark.table(view).selectExpr(visible: _*), spark.sql(query(root, backed)))
      }
    }
  }

  it("refuses a foreign table carrying the abandoned load's properties without adopting or changing it") {
    cold(hash = true, backed = false) { (spark, root, location, _) =>
      val original = DeltaTableVersion.requireSnapshot(spark, location)
      val target   = new HadoopPath(location)
      val parked   = new HadoopPath(target.getParent, target.getName + "-original")
      val fs       = target.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(target, parked) shouldBe true
      DeltaLog.invalidateCache(spark, target)
      val props = MvCommandHelper.renderTableProperties(original.metadata.configuration).mkString(",")
      spark.sql(s"CREATE TABLE delta.`$location` USING DELTA TBLPROPERTIES ($props) AS SELECT 42 AS v").collect()
      val foreign = DeltaTableVersion.requireSnapshot(spark, location)
      intercept[OpenIvmCreateNotAdoptedException] {
        spark.sql(declaration(root, hash = true, backed = false)).collect()
      }
      val after = DeltaTableVersion.requireSnapshot(spark, location)
      (after.metadata.id, after.version) shouldBe ((foreign.metadata.id, foreign.version))
      sameBag(spark.read.format("delta").load(location), spark.sql("SELECT 42 AS v"))
      sameBag(spark.read.format("delta").load(parked.toString), spark.sql("SELECT 7 AS v UNION ALL SELECT 7"))
    }
  }

  it("refuses later row commits on the original table identity without modifying its history") {
    cold(hash = false, backed = false) { (spark, root, location, id) =>
      spark.sql(s"INSERT INTO delta.`$location` VALUES (42)").collect()
      val changed = DeltaTableVersion.requireSnapshot(spark, location)
      changed.metadata.id shouldBe id
      changed.version shouldBe 1L
      intercept[OpenIvmCreateNotAdoptedException] {
        spark.sql(declaration(root, hash = false, backed = false)).collect()
      }
      val after = DeltaTableVersion.requireSnapshot(spark, location)
      (after.metadata.id, after.version) shouldBe ((id, 1L))
      sameBag(
        spark.read.format("delta").load(location),
        spark.sql("SELECT 7 AS v UNION ALL SELECT 7 UNION ALL SELECT 42")
      )
    }
  }
}
