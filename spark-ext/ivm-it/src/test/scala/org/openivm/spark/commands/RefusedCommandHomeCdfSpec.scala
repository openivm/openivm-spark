package org.openivm.spark.commands

import java.io.File
import java.nio.file.Files

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{
  FeatureGate,
  LakehouseHomeConflictException,
  LakehouseRoots,
  OpenIvmViewStateLostException
}
import org.openivm.spark.common.rocksdb.OpenIvmStateBarrier
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** An application that names no state-sync location keeps its OpenIVM state where its first view or streaming table
  * decides (#473). A command that is refused before it changes anything, or a probe, leaves no OpenIVM state on the
  * driver and decides nothing, so the next command decides (#487). One that maintains a view decides.
  */
class RefusedCommandHomeCdfSpec extends IvmParitySpecBase("refused-command-home") with CdfMode {

  private def lake  = s"file:$warehouseDir/rch_lake"
  private def lake2 = s"file:$warehouseDir/rch_lake2"
  private def state = s"$warehouseDir/rch-state"

  private def conf = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                      -> state,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false"
  )

  override protected def extraSparkConf: Map[String, String] = conf

  // Like a Fabric session, open no OpenIVM state before the first view command decides where it lives.
  override protected def startSpark(extraConf: Map[String, String]): Unit = {
    val builder = SparkSession
      .builder()
      .master(sparkMaster)
      .appName(s"openivm-spark-$specSlug-$modeLabel")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", changeFeedMode.value)
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
    extraConf.foreach { case (k, v) => builder.config(k, v) }
    spark = builder.getOrCreate()
  }

  // A new driver, whose local state starts empty.
  private def newDriver(): Unit = {
    stopSpark()
    deleteDir(new File(state))
    startSpark(conf)
  }

  private val Hash      = "0123456789abcdef0123456789abcdef"
  private val lakeQuery = "SELECT k, COUNT(*) AS n FROM rch_lk.src GROUP BY k"
  private val outQuery  = "SELECT id, v FROM rch_pl.src"

  // The driver holds no file of OpenIVM's local state.
  private def noLocalState(): Unit = {
    val root = OpenIvmStateBarrier.root(spark)
    val held =
      if (!Files.exists(root)) Nil
      else {
        val paths = Files.walk(root)
        try paths.iterator().asScala.filter(Files.isRegularFile(_)).toList
        finally paths.close()
      }
    held shouldBe empty
  }

  private def lost(statement: String): Unit = {
    val failure = intercept[Exception](sql(statement).collect())
    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .exists(_.isInstanceOf[OpenIvmViewStateLostException]) shouldBe true
  }

  // A lakehouse's view, created by an application whose first view is in the lakehouse, and a view outside every
  // lakehouse, created and refreshed by one whose first view is outside them, whose state stays with its driver.
  private def setUp(): Unit = {
    sql(s"CREATE DATABASE rch_lk LOCATION '$lake/Tables/rch_lk'")
    sql("CREATE TABLE rch_lk.src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rch_lk.src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW rch_lk.v_lake AS $lakeQuery")
    newDriver()
    sql("CREATE DATABASE rch_pl")
    sql("CREATE TABLE rch_pl.src (id INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rch_pl.src VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW rch_pl.v_out AS $outQuery")
    sql("INSERT INTO rch_pl.src VALUES (2, 20)")
    refreshMv("rch_pl.v_out")
    assertMvCorrect("rch_pl.v_out", outQuery)
  }

  it("decides no home at a refused command or a probe, so the next view keeps its lakehouse's state") {
    setUp()
    newDriver()
    lost("REFRESH MATERIALIZED VIEW rch_pl.v_out")
    sql(s"SHOW OPENIVM REFRESH ELIGIBILITY rch_pl.v_out EXPECT QUERY HASH '$Hash'")
      .head()
      .getAs[String]("reason") shouldBe
      "state_lost"
    noLocalState()
    sql("INSERT INTO rch_lk.src VALUES (1, 5), (3, 30)")
    refreshMv("rch_lk.v_lake")
    assertMvCorrect("rch_lk.v_lake", lakeQuery)
    LakehouseRoots.home(spark).map(home => new File(new java.net.URI(home)).getCanonicalPath) shouldBe
      Some(new File(s"$warehouseDir/rch_lake").getCanonicalPath)
  }

  it("decides the home at a command that maintains a view, as before") {
    newDriver()
    sql("DROP MATERIALIZED VIEW rch_pl.v_out")
    spark.catalog.tableExists("rch_pl.v_out") shouldBe false
    val conflict = intercept[LakehouseHomeConflictException](sql("REFRESH MATERIALIZED VIEW rch_lk.v_lake").collect())
    Seq("rch_lk.v_lake", "rch_pl.v_out", "Nothing was changed").foreach(text =>
      conflict.getMessage should include(text)
    )
    newDriver()
    sql("INSERT INTO rch_lk.src VALUES (4, 40)")
    refreshMv("rch_lk.v_lake")
    assertMvCorrect("rch_lk.v_lake", lakeQuery)
  }

  it("decides no home at a VERIFY or an evidence read that fails, so the next view keeps its lakehouse's state") {
    newDriver()
    sql(s"CREATE DATABASE rch_lk2 LOCATION '$lake2/Tables/rch_lk2'")
    intercept[Exception](sql("VERIFY MATERIALIZED VIEW rch_lk2.v_none").collect())
    intercept[Exception](RefreshEvidence.evidence(spark, "rch_lk2.v_none", Hash))
    LakehouseRoots.home(spark) shouldBe None
    sql("INSERT INTO rch_lk.src VALUES (5, 50)")
    refreshMv("rch_lk.v_lake")
    assertMvCorrect("rch_lk.v_lake", lakeQuery)
  }
}
