package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class IdleSourceCheckpointSpec extends IvmParitySpecBase("idle-source-checkpoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.databricks.delta.schema.autoMerge.enabled"                 -> "true",
    "spark.sql.session.timeZone"                                      -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false"
  )

  private val baselineVersion = 9L
  private val queryHash       = "0123456789abcdef0123456789abcdef"

  private final class Fixture(
      val source: String,
      val lookup: String,
      val view: String,
      val body: String,
      val logDir: File
  )

  private def refreshOutcome(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$queryHash' IF EXISTS").head().getAs[String]("outcome")

  private def watermarks(view: String): Map[String, Long] = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
  }

  private def fixture(tag: String): Fixture = {
    val source = s"default.iscp_${tag}_source"
    val lookup = s"default.iscp_${tag}_lookup"
    val view   = s"iscp_${tag}_view"
    val body   = s"SELECT s.id,s.v,l.label FROM $source s LEFT JOIN $lookup l ON s.id=l.id"
    sql(s"CREATE TABLE $source(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,10),(2,20)")
    sql(s"CREATE TABLE $lookup(id INT, label INT) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES (1,100)")
    sql(s"INSERT INTO $lookup VALUES (2,200)")
    for (seed <- 3L to baselineVersion) sql(s"ALTER TABLE $lookup SET TBLPROPERTIES ('probe.seed'='$seed')")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$queryHash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )

    val previous = DeltaTableVersion.requireSnapshot(spark, lookup)
    previous.version shouldBe baselineVersion
    previous.metadata.configuration.contains("delta.checkpointInterval") shouldBe false
    val logDir = new File(previous.deltaLog.logPath.toUri)
    val aged   = System.currentTimeMillis() - 31L * 24 * 60 * 60 * 1000
    logDir
      .listFiles()
      .filter(file => file.isFile && !file.getName.startsWith("."))
      .foreach(file => file.setLastModified(aged) shouldBe true)
    DeltaLog.clearCache()
    refreshMv(view)
    assertMvCorrect(view, body)
    new Fixture(source, lookup, view, body, logDir)
  }

  private def assertExpiredBaseline(input: Fixture): Unit = {
    new File(input.logDir, f"$baselineVersion%020d.json").exists() shouldBe false
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    intercept[Exception](log.getSnapshotAt(baselineVersion))
  }

  private def assertUpdateFeed(log: DeltaLog, end: Long): Unit = {
    log.getChanges(end, failOnDataLoss = true).next()._1 shouldBe end
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", end)
      .option("endingVersion", end)
      .load(log.dataPath.toString)
    feed.filter("_change_type = 'update_preimage'").count() shouldBe 1L
    feed.filter("_change_type = 'update_postimage'").count() shouldBe 1L
  }

  it("refreshes incrementally after the first post-idle UPDATE checkpoints v10") {
    val input = fixture("update")
    sql(s"UPDATE ${input.lookup} SET label=101 WHERE id=1")
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 1L
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    assertExpiredBaseline(input)
    assertUpdateFeed(log, end)

    refreshOutcome(input.view) shouldBe "incremental_executed"
    assertMvCorrect(input.view, input.body)
    watermarks(input.view).values should contain(end)
    refreshMv(input.view)
    assertMvCorrect(input.view, input.body)
  }

  it("refreshes incrementally after maintenance-only OPTIMIZE checkpoints v10") {
    val input = fixture("optimize")
    sql(s"OPTIMIZE ${input.lookup}").collect()
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 1L
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    assertExpiredBaseline(input)
    log.getChanges(end, failOnDataLoss = true).next()._1 shouldBe end

    refreshOutcome(input.view) shouldBe "incremental_executed"
    assertMvCorrect(input.view, input.body)
    watermarks(input.view).values should contain(end)
  }

  it("refuses a missing CDF file without changing rows or source watermarks") {
    val input        = fixture("missing_cdf")
    val beforeRows   = "SELECT * FROM VALUES (1,10,100),(1,10,100),(2,20,200) AS t(id,v,label)"
    val beforeCursor = watermarks(input.view)
    val beforeTarget = mvDataVersion(input.view)
    sql(s"UPDATE ${input.lookup} SET label=101 WHERE id=1")
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 1L
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    assertExpiredBaseline(input)
    assertUpdateFeed(log, end)
    val changeFile = log
      .getChanges(end, failOnDataLoss = true)
      .next()
      ._2
      .collectFirst { case file: AddCDCFile => new File(new Path(log.dataPath, file.path).toUri) }
      .get
    changeFile.exists() shouldBe true
    changeFile.delete() shouldBe true
    CdfChangeAvailability.unavailableReason(spark, input.lookup, baselineVersion, end).get should include(
      "change data files no longer exist"
    )

    val failure = intercept[IllegalStateException](refreshMv(input.view))
    failure.getMessage should include("cdf_change_data_unavailable")
    assertMvCorrect(input.view, beforeRows)
    watermarks(input.view) shouldBe beforeCursor
    mvDataVersion(input.view) shouldBe beforeTarget
  }
}
