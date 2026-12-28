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
  MvCatalog,
  OpenIvmInputRebaselineRequiredException
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class IdleSourceCheckpointSpec extends IvmParitySpecBase("idle-source-checkpoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.databricks.delta.schema.autoMerge.enabled"                 -> "true",
    "spark.sql.session.timeZone"                                      -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false"
  )

  private val baselineVersion = 9L
  private val queryHash       = "0123456789abcdef0123456789abcdef"

  private final class Fixture(
      val source: String,
      val lookup: String,
      val view: String,
      val body: String,
      val sourceLogDir: File,
      val logDir: File
  )

  private def refreshOutcome(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$queryHash' IF EXISTS").head().getAs[String]("outcome")

  private def watermarks(view: String): Map[String, Long] = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
  }

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  private def fixture(
      tag: String,
      projectLookup: Boolean = false,
      seedSourceToBaseline: Boolean = false,
      skipListed: Boolean = false,
      sourceDatabase: String = "default"
  ): Fixture = {
    if (sourceDatabase != "default") sql(s"CREATE DATABASE IF NOT EXISTS $sourceDatabase")
    val source = s"$sourceDatabase.iscp_${tag}_source"
    val lookup = s"$sourceDatabase.iscp_${tag}_lookup"
    val view   = s"iscp_${tag}_view"
    val body =
      if (projectLookup) s"SELECT id,label FROM $lookup"
      else s"SELECT s.id,s.v,l.label FROM $source s LEFT JOIN $lookup l ON s.id=l.id"
    sql(s"CREATE TABLE $source(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,10),(2,20)")
    if (seedSourceToBaseline)
      for (seed <- 2L to baselineVersion) sql(s"ALTER TABLE $source SET TBLPROPERTIES ('probe.seed'='$seed')")
    sql(s"CREATE TABLE $lookup(id INT, label INT) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES (1,100)")
    sql(s"INSERT INTO $lookup VALUES (2,200)")
    for (seed <- 3L to baselineVersion) sql(s"ALTER TABLE $lookup SET TBLPROPERTIES ('probe.seed'='$seed')")
    val create =
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$queryHash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    if (skipListed) {
      val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
      spark.conf.set(key, sourceDatabase)
      try sql(create)
      finally spark.conf.unset(key)
    } else sql(create)

    val previous = DeltaTableVersion.requireSnapshot(spark, lookup)
    previous.version shouldBe baselineVersion
    previous.metadata.configuration.contains("delta.checkpointInterval") shouldBe false
    val sourceSnapshot = DeltaTableVersion.requireSnapshot(spark, source)
    if (seedSourceToBaseline) sourceSnapshot.version shouldBe baselineVersion
    val sourceLogDir = new File(sourceSnapshot.deltaLog.logPath.toUri)
    val logDir       = new File(previous.deltaLog.logPath.toUri)
    val aged         = System.currentTimeMillis() - 31L * 24 * 60 * 60 * 1000
    Seq(sourceLogDir, logDir).foreach(
      _.listFiles()
        .filter(file => file.isFile && !file.getName.startsWith("."))
        .foreach(file => file.setLastModified(aged) shouldBe true)
    )
    DeltaLog.clearCache()
    refreshMv(view)
    assertMvCorrect(view, body)
    new Fixture(source, lookup, view, body, sourceLogDir, logDir)
  }

  private def createUnprovableSkippedHistory(input: Fixture): Unit = {
    sql(
      s"MERGE INTO ${input.source} AS target USING (SELECT 1 AS id, 11 AS v) AS updates " +
        "ON target.id = updates.id WHEN MATCHED THEN UPDATE SET v = updates.v"
    )
    sql(
      s"MERGE INTO ${input.source} AS target USING (SELECT 1 AS id, 12 AS v) AS updates " +
        "ON target.id = updates.id WHEN MATCHED THEN UPDATE SET v = updates.v"
    )
    sql(s"ALTER TABLE ${input.source} ADD COLUMNS (unused INT)")
    removeExpiredHistory(input.source)
  }

  private def removeExpiredHistory(table: String): Unit = {
    val snapshot = DeltaTableVersion.requireSnapshot(spark, table)
    if (snapshot.version > baselineVersion) {
      val dir = new File(snapshot.deltaLog.logPath.toUri)
      dir.listFiles().exists(_.getName.startsWith(f"${baselineVersion + 1}%020d.checkpoint")) shouldBe true
      for (version <- 0L to baselineVersion) {
        val entry = new File(dir, f"$version%020d.json")
        if (entry.exists()) entry.delete() shouldBe true
      }
      DeltaLog.clearCache()
      DeltaTableVersion.requireSnapshot(spark, table).version shouldBe snapshot.version
    }
  }

  private def assertExpiredBaseline(input: Fixture): Unit = {
    removeExpiredHistory(input.lookup)
    removeExpiredHistory(input.source)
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

  it("refreshes an incremental projection after its source baseline snapshot expires") {
    val input = fixture("projection", projectLookup = true)
    sql(s"UPDATE ${input.lookup} SET label=101 WHERE id=1")
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 1L
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    assertExpiredBaseline(input)
    assertUpdateFeed(log, end)

    refreshOutcome(input.view) shouldBe "incremental_executed"
    assertMvCorrect(input.view, input.body)
    watermarks(input.view).values should contain(end)
  }

  it("keeps skip-listed rows while advancing over expired update and delete commits") {
    val input = fixture(
      "skiplisted",
      seedSourceToBaseline = true,
      skipListed = true,
      sourceDatabase = "iscp_skiplisted_db"
    )
    val policies = DeltaInputs.recordedPolicies(MvCatalog.lookup(spark, TableIdentifier(input.view)).get)
    policies.values.map(_.skip).toSet shouldBe Set(true)

    sql(s"UPDATE ${input.source} SET v=11 WHERE id=1")
    sql(s"UPDATE ${input.lookup} SET label=101 WHERE id=1")
    sql(s"INSERT INTO ${input.source} VALUES (3,30)")
    sql(s"INSERT INTO ${input.lookup} VALUES (3,300)")
    sql(s"DELETE FROM ${input.source} WHERE id=2")
    sql(s"DELETE FROM ${input.lookup} WHERE id=2")
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 3L
    assertExpiredBaseline(input)
    val sourceLog = DeltaTableVersion.requireSnapshot(spark, input.source).deltaLog
    intercept[Exception](sourceLog.getSnapshotAt(baselineVersion))

    refreshOutcome(input.view) shouldBe "incremental_executed"
    val expected = "SELECT * FROM VALUES (1,10,100),(1,10,100),(2,20,200),(3,30,300) AS t(id,v,label)"
    assertMvCorrect(input.view, expected)
    watermarks(input.view).values.toSet shouldBe Set(end)
  }

  it("refuses to rebaseline when skip-listed history is unprovable") {
    val sourceDatabase = "iscp_skiplisted_failure_db"
    val input = fixture(
      "skiplisted_failure",
      seedSourceToBaseline = true,
      skipListed = true,
      sourceDatabase = sourceDatabase
    )
    val beforeRows   = "SELECT * FROM VALUES (1,10,100),(1,10,100),(2,20,200) AS t(id,v,label)"
    val beforeCursor = watermarks(input.view)
    val beforeTarget = mvDataVersion(input.view)

    createUnprovableSkippedHistory(input)
    DeltaTableVersion.requireLatest(spark, input.source) shouldBe baselineVersion + 3L
    new File(input.sourceLogDir, f"$baselineVersion%020d.json").exists() shouldBe false
    val sourceLog = DeltaTableVersion.requireSnapshot(spark, input.source).deltaLog
    intercept[Exception](sourceLog.getSnapshotAt(baselineVersion))
    val failure = messages(intercept[Exception](refreshMv(input.view)))
    failure should include("skipChangeCommits=true")
    failure should include(OpenIvmInputRebaselineRequiredException.remedy(input.view))
    failure should not include ("DROP MATERIALIZED VIEW")
    assertMvCorrect(input.view, beforeRows)
    watermarks(input.view) shouldBe beforeCursor
    mvDataVersion(input.view) shouldBe beforeTarget

    val refusal = messages(
      intercept[Exception](sql(s"ALTER MATERIALIZED VIEW ${input.view} RESUME INPUTS FROM CURRENT SNAPSHOT"))
    )
    refusal should include("OPENIVM_INPUT_REBASELINE_REQUIRED")
    refusal should include(input.source)
    refusal should include("No source cursor or target rows were advanced")
    assertMvCorrect(input.view, beforeRows)
    watermarks(input.view) shouldBe beforeCursor
    mvDataVersion(input.view) shouldBe beforeTarget
  }

  it("names unavailable skipped history when AUTO resumes inputs") {
    val input = fixture(
      "auto_skiplisted_failure",
      seedSourceToBaseline = true,
      skipListed = true,
      sourceDatabase = "iscp_auto_skiplisted_db"
    )
    sql(s"ALTER MATERIALIZED VIEW ${input.view} SET REFRESH POLICY AUTO")
    val beforeRows   = "SELECT * FROM VALUES (1,10,100),(1,10,100),(2,20,200) AS t(id,v,label)"
    val beforeCursor = watermarks(input.view)
    val beforeTarget = mvDataVersion(input.view)

    createUnprovableSkippedHistory(input)
    DeltaTableVersion.requireLatest(spark, input.source) shouldBe baselineVersion + 3L
    val refusal = messages(
      intercept[Exception](sql(s"ALTER MATERIALIZED VIEW ${input.view} RESUME INPUTS FROM CURRENT SNAPSHOT"))
    )
    refusal should include("OPENIVM_INPUT_REBASELINE_REQUIRED")
    refusal should include(input.source)
    refusal should include("Delta version")
    refusal should include("Restore the missing Delta history and retry")
    assertMvCorrect(input.view, beforeRows)
    watermarks(input.view) shouldBe beforeCursor
    mvDataVersion(input.view) shouldBe beforeTarget
  }

  it("refreshes incrementally after maintenance-only OPTIMIZE checkpoints v10") {
    val input = fixture("optimize")
    sql(s"OPTIMIZE ${input.lookup}").collect()
    val end = DeltaTableVersion.requireLatest(spark, input.lookup)
    end shouldBe baselineVersion + 1L
    val log = DeltaTableVersion.requireSnapshot(spark, input.lookup).deltaLog
    assertExpiredBaseline(input)
    log.getChanges(end, failOnDataLoss = true).next()._1 shouldBe end

    refreshOutcome(input.view) shouldBe "noop_fast_exit"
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
