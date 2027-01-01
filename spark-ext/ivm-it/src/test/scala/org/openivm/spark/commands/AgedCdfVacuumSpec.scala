package org.openivm.spark.commands

import java.io.File
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.apache.spark.sql.delta.files.TahoeChangeFileIndex
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

private[spark] trait CdfAgeFixture {
  self: IvmParitySpecBase with CdfMode =>

  // With in-commit timestamps disabled Delta dates a version by its log file.
  protected def ageCommits(tableOrPath: String): Unit = {
    val log  = DeltaTableVersion.requireSnapshot(spark, tableOrPath).deltaLog
    val aged = System.currentTimeMillis() - 8L * 24 * 60 * 60 * 1000
    new File(log.logPath.toUri)
      .listFiles()
      .filter(file => file.isFile && !file.getName.startsWith("."))
      .foreach(file => file.setLastModified(aged) shouldBe true)
    DeltaLog.clearCache()
  }

  protected def checkNativeReader(table: String, version: Long): Unit = {
    def read() = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version)
      .table(table)
      .collect()
    if (spark.version.startsWith("4."))
      intercept[Exception](read()).getMessage should include(
        "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"
      )
    else read()
  }
}

class AgedCdfVacuumSpec extends IvmParitySpecBase("aged-cdf-vacuum") with CdfMode with CdfAgeFixture {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StrictRepairEnabledKey   -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def vacuumDuring[A](table: String, change: Path, detached: Boolean)(body: => A): A = {
    val cleaner = spark.newSession()
    cleaner.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    cleaner.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val fs = change.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(change) shouldBe true
    val fired = new AtomicBoolean()
    val saved = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = {
        val atBoundary = plan.exists {
          case rows: LogicalRDD if detached =>
            rows.rdd.isCheckpointed && rows.output.exists(_.name == "_change_type") && rows.output.exists(
              _.name == "tag"
            )
          case scan: LogicalRelation if !detached =>
            scan.relation match {
              case files: HadoopFsRelation => files.location.isInstanceOf[TahoeChangeFileIndex]
              case _                       => false
            }
          case _ => false
        }
        if (atBoundary && fired.compareAndSet(false, true)) cleaner.sql(s"VACUUM $table RETAIN 0 HOURS").collect()
        plan
      }
    }
    val result =
      try body
      finally spark.experimental.extraOptimizations = saved
    fired.get() shouldBe true
    fs.exists(change) shouldBe false
    result
  }

  for (shape <- Seq("projection", "aggregate", "local", "lookup"); strict <- Seq(false, true)) {
    val policy = if (strict) "INCREMENTAL STRICT" else "AUTO"
    it(s"refuses a VACUUM racing an aged $shape scan under $policy and handles the missing file on retry") {
      val prefix = s"acv_${shape}_$strict"
      val table  = s"${prefix}_src"
      val mv     = s"${prefix}_mv"
      val local  = shape == "local" || shape == "lookup"
      sql(
        s"CREATE TABLE $table (id INT, v INT, tag STRING) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='false')"
      )
      sql(s"INSERT INTO $table VALUES (1,10,'a'), (2,20,'b')")
      val query = shape match {
        case "aggregate"  => s"SELECT id, COUNT(*) AS n, SUM(v) AS s FROM $table GROUP BY id"
        case "projection" => s"SELECT id, v FROM $table WHERE v > 0"
        case "local"      => s"SELECT id, tag FROM $table"
        case "lookup" =>
          sql(s"CREATE TABLE ${prefix}_driver (id INT, n INT, owner INT) USING DELTA")
          sql(s"INSERT INTO ${prefix}_driver VALUES (1, 1, 1), (2, 2, 2)")
          s"SELECT d.id, d.n, l.tag FROM ${prefix}_driver d LEFT JOIN " +
            s"(SELECT id, max(tag) tag FROM $table GROUP BY id) l ON d.owner = l.id"
      }
      val input =
        if (local) query.replace(table, s"$table WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')") else query
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS $input"
      )
      def refresh(): (String, String) = {
        val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
        row.getAs[String]("outcome") -> row.getAs[String]("reason")
      }
      def progress = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
        val name = MvCommandHelper.metaName(meta.name)
        (
          mvDataVersion(mv),
          meta,
          CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
          RetainedDeltaRows.pending(spark, name),
          spark.table(mv).collect().map(_.toString).sorted.toSeq
        )
      }
      assertMvCorrect(mv, query)
      val before = progress
      sql(s"UPDATE $table SET v=11, tag='c' WHERE id=1")
      val log    = DeltaTableVersion.deltaLogOption(spark, table).get
      val update = log.update().version
      val change = log
        .getChanges(update, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst { case file: AddCDCFile => new Path(log.dataPath, file.path) }
        .get
      ageCommits(table)
      sql(s"INSERT INTO $table VALUES (3,30,'d')")

      // Cross the admission check, then delete the exact CDC file before Spark opens the scan.
      val raced  = vacuumDuring(table, change, detached = false)(intercept[Exception](refresh()))
      val reason = if (local) "Delta input history is unavailable" else "cdf_rebaseline"
      val remedy =
        if (local) s"ALTER MATERIALIZED VIEW $mv RESUME INPUTS FROM CURRENT SNAPSHOT"
        else s"REFRESH MATERIALIZED VIEW `$mv` FULL"
      raced.getMessage should (include(reason) and include(remedy))
      progress shouldBe before
      if (strict) {
        val refused = intercept[Exception](refresh())
        refused.getMessage should include(reason)
        progress shouldBe before
        val typed = refused.asInstanceOf[org.apache.spark.SparkThrowable]
        SparkCommandCompat.errorCondition(typed) shouldBe Some("OPENIVM_INPUT_REBASELINE_REQUIRED")
        typed.getSqlState shouldBe "55000"
        refused.getMessage should include(remedy)
        sql(remedy).collect()
        progress._2.refreshPolicy shouldBe org.openivm.spark.common.RefreshPolicy.IncrementalStrict
      } else
        refresh() shouldBe (if (local) "correctness_repair_executed" -> "delta_input_history_rebuilt"
                            else "full_refresh_executed"             -> "cdf_rebaseline")
      assertMvCorrect(mv, query)
      val latest = DeltaTableVersion.latest(spark, table)
      if (strict && !local)
        progress._2.changeWatermarks(s"default.$table") shouldBe org.openivm.spark.common.ChangeWatermark
          .DeltaVersion(latest)
      else progress._3(s"default.$table") shouldBe latest
    }
  }

  it("refuses a VACUUM racing a fresh parent change after a quiet week, then allows AUTO recovery") {
    val parent = "acv_parent"
    val child  = "acv_child"
    val query  = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM acv_items GROUP BY k"
    val policy =
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE acv_items (k STRING, v INT) USING DELTA")
    sql("INSERT INTO acv_items VALUES ('a',10), ('b',20)")
    sql(s"CREATE MATERIALIZED VIEW $parent $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child $policy AS SELECT k, total FROM $parent WHERE total > 15")
    val location = mvDataLocation(parent)
    def progress = (
      mvDataVersion(child),
      MvCatalog.lookup(spark, TableIdentifier(child)),
      CdfWatermarkCatalog.get(spark, child, s"default.$parent")
    )
    def refresh() = sql(s"REFRESH MATERIALIZED VIEW $child EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val saved     = progress
    ageCommits(location)
    sql("INSERT INTO acv_items VALUES ('b',-10)")
    refreshMv(parent)
    val log = DeltaTableVersion.deltaLogOption(spark, location).get
    val change = log
      .getChanges(log.update().version, failOnDataLoss = true)
      .next()
      ._2
      .collectFirst { case file: AddCDCFile => new Path(log.dataPath, file.path) }
      .get
    val failure = vacuumDuring(s"delta.`$location`", change, detached = false)(intercept[Exception](refresh()))
    failure.getMessage should (include("cdf_rebaseline") and include(s"REFRESH MATERIALIZED VIEW `$child` FULL"))
    progress shouldBe saved
    intercept[Exception](refresh()).getMessage should include("cdf_rebaseline")
    progress shouldBe saved
    sql(s"ALTER MATERIALIZED VIEW $child SET REFRESH POLICY AUTO")
    val rebuilt = refresh()
    rebuilt.getAs[String]("outcome") shouldBe "full_refresh_executed"
    rebuilt.getAs[String]("reason") shouldBe "cdf_rebaseline"
    assertMvCorrect(child, s"SELECT k, total FROM ($query) p WHERE total > 15")
  }

  Seq(false, true).foreach { local =>
    it(s"uses only detached byte-exact change images when VACUUM follows the proof (local input: $local)") {
      val table   = s"acv_bytes_${local}_src"
      val mv      = s"acv_bytes_${local}_mv"
      val query   = s"SELECT id, tag FROM $table"
      val options = if (local) " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')" else ""
      sql(s"CREATE TABLE $table (id INT, tag STRING) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1,CAST(X'80' AS STRING)), (2,CAST(X'EFBFBD' AS STRING))")
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query$options"
      )
      sql(s"UPDATE $table SET tag=CAST(X'FF' AS STRING) WHERE id=1")
      val log = DeltaTableVersion.deltaLogOption(spark, table).get
      val change = log
        .getChanges(log.update().version, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst { case file: AddCDCFile =>
          new Path(log.dataPath, file.path)
        }
        .get
      ageCommits(table)
      sql(s"INSERT INTO $table VALUES (3,NULL),(3,NULL)")
      val end = DeltaTableVersion.latest(spark, table)
      val row = vacuumDuring(table, change, detached = true) {
        sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      }
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
      CdfWatermarkCatalog.get(spark, mv, s"default.$table") shouldBe Some(end)
    }
  }
}
