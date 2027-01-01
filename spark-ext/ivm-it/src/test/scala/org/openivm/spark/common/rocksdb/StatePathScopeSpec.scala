package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.Files

import io.delta.tables.DeltaTable
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.DeltaInputPlan
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** dbt issues CREATE IF NOT EXISTS for every model on every run, and for a view whose inputs skip change commits that
  * statement checks the view's recorded Delta-input scope. A later run's environment can name the same OpenIVM state
  * another way: another local state root, another spelling of the same state-sync location, or another location that
  * holds the same state. The view, its state and its inputs are unchanged, so that run must still maintain it (#484,
  * #511).
  */
class StatePathScopeSpec extends IvmParitySpecBase("state-path-scope") with CdfMode {
  private val Land   = "spsc_land"
  private val remote = new File(warehouseDir, "remote")

  private def conf(uri: String, local: Option[File]): Map[String, String] =
    Map(
      FeatureGate.StateSyncUriKey                          -> uri,
      FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
      FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
      "spark.sql.catalogImplementation"                    -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
    ) ++ local.map(dir => FeatureGate.StatePathKey -> dir.getAbsolutePath)

  override protected def extraSparkConf: Map[String, String] = conf(remote.toURI.toString, None)

  /** dbt's statements for a model in a run. */
  private def run(view: String, query: String): Unit = {
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    refreshMv(view)
  }

  // The next run: a new application with an empty local root, configured by `next`, after `between`.
  private def nextRun(next: Map[String, String], between: => Unit = ()): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    between
    startSpark(next)
  }

  private def source(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 10)")
    table
  }

  private def portable(view: String): Option[String] =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .flatMap(_.properties.get(DeltaInputPlan.PortableProperty))

  it("maintains a skip-listed view in a run whose local state root is another directory") {
    val src   = source("spsc_a_src")
    val query = s"SELECT k, v FROM $src"
    run("spsc_a_mv", query)
    sql(s"INSERT INTO $src VALUES (2, 20)")
    nextRun(conf(remote.toURI.toString, Some(new File(warehouseDir, "_openivm_moved"))))
    run("spsc_a_mv", query)
    assertMvCorrect("spsc_a_mv", query)
  }

  it("maintains a skip-listed view in a run that names the same state-sync location another way") {
    nextRun(extraSparkConf)
    val src   = source("spsc_b_src")
    val query = s"SELECT k, v FROM $src"
    run("spsc_b_mv", query)
    sql(s"INSERT INTO $src VALUES (2, 20)")
    // Another name for the same directory, as a GUID path and a named path both reach one OneLake folder.
    val alias = new File(warehouseDir, "remote-alias")
    Files.createSymbolicLink(alias.toPath, remote.getAbsoluteFile.toPath)
    nextRun(conf(alias.toURI.toString, None))
    run("spsc_b_mv", query)
    assertMvCorrect("spsc_b_mv", query)
  }

  it("maintains a skip-listed view in a run whose state-sync location holds a copy of the same state") {
    nextRun(extraSparkConf)
    val src   = source("spsc_c_src")
    val query = s"SELECT k, v FROM $src"
    run("spsc_c_mv", query)
    sql(s"INSERT INTO $src VALUES (2, 20)")
    val moved = new File(warehouseDir, "remote-moved")
    nextRun(
      conf(moved.toURI.toString, Some(new File(warehouseDir, "_openivm_c"))),
      FileUtils.copyDirectory(remote, moved)
    )
    run("spsc_c_mv", query)
    assertMvCorrect("spsc_c_mv", query)
    sql(s"INSERT INTO $src VALUES (3, 30)")
    run("spsc_c_mv", query)
    assertMvCorrect("spsc_c_mv", query)
  }

  it("keeps a view an earlier build subscribed, once a run where it was subscribed records its scope anywhere") {
    nextRun(extraSparkConf)
    val src   = source("spsc_d_src")
    val query = s"SELECT k, v FROM $src"
    DeltaInputPlan.earlierBuildForTesting = true
    try run("spsc_d_mv", query)
    finally DeltaInputPlan.earlierBuildForTesting = false
    sql(s"INSERT INTO $src VALUES (2, 20)")
    // Elsewhere, nothing proves the scope the earlier build bound to its own place: the run refuses and names why.
    nextRun(conf(remote.toURI.toString, Some(new File(warehouseDir, "_openivm_d1"))))
    val refused = intercept[AnalysisException](run("spsc_d_mv", query)).getMessage
    refused should include("MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED")
    refused should include(FeatureGate.StatePathKey)
    portable("spsc_d_mv") shouldBe None
    // Where it was subscribed, the run proves that scope and records its location-free equivalent.
    nextRun(extraSparkConf)
    run("spsc_d_mv", query)
    assertMvCorrect("spsc_d_mv", query)
    portable("spsc_d_mv") should not be empty
    sql(s"INSERT INTO $src VALUES (3, 30)")
    nextRun(conf(remote.toURI.toString, Some(new File(warehouseDir, "_openivm_d2"))))
    run("spsc_d_mv", query)
    assertMvCorrect("spsc_d_mv", query)
  }

  for (kind <- Seq("generated", "default")) {
    it(s"keeps an existing portable subscription whose read column has $kind metadata") {
      nextRun(extraSparkConf)
      sql(s"CREATE DATABASE IF NOT EXISTS $Land")
      val src = s"$Land.spsc_${kind}_src"
      val mv  = s"spsc_${kind}_mv"
      if (kind == "generated") {
        DeltaTable
          .create(spark)
          .tableName(src)
          .addColumn("k", "INT")
          .addColumn(DeltaTable.columnBuilder(spark, "v").dataType("INT").generatedAlwaysAs("k + 1").build())
          .execute()
      } else {
        sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA")
        sql(s"ALTER TABLE $src SET TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')")
        sql(s"ALTER TABLE $src ALTER COLUMN v SET DEFAULT 7")
      }
      val path   = DeltaTable.forName(spark, src).detail().select("location").head().getString(0)
      val fields = DeltaLog.forTable(spark, new Path(path)).update().metadata.schema("v").metadata
      withClue(fields.json) {
        fields.contains(if (kind == "generated") "delta.generationExpression" else "CURRENT_DEFAULT") shouldBe true
      }
      sql(s"INSERT INTO $src VALUES (1, 2)")
      val query = s"SELECT k, v + 0 AS v FROM $src"
      DeltaInputPlan.earlierSchemaHashForTesting = true
      try run(mv, query)
      finally DeltaInputPlan.earlierSchemaHashForTesting = false
      val location = mvDataLocation(mv)
      sql(s"INSERT INTO $src VALUES (2, 3), (2, 3)")
      run(mv, query)
      assertMvCorrect(mv, query)
      mvDataLocation(mv) shouldBe location
      portable(mv) should not be empty
      sql(s"INSERT INTO $src VALUES (3, 4)")
      run(mv, query)
      assertMvCorrect(mv, query)
    }
  }
}
