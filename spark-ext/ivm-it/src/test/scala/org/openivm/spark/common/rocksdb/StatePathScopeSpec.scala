package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.Files

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** dbt issues CREATE IF NOT EXISTS for every model on every run, and for a view whose inputs skip change commits that
  * statement checks the view's recorded Delta-input scope. A later run's environment can name the same OpenIVM state
  * another way: another local state root, or another spelling of the same state-sync location. The view, its state and
  * its inputs are unchanged, so that run must still maintain it.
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

  // The next run: a new application with an empty local root, configured by `next`.
  private def nextRun(next: Map[String, String]): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(next)
  }

  private def source(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 10)")
    table
  }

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
}
