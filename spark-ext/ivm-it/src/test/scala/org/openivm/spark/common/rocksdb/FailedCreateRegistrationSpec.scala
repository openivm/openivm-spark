package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A first CREATE of a view over skip-listed inputs that fails inside the application, which then goes on: a later
  * statement of the run publishes the state root, so the next application restores whatever the failed CREATE left.
  * dbt only ever issues CREATE IF NOT EXISTS and REFRESH, so both must build the view again.
  */
class FailedCreateRegistrationSpec extends IvmParitySpecBase("failed-create-registration") with CdfMode {
  private val Land = "fcr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def source(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 10), (2, 20)")
    table
  }

  private def cine(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  // The next application: an empty local root that restores the last committed snapshot.
  private def coldStart(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  /** The view's first CREATE fails at `point`, then another model of the run creates and refreshes its view, which
    * publishes the state root.
    */
  private def failFirstCreate(prefix: String, point: String): (String, String, String) = {
    val src     = source(s"${prefix}_src")
    val other   = source(s"${prefix}_other")
    val query   = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    val view    = s"${prefix}_mv"
    val failure = new IOException(s"injected failure $point the CREATE load")
    val create  = () => causes(intercept[Exception](cine(view, query))) should contain(failure)
    point match {
      case "before" => CommandConcurrencyInjection.withBeforeCreateDataWrite(throw failure)(create())
      case _        => CommandConcurrencyInjection.withAfterCreateDataWrite(throw failure)(create())
    }
    cine(s"${prefix}_ok", s"SELECT k, v FROM $other")
    refreshMv(s"${prefix}_ok")
    (view, query, src)
  }

  it("creates a skip-listed view in the next application after its first CREATE failed after the load") {
    val (view, query, src) = failFirstCreate("fcr_a", "after")
    coldStart()
    cine(view, query)
    refreshMv(view)
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("creates a skip-listed view when dbt retries its failed first CREATE in the same application") {
    val (view, query, _) = failFirstCreate("fcr_b", "after")
    cine(view, query)
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("creates a skip-listed view in the next application after its first CREATE failed before the load") {
    val (view, query, _) = failFirstCreate("fcr_c", "before")
    coldStart()
    cine(view, query)
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
