package org.openivm.spark.common.rocksdb

import java.io.File

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A run whose state-sync root is empty while its views' tables remain, as after the destination was changed or its
  * folder removed: dbt still issues CREATE IF NOT EXISTS and REFRESH. A view over skip-listed inputs keeps rows that
  * skipped commits removed, which no snapshot of its inputs holds, so the run must keep those rows or refuse with a
  * remedy, never drop them silently.
  */
class LostStateRootSpec extends IvmParitySpecBase("lost-state-root") with CdfMode {
  private val Land = "lsr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def cine(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  // The next application, with an empty local root and an empty state-sync root.
  private def coldStartWithoutState(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    deleteDir(new File(warehouseDir, "remote"))
    startSpark(extraSparkConf)
  }

  /** dbt's statements in the run after the state was lost: the view must equal `oracle`, or the statement must refuse
    * with a typed error that names what an operator can do, having left the rows `kept` as they were.
    */
  private def runAfterLoss(view: String, query: String, oracle: String, kept: String): Unit =
    Try { cine(view, query); refreshMv(view) } match {
      case Success(_) => assertMvCorrect(view, oracle)
      case Failure(error) =>
        val messages = causes(error).map(e => s"${e.getClass.getName}: ${e.getMessage}")
        withClue(messages.mkString("\n") + "\n") {
          messages.exists(_.contains("OPENIVM_")) shouldBe true
          assertMvCorrect(view, kept)
        }
    }

  it("keeps the rows a skip-listed view kept after its state-sync root was emptied") {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    sql(s"CREATE TABLE $Land.lsr_a_src (k INT, v INT) USING DELTA")
    sql("CREATE TABLE default.lsr_a_ledger (k INT, v INT) USING DELTA")
    def append(rows: String): Unit =
      Seq(s"$Land.lsr_a_src", "default.lsr_a_ledger").foreach(t => sql(s"INSERT INTO $t VALUES $rows"))
    val query = s"SELECT k, v FROM $Land.lsr_a_src"
    val view  = "lsr_a_mv"
    append("(1, 10), (2, 20)")
    cine(view, query)
    refreshMv(view)
    // A skipped DELETE: the view keeps the row its input removed.
    sql(s"DELETE FROM $Land.lsr_a_src WHERE k = 1")
    append("(3, 30)")
    refreshMv(view)
    assertMvCorrect(view, "SELECT k, v FROM default.lsr_a_ledger")
    spark.sql("CREATE TABLE default.lsr_a_kept USING DELTA AS SELECT k, v FROM default.lsr_a_ledger").collect()
    coldStartWithoutState()
    append("(4, 40)")
    runAfterLoss(view, query, "SELECT k, v FROM default.lsr_a_ledger", "SELECT k, v FROM default.lsr_a_kept")
  }

  it("keeps an exact view correct after its state-sync root was emptied") {
    sql("CREATE TABLE default.lsr_b_src (k INT, v INT) USING DELTA")
    val query = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM default.lsr_b_src GROUP BY k"
    val view  = "lsr_b_mv"
    sql("INSERT INTO default.lsr_b_src VALUES (1, 10), (2, 20)")
    cine(view, query)
    refreshMv(view)
    sql("DELETE FROM default.lsr_b_src WHERE k = 1")
    sql("INSERT INTO default.lsr_b_src VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, query)
    spark.sql(s"CREATE TABLE default.lsr_b_kept USING DELTA AS $query").collect()
    coldStartWithoutState()
    sql("INSERT INTO default.lsr_b_src VALUES (2, 5)")
    runAfterLoss(view, query, query, "SELECT * FROM default.lsr_b_kept")
  }
}
