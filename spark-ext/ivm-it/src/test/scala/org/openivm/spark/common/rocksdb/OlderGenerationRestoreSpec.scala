package org.openivm.spark.common.rocksdb

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

import OlderGenerationRestoreSpec.Model

/** The next application restores an older generation than the newest runs published, as when the newest commits of
  * the state-sync root were lost, while the views' tables hold the later runs' refreshes and the maintenance that ran
  * between runs. dbt then issues CREATE IF NOT EXISTS and REFRESH: each view must end exact, or refuse with a typed
  * error without changing its rows.
  */
class OlderGenerationRestoreSpec extends IvmParitySpecBase("older-generation-restore") with CdfMode {
  private val Land = "ogr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.databricks.delta.vacuum.logging.enabled"      -> "true",
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  private def coldStart(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  private def commits: Seq[File] =
    Option(new File(warehouseDir, "remote/.openivm-state-sync/commits").listFiles()).toSeq.flatten
      .filter(_.getName.endsWith(".commit"))
      .sortBy(_.getName)

  // Removes the committed generations after `kept`, with their snapshots, as if they were lost.
  private def loseGenerationsAfter(kept: String): Seq[String] = {
    val lost = commits.map(_.getName.stripSuffix(".commit")).filter(_ > kept)
    lost.foreach { generation =>
      new File(warehouseDir, s"remote/.openivm-state-sync/commits/$generation.commit").delete()
      deleteDir(new File(warehouseDir, s"remote/.openivm-state-sync/snapshots/$generation"))
    }
    lost
  }

  it("refreshes every view exactly after the next application restored a generation two runs old") {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    sql(s"CREATE TABLE $Land.ogr_src (k INT, v INT) USING DELTA")
    sql("CREATE TABLE default.ogr_ledger (k INT, v INT) USING DELTA")
    sql("CREATE TABLE default.ogr_exact (k INT, v INT) USING DELTA")
    val models = Seq(
      Model("ogr_skip_mv", s"SELECT k, v FROM $Land.ogr_src", "SELECT k, v FROM default.ogr_ledger"),
      Model(
        "ogr_agg_mv",
        "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM default.ogr_exact GROUP BY k",
        "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM default.ogr_exact GROUP BY k"
      )
    )
    def run(): Unit = models.foreach { m =>
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${m.view} REFRESH POLICY INCREMENTAL STRICT AS ${m.query}").collect()
      refreshMv(m.view)
    }
    // A day's changes: accepted appends, a skipped DELETE, and an exact DELETE.
    def mutate(day: Int): Unit = {
      Seq(s"$Land.ogr_src", "default.ogr_ledger", "default.ogr_exact").foreach { t =>
        sql(s"INSERT INTO $t VALUES (${10 * day}, $day), (1, ${100 + day})")
      }
      sql(s"DELETE FROM $Land.ogr_src WHERE k = ${10 * day}")
      sql(s"DELETE FROM default.ogr_exact WHERE k = ${10 * (day - 1)} AND k > 0")
    }
    // The product's maintenance between runs.
    def maintain(): Unit = models.foreach { m =>
      val location = MvCatalog.lookup(spark, TableIdentifier(m.view)).get.location
      spark.sql(s"OPTIMIZE delta.`$location`").collect()
      spark.sql(s"VACUUM delta.`$location` RETAIN 168 HOURS").collect()
    }
    Seq(s"$Land.ogr_src", "default.ogr_ledger", "default.ogr_exact").foreach { t =>
      sql(s"INSERT INTO $t VALUES (1, 1), (2, 2)")
    }
    run()
    var restored = ""
    (1 to 3).foreach { day =>
      maintain()
      coldStart()
      mutate(day)
      run()
      if (day == 1) restored = commits.last.getName.stripSuffix(".commit")
    }
    val lost = loseGenerationsAfter(restored)
    withClue(s"generations lost after $restored: ") { lost should not be empty }
    maintain()
    coldStart()
    mutate(4)
    models.foreach { m =>
      Try {
        sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${m.view} REFRESH POLICY INCREMENTAL STRICT AS ${m.query}").collect()
        refreshMv(m.view)
      } match {
        case Success(_) => withClue(s"${m.view}: ")(assertMvCorrect(m.view, m.oracle))
        case Failure(error) =>
          val messages = causes(error).map(e => s"${e.getClass.getName}: ${e.getMessage}")
          withClue(s"${m.view} refused:\n${messages.mkString("\n")}\n") {
            messages.exists(_.contains("OPENIVM_")) shouldBe true
          }
      }
    }
  }
}

object OlderGenerationRestoreSpec {
  private final case class Model(view: String, query: String, oracle: String)
}
