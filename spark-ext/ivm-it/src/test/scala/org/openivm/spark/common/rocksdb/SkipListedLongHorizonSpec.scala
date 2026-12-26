package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views over a database in spark.openivm.deltaInputs.skipChangeCommits.databases across events a long-running product
  * meets: a week without a successful refresh while maintenance compacts and vacuums the input, and a driver lost
  * during a view's first CREATE before any state publication captured it.
  */
class SkipListedLongHorizonSpec extends IvmParitySpecBase("skip-listed-long-horizon") with CdfMode {
  private val Land = "sllh_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                             -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> Land,
    FeatureGate.ProfileRefreshKey                           -> "true",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.sql.catalogImplementation"                       -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def fs = new Path(warehouseDir).getFileSystem(spark.sessionState.newHadoopConf())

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

  it("refreshes a skip-listed view after OPTIMIZE and VACUUM removed the files of appends it has not read") {
    val src   = source("sllh_a_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    cine("sllh_a_mv", query)
    refreshMv("sllh_a_mv")
    // A week of failed runs: appends arrive, maintenance compacts them and VACUUM later deletes the small files.
    sql(s"INSERT INTO $src VALUES (1, 5)")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (2, 2)")
    spark.sql(s"OPTIMIZE $src").collect()
    spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    // The next run restates the view before it refreshes it, which resumes its inputs from their current snapshots.
    cine("sllh_a_mv", query)
    refreshMv("sllh_a_mv")
    assertMvCorrect("sllh_a_mv", query)
  }

  it("names only remedies that work when a skip-listed view cannot read the appends it has not read") {
    val src   = source("sllh_b_src")
    val query = s"SELECT k, v FROM $src"
    cine("sllh_b_mv", query)
    refreshMv("sllh_b_mv")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (4, 40)")
    spark.sql(s"OPTIMIZE $src").collect()
    spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    scala.util.Try(refreshMv("sllh_b_mv")) match {
      case scala.util.Success(_) => assertMvCorrect("sllh_b_mv", query)
      case scala.util.Failure(error) =>
        val refused = causes(error).map(e => String.valueOf(e.getMessage))
        withClue(refused.mkString("\n")) {
          if (refused.exists(_.contains("SET REFRESH POLICY AUTO"))) {
            sql("ALTER MATERIALIZED VIEW sllh_b_mv SET REFRESH POLICY AUTO").collect()
            refreshMv("sllh_b_mv")
            assertMvCorrect("sllh_b_mv", query)
          } else fail("the refusal names no remedy a dbt run or an operator can apply")
        }
    }
  }

  it("creates a skip-listed view again after a driver was lost during its first CREATE, before any publication") {
    val src   = source("sllh_c_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    val view  = "sllh_c_mv"
    val lost  = new IOException("driver lost after the CTAS data write")
    var moved = Option.empty[(Path, Path)]
    def loadOf(): Path = {
      val files = fs.listFiles(new Path(warehouseDir), true)
      Iterator
        .continually(files)
        .takeWhile(_.hasNext)
        .map(_.next().getPath.getParent)
        .collectFirst {
          case log if log.getName == "_delta_log" && Set(view, s"${view}__ivm_data")(log.getParent.getName) =>
            log.getParent
        }
        .get
    }
    // The lost driver's load survives in storage; its local state, never published, does not.
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      val load  = loadOf()
      val aside = new Path(load.getParent, s"${load.getName}-lost")
      fs.rename(load, aside) shouldBe true
      moved = Some(load -> aside)
      throw lost
    }(causes(intercept[Exception](cine(view, query))) should contain(lost))
    val (load, aside) = moved.get
    val storage       = fs
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteDir(new File(warehouseDir, "_openivm"))
    storage.rename(aside, load) shouldBe true
    DeltaLog.clearCache()
    startSpark(extraSparkConf)
    // That load records no CREATE proof, so nothing can tell which statement wrote it: CREATE IF NOT EXISTS refuses
    // it with a typed error naming the remedy, and once the location is removed it creates the view again.
    val refused = causes(intercept[Exception](cine(view, query))).map(e => String.valueOf(e.getMessage))
    withClue(refused.mkString("\n")) {
      refused.exists(_.contains("Missing the original CREATE proof")) shouldBe true
      refused.exists(_.contains("Missing accepted input state")) shouldBe false
    }
    storage.delete(load, true) shouldBe true
    DeltaLog.clearCache()
    cine(view, query)
    refreshMv(view)
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
