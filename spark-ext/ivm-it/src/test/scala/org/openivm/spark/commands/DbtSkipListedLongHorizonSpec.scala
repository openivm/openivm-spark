package org.openivm.spark.commands

import java.io.File
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import scala.util.Try

class DbtSkipListedLongHorizonSpec extends IvmParitySpecBase("dbt-skip-long") with CdfMode {
  private val db   = "sllhdbt_land"
  private val hash = "0123456789abcdef0123456789abcdef"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                             -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> db,
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.sql.catalogImplementation"                       -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def exercise(suffix: String, maintenanceCycles: Int): Unit = {
    val source = s"$db.events_$suffix"
    val view   = s"sllhdbt_${suffix}_mv"
    val query  = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY k"
    def cine(): Unit = {
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
      ()
    }
    def refresh(): String =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    def cut = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      (
        mvDataVersion(view),
        meta.properties(DeltaSourcePolicy.Property),
        CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
      )
    }

    sql(s"CREATE DATABASE IF NOT EXISTS $db").collect()
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1,10),(2,20)").collect()
    cine(); refresh()
    val before = cut
    for (cycle <- 1 to maintenanceCycles) {
      val rows =
        if (cycle == 1) Seq("(1,5)", "(3,30)", "(2,2)")
        else Seq("(1,7)", "(4,40)", "(2,3)")
      rows.foreach(row => sql(s"INSERT INTO $source VALUES $row").collect())
      sql(s"OPTIMIZE $source").collect()
      sql(s"VACUUM $source RETAIN 0 HOURS").collect()
    }
    val result = Try(cine())
    result.failed.foreach { error =>
      assert(cut == before)
      assertMvCorrect(view, "SELECT * FROM VALUES (1,1L,10L),(2,1L,20L) AS t(k,n,s)")
      throw error
    }
    refresh()
    if (maintenanceCycles == 1)
      assertMvCorrect(view, "SELECT * FROM VALUES (1,2L,15L),(2,2L,22L),(3,1L,30L) AS t(k,n,s)")
    else
      assertMvCorrect(
        view,
        "SELECT * FROM VALUES (1,3L,22L),(2,3L,25L),(3,1L,30L),(4,1L,40L) AS t(k,n,s)"
      )
  }

  it("reaches the hash-guarded refresh after one maintenance cycle") {
    exercise("one", 1)
  }

  it("keeps the hash-guarded refresh exact after two maintenance cycles") {
    exercise("two", 2)
  }
}
