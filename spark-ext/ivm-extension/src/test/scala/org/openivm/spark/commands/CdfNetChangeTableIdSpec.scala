package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.MvProjectionSource
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class CdfNetChangeTableIdSpec extends AnyFunSpec with Matchers {
  it("keys a public MV projection by its backing Delta log and leaves ordinary views unkeyed") {
    val warehouse = new File(s"target/test-warehouse-cdf-net-id-${UUID.randomUUID().toString.take(8)}")
    warehouse.mkdirs()
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("CdfNetChangeTableIdSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    val suffix     = UUID.randomUUID().toString.replace("-", "").take(8)
    val backing    = s"cnt_backing_$suffix"
    val other      = s"cnt_other_$suffix"
    val projection = s"cnt_projection_$suffix"
    val ordinary   = s"cnt_ordinary_$suffix"
    try {
      Seq(backing, other).foreach { table =>
        spark.sql(
          s"CREATE TABLE $table USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') AS SELECT 1 AS id"
        )
      }
      spark.sql(
        s"CREATE VIEW $projection TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}' = 'true') " +
          s"AS SELECT id FROM $backing"
      )
      spark.sql(s"CREATE VIEW $ordinary AS SELECT id FROM $backing UNION ALL SELECT id FROM $other")

      val backingId = DeltaLog.forTable(spark, TableIdentifier(backing)).update().metadata.id
      val otherId   = DeltaLog.forTable(spark, TableIdentifier(other)).update().metadata.id
      backingId should not be otherId

      // The catalog entry of a public MV has no location: the lookup this replaces failed here.
      spark.sessionState.catalog.getTableMetadata(TableIdentifier(projection)).storage.locationUri shouldBe None

      CdfNetChangeMemo.tableId(spark, projection) shouldBe Some(backingId)
      CdfNetChangeMemo.tableId(spark, s"spark_catalog.default.$projection") shouldBe Some(backingId)
      CdfNetChangeMemo.tableId(spark, backing) shouldBe Some(backingId)
      CdfNetChangeMemo.tableId(spark, ordinary) shouldBe None
      CdfNetChangeMemo.tableId(spark, s"cnt_missing_$suffix") shouldBe None
    } finally {
      Seq(projection, ordinary).foreach(view => spark.sql(s"DROP VIEW IF EXISTS $view"))
      Seq(backing, other).foreach(table => spark.sql(s"DROP TABLE IF EXISTS $table"))
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
