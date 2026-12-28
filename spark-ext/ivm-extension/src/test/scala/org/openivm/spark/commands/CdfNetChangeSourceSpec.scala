package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.MvProjectionSource
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class CdfNetChangeSourceSpec extends AnyFunSpec with Matchers {
  it("shares a public projection's verdict across aliases without sharing it with the backing table") {
    val warehouse = new File(s"target/test-warehouse-cdf-net-id-${UUID.randomUUID().toString.take(8)}")
    warehouse.mkdirs()
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("CdfNetChangeSourceSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.databricks.delta.snapshotPartitions", "1")
      .getOrCreate()
    val suffix     = UUID.randomUUID().toString.replace("-", "").take(8)
    val backing    = s"cnt_backing_$suffix"
    val other      = s"cnt_other_$suffix"
    val projection = s"cnt_projection_$suffix"
    val ordinary   = s"cnt_ordinary_$suffix"
    try {
      Seq(backing, other).foreach { table =>
        spark.sql(
          s"CREATE TABLE $table USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') " +
            "AS SELECT 1 AS id, 1 AS hidden"
        )
      }
      spark.sql(
        s"CREATE VIEW $projection TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}' = 'true') " +
          s"AS SELECT id FROM $backing"
      )
      spark.sql(s"CREATE VIEW $ordinary AS SELECT id FROM $backing UNION ALL SELECT id FROM $other")

      val log    = DeltaLog.forTable(spark, TableIdentifier(backing))
      val before = log.update().version
      spark.sql(s"UPDATE $backing SET hidden = 2")
      val after = log.update().version

      // The catalog entry of a public MV has no location: the lookup this replaces failed here.
      spark.sessionState.catalog.getTableMetadata(TableIdentifier(projection)).storage.locationUri shouldBe None

      def source(name: String) = {
        val rows = spark.table(name)
        CdfNetChangeMemo.source(rows, rows.schema)
      }
      val projectedSource = source(projection).get
      val backingSource   = source(backing).get
      projectedSource.tableId shouldBe log.update().metadata.id
      projectedSource.path shouldBe backingSource.path
      source(s"spark_catalog.default.$projection") shouldBe Some(projectedSource)
      source(other) should not be Some(backingSource)
      source(ordinary) shouldBe None

      def hasNetChanges(name: String): Boolean = {
        val rows = MvProjectionSource.read(
          spark,
          name,
          Map("readChangeFeed" -> "true", "startingVersion" -> after.toString, "endingVersion" -> after.toString)
        )
        val previous = rows.where("_change_type = 'update_preimage'").selectExpr(spark.table(name).columns.toSeq: _*)
        val current  = rows.where("_change_type = 'update_postimage'").selectExpr(spark.table(name).columns.toSeq: _*)
        current.exceptAll(previous).take(1).nonEmpty
      }

      CdfNetChangeMemo.getOrCompute(projectedSource, before, after)(hasNetChanges(projection)) shouldBe false
      CdfNetChangeMemo.getOrCompute(backingSource, before, after)(hasNetChanges(backing)) shouldBe true
    } finally {
      Seq(projection, ordinary).foreach(view => spark.sql(s"DROP VIEW IF EXISTS $view"))
      Seq(backing, other).foreach(table => spark.sql(s"DROP TABLE IF EXISTS $table"))
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
