package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Join, JoinHint, Project}
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCapability}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{MvCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

/** The Delta path lock keys a CREATE takes for its sources, which a redefinition of a materialized view excludes. */
class DeltaPathLockKeysSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val warehouseDir: String = {
    val d = new File(s"target/test-warehouse-delta-path-lock-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-DeltaPathLockKeysSpec")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    } finally super.afterAll()

  describe("CREATE Delta path lock keys") {
    it("lock a V2 Delta relation's table, and every materialized view's table for a non-Delta V2 relation") {
      spark.sql("CREATE TABLE default.dplk_src (id INT, v INT) USING DELTA").collect()
      spark.sql("INSERT INTO default.dplk_src VALUES (1, 10)").collect()
      spark.sql("CREATE MATERIALIZED VIEW default.dplk_mv AS SELECT id, v FROM default.dplk_src").collect()
      val meta  = MvCatalog.lookup(spark, TableIdentifier("dplk_mv", Some("default"))).get
      val mvKey = MvCommandHelper.deltaPathLockKey(MvCommandHelper.mvBackingIdentity(spark, meta).get._1)
      val srcKey =
        MvCommandHelper.deltaPathLockKey(MvCommandHelper.deltaPhysicalIdentity(spark, "default.dplk_src").get._1)

      val v2Delta = DataSourceV2Relation.create(
        DeltaTableV2(spark, new Path(meta.location)),
        None,
        Some(Identifier.of(Array("default"), "dplk_alias"))
      )
      MvCommandHelper.deltaPathLockKeys(spark, Project(v2Delta.output, v2Delta)) shouldBe Set(mvKey)

      val foreignSchema = v2Delta.schema
      val foreign = new Table {
        override def name(): String       = "dplk_foreign"
        override def schema(): StructType = foreignSchema
        override def capabilities(): java.util.Set[TableCapability] =
          java.util.Collections.emptySet[TableCapability]()
      }
      val v2Foreign = DataSourceV2Relation.create(foreign, None, Some(Identifier.of(Array("default"), "dplk_foreign")))
      val source    = spark.table("default.dplk_src").queryExecution.analyzed
      MvCommandHelper.deltaPathLockKeys(spark, Join(source, v2Foreign, Inner, None, JoinHint.NONE)) shouldBe
        Set(srcKey, mvKey)
    }
  }
}
