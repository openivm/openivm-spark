package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class CreateLoadShapeSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  import CreateLoadShape.{InitialPartitionNumKey, MinPartitionNumKey}

  private val warehouse           = new File(s"target/test-warehouse-cls-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[4]")
      .appName("openivm-spark-CreateLoadShapeSpec")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.profile.refresh", "true")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.default.parallelism", "1")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    RefreshProfileCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
      deleteDir(warehouse)
    } finally super.afterAll()

  private def deleteDir(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.foreach(deleteDir)
    file.delete()
    ()
  }

  private def detailFields(step: String): Seq[Map[String, String]] =
    spark
      .sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(_.getString(4) == step)
      .map { row =>
        row
          .getString(6)
          .split(';')
          .iterator
          .flatMap { field =>
            field.split("=", 2) match {
              case Array(key, value) => Some(key -> value)
              case _                 => None
            }
          }
          .toMap
      }

  describe("initial load parallelism") {
    it("raises the initial and minimum partition counts to the task slots") {
      CreateLoadShape.overrides(
        adaptiveCoalescing = true,
        initialPartitions = 16,
        explicitMinPartitions = None,
        parallelismFirst = true,
        defaultParallelism = 16,
        slots = 32
      ) shouldBe Map(InitialPartitionNumKey -> "32", MinPartitionNumKey -> "32")
    }

    it("keeps settings that already reach the task slots") {
      CreateLoadShape.overrides(true, 64, None, parallelismFirst = true, 16, 32) shouldBe
        Map(MinPartitionNumKey -> "32")
      CreateLoadShape.overrides(true, 64, Some(48), parallelismFirst = true, 16, 32) shouldBe empty
    }

    it("keeps byte-sized coalescing when the session chose it") {
      CreateLoadShape.overrides(true, 16, None, parallelismFirst = false, 16, 32) shouldBe
        Map(InitialPartitionNumKey -> "32")
      CreateLoadShape.overrides(true, 16, Some(8), parallelismFirst = false, 16, 32) shouldBe
        Map(InitialPartitionNumKey -> "32", MinPartitionNumKey -> "32")
    }

    it("changes nothing without adaptive coalescing or known slots") {
      CreateLoadShape.overrides(false, 1, None, parallelismFirst = true, 1, 32) shouldBe empty
      CreateLoadShape.overrides(true, 1, None, parallelismFirst = true, 1, 0) shouldBe empty
    }
  }

  describe("CREATE MATERIALIZED VIEW") {
    it("loads with one partition per slot, restores the session, and records the load shape") {
      spark.sql("CREATE TABLE cls_left (k INT, v INT) USING DELTA")
      spark.sql("CREATE TABLE cls_right (k INT, w INT) USING DELTA")
      spark.sql("INSERT INTO cls_left SELECT id % 200, id FROM range(4000)")
      spark.sql("INSERT INTO cls_right SELECT id % 200, id FROM range(600)")
      RefreshProfileCatalog.removeAll(spark)

      spark.sql(
        "CREATE MATERIALIZED VIEW cls_mv AS SELECT l.k, l.v, r.w FROM cls_left l LEFT JOIN cls_right r ON l.k = r.k"
      )

      spark.conf.getOption(InitialPartitionNumKey) shouldBe None
      spark.conf.getOption(MinPartitionNumKey) shouldBe None
      val expected = spark.sql("SELECT l.k, l.v, r.w FROM cls_left l LEFT JOIN cls_right r ON l.k = r.k")
      val actual   = spark.table("cls_mv")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L

      val writes = detailFields("create_ctas_data_write")
      writes should have size 1
      val write = writes.head
      write("slots") shouldBe "4"
      write("initial_partitions") shouldBe "4"
      write("min_partitions") shouldBe "4"
      write("layout_raised") shouldBe "true"
      write("listener_drained") shouldBe "true"
      write("joins") should include("SortMergeJoin:1")
      write("max_join_output_rows") shouldBe (4000L * 3L).toString
      write.keySet should contain allOf ("heaviest_stage", "heaviest_task_max_ms", "skew_splits", "cpu_ms")
      write("spill_disk_bytes") shouldBe "0"
      write("shuffle_read_bytes").toLong should be > 0L
      // One configured shuffle partition would write a single file.
      write("output_files").toLong should be > 1L
      write("output_bytes").toLong should be > 0L
    }
  }
}
