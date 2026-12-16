package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class CreateLoadShapeSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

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

  describe("CREATE MATERIALIZED VIEW") {
    it("reports the live file count after a layout-only Delta compaction") {
      val path    = new File(warehouse, "compact-layout").getAbsolutePath
      val session = spark.newSession()
      session.conf.set("spark.databricks.delta.stats.collect", "true")
      session.range(0L, 40L, 1L, 4).write.format("delta").save(path)
      val before = session.read.format("delta").load(path).inputFiles.length
      session.sql(s"OPTIMIZE delta.`$path`").collect()
      val after = session.read.format("delta").load(path).inputFiles
      after.length should be < before
      val metrics = CreateLoadShape.outputLayout(session, path).split(";").toSet
      metrics should contain(s"output_files=${after.length}")
      metrics should contain(s"output_bytes=${after.map(f => new File(new java.net.URI(f)).length()).sum}")
      metrics should contain("output_rows=40")
    }

    it("loads with the session's shuffle partitions and records the load shape") {
      spark.sql("CREATE TABLE cls_left (k INT, v INT) USING DELTA")
      spark.sql("CREATE TABLE cls_right (k INT, w INT) USING DELTA")
      spark.sql("INSERT INTO cls_left SELECT id % 200, id FROM range(4000)")
      spark.sql("INSERT INTO cls_right SELECT id % 200, id FROM range(600)")
      RefreshProfileCatalog.removeAll(spark)

      spark.sql(
        "CREATE MATERIALIZED VIEW cls_mv AS SELECT l.k, l.v, r.w FROM cls_left l LEFT JOIN cls_right r ON l.k = r.k"
      )

      val expected = spark.sql("SELECT l.k, l.v, r.w FROM cls_left l LEFT JOIN cls_right r ON l.k = r.k")
      val actual   = spark.table("cls_mv")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L

      val writes = detailFields("create_ctas_data_write")
      writes should have size 1
      val write = writes.head
      write("slots") shouldBe "4"
      write("initial_partitions") shouldBe "1"
      write("min_partitions") shouldBe "1"
      write("listener_drained") shouldBe "true"
      write("joins") should include("SortMergeJoin:1")
      write("max_join_output_rows") shouldBe (4000L * 3L).toString
      write.keySet should contain allOf ("heaviest_stage", "heaviest_task_max_ms", "skew_splits", "cpu_ms")
      write("spill_disk_bytes") shouldBe "0"
      write("shuffle_read_bytes").toLong should be > 0L
      // One configured shuffle partition writes a single file.
      write("output_files") shouldBe "1"
      write("output_bytes").toLong should be > 0L
    }
  }
}
