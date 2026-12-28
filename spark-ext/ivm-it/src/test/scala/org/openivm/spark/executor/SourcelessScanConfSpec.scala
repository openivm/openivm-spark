package org.openivm.spark.executor

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

import org.apache.hadoop.conf.Configuration
import org.apache.spark.SparkEnv
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaParquetFileFormat
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.util.SerializableConfiguration
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SourcelessScanConfSpec extends IvmParitySpecBase("sourceless-scan-conf") with CdfMode {
  private def properties(conf: Configuration): Map[String, String] = {
    val entries = conf.iterator()
    val found   = Map.newBuilder[String, String]
    while (entries.hasNext) {
      val entry = entries.next()
      found += entry.getKey -> entry.getValue
    }
    found.result()
  }

  // What a task receives when a closure captures the configuration.
  private def shipped(conf: Configuration): (Configuration, Int) = {
    val bytes = new ByteArrayOutputStream()
    val out   = new ObjectOutputStream(bytes)
    out.writeObject(new SerializableConfiguration(conf))
    out.close()
    val read = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray)).readObject()
    (read.asInstanceOf[SerializableConfiguration].value, bytes.size())
  }

  private def scans(plan: SparkPlan): Seq[FileSourceScanExec] = plan match {
    case adaptive: AdaptiveSparkPlanExec => scans(adaptive.executedPlan)
    case stage: QueryStageExec           => scans(stage.plan)
    case scan: FileSourceScanExec        => Seq(scan)
    case other                           => other.children.flatMap(scans)
  }

  private def executed(rows: DataFrame): (Seq[Long], Seq[FileSourceScanExec]) = {
    val ids = rows.collect().toSeq.map(_.getLong(0)).sorted
    (ids, scans(rows.queryExecution.executedPlan))
  }

  private val kept = (0L until 100L).filterNot(_ % 10 == 3)

  it("ships the same properties without their source lists") {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("openivm.test.scan", "set here")
    val (stock, stockBytes) = shipped(conf)
    val (lean, leanBytes)   = shipped(new SourcelessConfiguration(conf))
    properties(lean) shouldBe properties(conf)
    properties(lean) shouldBe properties(stock)
    lean.get("openivm.test.scan") shouldBe "set here"
    lean.getPropertySources("openivm.test.scan").toSeq shouldBe Seq("programmatically")
    assert(leanBytes < stockBytes)
  }

  it("reads a table with deletion vectors through the sourceless format") {
    sql(
      "CREATE TABLE dv_items(id BIGINT, label STRING) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    )
    sql("INSERT INTO dv_items SELECT id, concat('item-', id) FROM range(100)")
    sql("DELETE FROM dv_items WHERE id % 10 = 3")
    val items = spark.table("dv_items")
    val log   = DeltaTableVersion.deltaLogFromPlan(items.queryExecution.analyzed).get
    assert(log.update().allFiles.collect().exists(_.deletionVector != null))

    val (ids, direct) = executed(items)
    ids shouldBe kept
    direct should have size 1
    val scan = direct.head
    assert(scan.relation.fileFormat.isInstanceOf[SourcelessDeltaFormat])

    // The stock format equals its replacement, and its reader closure carries the larger configuration.
    val stock = scan.relation.fileFormat.asInstanceOf[DeltaParquetFileFormat].copy()
    assert(stock.getClass == classOf[DeltaParquetFileFormat])
    stock shouldBe scan.relation.fileFormat
    stock.hashCode() shouldBe scan.relation.fileFormat.hashCode()
    val plain = scan.copy(relation = scan.relation.copy(fileFormat = stock)(spark))
    // A tree rewrite keeps the node it started from when the two are equal.
    assert(plain != scan && scan != plain)
    val closer = SparkEnv.get.closureSerializer.newInstance()
    assert(closer.serialize(scan.inputRDD).remaining() < closer.serialize(plain.inputRDD).remaining())

    // Every query stage of an adaptive plan is rewritten too.
    val settings = Seq("spark.sql.autoBroadcastJoinThreshold" -> "-1", "spark.sql.adaptive.enabled" -> "true")
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      // The two sides read different columns, so neither exchange is reused.
      val rows             = sql("SELECT a.id FROM dv_items a JOIN dv_items b ON a.id = b.id WHERE b.label <> ''")
      val (joined, staged) = executed(rows)
      joined shouldBe kept
      assert(rows.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
      staged should have size 2
      assert(staged.forall(_.relation.fileFormat.isInstanceOf[SourcelessDeltaFormat]))
    } finally settings.foreach { case (key, _) => spark.conf.unset(key) }
  }

  it("leaves the scan alone while openivm is off") {
    val location = sql("DESCRIBE DETAIL dv_items").head().getAs[String]("location")
    stopSpark()
    spark = SparkSession
      .builder()
      .master(sparkMaster)
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "false")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    val (ids, direct) = executed(spark.read.format("delta").load(location))
    ids shouldBe kept
    direct should have size 1
    assert(direct.head.relation.fileFormat.getClass == classOf[DeltaParquetFileFormat])
  }
}
