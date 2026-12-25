package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicInteger

class NetUnionImagesSpec extends IvmParitySpecBase("net-union-images") with CdfMode {
  private val unchanged = "1.5D, 1.25BD, X'01'"
  private val changes = Seq(
    // A republished row cancels, whatever kind of change carried it.
    s"(1, 'same', $unchanged, 'delete')",
    s"(1, 'same', $unchanged, 'insert')",
    "(2, NULL, CAST('NaN' AS DOUBLE), NULL, NULL, 'update_preimage')",
    "(2, NULL, CAST('NaN' AS DOUBLE), NULL, NULL, 'update_postimage')",
    // One changed value keeps both images. NULL is not the empty string.
    s"(3, 'old', $unchanged, 'update_preimage')",
    s"(3, 'new', $unchanged, 'update_postimage')",
    s"(4, NULL, $unchanged, 'delete')",
    s"(4, '', $unchanged, 'insert')",
    // The sign of zero is part of the image.
    "(5, 'zero', 0.0D, 1.25BD, X'01', 'delete')",
    "(5, 'zero', CAST('-0.0' AS DOUBLE), 1.25BD, X'01', 'insert')",
    // One copy of a surviving image, whatever its net count.
    s"(6, 'twice', $unchanged, 'insert')",
    s"(6, 'twice', $unchanged, 'insert')",
    s"(7, 'gone', $unchanged, 'delete')",
    s"(8, 'thrice', $unchanged, 'insert')",
    s"(8, 'thrice', $unchanged, 'delete')",
    s"(8, 'thrice', $unchanged, 'insert')"
  )
  private val zero     = java.lang.Double.doubleToRawLongBits(0.0d)
  private val negative = java.lang.Double.doubleToRawLongBits(-0.0d)
  private val rate     = java.lang.Double.doubleToRawLongBits(1.5d)
  private val expected = Seq(
    (3, "new", rate),
    (3, "old", rate),
    (4, "", rate),
    (4, null, rate),
    (5, "zero", negative),
    (5, "zero", zero),
    (6, "twice", rate),
    (7, "gone", rate),
    (8, "thrice", rate)
  )

  // Three input partitions, read without a shuffle of their own.
  private def feed(extra: String*): DataFrame = {
    val rows = sql(
      s"""SELECT ${("id" +: "label" +: "rate" +: "CAST(amount AS DECIMAL(38, 10)) AS amount" +: "raw" +: extra)
          .mkString(", ")}, _change_type
         |FROM VALUES ${changes.mkString(", ")} AS t(id, label, rate, amount, raw, _change_type)""".stripMargin
    )
    spark.createDataFrame(spark.sparkContext.parallelize(rows.collect().toSeq, 3), rows.schema)
  }

  private def images(rows: DataFrame) =
    rows
      .select("id", "label", "rate")
      .collect()
      .map(r => (r.getInt(0), r.getString(1), java.lang.Double.doubleToRawLongBits(r.getDouble(2))))
      .sortBy { case (id, label, bits) => (id, Option(label).getOrElse("~"), bits) }
      .toSeq

  private def net(changes: DataFrame): DataFrame =
    WindowPartitionKeys.netUnionImages(changes, StructType(changes.schema.fields.dropRight(1)))

  private def lineage(rows: DataFrame) = rows.queryExecution.toRdd.toDebugString

  it("nets rewritten images by their exact values on the aggregation and the row-pair routes alike") {
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    val jobs = new AtomicInteger()
    val listener = new SparkListener {
      override def onJobStart(start: SparkListenerJobStart): Unit = jobs.incrementAndGet()
    }
    val input = feed()
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    val grouped =
      try {
        val rows = net(input)
        OpenIvmCostCountBus.drain(spark.sparkContext)
        // The reader of the images pays for the netting, not the planner.
        jobs.get() shouldBe 0
        rows
      } finally spark.sparkContext.removeSparkListener(listener)
    // An array is outside SQL grouping's exact types and keeps the row-pair route.
    val pairs = net(feed("array(id, 0) AS tags"))

    lineage(grouped) should include("ShuffledRowRDD")
    lineage(pairs) should not include "ShuffledRowRDD"
    images(grouped) shouldBe expected
    images(pairs) shouldBe expected
    grouped.schema shouldBe StructType(input.schema.fields.dropRight(1))
    // Neither route fans a small feed out to one task per SQL shuffle partition.
    grouped.rdd.getNumPartitions shouldBe pairs.rdd.getNumPartitions
    grouped.rdd.getNumPartitions should be < 7
  }

  it("keeps a feed whose column names could collide with the netting columns on the row-pair route") {
    val input = feed().withColumnRenamed("label", "openivm_float_bits_2")
    val rows  = net(input)
    lineage(rows) should not include "ShuffledRowRDD"
    rows.count() shouldBe expected.size
  }
}
