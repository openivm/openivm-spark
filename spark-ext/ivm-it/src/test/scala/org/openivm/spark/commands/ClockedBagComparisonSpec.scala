package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.util.LongAccumulator
import org.openivm.spark.common.FloatingPointBits
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockedBagComparisonSpec extends IvmParitySpecBase("clocked-bag-comparison") with CdfMode {
  private def assertDifference(actual: DataFrame, expected: DataFrame): Unit = {
    val left    = FloatingPointBits.comparable(actual)
    val right   = FloatingPointBits.comparable(expected)
    val removed = left.exceptAll(right).count()
    val added   = right.exceptAll(left).count()
    ClockedCdf.differs(actual, expected) shouldBe (removed != 0L || added != 0L)
    ClockedCdf.differs(expected, actual) shouldBe (removed != 0L || added != 0L)
  }

  it("evaluates each complete input bag once when every row cancels") {
    val schema = StructType(Seq(StructField("k", StringType), StructField("v", StringType)))
    val rows =
      (0 until 1200).map(i => Row(if (i % 4 == 0) null else s"k${i % 11}", if (i % 5 == 0) null else s"v${i % 7}"))
    def input(evaluations: LongAccumulator): DataFrame =
      spark.createDataFrame(
        spark.sparkContext.parallelize(rows, 2).map { row =>
          evaluations.add(1L)
          row
        },
        schema
      )
    val actualReads   = spark.sparkContext.longAccumulator("actual-comparison-rows")
    val expectedReads = spark.sparkContext.longAccumulator("expected-comparison-rows")
    ClockedCdf.differs(input(actualReads), input(expectedReads)) shouldBe false
    actualReads.value shouldBe 1200L
    expectedReads.value shouldBe 1200L
  }

  it("matches the two-way bag oracle for duplicates, nested maps, NULLs and floating-point bits") {
    val rows = sql("""SELECT id, CAST(v AS DOUBLE) AS openivm_compare_sign,
                     |NAMED_STRUCT('reading', CAST(v AS FLOAT),
                     |  'labels', MAP('x', id, 'y', CAST(NULL AS INT))) AS openivm_compare_net,
                     |ARRAY(CAST(v AS DOUBLE), CAST(NULL AS DOUBLE)) AS `field.with.dot`
                     |FROM VALUES (1,'-0.0'), (1,'-0.0'), (2,'0.0'), (NULL,'NaN'), (3,NULL) AS t(id,v)
                     |""".stripMargin)
    assertDifference(rows, rows.orderBy("id"))
    assertDifference(rows, rows.union(rows.where("id = 1")))
    assertDifference(rows, rows.where("id IS NOT NULL"))
    assertDifference(rows, rows.withColumn("openivm_compare_sign", lit(0.0)))
    assertDifference(rows, rows.limit(0))
    assertDifference(rows.limit(0), rows.limit(0))

    val negative = sql("SELECT ARRAY(CAST('-0.0' AS DOUBLE)) AS reading")
    val positive = sql("SELECT ARRAY(CAST('0.0' AS DOUBLE)) AS reading")
    assertDifference(negative, positive)
    ClockedCdf.differs(negative, positive) shouldBe true
  }

  it("compares empty-column bags without dropping their multiplicity") {
    val empty = spark.range(0).select()
    val one   = spark.range(1).select()
    val two   = spark.range(2).select()
    assertDifference(empty, empty)
    assertDifference(one, one)
    assertDifference(empty, one)
    assertDifference(one, two)
  }

  it("keeps cached inputs and changed schemas outside the proof boundary") {
    val direct = spark.range(4).selectExpr("id AS k")
    intercept[IllegalArgumentException] {
      ClockedCdf.differs(direct, direct.selectExpr("CAST(k AS STRING) AS k"))
    }.getMessage should include("changed clocked baseline schema")
    val cached = direct.cache()
    try {
      cached.count()
      intercept[IllegalArgumentException] {
        ClockedCdf.differs(cached, cached)
      }.getMessage should include("cached rows")
    } finally cached.unpersist()
  }
}
