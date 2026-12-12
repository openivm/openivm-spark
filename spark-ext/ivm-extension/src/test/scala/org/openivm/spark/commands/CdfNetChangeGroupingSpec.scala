package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, sum}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class CdfNetChangeGroupingSpec extends AnyFunSpec with Matchers {
  it("preserves signed zero for float and double and still cancels identical nulls") {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("CdfNetChangeGroupingSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    try {
      val rows = spark.sql("""SELECT * FROM VALUES
                             |  (CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT), -1),
                             |  (CAST('0.0' AS DOUBLE), CAST('0.0' AS FLOAT), 1),
                             |  (CAST(NULL AS DOUBLE), CAST(NULL AS FLOAT), -1),
                             |  (CAST(NULL AS DOUBLE), CAST(NULL AS FLOAT), 1)
                             |AS delta(double_value, float_value, sign)""".stripMargin)
      Seq("double_value", "float_value").foreach { column =>
        val key   = CdfNetChangeGrouping.key(rows.schema(column))
        val signs = rows.groupBy(key).agg(sum(col("sign")).as("net")).collect().map(_.getLong(1))
        signs.sorted.toSeq shouldBe Seq(-1L, 0L, 1L)
      }
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
