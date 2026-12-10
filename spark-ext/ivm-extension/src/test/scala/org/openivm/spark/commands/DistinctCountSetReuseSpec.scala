package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.optimizer.DistinctCountSetReuse
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DistinctCountSetReuseSpec extends AnyFunSpec with Matchers {
  it("reuses the set for conditional distinct counts without changing results or types") {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("DistinctCountSetReuseSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    try {
      val input = """FROM VALUES (1, 'a', true), (1, 'a', true), (1, 'A', true),
                    | (1, 'b', false), (1, NULL, true), (2, NULL, true) AS t(k, v, keep)""".stripMargin
      val expr       = "CASE WHEN keep THEN v END"
      val projection = s"COUNT(DISTINCT $expr) AS n, SORT_ARRAY(COLLECT_SET($expr)) AS values"
      Seq(
        s"SELECT k, $projection, CASE WHEN COUNT(DISTINCT $expr) > 0 THEN 'yes' ELSE 'no' END AS present $input GROUP BY k",
        s"SELECT $projection $input WHERE FALSE"
      ).foreach { sql =>
        val original  = spark.sql(sql)
        val optimized = DistinctCountSetReuse(spark, original)
        (optimized eq original) shouldBe false
        optimized.schema shouldBe original.schema
        optimized.collect().toSeq should contain theSameElementsAs original.collect().toSeq
      }

      val differentFilters = spark.sql(s"SELECT COUNT(DISTINCT v), COLLECT_SET(v) FILTER (WHERE keep) $input")
      (DistinctCountSetReuse(spark, differentFilters) eq differentFilters) shouldBe true
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
