package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.openivm.spark.optimizer.RankLimitBeforeLookups
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class RankLimitBeforeLookupsSpec extends AnyFunSpec with Matchers {
  it("keeps winners through partition-key inner joins and nullable lookup fanout") {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("RankLimitBeforeLookupsSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    try {
      val query = """WITH events(g, lookup, priority) AS (
                    |  VALUES ('a', 'missing', 5), ('a', 'known', 3), ('a', 'known', 3),
                    |    (NULL, 'known', 4), (NULL, 'known', 2), ('filtered', 'known', 8)
                    |), groups(g) AS (VALUES ('a'), (NULL)),
                    |labels(lookup, value) AS (VALUES ('known', 'v'), ('known', 'v'))
                    |SELECT g, priority, value FROM (
                    |  SELECT e.g, e.priority, l.value,
                    |    ROW_NUMBER() OVER (PARTITION BY e.g ORDER BY e.priority DESC) AS rn
                    |  FROM events e JOIN groups g ON e.g <=> g.g
                    |  LEFT JOIN labels l ON e.lookup = l.lookup
                    |) x WHERE rn = 1""".stripMargin
      val original  = spark.sql(query)
      val optimized = RankLimitBeforeLookups(spark, original)
      (optimized eq original) shouldBe false
      optimized.schema shouldBe original.schema
      optimized.collect().toSeq should contain theSameElementsAs Seq(Row("a", 5, null), Row(null, 4, "v"))
      optimized.collect().toSeq should contain theSameElementsAs original.collect().toSeq

      val filtered = spark.sql(query.replace("LEFT JOIN labels", "JOIN labels"))
      (RankLimitBeforeLookups(spark, filtered) eq filtered) shouldBe true
      filtered.collect().toSeq should contain theSameElementsAs Seq(Row("a", 3, "v"), Row(null, 4, "v"))
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
