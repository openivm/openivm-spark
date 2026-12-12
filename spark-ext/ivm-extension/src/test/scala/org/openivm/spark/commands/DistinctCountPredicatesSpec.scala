package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.Expand
import org.openivm.spark.optimizer.DistinctCountPredicates
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DistinctCountPredicatesSpec extends AnyFunSpec with Matchers {
  it("caps forwarded counts only when their consumers compare them to zero or one") {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("DistinctCountPredicatesSpec")
      .config("spark.ui.enabled", "false")
      .config(DistinctCountPredicates.EnabledKey, "true")
      .getOrCreate()
    try {
      val grouped = """WITH entries(k, x, t) AS (
                      |  VALUES (1, 'a', TIMESTAMP '2026-01-01'), (1, 'a', TIMESTAMP '2026-01-01'),
                      |         (2, NULL, NULL), (3, 'a', TIMESTAMP '2026-01-01'),
                      |         (3, 'b', TIMESTAMP '2026-01-02'), (3, 'c', TIMESTAMP '2026-01-03')
                      |), counts AS (
                      |  SELECT k, COUNT(DISTINCT x) AS n, COUNT(DISTINCT t) AS m FROM entries GROUP BY k
                      |) """.stripMargin
      val sql = grouped + """SELECT source.k, COALESCE(n, 0) <> 1 AS mismatch, m <= 1 AS one_or_none
                            |FROM VALUES (1), (2), (3), (4) AS source(k) LEFT JOIN counts ON source.k = counts.k""".stripMargin
      val before = spark.sql(sql)
      val after  = DistinctCountPredicates(spark, before)
      before.queryExecution.optimizedPlan.exists(_.isInstanceOf[Expand]) shouldBe true
      after.queryExecution.optimizedPlan.exists(_.isInstanceOf[Expand]) shouldBe false
      before.schema shouldBe after.schema
      before.exceptAll(after).count() shouldBe 0L
      after.exceptAll(before).count() shouldBe 0L

      val empty = spark.sql("""WITH source AS (SELECT id, CAST(id AS TIMESTAMP) AS t FROM range(0)),
                            |counts AS (SELECT COUNT(DISTINCT id) AS n, COUNT(DISTINCT t) AS m FROM source)
                            |SELECT n = 0 AS no_ids, m = 1 AS one_stamp FROM counts""".stripMargin)
      val optimizedEmpty = DistinctCountPredicates(spark, empty)
      (optimizedEmpty eq empty) shouldBe false
      optimizedEmpty.collect().toSeq shouldBe empty.collect().toSeq

      Seq(
        grouped + "SELECT n, m >= 2 AS many FROM counts",
        grouped + "SELECT n = 1, m = 1 FROM (SELECT * FROM counts UNION ALL SELECT * FROM counts)",
        grouped + "SELECT n = 1, m = 1 FROM (SELECT DISTINCT n, m FROM counts)",
        """WITH source AS (SELECT CAST(id AS DOUBLE) AS x, CAST(id AS FLOAT) AS y FROM range(3)),
          |totals AS (SELECT COUNT(DISTINCT x) AS n, COUNT(DISTINCT y) AS m FROM source)
          |SELECT n = 1, m = 1 FROM totals""".stripMargin,
        """WITH source AS (SELECT id, CAST(id AS TIMESTAMP) AS t, CAST(id AS DOUBLE) AS x FROM range(3)),
          |totals AS (SELECT COUNT(DISTINCT id) AS n, COUNT(DISTINCT t) AS m, AVG(x) AS average FROM source)
          |SELECT n = 1, m = 1, average FROM totals""".stripMargin
      ).foreach { unchangedSql =>
        val original = spark.sql(unchangedSql)
        (DistinctCountPredicates(spark, original) eq original) shouldBe true
      }
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
