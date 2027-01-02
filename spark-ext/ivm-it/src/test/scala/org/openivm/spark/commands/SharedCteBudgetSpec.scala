package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
import org.openivm.spark.optimizer.BroadcastBoundedSides
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SharedCteBudgetSpec extends IvmParitySpecBase("shared-cte-budget") with CdfMode {
  private val automatic = "spark.sql.autoBroadcastJoinThreshold"
  private val measured  = BroadcastBoundedSides.BudgetKey

  private val repeated =
    """WITH grouped AS (
      |  SELECT IF(id % 3 = 0, NULL, id % 3) AS k, SUM(id) AS n
      |  FROM range(0, 9, 1, 2)
      |  GROUP BY IF(id % 3 = 0, NULL, id % 3)
      |)
      |SELECT p.id, g.k, g.n
      |FROM range(0, 9, 1, 2) p JOIN grouped g ON IF(p.id % 3 = 0, NULL, p.id % 3) <=> g.k
      |UNION ALL
      |SELECT p.id, g.k, g.n
      |FROM range(0, 9, 1, 2) p JOIN grouped g ON IF(p.id % 3 = 0, NULL, p.id % 3) <=> g.k""".stripMargin

  private def check(
      query: String,
      settings: Map[String, String],
      local: Boolean,
      bounded: Boolean = false
  ): Unit = MvCommandHelper.withSessionConf(spark, settings + ("spark.sql.adaptive.enabled" -> "false")) {
    val original  = sql(query)
    val context   = spark.sparkContext
    val persisted = context.getPersistentRDDs.keySet
    SharedCtes.withShared(original) { shared =>
      val expected = sql(query)
      shared.queryExecution.analyzed.exists(_.isInstanceOf[LocalRelation]) shouldBe local
      shared.queryExecution.analyzed.exists(_.isInstanceOf[LogicalRDD]) shouldBe !local
      if (bounded) {
        val joins = shared.queryExecution.executedPlan.collect { case j: BudgetedHashJoinExec => j }
        joins.nonEmpty shouldBe true
        shared.collect()
        joins.foreach(_.metrics("dataSize").value should be > 0L)
      }
      shared.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(shared).count() shouldBe 0L
    }
    context.getPersistentRDDs.keySet shouldBe persisted
  }

  it("uses the retained measured budget for a shared lookup while plan-time broadcasts are disabled") {
    check(repeated, Map(automatic -> "-1", measured -> "65536"), local = true, bounded = true)
  }

  it("preserves ordinary broadcast sharing and keeps disabled or oversized shared rows distributed") {
    check(repeated, Map(automatic -> "65536"), local = true)
    Seq(None, Some("0"), Some("-1"), Some("1")).foreach { budget =>
      val settings = Map(automatic -> "-1") ++ budget.map(measured -> _)
      withClue(s"retained budget $budget: ")(check(repeated, settings, local = false))
    }
  }

  it("keeps the driver row cap even when the retained budget covers every row's bytes") {
    val many =
      """WITH grouped AS (
        |  SELECT id AS k, COUNT(*) AS n FROM range(0, 257, 1, 1) GROUP BY id
        |)
        |SELECT k, n FROM grouped UNION ALL SELECT k, n FROM grouped""".stripMargin
    check(many, Map(automatic -> "-1", measured -> "65536"), local = false)
  }
}
