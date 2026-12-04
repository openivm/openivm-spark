package org.openivm.spark.parity

import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.optimizer.SharedMaxByAggregateRule
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class SharedMaxByAggregateSpec extends IvmParitySpecBase("shared-max-by-aggregate") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(SharedMaxByAggregateRule.EnabledKey -> "true")

  it("shares the aggregate scan and preserves independent winners, missing matches, and NULL join keys") {
    sql(
      "CREATE TABLE max_by_events (id STRING, sequence INT, physical INT, logical INT) USING DELTA PARTITIONED BY (physical)"
    )
    sql("""INSERT INTO max_by_events VALUES
          |(' a ', 1, 4, 8), ('a', 2, 0, 16), ('a', 3, 0, NULL), ('b', 1, 0, 0),
          |(NULL, 1, 2, 4), ('c', 1, NULL, 0)""".stripMargin)
    val query =
      """WITH candidates AS (
        |  SELECT trim(id) AS key, sequence, physical, logical FROM max_by_events
        |), base AS (
        |  SELECT key, max_by(named_struct('sequence', sequence, 'latest_physical', physical, 'latest_logical', logical),
        |    named_struct('seq', sequence)) AS winner FROM candidates GROUP BY key
        |), physical AS (
        |  SELECT key, max_by(physical, sequence) AS winner FROM candidates
        |  WHERE physical > 0 GROUP BY key
        |), logical AS (
        |  SELECT key, max_by(logical, sequence) AS winner FROM candidates
        |  WHERE coalesce(logical, 0) > 0 GROUP BY key
        |)
        |SELECT b.key, b.winner.sequence, b.winner.latest_physical, b.winner.latest_logical,
        |       p.winner AS physical, l.winner AS logical
        |FROM base b LEFT JOIN physical p ON b.key = p.key LEFT JOIN logical l ON b.key = l.key""".stripMargin
    val fullPlan = sql(query).queryExecution.optimizedPlan
    fullPlan.treeString.linesIterator.count(_.contains("Join LeftOuter")) shouldBe 2
    val scans = fullPlan.collect { case scan: LogicalRelation => scan }
    scans.size shouldBe 3
    scans.tail.exists(scan => !scan.sameResult(scans.head)) shouldBe true
    def compare(): Unit = {
      val expected = sql(query).collect().toSeq
      SharedMaxByAggregateRule.duringRefresh(spark) {
        val fused = sql(query)
        fused.queryExecution.optimizedPlan.treeString should not include "Join LeftOuter"
        fused.collect().toSeq should contain theSameElementsAs expected
      }
    }
    compare()
    val signed = sql("""SELECT * FROM VALUES
      |(' a ', 2, 0, 16, -1), ('z', 1, 3, 5, -1), (NULL, 1, 2, 4, 1)
      |AS delta(id, sequence, physical, logical, openivm_multiplicity)""".stripMargin)
    var eligibility = ""
    val (keys, current) = SharedMaxByAggregateRule
      .keyedRecompute(spark, query, spark.table("max_by_events"), signed, reason => eligibility = reason)
      .getOrElse(fail("expected single-source keyed MAX_BY repair"))
    eligibility shouldBe "applied"
    SharedMaxByAggregateRule.keyedRecompute(spark, query, signed, signed, reason => eligibility = reason) shouldBe empty
    eligibility shouldBe "source_relation"
    keys.collect().map(_.getString(0)).toSet shouldBe Set("a", "z", null)
    val expectedCurrent = sql(query).filter("key = 'a' OR key IS NULL").collect().toSeq
    current.collect().toSeq should contain theSameElementsAs expectedCurrent
    val differentFilters = query.replace(
      "AS winner FROM candidates GROUP BY key",
      "AS winner FROM candidates WHERE sequence >= 2 GROUP BY key"
    )
    SharedMaxByAggregateRule.duringRefresh(spark) {
      sql(differentFilters).queryExecution.optimizedPlan.treeString should include("Join LeftOuter")
    }
    val (_, filteredCurrent) = SharedMaxByAggregateRule
      .keyedRecompute(spark, differentFilters, spark.table("max_by_events"), signed, reason => eligibility = reason)
      .getOrElse(fail(s"expected keyed MAX_BY repair with independent filters, got $eligibility"))
    eligibility shouldBe "applied"
    val expectedFiltered = sql(differentFilters).filter("key = 'a' OR key IS NULL").collect().toSeq
    filteredCurrent.collect().toSeq should contain theSameElementsAs expectedFiltered
    sql("DELETE FROM max_by_events WHERE sequence = 2")
    sql("INSERT INTO max_by_events VALUES ('a', 4, 32, NULL), ('b', 2, NULL, 16), (NULL, 2, 9, 9)")
    val previousSource = sql("SELECT * FROM max_by_events VERSION AS OF 1")
    SharedMaxByAggregateRule.keyedRecompute(
      spark,
      query,
      previousSource,
      signed,
      reason => eligibility = reason
    ) shouldBe empty
    eligibility shouldBe "source_relation"
    compare()
    sql(query).queryExecution.optimizedPlan.treeString.linesIterator.count(_.contains("Join LeftOuter")) shouldBe 2
  }
}
