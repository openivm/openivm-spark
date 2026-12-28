package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.Expand
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode
import org.openivm.spark.optimizer.DistinctCountPredicates
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DistinctCountPredicatesSpec extends IvmParitySpecBase("distinct-count-predicates") with CdfMode {
  it("only replaces bounded distinct counts and preserves NULL and duplicate results") {
    val spark = SparkSession.active
    val original = spark.sql("""
      SELECT k,
        COUNT(DISTINCT a) = 0 AS empty,
        COUNT(DISTINCT b) = 1 AS one,
        COUNT(DISTINCT b) > 1 AS multiple,
        CASE WHEN COUNT(DISTINCT b) = 1 THEN MIN(b) END AS single_value,
        COUNT(DISTINCT CASE WHEN b IS NULL THEN a END) > 0 AS missing,
        COUNT(DISTINCT c) AS exact_count,
        COUNT(DISTINCT c) = 1 AS exact_is_one,
        COUNT(DISTINCT d) > 1 AS floating_count
      FROM VALUES
        (1, NULL, 'b', 1, 0D),
        (1, NULL, 'b', 1, -0D),
        (2, 'a', NULL, 1, 2D),
        (2, 'a', 'b', 2, 1D),
        (2, 'a', 'c', 2, NULL),
        (3, NULL, NULL, NULL, NULL)
      AS input(k, a, b, c, d)
      GROUP BY k
    """)
    val plan    = original.queryExecution.analyzed
    val reduced = DistinctCountPredicates.initial(spark, plan, RefreshTypeCode.GroupRecompute)
    assert(reduced.output == plan.output)
    assert(DistinctCountPredicates.initial(spark, plan, RefreshTypeCode.AggregateGroup) eq plan)
    val amended = StreamingDatasetAccess.ofRows(spark, reduced)
    def branches(frame: org.apache.spark.sql.DataFrame): Seq[Int] =
      frame.queryExecution.optimizedPlan.collect { case expand: Expand => expand.projections.size }
    assert(branches(original) == Seq(6))
    assert(branches(amended) == Seq(3))
    assert(original.exceptAll(amended).take(1).isEmpty)
    assert(amended.exceptAll(original).take(1).isEmpty)
  }
}
