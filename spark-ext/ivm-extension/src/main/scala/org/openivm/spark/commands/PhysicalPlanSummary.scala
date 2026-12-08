package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.BloomFilterMightContain
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeLike, ReusedExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{
  BroadcastHashJoinExec,
  BroadcastNestedLoopJoinExec,
  CartesianProductExec,
  ShuffledHashJoinExec,
  SortMergeJoinExec
}

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** Profile detail describing how an executed query ran: its join strategies after adaptive
  * re-planning, skew splits, runtime Bloom filters and the bytes it shuffled, broadcast and spilled.
  *
  * The plan is read through adaptive plans, query stages, subqueries and the plans of cached relations
  * it scanned, so an action over a freshly cached result describes the work that filled the cache.
  * Reused exchanges are counted once. Only an executed plan and its metrics are read: nothing is planned
  * or run. `join_shape` hashes the join strategies and build sides in plan
  * order, so two runs of the same statement compare with one value.
  */
private[commands] object PhysicalPlanSummary {

  private def nodes(root: SparkPlan): Vector[SparkPlan] = {
    val out = Vector.newBuilder[SparkPlan]
    def visit(plan: SparkPlan): Unit = plan match {
      case adaptive: AdaptiveSparkPlanExec => visit(adaptive.executedPlan)
      case stage: QueryStageExec           => visit(stage.plan)
      case _: ReusedExchangeExec           => ()
      case scan: InMemoryTableScanExec =>
        out += scan
        visit(scan.relation.cacheBuilder.cachedPlan)
      case other =>
        out += other
        other.children.foreach(visit)
        other.subqueries.foreach(visit)
    }
    visit(root)
    out.result()
  }

  private def metric(plan: SparkPlan, name: String): Long = plan.metrics.get(name).fold(0L)(_.value)

  def describe(root: SparkPlan): String = {
    val all = nodes(root)
    val joins = all.collect {
      case j: BroadcastHashJoinExec       => s"bhj:${j.buildSide}"
      case j: ShuffledHashJoinExec        => s"shj:${j.buildSide}"
      case j: SortMergeJoinExec           => if (j.isSkewJoin) "smj:skew" else "smj"
      case j: BroadcastNestedLoopJoinExec => s"bnlj:${j.buildSide}"
      case _: CartesianProductExec        => "cartesian"
    }
    def count(prefix: String): Int = joins.count(_.startsWith(prefix))
    val blooms    = all.map(_.expressions.map(_.collect { case b: BloomFilterMightContain => b }.size).sum).sum
    val shuffled  = all.collect { case e: ShuffleExchangeLike => metric(e, "dataSize") }.sum
    val broadcast = all.collect { case e: BroadcastExchangeLike => metric(e, "dataSize") }.sum
    val spilled   = all.map(metric(_, "spillSize")).sum
    val shape = MessageDigest
      .getInstance("SHA-256")
      .digest(joins.mkString(",").getBytes(StandardCharsets.UTF_8))
      .take(6)
      .map("%02x".format(_))
      .mkString
    s"plan_joins=bhj:${count("bhj")},smj:${count("smj")},shj:${count("shj")},bnlj:${count("bnlj")}," +
      s"cartesian:${count("cartesian")};plan_skew_joins=${joins.count(_ == "smj:skew")};" +
      s"plan_runtime_bloom_filters=$blooms;plan_shuffle_bytes=$shuffled;plan_broadcast_bytes=$broadcast;" +
      s"plan_spill_bytes=$spilled;plan_join_shape=$shape"
  }
}
