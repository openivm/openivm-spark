package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.apache.spark.sql.execution.{LogicalRDD, SparkPlan}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.internal.SQLConf
import org.openivm.spark.analyzer.SparkStrategyCompat

/** Broadcast a join side whose size does not depend on a join estimate.
  *
  * A refresh turns plan-time broadcast off, because Catalyst can estimate a
  * joined intermediate as tiny and then build more than 8 GiB of it. Every
  * join then sorts both inputs, including a whole source against a handful of
  * changed keys. A base scan, a loaded cache and a staged relation with measured
  * statistics have a known size, and a row-wise read, a union or a semi-join of them
  * cannot outgrow it. The refresh scope hints only those sides, up to the
  * session's own broadcast threshold.
  */
final class BroadcastBoundedSides(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val budget = BroadcastBoundedSides.budget(session.sessionState.conf)
    if (budget <= 0L || !plan.containsPattern(JOIN)) plan
    else
      plan.transformUpWithPruning(_.containsPattern(JOIN)) { case join: Join =>
        BroadcastBoundedSides.hinted(join, budget).getOrElse(join)
      }
  }
}

/** Hints the joins Catalyst builds after its operator rules, such as an EXISTS it turns into a semi-join. */
final class BroadcastBoundedJoins(session: SparkSession) extends SparkStrategyCompat {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case join: Join =>
      BroadcastBoundedSides.hinted(join, BroadcastBoundedSides.budget(session.sessionState.conf)).map(planLater).toSeq
    case _ => Nil
  }
}

object BroadcastBoundedSides {

  /** Session-local byte budget. A refresh sets it where it turns plan-time broadcast off. */
  val BudgetKey: String = "spark.openivm.refresh.boundedBroadcastBytes"

  def budget(conf: SQLConf): Long = conf.getConfString(BudgetKey, "-1").toLong

  /** `join` with a broadcast hint on a side within `budget`, if it has no hint yet. */
  def hinted(join: Join, budget: Long): Option[Join] =
    if (budget <= 0L || join.hint != JoinHint.NONE) None
    else {
      def small(side: LogicalPlan) = bound(side).filter(_ <= budget)
      val (left, right)            = (small(join.left), small(join.right))
      val broadcast                = Some(HintInfo(strategy = Some(BROADCAST)))
      join.joinType match {
        case Inner if left.exists(l => right.forall(_ > l)) => Some(join.copy(hint = JoinHint(broadcast, None)))
        case Inner | LeftOuter | LeftSemi | LeftAnti if right.nonEmpty =>
          Some(join.copy(hint = JoinHint(None, broadcast)))
        case RightOuter if left.nonEmpty => Some(join.copy(hint = JoinHint(broadcast, None)))
        case _                           => None
      }
    }

  /** Upper bound of the bytes `plan` can return, or None if it can multiply rows. */
  def bound(plan: LogicalPlan): Option[BigInt] = plan match {
    // Delta returns an RDD without partitions for a change feed with no commits.
    case rows: LogicalRDD if rows.rdd.getNumPartitions == 0    => Some(BigInt(0))
    case _: LogicalRelation | _: LocalRelation | _: LogicalRDD => Some(plan.stats.sizeInBytes)
    // A loaded cache has counted its bytes. Before that its statistics are those of the cached plan.
    case cache: InMemoryRelation if cache.cacheBuilder.isCachedColumnBuffersLoaded =>
      Some(BigInt(cache.cacheBuilder.sizeInBytesStats.value.longValue))
    // Adaptive execution plans the rest of a query again around each finished stage.
    case stage: LogicalQueryStage => bound(stage.logicalPlan)
    case _: Project | _: Filter | _: SubqueryAlias | _: View | _: Distinct | _: Aggregate =>
      bound(plan.children.head)
    case union: Union =>
      union.children.foldLeft(Option(BigInt(0)))((sum, child) => sum.flatMap(s => bound(child).map(s + _)))
    case Join(left, _, LeftSemi | LeftAnti, _, _) => bound(left)
    case _                                        => None
  }
}
