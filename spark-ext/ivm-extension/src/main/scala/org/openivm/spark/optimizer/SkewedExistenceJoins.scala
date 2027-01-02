package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftAnti}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{
  AQEShuffleReadExec,
  AQEShuffleReadRule,
  CoalesceShufflePartitions,
  OptimizeSkewedJoin
}
import org.apache.spark.sql.execution.exchange.{
  ENSURE_REQUIREMENTS,
  EnsureRequirements,
  ShuffleOrigin,
  ValidateRequirements
}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.openivm.spark.common.FeatureGate

/** An existence flag needs the complete right partition, but each left row can be evaluated independently. */
final class SkewedExistenceJoins(session: SparkSession) extends AQEShuffleReadRule {
  override protected def supportedShuffleOrigins: Seq[ShuffleOrigin] = Seq(ENSURE_REQUIREMENTS)
  private val requirements = EnsureRequirements(optimizeOutRepartition = false)
  private val skew         = OptimizeSkewedJoin(requirements)
  private val coalesce     = CoalesceShufflePartitions(session)

  private def coalesced(plan: SparkPlan): SparkPlan =
    if (
      session.conf
        .getOption("spark.sql.adaptive.optimizer.excludedRules")
        .exists(_.split(",").map(_.trim).contains(coalesce.ruleName))
    ) plan
    else coalesce(plan)

  // Coalescing runs before extension shuffle-read rules. Only undo whole-reducer coalescing;
  // local reads and already split reducers cannot be substituted by the original shuffle.
  private def shuffle(plan: SparkPlan): SparkPlan = plan match {
    case read: AQEShuffleReadExec if read.partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec]) =>
      read.child
    case other => other
  }

  private def sorted(plan: SparkPlan): SparkPlan = plan match {
    case sort: SortExec => sort.copy(child = shuffle(sort.child))
    case other          => other
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FeatureGate.enabled(session) || !session.sessionState.conf.getConf(SQLConf.SKEW_JOIN_ENABLED)) return plan
    val optimized = plan.transformUp {
      case join: SortMergeJoinExec
          if join.getClass == classOf[SortMergeJoinExec] && join.joinType.isInstanceOf[ExistenceJoin] &&
            !join.isSkewJoin && join.left.getClass == classOf[SortExec] && join.right.getClass == classOf[SortExec] =>
        skew(join.copy(joinType = LeftAnti, left = sorted(join.left), right = sorted(join.right))) match {
          case split: SortMergeJoinExec if split.isSkewJoin => coalesced(split.copy(joinType = join.joinType))
          case _                                            => join
        }
      case join: ShuffledHashJoinExec
          if join.getClass == classOf[ShuffledHashJoinExec] && join.joinType
            .isInstanceOf[ExistenceJoin] && !join.isSkewJoin =>
        skew(join.copy(joinType = LeftAnti, left = shuffle(join.left), right = shuffle(join.right))) match {
          case split: ShuffledHashJoinExec if split.isSkewJoin => coalesced(split.copy(joinType = join.joinType))
          case _                                               => join
        }
    }
    // Parents only see the restored flag. Keep Spark's extra-shuffle policy; AQE also checks
    // the final stage's user-requested distribution before accepting this shuffle-read rule.
    if (optimized.fastEquals(plan) || ValidateRequirements.validate(optimized)) optimized
    else if (session.sessionState.conf.getConf(SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN))
      requirements(optimized)
    else plan
  }
}
