package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.{LogicalRDD, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadRule, CoalesceShufflePartitions, LogicalQueryStage}
import org.apache.spark.sql.execution.exchange.ShuffleOrigin
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.openivm.spark.analyzer.SparkStrategyCompat

/** Prefer a measured broadcast over a shuffle on refresh joins with a promising small input. */
final class BroadcastBoundedJoins(session: SparkSession) extends SparkStrategyCompat {
  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | StringType => true
    case _                                                                                                   => false
  }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case join @ ExtractEquiJoinKeys(t, lk, rk, condition, _, l, r, hint)
        if org.openivm.spark.common.FeatureGate.enabled(session) && !join.isStreaming && hint == JoinHint.NONE && lk
          .forall(k => supported(k.dataType)) =>
      val domain                = if (t == LeftSemi) BroadcastBoundedSides.domainBudget(r) else None
      val budget                = BroadcastBoundedSides.budget(session.sessionState.conf, domain)
      def small(p: LogicalPlan) = BroadcastBoundedSides.bound(p).filter(_ <= budget)
      // A large lookup filtered by a small domain can be tiny. Nominate it for measurement,
      // not a size estimate: one key could still match the whole lookup.
      def restrictedLookup(plan: LogicalPlan): Boolean = plan match {
        case Join(_, keys, LeftSemi, _, _) => small(keys).nonEmpty
        case _: Project | _: Filter        => restrictedLookup(plan.children.head)
        case stage: LogicalQueryStage      => restrictedLookup(stage.logicalPlan)
        case _                             => false
      }
      val side =
        if (budget <= 0) None
        else
          t match {
            case LeftOuter if restrictedLookup(r)                             => Some(BuildRight)
            case Inner if small(l).exists(n => small(r).forall(_ > n))        => Some(BuildLeft)
            case Inner | LeftOuter | LeftSemi | LeftAnti if small(r).nonEmpty => Some(BuildRight)
            case _: ExistenceJoin if small(r).nonEmpty                        => Some(BuildRight)
            case RightOuter if small(l).nonEmpty                              => Some(BuildLeft)
            case _                                                            => None
          }
      side.toSeq.map(BudgetedHashJoinExec(lk, rk, t, _, condition, planLater(l), planLater(r), domain))
    case _ => Nil
  }
}

// Spark knows its own broadcast joins have independent inputs. The measured join has that property
// too: only its shuffle fallback requires matching partitions, and it enforces them at execution.
final class CoalesceBoundedJoinInputs(session: SparkSession) extends AQEShuffleReadRule {
  private val coalesce                                               = CoalesceShufflePartitions(session)
  override protected def supportedShuffleOrigins: Seq[ShuffleOrigin] = coalesce.supportedShuffleOrigins
  override def apply(plan: SparkPlan): SparkPlan =
    if (
      session.conf
        .getOption("spark.sql.adaptive.optimizer.excludedRules")
        .exists(_.split(",").map(_.trim).contains(coalesce.ruleName))
    ) plan
    else
      plan.transformUp { case j: BudgetedHashJoinExec =>
        j.copy(left = coalesce(j.left), right = coalesce(j.right))
      }
}

object BroadcastBoundedSides {

  /** Session-local byte budget. A refresh sets it where it turns plan-time broadcast off. */
  val BudgetKey: String = "spark.openivm.refresh.boundedBroadcastBytes"

  private[spark] val MeasuredDomain = TreeNodeTag[Long]("openivm.window.measuredDomain")

  def budget(conf: SQLConf, domain: Option[Long] = None): Long = {
    val limit = conf.getConfString(BudgetKey, domain.getOrElse(-1L).toString).toLong
    domain.fold(limit)(_.min(limit))
  }

  // A window can nominate its own staged key set even when automatic broadcasts are disabled.
  private[optimizer] def domainBudget(plan: LogicalPlan): Option[Long] = plan match {
    case leaf: LocalRelation      => leaf.getTagValue(MeasuredDomain)
    case leaf: LogicalRDD         => leaf.getTagValue(MeasuredDomain)
    case _: Filter | _: Project   => domainBudget(plan.children.head)
    case stage: LogicalQueryStage => domainBudget(stage.logicalPlan)
    case _                        => None
  }

  /** Candidate input size; file and cached bytes are not a bound on the built hash table. */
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
