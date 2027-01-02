package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{ExpressionSet, PlanExpression}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.{
  ColumnarToRowExec,
  FileSourceScanExec,
  FilterExec,
  InputAdapter,
  LocalTableScanExec,
  ProjectExec,
  SparkPlan,
  WholeStageCodegenExec
}
import org.apache.spark.sql.execution.exchange.{EnsureRequirements, ValidateRequirements}
import org.apache.spark.sql.execution.joins.{BalancedJoinInputExec, BroadcastNestedLoopJoinExec, CartesianProductExec}
import org.apache.spark.sql.internal.SQLConf
import org.openivm.spark.common.FeatureGate

/** Balance a large, concentrated scan only inside the engine's own batch statements. */
final class BalanceRangeJoinInputs(session: SparkSession) extends Rule[SparkPlan] {
  private def scan(plan: SparkPlan): Option[FileSourceScanExec] = plan match {
    case file: FileSourceScanExec                                => Some(file)
    case p: ProjectExec if p.expressions.forall(_.deterministic) => scan(p.child)
    case f: FilterExec if f.condition.deterministic              => scan(f.child)
    case c: ColumnarToRowExec                                    => scan(c.child)
    case a: InputAdapter                                         => scan(a.child)
    case w: WholeStageCodegenExec                                => scan(w.child)
    case _                                                       => None
  }

  private def candidate(plan: SparkPlan, cores: Int): Boolean =
    scan(plan).exists { scan =>
      val filters = scan.partitionFilters ++ scan.dataFilters
      scan.relation.location match {
        case index: PreparedDeltaFileIndex if !filters.exists(_.exists(_.isInstanceOf[PlanExpression[_]])) =>
          val prepared = index.preparedScan
          val current  = ExpressionSet(filters)
          (current == prepared.allFilters || current == prepared.filtersUsedForSkipping) && {
            // matchingFiles can reselect files or evaluate an unfinished pruning subquery.
            val files  = prepared.files.distinct
            val counts = files.map(_.numLogicalRecords)
            // Delta normally strips row statistics from prepared scans; bytes only nominate a counts pass.
            val (sizes, minimum) =
              if (counts.forall(_.isDefined))
                (counts.flatten.map(BigInt(_)), BigInt(BalancedJoinInputExec.MinRows))
              else (files.map(f => BigInt(f.size)), BigInt(16L << 20))
            val total = sizes.sum
            sizes.nonEmpty && sizes.forall(_ >= 0) && total >= minimum && sizes.max > (total / cores) * 2
          }
        case _ => false
      }
    }

  private def single(plan: SparkPlan): Boolean =
    plan.outputPartitioning.numPartitions == 1 || (plan match {
      case local: LocalTableScanExec => local.rows.size <= 1
      case p: ProjectExec            => single(p.child)
      case f: FilterExec             => single(f.child)
      case j: BroadcastNestedLoopJoinExec =>
        (j.joinType, j.buildSide) match {
          case (_: InnerLike, BuildRight) => single(j.left)
          case (_: InnerLike, BuildLeft)  => single(j.right)
          case _                          => false
        }
      case _ => false
    })

  override def apply(plan: SparkPlan): SparkPlan = {
    if (
      !FeatureGate.enabled(session) || !SQLConf.get.sortBeforeRepartition ||
      !SQLConf.get.getConfString(FeatureGate.TextScanGuardScopeKey, "false").equalsIgnoreCase("true") ||
      plan.exists(_.logicalLink.exists(_.isStreaming))
    ) return plan
    val cores = session.sparkContext.defaultParallelism.max(1)
    if (cores < 2) return plan
    def balanced(input: SparkPlan): SparkPlan =
      if (candidate(input, cores)) BalancedJoinInputExec(input, cores) else input
    val rewritten = plan.transformUp {
      case join: CartesianProductExec
          if join.getClass == classOf[CartesianProductExec] && join.condition.forall(_.deterministic) =>
        if (single(join.right)) join.copy(left = balanced(join.left))
        else if (single(join.left)) join.copy(right = balanced(join.right))
        else join
      case join: BroadcastNestedLoopJoinExec
          if join.getClass == classOf[BroadcastNestedLoopJoinExec] && join.condition.forall(_.deterministic) =>
        (join.joinType, join.buildSide) match {
          case (_: InnerLike, BuildRight) | (LeftOuter, BuildRight) | (LeftSemi, BuildRight) | (LeftAnti, BuildRight) |
              (_: ExistenceJoin, BuildRight) =>
            join.copy(left = balanced(join.left))
          case (_: InnerLike, BuildLeft) | (RightOuter, BuildLeft) =>
            join.copy(right = balanced(join.right))
          case _ => join
        }
    }
    if (rewritten.fastEquals(plan) || ValidateRequirements.validate(rewritten)) rewritten
    else EnsureRequirements(optimizeOutRepartition = false)(rewritten)
  }
}
