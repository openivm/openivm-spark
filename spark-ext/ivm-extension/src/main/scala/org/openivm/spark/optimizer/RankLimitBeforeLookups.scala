package org.openivm.spark.optimizer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Attribute,
  AttributeSet,
  EqualNullSafe,
  EqualTo,
  Expression,
  Rank,
  RowNumber
}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, Project, Window, WindowGroupLimit}
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.apache.spark.sql.openivm.StreamingDatasetAccess

private[spark] object RankLimitBeforeLookups {
  def apply(spark: SparkSession, frame: DataFrame): DataFrame = {
    val candidate = frame.queryExecution.analyzed.exists {
      case w: Window =>
        w.partitionSpec.nonEmpty && w.child.containsPattern(JOIN) &&
        w.windowExpressions.exists(_.exists(_.isInstanceOf[RowNumber]))
      case _ => false
    }
    if (!candidate) return frame
    val optimized = frame.queryExecution.optimizedPlan
    val rewritten = optimized.transformUp {
      case limit @ WindowGroupLimit(partition, order, _: RowNumber, 1, child)
          if partition.nonEmpty && partition.forall(_.isInstanceOf[Attribute]) &&
            order.forall(_.child.isInstanceOf[Attribute]) =>
        val keys     = AttributeSet(partition)
        val required = keys ++ AttributeSet(order.flatMap(_.references))

        def place(node: LogicalPlan, joins: Int): Option[LogicalPlan] = node match {
          case p: Project if required.subsetOf(p.child.outputSet) && p.projectList.forall(_.deterministic) =>
            place(p.child, joins).map(input => p.copy(child = input))
          case j: Join if required.subsetOf(j.left.outputSet) && preservesWinners(j, keys) =>
            place(j.left, joins + 1).map(input => j.copy(left = input))
          case input if joins > 1 =>
            // Keep every tied winner. The original limit resolves ties after lookup fanout.
            Some(limit.copy(rankLikeFunction = Rank(order.map(_.child)), child = input))
          case _ => None
        }

        place(child, 0).map(input => limit.copy(child = input)).getOrElse(limit)
    }
    if (optimized eq rewritten) frame else StreamingDatasetAccess.ofRows(spark, rewritten)
  }

  private def preservesWinners(join: Join, partition: AttributeSet): Boolean = {
    // An inner lookup can reject a whole partition, but must treat all its rows alike.
    val left = join.joinType match {
      case LeftOuter => join.left.outputSet
      case Inner     => partition
      case _         => return false
    }
    val right = join.right.outputSet
    def pair(a: Attribute, b: Attribute): Boolean =
      (left.contains(a) && right.contains(b)) || (left.contains(b) && right.contains(a))
    def isLookup(condition: Expression): Boolean = condition match {
      case And(a, b)                                 => isLookup(a) && isLookup(b)
      case EqualTo(a: Attribute, b: Attribute)       => pair(a, b)
      case EqualNullSafe(a: Attribute, b: Attribute) => pair(a, b)
      case _                                         => false
    }
    join.condition.exists(isLookup)
  }
}
