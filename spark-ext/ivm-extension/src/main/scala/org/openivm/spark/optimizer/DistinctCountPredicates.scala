package org.openivm.spark.optimizer

import scala.collection.mutable

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Cast,
  EqualNullSafe,
  EqualTo,
  Expression,
  GreaterThan,
  IsNotNull,
  IsNull,
  Literal,
  NamedExpression,
  Not
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Max, Min}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, ShortType, StringType}

import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode

private[spark] object DistinctCountPredicates {
  val EnabledKey = "spark.openivm.refresh.distinctCountPredicates.enabled"

  private def enabled(spark: SparkSession, default: Boolean = false): Boolean =
    org.apache.spark.sql.openivm.SparkSessionAccess.contextConf(spark).getBoolean(EnabledKey, default)

  // Group repair stores the final values, so the build needs no per-value
  // multiplicities for counts observed solely through a zero/one test.
  def initial(spark: SparkSession, plan: LogicalPlan, refreshType: Int): LogicalPlan =
    if (enabled(spark, default = refreshType == RefreshTypeCode.GroupRecompute)) rewrite(plan) else plan

  def apply(spark: SparkSession, frame: DataFrame): DataFrame = {
    if (!enabled(spark)) return frame
    val plan    = frame.queryExecution.analyzed
    val updated = rewrite(plan)
    if (updated eq plan) frame else StreamingDatasetAccess.ofRows(spark, updated)
  }

  /** A zero/one cardinality test only needs extrema. This avoids separate Expand
    * branches for distinct arguments whose exact cardinality is never read.
    */
  def rewrite(plan: LogicalPlan): LogicalPlan = plan.transformUp { case agg: Aggregate =>
    val bounded = mutable.Set.empty[Expression]
    val exact   = mutable.Set.empty[Expression]

    def collect(expression: Expression): Unit = expression match {
      case Comparison(count, _, _, _) => bounded += count.canonicalized
      case count: AggregateExpression => exact += count.canonicalized
      case other                      => other.children.foreach(collect)
    }

    agg.aggregateExpressions.foreach(collect)
    val replaceable = bounded.iterator.filterNot(exact).toSet
    // An aggregate with only one distinct argument has no multi-distinct Expand.
    if (
      replaceable.isEmpty || (bounded ++ exact.filter {
        case a: AggregateExpression => a.isDistinct
        case _                      => false
      }).size < 2
    ) agg
    else
      agg.copy(aggregateExpressions = agg.aggregateExpressions.map { output =>
        output
          .transformDown {
            case Comparison(count, child, threshold, greater) if replaceable(count.canonicalized) =>
              val min =
                count.copy(aggregateFunction = Min(child), isDistinct = false, resultId = NamedExpression.newExprId)
              def max =
                count.copy(aggregateFunction = Max(child), isDistinct = false, resultId = NamedExpression.newExprId)
              if (threshold == 0L) {
                if (greater) IsNotNull(min) else IsNull(min)
              } else {
                val equal = EqualNullSafe(min, max)
                if (greater) Not(equal) else And(IsNotNull(min), equal)
              }
          }
          .asInstanceOf[NamedExpression]
      })
  }

  private object Comparison {
    def unapply(expr: Expression): Option[(AggregateExpression, Expression, Long, Boolean)] = {
      def matchCount(
          value: Expression,
          threshold: Long,
          greater: Boolean
      ): Option[(AggregateExpression, Expression, Long, Boolean)] = value match {
        case count @ AggregateExpression(Count(Seq(child)), Complete, true, None, _)
            if child.deterministic && (child.dataType match {
              case StringType | ByteType | ShortType | IntegerType | LongType => true
              case _                                                          => false
            }) =>
          Some((count, child, threshold, greater))
        case _ => None
      }
      def threshold(bound: Expression): Option[Long] = bound match {
        case Literal(n: Long, LongType)   => Some(n)
        case Literal(n: Int, IntegerType) => Some(n.toLong)
        case cast: Cast if cast.dataType == LongType =>
          cast.child match {
            case Literal(n: Int, IntegerType) => Some(n.toLong)
            case _                            => None
          }
        case _ => None
      }
      def compare(
          value: Expression,
          bound: Expression,
          greater: Boolean
      ): Option[(AggregateExpression, Expression, Long, Boolean)] =
        threshold(bound).filter(n => n == 0L || n == 1L).flatMap(n => matchCount(value, n, greater))
      expr match {
        case EqualTo(value, bound)     => compare(value, bound, greater = false)
        case GreaterThan(value, bound) => compare(value, bound, greater = true)
        case _                         => None
      }
    }
  }
}
