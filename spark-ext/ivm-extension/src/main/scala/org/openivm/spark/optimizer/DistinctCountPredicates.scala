package org.openivm.spark.optimizer

import scala.collection.mutable

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  CaseWhen,
  Cast,
  Coalesce,
  EqualNullSafe,
  EqualTo,
  ExprId,
  Expression,
  GreaterThanOrEqual,
  GreaterThan,
  If,
  IsNotNull,
  IsNull,
  LessThan,
  LessThanOrEqual,
  Literal,
  NamedExpression,
  Not
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Deduplicate,
  Distinct,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Project,
  Sample,
  SetOperation,
  Union,
  Window,
  WithCTE
}
import org.apache.spark.sql.types.{
  ByteType,
  DateType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  TimestampNTZType,
  TimestampType
}

import org.apache.spark.sql.openivm.StreamingDatasetAccess

private[spark] object DistinctCountPredicates {
  val EnabledKey = "spark.openivm.refresh.distinctCountPredicates.enabled"

  def enabled(spark: SparkSession): Boolean =
    spark.sparkContext.getConf.getBoolean(EnabledKey, false)

  def apply(spark: SparkSession, frame: DataFrame): DataFrame = {
    if (!enabled(spark)) return frame
    val plan    = frame.queryExecution.analyzed
    val updated = rewriteForwarded(rewrite(plan))
    if (updated eq plan) frame else StreamingDatasetAccess.ofRows(spark, updated)
  }

  /** Preserve all bounded consumers of a distinct count forwarded through a plan.
    * We can compute min/max in the original group if no consumer can distinguish
    * two from any larger count. In particular this leaves LEFT JOIN null padding
    * and its downstream COALESCE in place.
    */
  private def rewriteForwarded(original: LogicalPlan): LogicalPlan = {
    def safeType(e: Expression): Boolean = e.dataType match {
      case ByteType | ShortType | IntegerType | LongType | StringType | DateType | TimestampType | TimestampNTZType =>
        true
      case _ => false
    }
    def bit(e: Expression): Boolean = e match {
      case Literal(n: Int, IntegerType)            => n == 0 || n == 1
      case Literal(n: Long, LongType)              => n == 0 || n == 1
      case cast: Cast if cast.dataType == LongType => bit(cast.child)
      case _                                       => false
    }
    def exactAggregates(group: Aggregate): Boolean = !group.aggregateExpressions.exists(_.exists {
      case a: AggregateExpression =>
        a.aggregateFunction match {
          case _: Count                                   => false
          case Min(x)                                     => !safeType(x)
          case Max(x)                                     => !safeType(x)
          case Sum(CaseWhen(branches, Some(fallback)), _) => !bit(fallback) || branches.exists(p => !bit(p._2))
          case _                                          => true
        }
      case expression => !expression.deterministic
    })
    def candidates(group: Aggregate): Seq[(ExprId, (AggregateExpression, Expression))] = {
      val distinct = group.aggregateExpressions
        .flatMap(_.collect {
          case a: AggregateExpression if a.isDistinct => a.aggregateFunction.children.map(_.canonicalized)
        })
        .distinct
      if (distinct.size < 2 || !exactAggregates(group)) Nil
      else
        group.aggregateExpressions.collect {
          case alias @ Alias(count @ AggregateExpression(Count(Seq(child: Attribute)), Complete, true, None, _), _)
              if safeType(child) =>
            alias.exprId -> (count -> child)
        }
    }

    if (!original.exists { case a: Aggregate => candidates(a).nonEmpty; case _ => false }) return original
    val plan = InlineCTE()(original)
    if (
      plan.exists {
        case p if p.subqueries.nonEmpty => true
        case a: Aggregate               => !exactAggregates(a)
        // Changing the aggregate plan can change its row order. Keep consumers with
        // order-dependent results on their original plan even if they do not read a count.
        case _: Window | _: Deduplicate | _: GlobalLimit | _: LocalLimit | _: Sample | _: WithCTE => true
        case other => other.expressions.exists(!_.deterministic)
      }
    ) return original
    val counts = plan.collect { case a: Aggregate => candidates(a) }.flatten.groupBy(_._1).collect {
      case (id, Seq((_, count))) => id -> count
    }
    val forwarded = plan
      .collect { case p: Project =>
        p.projectList.collect {
          case alias @ Alias(attr: Attribute, _) if alias.exprId != attr.exprId => alias.exprId -> attr.exprId
        }
      }
      .flatten
      .groupBy(_._1)
      .collect { case (id, Seq((_, source))) => id -> source }
    // Inlining a CTE can add pure aliases connecting its new input IDs to the IDs of its references.
    def origin(id: ExprId, visited: Set[ExprId] = Set.empty): ExprId =
      if (visited(id)) id else forwarded.get(id).map(origin(_, visited + id)).getOrElse(id)

    val exact   = mutable.Set.empty[ExprId] ++ plan.output.map(a => origin(a.exprId))
    val bounded = mutable.Set.empty[ExprId]

    def capConsumer(e: Expression): Option[ExprId] = e match {
      case a: Attribute                                           => Some(origin(a.exprId)).filter(counts.contains)
      case Coalesce(Seq(a: Attribute, fallback)) if bit(fallback) => capConsumer(a)
      case _                                                      => None
    }
    def comparison(a: Expression, b: Expression): Option[ExprId] =
      capConsumer(a).filter(_ => bit(b)).orElse(capConsumer(b).filter(_ => bit(a)))
    def observe(e: Expression): Unit = {
      val consumption = e match {
        case EqualTo(a, b)            => comparison(a, b)
        case EqualNullSafe(a, b)      => comparison(a, b)
        case GreaterThan(a, b)        => comparison(a, b)
        case GreaterThanOrEqual(a, b) => comparison(a, b)
        case LessThan(a, b)           => comparison(a, b)
        case LessThanOrEqual(a, b)    => comparison(a, b)
        case _                        => None
      }
      consumption match {
        case Some(id) => bounded += id
        case None =>
          e match {
            case a: Attribute => exact += origin(a.exprId)
            case other        => other.children.foreach(observe)
          }
      }
    }
    plan.foreach {
      case node @ (_: Union | _: SetOperation | _: Distinct) =>
        node.children.foreach(child => exact ++= child.output.map(a => origin(a.exprId)))
      case p: Project =>
        p.projectList.foreach {
          case _: Attribute                             => () // Pass the same exprId through to its consumers.
          case a: Alias if forwarded.contains(a.exprId) => ()
          case output                                   => observe(output)
        }
      case node => node.expressions.foreach(observe)
    }
    val replace = bounded.iterator.filterNot(exact).toSet
    if (replace.isEmpty) original
    else
      plan.transformUp { case a: Aggregate =>
        a.copy(aggregateExpressions = a.aggregateExpressions.map {
          case alias: Alias if replace(alias.exprId) =>
            val (count, child) = counts(alias.exprId)
            val min =
              count.copy(aggregateFunction = Min(child), isDistinct = false, resultId = NamedExpression.newExprId)
            val max =
              count.copy(aggregateFunction = Max(child), isDistinct = false, resultId = NamedExpression.newExprId)
            alias
              .withNewChildren(Seq(If(IsNull(min), Literal(0L), If(EqualNullSafe(min, max), Literal(1L), Literal(2L)))))
              .asInstanceOf[NamedExpression]
          case output => output
        })
      }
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
