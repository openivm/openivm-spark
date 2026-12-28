package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Coalesce, EqualTo, Literal, Multiply}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Max, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, TimestampType}

/** Factor a count and last-arrival aggregate of an inner equijoin into two ordinary maintained reads. The fact
  * contributes its count and maximum per (group, join key), the mapping its multiplicity per join key. Joining those
  * summaries with the original equality still excludes NULL keys. Each matching pair contributes the product of its
  * counts, but only one copy of its maximum matters. Neither side depends on the other's generation.
  */
private[commands] object JoinedAggregateReads {
  def split(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): LogicalPlan = plan.transformDownWithSubqueries { case a: Aggregate =>
    (a.groupingExpressions, a.child) match {
      case (Seq(group: Attribute), j @ Join(left, right, Inner, Some(EqualTo(x: Attribute, y: Attribute)), _))
          if group.dataType == StringType && left.outputSet.contains(group) && a.aggregateExpressions.size == 3 &&
            a.aggregateExpressions.exists(_.semanticEquals(group)) && candidates.contains(left) &&
            candidates.contains(right) && (x.dataType == IntegerType || x.dataType == LongType) &&
            x.dataType == y.dataType =>
        val keys =
          if (left.outputSet.contains(x) && right.outputSet.contains(y)) Some(x -> y)
          else if (left.outputSet.contains(y) && right.outputSet.contains(x)) Some(y -> x)
          else None
        val factored = for {
          fact     <- sourceOf(left)
          mapping  <- sourceOf(right) if fact != mapping
          (lk, rk) <- keys
          n <- a.aggregateExpressions.collectFirst {
            case alias @ Alias(AggregateExpression(Count(Seq(Literal(1, IntegerType))), Complete, false, None, _), _) =>
              alias
          }
          (m, ts) <- a.aggregateExpressions.collectFirst {
            case alias @ Alias(AggregateExpression(Max(v: Attribute), Complete, false, None, _), _)
                if v.dataType == TimestampType && left.outputSet.contains(v) =>
              alias -> v
          }
        } yield {
          def rows         = Alias(Count(Literal(1)).toAggregateExpression(), "partial_count")()
          val factCount    = rows
          val mappingCount = rows
          val last         = Alias(Max(ts).toAggregateExpression(), "partial_max")()
          val facts        = Aggregate(Seq(group, lk), Seq(group, lk, factCount, last), left)
          val mappings     = Aggregate(Seq(rk), Seq(rk, mappingCount), right)
          val total        = Sum(Multiply(factCount.toAttribute, mappingCount.toAttribute)).toAggregateExpression()
          val outputs = a.aggregateExpressions.map {
            case out if out.exprId == n.exprId =>
              n.withNewChildren(Seq(Coalesce(Seq(total, Literal(0L))))).asInstanceOf[Alias]
            case out if out.exprId == m.exprId =>
              m.withNewChildren(Seq(Max(last.toAttribute).toAggregateExpression())).asInstanceOf[Alias]
            case key => key
          }
          a.copy(aggregateExpressions = outputs, child = j.copy(left = facts, right = mappings))
        }
        factored.getOrElse(a)
      case _ => a
    }
  }
}
