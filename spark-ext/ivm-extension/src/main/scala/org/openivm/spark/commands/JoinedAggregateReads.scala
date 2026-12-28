package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Coalesce,
  EqualTo,
  Expression,
  Literal,
  Multiply,
  NamedExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  Complete,
  Count,
  Max,
  Min,
  Sum
}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}
import org.apache.spark.sql.types.{BooleanType, DateType, IntegerType, LongType, StringType, TimestampType}

import scala.collection.mutable

/** Each side retains its own group columns and join key. One pair of summaries represents a Cartesian product of their
  * rows: COUNT(side.col) contributes that side's non-null count times the other side's row count; repeating a nonempty
  * side's rows does not change its MIN or MAX. The original equality excludes NULL join keys before regrouping.
  */
private[commands] object JoinedAggregateReads {
  private final class Side(val source: LogicalPlan, key: Attribute, groups: Seq[Attribute]) {
    private val keys = groups.filter(source.outputSet.contains).foldLeft(Vector.empty[Attribute]) { (ks, g) =>
      if (ks.exists(_.exprId == g.exprId)) ks else ks :+ g
    }
    private val grouped  = if (keys.exists(_.exprId == key.exprId)) keys else keys :+ key
    private val partials = mutable.ArrayBuffer.empty[(AggregateFunction, Alias)]

    def measure(f: AggregateFunction, name: String): Attribute = {
      partials.collectFirst { case (existing, alias) if existing.semanticEquals(f) => alias.toAttribute }.getOrElse {
        val label = if (partials.exists(_._2.name == name)) s"${name}_${partials.size}" else name
        val alias = Alias(f.toAggregateExpression(), label)()
        partials += f -> alias
        alias.toAttribute
      }
    }

    val rows: Attribute = measure(Count(Literal(1)), "partial_count")

    def plan: Aggregate = Aggregate(grouped, grouped ++ partials.map(_._2), source)
  }

  private def groupColumn(e: Expression, join: Join): Boolean = e match {
    case a: Attribute if join.outputSet.contains(a) =>
      a.dataType match {
        case BooleanType | IntegerType | LongType | StringType | DateType | TimestampType => true
        case _                                                                            => false
      }
    case _ => false
  }

  private def factor(a: Aggregate, j: Join, lk: Attribute, rk: Attribute): Option[Aggregate] = {
    val groups = a.groupingExpressions.collect { case g: Attribute => g }
    val left   = new Side(j.left, lk, groups)
    val right  = new Side(j.right, rk, groups)
    def owner(col: Attribute): Option[(Side, Side)] =
      if (left.source.outputSet.contains(col)) Some(left -> right)
      else if (right.source.outputSet.contains(col)) Some(right -> left)
      else None
    // All contributions are nonnegative BIGINT counts. With checked arithmetic a product/partial sum can overflow
    // only if the original group's count overflows; with unchecked arithmetic the same identity holds modulo 2^64.
    def count(known: Attribute, copies: Attribute): Expression =
      Coalesce(Seq(Sum(Multiply(known, copies)).toAggregateExpression(), Literal(0L)))
    def finish(f: AggregateFunction): Option[Expression] = f match {
      case Count(Seq(Literal(1, IntegerType))) => Some(count(left.rows, right.rows))
      case Count(Seq(col: Attribute)) =>
        owner(col).map { case (side, other) => count(side.measure(f, "partial_nonnull"), other.rows) }
      case Max(col: Attribute) if col.dataType == TimestampType =>
        owner(col).map { case (side, _) => Max(side.measure(f, "partial_max")).toAggregateExpression() }
      case Min(col: Attribute) if col.dataType == TimestampType =>
        owner(col).map { case (side, _) => Min(side.measure(f, "partial_min")).toAggregateExpression() }
      case _ => None
    }
    def grouped(col: Attribute): Boolean = groups.exists(_.exprId == col.exprId)
    def output(e: NamedExpression): Option[NamedExpression] = e match {
      case col: Attribute if grouped(col)           => Some(e)
      case Alias(col: Attribute, _) if grouped(col) => Some(e)
      case alias @ Alias(AggregateExpression(f, Complete, false, None, _), _) =>
        finish(f).map(value => alias.withNewChildren(Seq(value)).asInstanceOf[Alias])
      case _ => None
    }
    val outputs = a.aggregateExpressions.map(output)
    if (outputs.exists(_.isEmpty)) None
    else Some(a.copy(aggregateExpressions = outputs.flatten, child = j.copy(left = left.plan, right = right.plan)))
  }

  def split(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): LogicalPlan = plan.transformDownWithSubqueries { case a: Aggregate =>
    a.child match {
      case j @ Join(left, right, Inner, Some(EqualTo(x: Attribute, y: Attribute)), _)
          if a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(groupColumn(_, j)) &&
            a.aggregateExpressions.exists { case Alias(_: AggregateExpression, _) => true; case _ => false } &&
            candidates.contains(left) && candidates
              .contains(right) && left.outputSet.intersect(right.outputSet).isEmpty &&
            (x.dataType == IntegerType || x.dataType == LongType) && x.dataType == y.dataType =>
        val keys =
          if (left.outputSet.contains(x) && right.outputSet.contains(y)) Some(x -> y)
          else if (left.outputSet.contains(y) && right.outputSet.contains(x)) Some(y -> x)
          else None
        (for {
          l         <- sourceOf(left)
          r         <- sourceOf(right) if l != r
          (lk, rk)  <- keys
          rewritten <- factor(a, j, lk, rk)
        } yield rewritten).getOrElse(a)
      case _ => a
    }
  }
}
