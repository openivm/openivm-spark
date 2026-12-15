package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{IntegerType, LongType}
import scala.util.Try

/** A LEFT JOIN of a dense integer grid to a histogram with threshold >= bin,
  * followed by SUM(COALESCE(count,0)), has a constant value between bins.
  * Join those spans to the final fact first. The row-local expansion then
  * restores every threshold, including the zero prefix and empty histograms.
  */
private[commands] object CumulativeGridJoin extends PredicateHelper {
  private def product(j: Join): Boolean = (j.joinType == Cross || j.joinType == Inner) &&
    j.condition.isEmpty && j.hint == JoinHint.NONE

  // Before the SUM the grid must contain exactly one copy of each cell.
  private def unique(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate =>
      a.groupingExpressions.nonEmpty && a.groupingExpressions.forall {
        case k: Attribute => a.outputSet.contains(k) && CdfNetChangeGrouping.lossless(k.dataType)
        case _            => false
      }
    case j: Join if product(j) => unique(j.left) && unique(j.right)
    case f: Filter             => unique(f.child)
    case _                     => IntervalGridJoin.domain(plan).isDefined
  }

  private def sumOfBins(group: Aggregate, histogram: LogicalPlan): Option[(Attribute, AggregateExpression)] =
    group.aggregateExpressions.filterNot(_.isInstanceOf[Attribute]) match {
      // Compare against ordinary SUM under the same non-ANSI session. TRY_SUM
      // and checked arithmetic can observe intermediate prefix overflows.
      case Seq(total @ Alias(sum @ AggregateExpression(f: Sum, Complete, false, None, _), _))
          if !SQLConf.get.ansiEnabled && f == Sum(f.child) =>
        f.child match {
          case Coalesce(Seq(value: Attribute, Literal(0L, LongType)))
              if value.dataType == LongType && histogram.outputSet.contains(value) =>
            Some(total.toAttribute -> sum)
          case _ => None
        }
      case _ => None
    }

  def rewrite(rows: DataFrame, unpartitioned: => Boolean): Option[IntervalGridJoin.Plan] = {
    val result = rows.queryExecution.optimizedPlan
    if (!result.deterministic) return None
    val candidate = for {
      fact <- result.collectFirst {
        case j: Join if j.joinType == Inner && j.hint == JoinHint.NONE && j.condition.nonEmpty => j
      }
      (group, constants) <- fact.left match {
        case a: Aggregate                                     => Some(a -> Option.empty[Join])
        case j @ Join(a: Aggregate, _, _, _, _) if product(j) => Some(a -> Some(j))
        case _                                                => None
      }
      unwrapped = group.child match {
        case Project(fields, child) if fields.forall(_.isInstanceOf[Attribute]) => child
        case child                                                              => child
      }
      join <- Some(unwrapped).collect { case j: Join if j.joinType == LeftOuter && j.hint == JoinHint.NONE => j }
      grid <- Some(join.left).collect { case j: Join if product(j) && unique(j.left) => j }
      base = grid.left
      (threshold, end) <- IntervalGridJoin.domain(grid.right)
      if group.groupingExpressions.size == grid.output.size &&
        grid.output.forall(a => group.groupingExpressions.exists(_.semanticEquals(a)))
      (total, sum) <- sumOfBins(group, join.right)
      if group.outputSet == grid.outputSet + total
      if fact.condition.exists(e => !e.references.contains(total) && !e.references.contains(threshold))
      terms <- join.condition.map(splitConjunctivePredicates)
      equalities = terms.collect {
        case EqualTo(a: Attribute, b: Attribute) if base.outputSet.contains(a) && join.right.outputSet.contains(b) =>
          a -> b
        case EqualTo(a: Attribute, b: Attribute) if base.outputSet.contains(b) && join.right.outputSet.contains(a) =>
          b -> a
      }
      if equalities.nonEmpty && equalities.size + 1 == terms.size &&
        equalities.forall { case (a, b) => a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType) }
      bin <- terms.collectFirst {
        case GreaterThanOrEqual(t: Attribute, h: Attribute) if threshold.semanticEquals(t) => h
        case LessThanOrEqual(h: Attribute, t: Attribute) if threshold.semanticEquals(t)    => h
      }
      if join.right.outputSet.contains(bin) && bin.dataType == IntegerType
    } yield {
      // Clamping negative bins to zero folds them into the first threshold.
      // Keep only the last row of each tied run, whose sum includes the run.
      // Legacy BIGINT addition is associative modulo 2^64, even for signed bins.
      val zero     = Literal(0)
      val one      = Literal(1)
      val keys     = equalities.map(_._2).distinct
      val clipped  = Alias(Greatest(Seq(bin, zero)), "lo")()
      val eligible = Filter(LessThanOrEqual(bin, Literal(end)), join.right)
      val input    = Project(join.right.output :+ clipped, eligible)
      val lo       = clipped.toAttribute
      val order    = Seq(SortOrder(lo, Ascending))
      def over(e: Expression, start: Expression, stop: Expression) =
        WindowExpression(e, WindowSpecDefinition(keys, order, SpecifiedWindowFrame(RowFrame, start, stop)))
      val first = Alias(over(Min(lo).toAggregateExpression(), UnboundedPreceding, CurrentRow), "first")()
      val next  = Alias(over(Lead(lo, one, Literal(end + 1), ignoreNulls = false), one, one), "next")()
      val count = Alias(over(sum, UnboundedPreceding, CurrentRow), "running")()
      val swept = Window(Seq(first, next, count), keys, order, input)
      val spans = Project(
        keys ++ Seq(lo, first.toAttribute, next.toAttribute, count.toAttribute),
        Filter(GreaterThan(next.toAttribute, lo), swept)
      )
      val on      = equalities.map { case (a, b) => EqualTo(a, b): Expression }.reduceLeft(And)
      val matched = Join(base, spans, LeftOuter, Some(on), JoinHint.NONE)
      val compact = fact.copy(left = constants.map(_.copy(left = matched)).getOrElse(matched))
      val writers = IntervalGridJoin.writers(rows.sparkSession, None, unpartitioned)
      val shuffled =
        if (writers > 1)
          RepartitionByExpression(base.output :+ lo.withNullability(true), compact, Some(writers))
        else compact
      val lower     = lo.withNullability(true)
      val start     = If(EqualNullSafe(lower, first.toAttribute.withNullability(true)), zero, lower)
      val stop      = Coalesce(Seq(Subtract(next.toAttribute.withNullability(true), one), Literal(end)))
      val generated = Generate(Explode(Sequence(start, stop, None)), Nil, false, None, Seq(threshold), shuffled)
      val hits = If(Or(IsNull(lower), LessThan(threshold, lower)), Literal(0L), count.toAttribute.withNullability(true))
      val updated = Alias(hits, total.name)(exprId = total.exprId, qualifier = total.qualifier)
      val visible = fact.output.map(a => if (a.semanticEquals(total)) updated else a)
      result.transformDown { case n if n eq fact => Project(visible, generated) } -> writers
    }
    candidate.flatMap { case (plan, writers) =>
      Try(StreamingDatasetAccess.ofRows(rows.sparkSession, plan)).toOption
        // Constant folding can tighten the nullability of a projected time.
        // Compare with the optimized plan that supplied the expressions.
        .filter(_.schema == result.schema)
        .map(IntervalGridJoin.Plan(_, writers))
    }
  }
}
