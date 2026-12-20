package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Ascending,
  Attribute,
  AttributeSet,
  CurrentRow,
  Descending,
  EqualTo,
  Expression,
  GreaterThan,
  IsNotNull,
  KnownNotNull,
  LessThan,
  Literal,
  NamedExpression,
  NullsFirst,
  NullsLast,
  PredicateHelper,
  RowFrame,
  RowNumber,
  SortOrder,
  SpecifiedWindowFrame,
  UnboundedPreceding,
  WindowExpression,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Max, Min}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  JoinHint,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{IntegerType, LongType}
import org.openivm.spark.commands.CdfNetChangeGrouping

/** Replace per-episode matches to later ranked observations with one prefix pass. */
private[spark] object PrefixRangeMin extends PredicateHelper {
  def apply(input: DataFrame): Option[DataFrame] = {
    val analyzed = input.queryExecution.analyzed
    if (
      analyzed.isStreaming || !analyzed.exists {
        case j: Join =>
          j.joinType == Inner && j.condition.exists(_.exists {
            case _: LessThan | _: GreaterThan => true
            case _                            => false
          })
        case _ => false
      }
    ) return None
    val original = input.queryExecution.optimizedPlan
    val updated = original.transformUp { case a: Aggregate =>
      rewrite(a).getOrElse(a)
    }
    if (updated eq original) None
    else if (updated.output.size != analyzed.output.size) None
    else {
      val columns = updated.output.zip(analyzed.output).map { case (actual, expected) =>
        if (actual.metadata == expected.metadata) actual
        else Alias(actual, actual.name)(explicitMetadata = Some(expected.metadata))
      }
      val result = StreamingDatasetAccess.ofRows(input.sparkSession, Project(columns, updated))
      if (result.schema == input.schema) Some(result) else None
    }
  }

  private def rewrite(agg: Aggregate): Option[LogicalPlan] = {
    val child = agg.child match {
      case p: Project if p.projectList.forall(_.isInstanceOf[Attribute]) => p.child
      case other                                                         => other
    }
    val (left, right, condition) = child match {
      case Join(l, r, Inner, Some(c), JoinHint.NONE) => (l, r, c)
      case _                                         => return None
    }
    val grouping = agg.groupingExpressions.collect { case a: Attribute => a }
    val groupSet = AttributeSet(grouping)
    if (
      grouping.isEmpty || grouping.size != agg.groupingExpressions.size || !groupSet.subsetOf(left.outputSet) ||
      !grouping.forall(a => CdfNetChangeGrouping.lossless(a.dataType)) ||
      !left.distinctKeys.exists(_.forall(key => grouping.exists(_.semanticEquals(key))))
    ) return None

    def cross(a: Attribute, b: Attribute): Boolean =
      left.outputSet.contains(a) && right.outputSet.contains(b) && a.dataType == b.dataType
    def integral(a: Attribute): Boolean = a.dataType == IntegerType || a.dataType == LongType
    val parts                           = splitConjunctivePredicates(condition)
    val matches = parts.collect {
      case EqualTo(a: Attribute, b: Attribute) if cross(a, b) && CdfNetChangeGrouping.lossless(a.dataType) => a -> b
      case EqualTo(b: Attribute, a: Attribute) if cross(a, b) && CdfNetChangeGrouping.lossless(a.dataType) => a -> b
    }
    val scores = parts.collect {
      case LessThan(l: Attribute, r: Attribute) if cross(l, r) && integral(l)    => l -> r
      case GreaterThan(r: Attribute, l: Attribute) if cross(l, r) && integral(l) => l -> r
    }
    val (threshold, score) = scores match {
      case Seq(one) if matches.nonEmpty && matches.size + 1 == parts.size => one
      case _                                                              => return None
    }
    if (!rankedMaximum(left, threshold) || !rankedSequence(right, score)) return None

    def underlying(e: NamedExpression) = e match { case a: Alias => a.child; case a => a }
    def datum(e: NamedExpression): Option[Attribute] = underlying(e) match {
      case AggregateExpression(Min(a: Attribute), Complete, false, None, _)
          if right.outputSet.contains(a) && CdfNetChangeGrouping.lossless(a.dataType) =>
        Some(a)
      case _ => None
    }
    val measures = agg.aggregateExpressions.flatMap(datum).distinct
    def projectedKey(a: NamedExpression): Boolean = underlying(a) match {
      case field: Attribute => groupSet.contains(field)
      case _                => false
    }
    if (measures.isEmpty || !agg.aggregateExpressions.forall(a => datum(a).nonEmpty || projectedKey(a))) return None

    val equality = matches.map { case (probe, value) => probe.exprId -> value }.toMap
    // A partition slot can represent only one equality. With l.k = r.a
    // AND l.k = r.b, dropping either predicate would admit unrelated events.
    if (equality.size != matches.size) return None
    val kept                                      = (grouping ++ matches.map(_._1)).distinct
    val event                                     = Alias(threshold, "openivm_range_sequence")()
    val tag                                       = Alias(Literal(0), "openivm_range_input")()
    val payloads                                  = measures.map(a => Alias(Literal.create(null, a.dataType), a.name)())
    def nonNull(keys: Seq[Attribute]): Expression = keys.map(IsNotNull(_)).reduceLeft[Expression](And(_, _))
    val probes = Project(kept ++ Seq(event, tag) ++ payloads, Filter(nonNull(threshold +: matches.map(_._1)), left))
    val values = kept.map { a =>
      val value = equality.get(a.exprId) match {
        case Some(key) if !a.nullable && key.nullable => KnownNotNull(key)
        case Some(key)                                => key
        // Only probes survive the prefix filter. Fill unused fields without widening their schema.
        case None if !a.nullable => Literal.default(a.dataType)
        case None                => Literal.create(null, a.dataType)
      }
      Alias(value, a.name)()
    }
    val events = Project(
      values ++ Seq(Alias(score, event.name)(), Alias(Literal(1), tag.name)()) ++ measures,
      Filter(nonNull(score +: matches.map(_._2)), right)
    )
    val union    = Union(Seq(probes, events))
    val sequence = union.output(kept.size)
    val marker   = union.output(kept.size + 1)
    val order    = Seq(SortOrder(sequence, Descending, NullsLast, Nil), SortOrder(marker, Ascending, NullsFirst, Nil))
    val keys     = matches.map { case (k, _) => union.output(kept.indexWhere(_.exprId == k.exprId)) }
    val frame    = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)
    val spec     = WindowSpecDefinition(keys, order, frame)
    val presence = Alias(WindowExpression(Max(marker).toAggregateExpression(), spec), "openivm_range_has_match")()
    val results = union.output.takeRight(measures.size).map { a =>
      Alias(WindowExpression(Min(a).toAggregateExpression(), spec), a.name)()
    }
    val prefix  = Window(results :+ presence, keys, order, union)
    val matched = Filter(And(EqualTo(marker, Literal(0)), EqualTo(presence.toAttribute, Literal(1))), prefix)
    val output = agg.aggregateExpressions.map { expr =>
      datum(expr) match {
        case Some(a) =>
          expr.withNewChildren(Seq(results(measures.indexOf(a)).toAttribute)).asInstanceOf[NamedExpression]
        case None => expr
      }
    }
    Some(Project(output, matched))
  }

  private def origin(plan: LogicalPlan, attr: Attribute): (LogicalPlan, Attribute) = plan match {
    case p: Project =>
      p.projectList.find(_.exprId == attr.exprId) match {
        case Some(Alias(from: Attribute, _)) => origin(p.child, from)
        case Some(from: Attribute)           => origin(p.child, from)
        case _                               => plan -> attr
      }
    case f: Filter                     => origin(f.child, attr)
    case s: SubqueryAlias              => origin(s.child, attr)
    case Join(left, _, LeftSemi, _, _) => origin(left, attr)
    case _                             => plan -> attr
  }

  private def rankedMaximum(plan: LogicalPlan, attr: Attribute): Boolean = origin(plan, attr) match {
    case (a: Aggregate, result) =>
      a.aggregateExpressions.exists {
        case alias @ Alias(AggregateExpression(Max(source: Attribute), Complete, false, None, _), _)
            if alias.exprId == result.exprId =>
          rankedSequence(a.child, source)
        case _ => false
      }
    case _ => false
  }

  private def rankedSequence(plan: LogicalPlan, attr: Attribute): Boolean = origin(plan, attr) match {
    case (w: Window, result) =>
      w.windowExpressions.exists {
        case alias @ Alias(WindowExpression(_: RowNumber, _), _) => alias.exprId == result.exprId
        case _                                                   => false
      } || w.child.outputSet.contains(result) && rankedSequence(w.child, result)
    case _ => false
  }
}
