package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  DataType,
  DateType,
  DecimalType,
  IntegerType,
  LongType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.commands.CdfNetChangeGrouping

/** Replace per-anchor interval matches with prefixes at the two interval endpoints. */
private[spark] object IntervalRangeAggregates extends PredicateHelper {
  private type Definitions = Map[Long, LogicalPlan]
  private val counterType = DecimalType(38, 0)

  def apply(input: DataFrame): Option[DataFrame] = {
    val original = input.queryExecution.analyzed
    if (
      original.isStreaming || !original.exists(_.isInstanceOf[WithCTE]) || original.exists { p =>
        p.expressions.exists(e => !e.deterministic || e.exists(_.isInstanceOf[SubqueryExpression]))
      }
    ) return None
    val updated = original.transformUp { case withCtes: WithCTE =>
      val definitions = withCtes.cteDefs.map(d => d.id -> d.child).toMap
      withCtes.transformUp { case j @ Join(_, _, LeftOuter, Some(_), JoinHint.NONE) =>
        rewrite(j, definitions).getOrElse(j)
      }
    }
    if (updated eq original) None
    else {
      val result = StreamingDatasetAccess.ofRows(input.sparkSession, updated)
      if (result.schema == input.schema) Some(result) else None
    }
  }

  private def strip(e: Expression): Expression = e match { case a: Alias => a.child; case _ => e }

  // Keep the attribute lineage while crossing CTE references and column aliases.
  private def trace(
      plan: LogicalPlan,
      fields: Seq[Attribute],
      definitions: Definitions,
      stop: LogicalPlan => Boolean
  ): Option[(LogicalPlan, Seq[Attribute])] = {
    def positions(outputs: Seq[Attribute]): Seq[Int] = fields.map(f => outputs.indexWhere(_.exprId == f.exprId))
    if (!AttributeSet(fields).subsetOf(plan.outputSet)) None
    else if (stop(plan)) Some(plan -> fields)
    else
      plan match {
        case p: Project =>
          val inputs = positions(p.output).map(i => strip(p.projectList(i)))
          val attrs  = inputs.collect { case a: Attribute => a }
          if (attrs.size == inputs.size) trace(p.child, attrs, definitions, stop) else None
        case a: SubqueryAlias => trace(a.child, fields, definitions, stop)
        case ref: CTERelationRef =>
          definitions.get(ref.cteId).flatMap { body =>
            trace(body, positions(ref.output).map(body.output), definitions, stop)
          }
        case _ => None
      }
  }

  private def equality(j: Join, predicates: Seq[Expression]): Seq[(Attribute, Attribute)] = {
    def cross(a: Attribute, b: Attribute): Boolean =
      j.left.outputSet.contains(a) && j.right.outputSet.contains(b) && a.dataType == b.dataType
    predicates.collect {
      case EqualTo(a: Attribute, b: Attribute) if cross(a, b) && CdfNetChangeGrouping.lossless(a.dataType) => a -> b
      case EqualTo(b: Attribute, a: Attribute) if cross(a, b) && CdfNetChangeGrouping.lossless(a.dataType) => a -> b
    }
  }

  private def unique(plan: LogicalPlan, keys: Seq[Attribute], defs: Definitions): Boolean =
    trace(plan, keys, defs, p => p.isInstanceOf[Aggregate] || p.isInstanceOf[Join]) match {
      case Some((a: Aggregate, fields)) =>
        val values = a.aggregateExpressions.filter(e => AttributeSet(fields).contains(e.toAttribute)).map(strip)
        a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(k => values.exists(_.semanticEquals(k)))
      case Some((j @ Join(l, r, Inner, Some(cond), JoinHint.NONE), fields)) =>
        val parts = splitConjunctivePredicates(cond)
        val pairs = equality(j, parts)
        pairs.nonEmpty && pairs.size == parts.size && AttributeSet(fields).subsetOf(l.outputSet) &&
        unique(l, fields, defs) && unique(r, pairs.map(_._2), defs)
      case _ => false
    }

  private def rewrite(join: Join, defs: Definitions): Option[LogicalPlan] = {
    val (a, aFields) = trace(join.left, join.left.output, defs, _.isInstanceOf[Aggregate]) match {
      case Some((agg: Aggregate, fields)) => (agg, fields)
      case _                              => return None
    }
    val (b, bFields) = trace(join.right, join.right.output, defs, _.isInstanceOf[Aggregate]) match {
      case Some((agg: Aggregate, fields)) => (agg, fields)
      case _                              => return None
    }
    val (filter, filteredFields) = trace(b.child, b.child.output, defs, _.isInstanceOf[Filter]) match {
      case Some((f: Filter, fields)) => (f, fields)
      case _                         => return None
    }
    val (interval, aInput) = trace(a.child, a.child.output, defs, _.isInstanceOf[Join]) match {
      case Some((j @ Join(_, _, Inner, Some(_), JoinHint.NONE), fields)) => (j, fields)
      case _                                                             => return None
    }
    val (_, bInput) = trace(filter.child, filteredFields, defs, _ eq interval).getOrElse(return None)
    val aMap        = AttributeMap(a.child.output.zip(aInput))
    val bMap        = AttributeMap(b.child.output.zip(bInput))
    def used(e: Expression, mapping: AttributeMap[Attribute]): Expression = e.transform {
      case attr: Attribute if mapping.contains(attr) => mapping(attr)
    }
    val p = used(filter.condition, AttributeMap(filteredFields.zip(bInput)))
    // The sweep evaluates the predicate even at events outside any interval.
    // Do not move throwing expressions, casts or user functions onto those rows.
    def constant(e: Expression): Boolean = e match {
      case _: Literal => true
      case c: Cast    => c.child.isInstanceOf[Literal] && c.child.dataType == c.dataType
      case _          => false
    }
    val predicateKey = p match {
      case EqualTo(a: Attribute, v) if constant(v) => a
      case EqualTo(v, a: Attribute) if constant(v) => a
      case _                                       => return None
    }
    if (!interval.right.outputSet.contains(predicateKey) || !CdfNetChangeGrouping.lossless(predicateKey.dataType))
      return None
    val parts = splitConjunctivePredicates(interval.condition.get)
    val keys  = equality(interval, parts)
    // Each preserved column must have one unambiguous counterpart on events.
    if (AttributeSet(keys.map(_._1)).size != keys.size) return None
    def ordered(l: Attribute, r: Attribute): Boolean =
      interval.left.outputSet.contains(l) && interval.right.outputSet.contains(r) &&
        l.dataType == r.dataType && Set[DataType](DateType, TimestampType, TimestampNTZType).contains(l.dataType)
    val lowers = parts.collect {
      case LessThanOrEqual(l: Attribute, r: Attribute) if ordered(l, r)    => l -> r
      case GreaterThanOrEqual(r: Attribute, l: Attribute) if ordered(l, r) => l -> r
    }
    val uppers = parts.collect {
      case GreaterThanOrEqual(l: Attribute, r: Attribute) if ordered(l, r) => l -> r
      case LessThanOrEqual(r: Attribute, l: Attribute) if ordered(l, r)    => l -> r
    }
    val (lower, upper, axis) = (lowers, uppers) match {
      case (Seq((lo, t)), Seq((hi, u))) if t.semanticEquals(u) && keys.nonEmpty && keys.size + 2 == parts.size =>
        (lo, hi, t)
      case _ => return None
    }
    def outputValue(agg: Aggregate, field: Attribute): Expression = strip(
      agg.aggregateExpressions(agg.output.indexWhere(_.exprId == field.exprId))
    )
    val left      = aFields.map(f => used(outputValue(a, f), aMap))
    val right     = bFields.map(f => used(outputValue(b, f), bMap))
    val joinParts = splitConjunctivePredicates(join.condition.get)
    val joinKeys  = equality(join, joinParts)
    if (joinKeys.size != joinParts.size || joinKeys.isEmpty) return None
    val coarse = joinKeys.flatMap { case (l, r) =>
      val pair = (
        left(join.left.output.indexWhere(_.exprId == l.exprId)),
        right(join.right.output.indexWhere(_.exprId == r.exprId))
      )
      pair match {
        case (a: Attribute, b: Attribute) if a.semanticEquals(b) && interval.left.outputSet.contains(a) => Some(a)
        case _                                                                                          => None
      }
    }
    val bGroup = b.groupingExpressions.map(used(_, bMap))
    // The extrema branch may combine intervals unless each coarse key has at most one anchor.
    if (
      coarse.size != joinKeys.size || bGroup.size != coarse.size || !bGroup
        .forall(e => coarse.exists(_.semanticEquals(e))) ||
      !coarse.forall(k => bGroup.exists(_.semanticEquals(k))) ||
      !unique(interval.left, coarse, defs) || !keys.forall { case (k, _) => coarse.exists(_.semanticEquals(k)) }
    ) return None
    val aGroup = a.groupingExpressions.map(used(_, aMap))
    if (
      !coarse.forall(k => aGroup.exists(_.semanticEquals(k))) ||
      !aGroup.forall { case a: Attribute => interval.left.outputSet.contains(a); case _ => false }
    ) return None

    def flag(e: Expression, expected: Int): Boolean = e.foldable && e.dataType == IntegerType && e.eval() == expected
    val isLeft                                      = (f: Attribute) => interval.left.outputSet.contains(f)
    def leftValue(e: Expression): Boolean = e match {
      case attr: Attribute                                                       => isLeft(attr)
      case AggregateExpression(Min(attr: Attribute), Complete, false, None, _)   => isLeft(attr)
      case AggregateExpression(Count(Seq(l: Literal)), Complete, false, None, _) => l.value != null
      case AggregateExpression(Sum(CaseWhen(Seq((test, yes)), Some(no)), _), Complete, false, None, _) =>
        test.semanticEquals(p) && flag(yes, 1) && flag(no, 0)
      case _ => false
    }
    def rightValue(e: Expression): Boolean = e match {
      case a: Attribute                                                     => coarse.exists(_.semanticEquals(a))
      case AggregateExpression(Min(a: Attribute), Complete, false, None, _) => a.semanticEquals(axis)
      case AggregateExpression(Max(a: Attribute), Complete, false, None, _) => a.semanticEquals(axis)
      case _                                                                => false
    }
    if (
      !left.forall(leftValue) || !right.forall(rightValue) ||
      !interval.left.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
    ) return None
    Some(build(join, interval, keys, coarse, lower, upper, axis, p, left, right))
  }

  private def build(
      join: Join,
      source: Join,
      keys: Seq[(Attribute, Attribute)],
      coarse: Seq[Attribute],
      lower: Attribute,
      upper: Attribute,
      axis: Attribute,
      failure: Expression,
      left: Seq[Expression],
      right: Seq[Expression]
  ): LogicalPlan = {
    def tests(attrs: Seq[Attribute]): Expression = attrs.map(IsNotNull(_)).reduceLeft[Expression](And)
    val anchors                                  = source.left.output
    def point(a: Attribute, tag: Int) = CreateNamedStruct(Seq(Literal("time"), a, Literal("tag"), Literal(tag)))
    // At an equal timestamp the lower probe precedes the event and the upper probe follows it.
    val endpoints = CreateArray(Seq(point(lower, 0), point(upper, 2)))
    val pointRow  = AttributeReference("openivm_interval_point", point(upper, 2).dataType, nullable = false)()
    val expanded = Generate(
      Explode(endpoints),
      Nil,
      false,
      None,
      Seq(pointRow),
      Filter(And(tests(keys.map(_._1)), LessThanOrEqual(lower, upper)), source.left)
    )
    val tick = Alias(GetStructField(pointRow, 0), "openivm_interval_time")()
    val tag  = Alias(GetStructField(pointRow, 1), "openivm_interval_tag")()
    val probe =
      Project(anchors ++ Seq(tick, tag, Alias(Literal(0), "rows")(), Alias(Literal(0), "failures")()), expanded)
    val keyMap = AttributeMap(keys)
    val pointFields = anchors.map { a =>
      val value = keyMap.get(a) match {
        case Some(k) if !a.nullable && k.nullable => KnownNotNull(k)
        case Some(k)                              => k
        case None if !a.nullable                  => Literal.default(a.dataType)
        case None                                 => Literal.create(null, a.dataType)
      }
      Alias(value, a.name)()
    }
    val events = Project(
      pointFields ++ Seq(
        axis,
        Alias(Literal(1), tag.name)(),
        Alias(Literal(1), "rows")(),
        Alias(If(failure, Literal(1), Literal(0)), "failures")()
      ),
      Filter(tests(axis +: keys.map(_._2)), source.right)
    )
    val union                 = Union(Seq(probe, events))
    val attrs                 = union.output.take(anchors.size)
    val Seq(time, kind, n, f) = union.output.takeRight(4)
    val partition             = keys.map { case (a, _) => attrs(anchors.indexWhere(_.exprId == a.exprId)) }
    val asc                   = Seq(SortOrder(time, Ascending), SortOrder(kind, Ascending))
    val desc                  = Seq(SortOrder(time, Descending), SortOrder(kind, Descending))
    val frame                 = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)
    val failedTime            = If(EqualTo(f, Literal(1)), time, Literal.create(null, time.dataType))
    def pref(e: AggregateExpression, name: String, order: Seq[SortOrder]) =
      Alias(WindowExpression(e, WindowSpecDefinition(partition, order, frame)), name)()
    val rowCount  = pref(Sum(Cast(n, counterType)).toAggregateExpression(), "row_count", asc)
    val failCount = pref(Sum(Cast(f, counterType)).toAggregateExpression(), "fail_count", asc)
    val last      = pref(Max(failedTime).toAggregateExpression(), "last_failure", asc)
    // Reversing the sort keeps both extrema on growing frames.
    val first       = pref(Min(failedTime).toAggregateExpression(), "first_failure", desc)
    val forward     = Window(Seq(rowCount, failCount, last), partition, asc, union)
    val both        = Window(Seq(first), partition, desc, forward)
    val onlyAnchors = Filter(Not(EqualTo(kind, Literal(1))), both)
    def pick(value: Attribute, side: Int): AggregateExpression =
      Max(If(EqualTo(kind, Literal(side)), value, Literal.create(null, value.dataType))).toAggregateExpression()
    def diff(value: Alias): Expression =
      Cast(Subtract(pick(value.toAttribute, 2), pick(value.toAttribute, 0)), LongType)
    val total          = Alias(Coalesce(Seq(diff(rowCount), Literal(0L))), "interval_rows")()
    val failed         = Alias(diff(failCount), "interval_failures")()
    val earliest       = Alias(pick(first.toAttribute, 0), "interval_first_failure")()
    val latest         = Alias(pick(last.toAttribute, 2), "interval_last_failure")()
    val grouped        = Aggregate(attrs, attrs ++ Seq(total, failed, earliest, latest), onlyAnchors)
    val anyRows        = GreaterThan(total.toAttribute, Literal(0L))
    val matched        = Filter(anyRows, grouped)
    val anchorMap      = AttributeMap(anchors.zip(attrs))
    val visibleFailure = And(tests(coarse.map(anchorMap(_))), GreaterThan(failed.toAttribute, Literal(0L)))
    def nullable(e: Expression): Expression = If(visibleFailure, e, Literal.create(null, e.dataType))
    def onLeft(e: Expression): Expression = e match {
      case a: Attribute => anchorMap(a)
      case AggregateExpression(Min(a: Attribute), _, _, _, _) =>
        If(anyRows, anchorMap(a), Literal.create(null, a.dataType))
      case AggregateExpression(_: Count, _, _, _, _) => total.toAttribute
      case AggregateExpression(_: Sum, _, _, _, _)   => failed.toAttribute
    }
    def onRight(e: Expression): Expression = e match {
      case a: Attribute => nullable(anchorMap(a))
      case AggregateExpression(_: Min, _, _, _, _) =>
        If(
          And(visibleFailure, LessThanOrEqual(earliest.toAttribute, anchorMap(upper))),
          earliest.toAttribute,
          Literal.create(null, axis.dataType)
        )
      case AggregateExpression(_: Max, _, _, _, _) =>
        If(
          And(visibleFailure, GreaterThanOrEqual(latest.toAttribute, anchorMap(lower))),
          latest.toAttribute,
          Literal.create(null, axis.dataType)
        )
    }
    val output = (left.map(onLeft) ++ right.map(onRight)).zip(join.output).map { case (value, expected) =>
      Alias(value, expected.name)(
        exprId = expected.exprId,
        qualifier = expected.qualifier,
        explicitMetadata = Some(expected.metadata)
      )
    }
    Project(output, matched)
  }
}
