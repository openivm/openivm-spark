package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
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

  // The compiler aliases grouping columns in the initial load. Only
  // follow bare attributes, never casts or other lossy key expressions.
  private def direct(fields: Seq[NamedExpression]): AttributeMap[Attribute] =
    AttributeMap(fields.collect {
      case a: Attribute               => a             -> a
      case a @ Alias(b: Attribute, _) => a.toAttribute -> b
    })

  // Before the SUM the grid must contain exactly one copy of each cell.
  private def unique(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate =>
      val keys = AttributeSet(direct(a.aggregateExpressions).values.toSeq)
      a.groupingExpressions.nonEmpty && a.groupingExpressions.forall {
        case k: Attribute => keys.contains(k) && CdfNetChangeGrouping.lossless(k.dataType)
        case _            => false
      }
    case j: Join if product(j) => unique(j.left) && unique(j.right)
    case f: Filter             => unique(f.child)
    case _                     => IntervalGridJoin.domain(plan).isDefined
  }

  private def sumOfBins(
      group: Aggregate,
      histogram: LogicalPlan,
      dimensions: AttributeMap[Attribute]
  ): Option[(Attribute, AggregateExpression)] =
    group.aggregateExpressions.filterNot(n => dimensions.contains(n.toAttribute)) match {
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

  private def directKeys(join: Join, left: LogicalPlan): Seq[(Attribute, Attribute)] =
    join.condition.toSeq
      .flatMap(splitConjunctivePredicates)
      .flatMap {
        case EqualTo(a: Attribute, b: Attribute)
            if a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType) =>
          Seq(a -> b, b -> a)
        case _ => Nil
      }
      .filter { case (a, b) => left.outputSet.contains(a) && join.right.outputSet.contains(b) }

  /** The target predicate restricts the preserved side. A right match must
    * carry the same key, so copy the predicate to the histogram and fact
    * inputs before the sweep and join. Keep the original output filter.
    */
  def restrictInputs(selected: DataFrame): DataFrame = selected.queryExecution.analyzed match {
    case f @ Filter(test, root) if test.deterministic && test.references.nonEmpty =>
      val refs = test.references
      def push(node: LogicalPlan): LogicalPlan = node match {
        case p: Project if refs.forall(a => p.projectList.exists(_.semanticEquals(a))) =>
          p.copy(child = push(p.child))
        case g: Generate if refs.subsetOf(g.child.outputSet) => g.copy(child = push(g.child))
        case r: RepartitionByExpression                      => r.copy(child = push(r.child))
        case j: Join
            if (product(j) || j.joinType == Inner || j.joinType == LeftOuter) &&
              refs.subsetOf(j.left.outputSet) =>
          val bindings = AttributeMap(directKeys(j, j.left))
          val right = if (refs.forall(bindings.contains)) {
            Filter(test.transformDown { case a: Attribute => bindings(a) }, j.right)
          } else j.right
          j.copy(left = push(j.left), right = right)
        case _ => node
      }
      StreamingDatasetAccess.ofRows(selected.sparkSession, f.copy(child = push(root)))
    case _ => selected
  }

  /** AQE sizes the reducers of the last join by their shuffled bytes. It does
    * not see the expansion above that join, so a few tasks would compute and
    * write a dense grid, and every later scan would inherit their few files.
    * Distribute the compact rows over the writers instead. Only row-local
    * operators remain above the exchange, so the bag does not change.
    */
  def spread(grid: DataFrame, writers: Int): Option[DataFrame] = {
    def push(node: LogicalPlan): Option[LogicalPlan] = node match {
      case n @ (_: Project | _: Filter) => push(n.children.head).map(child => n.withNewChildren(Seq(child)))
      case g @ Generate(_: Explode, _, _, _, _, join: Join) =>
        val keys = join.left.output.filter(join.references.contains)
        if (keys.isEmpty) None else Some(g.copy(child = RepartitionByExpression(keys, join, Some(writers))))
      case _ => None
    }
    push(grid.queryExecution.analyzed).map(StreamingDatasetAccess.ofRows(grid.sparkSession, _))
  }

  /** The grid sometimes starts with DISTINCT keys from the same fact scan
    * that consumes the curve. Every matching fact supplies exactly one
    * such tuple. Join the axis to those rows directly and retain the whole
    * fact bag, including identical facts and holes in the time axis.
    */
  private def factDomain(base: LogicalPlan, fact: Join): Option[LogicalPlan] = {
    def source(plan: LogicalPlan, columns: Seq[Attribute], domain: Boolean): Option[(LogicalRelation, Seq[Int])] =
      plan match {
        case Project(fields, child) =>
          val mapping = direct(fields)
          if (columns.forall(mapping.contains)) source(child, columns.map(mapping(_)), domain) else None
        // Only a null check on a join key can be dropped on the domain
        // side. The original inner equalities already reject NULL keys.
        case Filter(test, child) if !domain || splitConjunctivePredicates(test).forall {
              case IsNotNull(a: Attribute) => columns.exists(_.semanticEquals(a))
              case _                       => false
            } =>
          source(child, columns, domain)
        case r: LogicalRelation if !r.isStreaming && columns.forall(r.outputSet.contains) =>
          Some(r -> columns.map(a => r.output.indexWhere(_.semanticEquals(a))))
        case _ => None
      }
    for {
      cross <- Some(base).collect { case j: Join if product(j) => j }
      if IntervalGridJoin.domain(cross.right).isDefined
      groups <- Some(cross.left).collect { case a: Aggregate => a }
      keys     = groups.output
      original = direct(groups.aggregateExpressions)
      if keys.nonEmpty && keys.forall(original.contains) && groups.groupingExpressions.toSet == original.values.toSet
      matching = directKeys(fact, groups)
      bindings = AttributeMap(matching)
      if matching.size == keys.size && keys.forall(bindings.contains)
      (distinct, lhs) <- source(groups.child, keys.map(original(_)), domain = true)
      (right, rhs)    <- source(fact.right, keys.map(bindings(_)), domain = false)
      if lhs == rhs && distinct.sameResult(right) && distinct.relation == right.relation
      predicate <- fact.condition
      test = predicate.transformUp {
        case a: Attribute if bindings.contains(a) => bindings(a)
      }
      if test.references.subsetOf(cross.right.outputSet ++ fact.right.outputSet)
    } yield {
      val valid = Join(cross.right, fact.right, Inner, Some(test), JoinHint.NONE)
      val copy  = keys.map(k => Alias(bindings(k), k.name)(exprId = k.exprId, qualifier = k.qualifier))
      Project(copy ++ valid.output, valid)
    }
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
      dimensions = direct(group.aggregateExpressions)
      (total, sum) <- sumOfBins(group, join.right, dimensions)
      if AttributeSet(dimensions.values.toSeq) == grid.outputSet
      scoped = fact.copy(condition = fact.condition.map(_.transformUp {
        case a: Attribute if dimensions.contains(a) => dimensions(a)
      }))
      if scoped.condition.exists(e => !e.references.contains(total) && !e.references.contains(threshold))
      terms <- join.condition.map(splitConjunctivePredicates)
      equalities = directKeys(join, base)
      if equalities.nonEmpty && equalities.size + 1 == terms.size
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
      val on       = equalities.map { case (a, b) => EqualTo(a, b): Expression }.reduceLeft(And)
      val absorbed = if (constants.isEmpty) factDomain(base, scoped) else None
      val matched  = Join(absorbed.getOrElse(base), spans, LeftOuter, Some(on), JoinHint.NONE)
      val compact =
        if (absorbed.isDefined) matched
        else scoped.copy(left = constants.map(_.copy(left = matched)).getOrElse(matched))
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
      val visible = fact.output.map {
        case a if a.semanticEquals(total) => updated
        case a if dimensions.contains(a) && !dimensions(a).semanticEquals(a) =>
          Alias(dimensions(a), a.name)(exprId = a.exprId, qualifier = a.qualifier)
        case a => a
      }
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
