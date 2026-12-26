package org.openivm.spark.commands

import scala.util.Try

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeReference,
  EqualNullSafe,
  EqualTo,
  Expression,
  IsNull,
  NamedExpression,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.openivm.spark.common.{
  ChangeFeedMode,
  ChangePropagation,
  MvCatalog,
  NestedDistinctMembership,
  RefreshTypeCode
}

/** Joins to deduplicated lookups, a DISTINCT subquery or one grouped by its columns alone, whose changes a view's
  * compiled program applies wrongly:
  *   - a view that keeps a count for each row, as SELECT DISTINCT does, takes the change in how many rows of the lookup
  *     share a key for the change in whether the key is there, unless the refresh counts the lookup's membership
  *     ([[NestedDistinctMembership]]). Deleting one of two rows of a key drops the key, and deleting both leaves a
  *     count below zero that never drops it.
  *   - a row-level view that keeps the rows a lookup doesn't match misses the rows a change to the lookup moves when
  *     the join compares a column the lookup computes, such as `lower(k)`.
  * A refresh recomputes such a view after its lookup changes, so INCREMENTAL STRICT refuses it at CREATE, except the
  * latter where its refresh keeps it exact: in CDF mode, and in intercept mode when the keyed left-join repair traces
  * a change to the lookup to the rows it moves.
  */
private[commands] object DeduplicatedLookups extends PredicateHelper {

  /** A deduplicated side of a join, and the column it computes when the view keeps the rows it doesn't match. */
  final case class Lookup(join: Join, side: LogicalPlan, computed: Option[Expression])

  /** The lookups of a view of `plan`, compiled as `refreshType`, whose changes its program applies wrongly. The
    * lookups of a view that keeps counts are maintained when `proof`, of the program the refresh runs, counts the
    * membership of every DISTINCT it reads below its output, at least one for each lookup.
    */
  def unmaintained(
      plan: => LogicalPlan,
      refreshType: Int,
      proof: Option[NestedDistinctMembership.Proof] = None
  ): Seq[Lookup] = {
    lazy val inlined = Try(InlineCTE(alwaysInline = true)(plan)).getOrElse(plan)
    if (refreshType == RefreshTypeCode.AggregateGroup) {
      val lookups =
        inlined.collect { case join: Join => join.children.filter(deduplicated).map(Lookup(join, _, None)) }.flatten
      if (proof.exists(_.covers(lookups.size))) Nil else lookups
    } else if (refreshType == RefreshTypeCode.SimpleProjection) {
      val tested  = nullTested(inlined)
      val grouped = LeftJoinAffectedKeys.groupedLookups(inlined).map(_.join).toSet
      inlined.collect {
        case join @ Join(_, side, LeftOuter, _, _) if !grouped(join)  => computedKey(join, side, tested)
        case join @ Join(side, _, RightOuter, _, _) if !grouped(join) => computedKey(join, side, tested)
      }.flatten
    } else Nil
  }

  /** The lookups of [[unmaintained]] that CREATE refuses under INCREMENTAL STRICT. In CDF mode a refresh maintains a
    * count over materialized views whose join compares their columns as they are, when it can key a change to the
    * groups it reaches ([[keyedByGroups]]). On a lakehouse an input view is found by either name its relation reports
    * ([[MvCatalog.lookupRelation]]). An intercept refresh maintains an anti-join on a column its lookup computes when
    * it can trace a change to the lookup to the rows it moves ([[NestedLeftJoinAffectedKeys.traces]]).
    */
  def refused(
      spark: SparkSession,
      plan: LogicalPlan,
      refreshType: Int,
      propagation: ChangePropagation,
      proof: Option[NestedDistinctMembership.Proof] = None
  ): Seq[Lookup] = {
    lazy val traced = NestedLeftJoinAffectedKeys.traces(spark, plan)
    val lookups = unmaintained(plan, refreshType, proof).filter(lookup =>
      lookup.computed.isEmpty || (propagation.requiresDmlInterception && !traced)
    )
    lazy val published = MvCatalog.listReadOnly(spark)
    def view(input: LogicalPlan): Boolean =
      WindowRefreshSources.identifier(input).exists { id =>
        Try(
          MvCatalog.lookupRelation(spark, id, MvCatalog.lookupReadOnly(spark, _), published)
        ).toOption.flatten.nonEmpty
      }
    // Read through any WITH clause, as the refresh's repair does.
    lazy val inlined = Try(InlineCTE(alwaysInline = true)(plan)).getOrElse(plan)
    val keyed = lookups.nonEmpty && refreshType == RefreshTypeCode.AggregateGroup &&
      propagation.mode == ChangeFeedMode.Cdf && !propagation.requiresDmlInterception &&
      CalendarKeyed.groupProjectionEnabled(spark) && lookups.forall(l => columnsCompared(l.join)) &&
      keyedByGroups(inlined) && inputs(inlined).forall(view)
    if (keyed) Nil else lookups
  }

  /** Whether a refresh keys a change to either side of the count's one join by the groups it reaches, as
    * `joined_aggregate_keys` does ([[UnionRepairKeys.repair]]): the count has no window, union or expression that
    * isn't row-local, and a column it groups by is read on one side of the join and either binds through the join's
    * equalities to the other side or is anchored by the one equality of an inner join. `inlined` has no WITH clause.
    */
  private def keyedByGroups(inlined: LogicalPlan): Boolean =
    inlined.collect { case join: Join => join } match {
      case Seq(join) =>
        !inlined.exists(n =>
          n.isInstanceOf[Window] || n.isInstanceOf[Union] || n.expressions.exists(e =>
            !AppendOnlyProjection.rowLocal(e) || e.exists(FullSourceSnapshot.changesWithoutCommit)
          )
        ) && inlined.output.exists(column =>
          CdfNetChangeGrouping.lossless(column.dataType) && Try(atJoin(inlined, column)).toOption.flatten.exists(
            anchored(join, _)
          )
        )
      case _ => false
    }

  // What `key`, a column of `plan` that it groups by, reads from the output of the join below.
  private def atJoin(plan: LogicalPlan, key: Expression): Option[Expression] = plan match {
    case _: Join          => Some(key)
    case d: Distinct      => atJoin(d.child, key)
    case s: SubqueryAlias => atJoin(s.child, key)
    case f: Filter        => atJoin(f.child, key)
    case p: Project       => atJoin(p.child, UnionRepairKeys.through(key, p.output, p.projectList))
    case a: Aggregate if a.groupingExpressions.nonEmpty =>
      val grouped = UnionRepairKeys.through(key, a.output, a.aggregateExpressions)
      if (UnionRepairKeys.functionOf(grouped, a.groupingExpressions)) atJoin(a.child, grouped) else None
    case _ => None
  }

  // `key` is read on one side of `join`, and a change to the other side reaches its groups: the key binds to that side
  // through the join's equalities, or the inner join compares the sides on one equality, by which the refresh looks
  // up the groups of the rows a change matches.
  private def anchored(join: Join, key: Expression): Boolean = {
    val inner = join.joinType == Inner
    val (owner, other) =
      if (inner && key.references.nonEmpty && key.references.subsetOf(join.right.outputSet)) (join.right, join.left)
      else (join.left, join.right)
    val bound = UnionRepairKeys.equalities(join, other).collect {
      case (a: Attribute, _, _) if owner.outputSet.contains(a) => a.exprId
    }
    (inner || join.joinType == LeftOuter) && key.references.nonEmpty && key.references.subsetOf(owner.outputSet) &&
    (key.references.forall(a => bound.contains(a.exprId)) || (inner && bound.size == 1))
  }

  /** The sources a refresh reads through `lookups`, out of `sources`; all of them when one can't be told apart. */
  def sources(spark: SparkSession, lookups: Seq[Lookup], sources: Seq[String]): Set[String] = {
    val all      = sources.toSet
    val sourceOf = WindowRefreshSources.resolve(spark, sources)
    def read(node: LogicalPlan): Set[String] = sourceOf.flatMap(_(node)) match {
      case Some(source)                                                                             => Set(source)
      case None if node.children.isEmpty || node.expressions.exists(SubqueryExpression.hasSubquery) => all
      case None => node.children.iterator.flatMap(read).toSet
    }
    lookups.flatMap(lookup => read(lookup.side)).toSet
  }

  /** The tables a lookup reads, as the query names them. */
  def tables(lookup: Lookup): String = {
    val names = inputs(lookup.side).flatMap(WindowRefreshSources.identifier).map(id => s"`${id.table}`").distinct
    if (names.isEmpty) "a subquery" else names.mkString(", ")
  }

  /** An expression as the query writes it, without the tables that qualify its columns. */
  def written(e: Expression): String = e.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql

  private def deduplicated(plan: LogicalPlan): Boolean = plan match {
    case _: Distinct => true
    case a: Aggregate =>
      a.groupingExpressions.nonEmpty && !a.aggregateExpressions.exists(_.exists(_.isInstanceOf[AggregateExpression]))
    case p: Project       => deduplicated(p.child)
    case s: SubqueryAlias => deduplicated(s.child)
    case f: Filter        => deduplicated(f.child)
    case _                => false
  }

  private def nullTested(plan: LogicalPlan): Set[Attribute] =
    plan
      .collect { case f: Filter =>
        splitConjunctivePredicates(f.condition).collect { case IsNull(a: Attribute) => a }
      }
      .flatten
      .toSet

  // A deduplicated side the view keeps the unmatched rows of, compared on a column it computes from its own columns.
  private def computedKey(join: Join, side: LogicalPlan, tested: Set[Attribute]): Option[Lookup] =
    if (!deduplicated(side) || !side.output.exists(a => tested.exists(_.semanticEquals(a)))) None
    else
      join.condition.toSeq
        .flatMap(splitConjunctivePredicates)
        .flatMap {
          case EqualTo(l, r)       => Seq(l, r)
          case EqualNullSafe(l, r) => Seq(l, r)
          case _                   => Nil
        }
        .filter(e => e.references.nonEmpty && e.references.subsetOf(side.outputSet))
        .flatMap {
          case a: Attribute => computed(side, a)
          case e            => Some(e)
        }
        .find(_.references.nonEmpty)
        .map(key => Lookup(join, side, Some(key)))

  // The expression `plan` computes its column `a` from, unless that column is one it reads as it is.
  private def computed(plan: LogicalPlan, a: Attribute): Option[Expression] = plan match {
    case Project(list, child) => column(list, child, a)
    case g: Aggregate         => column(g.aggregateExpressions, g.child, a)
    case s: SubqueryAlias     => computed(s.child, a)
    case d: Distinct          => computed(d.child, a)
    case f: Filter            => computed(f.child, a)
    case _                    => None
  }

  private def column(list: Seq[NamedExpression], child: LogicalPlan, a: Attribute): Option[Expression] =
    list.find(_.exprId == a.exprId) match {
      case Some(b: Attribute)           => computed(child, b)
      case Some(Alias(b: Attribute, _)) => computed(child, b)
      case Some(Alias(e, _))            => Some(e)
      case _                            => None
    }

  // Every condition that compares the two sides of the join is an equality of columns each side reads as it is.
  private def columnsCompared(join: Join): Boolean = {
    def read(a: Attribute) = join.children.find(_.outputSet.contains(a)).exists(computed(_, a).isEmpty)
    join.condition.toSeq
      .flatMap(splitConjunctivePredicates)
      .filterNot(c => c.references.subsetOf(join.left.outputSet) || c.references.subsetOf(join.right.outputSet))
      .forall {
        case EqualTo(a: Attribute, b: Attribute)       => read(a) && read(b)
        case EqualNullSafe(a: Attribute, b: Attribute) => read(a) && read(b)
        case _                                         => false
      }
  }

  // The relations and materialized-view projections a plan reads.
  private def inputs(plan: LogicalPlan): Seq[LogicalPlan] =
    if (WindowRefreshSources.identifier(plan).isDefined) Seq(plan)
    else
      plan match {
        case _: View                 => Seq(plan)
        case p if p.children.isEmpty => Seq(p)
        case p                       => p.children.flatMap(inputs)
      }
}
