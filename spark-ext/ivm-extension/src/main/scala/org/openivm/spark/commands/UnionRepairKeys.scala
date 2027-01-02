package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeMap,
  AttributeSet,
  BinaryExpression,
  CaseWhen,
  Cast,
  Coalesce,
  Concat,
  DateAdd,
  DateSub,
  EqualNullSafe,
  EqualTo,
  Explode,
  Expression,
  ExtractANSIIntervalDays,
  GetStructField,
  GreaterThan,
  GreaterThanOrEqual,
  IsNotNull,
  IsNull,
  LessThan,
  LessThanOrEqual,
  Literal,
  Or,
  RLike,
  Md5,
  Sha2,
  Stack,
  SpecifiedWindowFrame,
  TryEval,
  UnboundedFollowing,
  UnboundedPreceding,
  WindowExpression,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Max, MaxBy, Min}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, FullOuter, Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  BinaryType,
  BooleanType,
  DataType,
  DateType,
  IntegerType,
  LongType,
  StringType,
  StructType,
  TimestampType
}
import org.apache.spark.storage.StorageLevel
import scala.util.control.NonFatal

/** Derive repair keys for UNION ALL queries and joined window partitions.
  * A key must reach every changing occurrence through projections, window
  * partitions, grouping keys or join equalities. Changes on the nullable side
  * can only affect matching preserved keys. Include both images of key moves.
  */
private[commands] object UnionRepairKeys extends PredicateHelper {
  final case class Slice(keys: DataFrame, rows: DataFrame, restrict: String => DataFrame)

  private def strip(e: Expression): Expression = e match {
    case a: Alias => a.child
    case _        => e
  }

  def through(key: Expression, from: Seq[Attribute], to: Seq[Expression]): Expression =
    through(Seq(key), from, to).head

  def through(keys: Seq[Expression], from: Seq[Attribute], to: Seq[Expression]): Seq[Expression] = {
    val mapping = AttributeMap(from.zip(to.map(strip)))
    keys.map(_.transformUp { case a: Attribute => mapping(a) })
  }

  def functionOf(term: Expression, parts: Seq[Expression]): Boolean = {
    if (term.exists(_.isInstanceOf[AggregateExpression])) return false
    val known = parts.filter(e => CdfNetChangeGrouping.lossless(e.dataType))
    term
      .transformDown {
        case e if known.exists(_.semanticEquals(e)) => Literal.create(null, e.dataType)
      }
      .references
      .isEmpty
  }

  // Catalyst can project a computed partition expression under the window
  // and apply the same expression independently in the outer SELECT.
  def partitionLocal(w: Window, key: Expression, expandProject: Boolean): Boolean = {
    // Catalyst puts windows with different orderings above one shared projection.
    // Look through a sibling only for attributes it passes through unchanged.
    @scala.annotation.tailrec
    def local(child: LogicalPlan): Boolean = child match {
      case sibling: Window
          if expandProject && key.references.subsetOf(sibling.child.outputSet) &&
            w.partitionSpec.forall(_.references.subsetOf(sibling.child.outputSet)) =>
        local(sibling.child)
      case p: Project if expandProject && key.references.subsetOf(p.outputSet) =>
        def expand(e: Expression) = through(e, p.output, p.projectList)
        functionOf(expand(key), w.partitionSpec.map(expand))
      case _ => functionOf(key, w.partitionSpec)
    }
    local(w.child)
  }

  private def countsPartition(e: Expression): Boolean = strip(e) match {
    case WindowExpression(AggregateExpression(Count(args), Complete, false, None, _), spec) =>
      args.nonEmpty && args.forall {
        case Literal(value, _) => value != null
        case _                 => false
      } && (spec.frameSpecification match {
        case SpecifiedWindowFrame(_, UnboundedPreceding, UnboundedFollowing) => true
        case _                                                               => false
      })
    case _ => false
  }

  // A whole-partition COUNT(*) is positive on every emitted row, even for a NULL partition key.
  // If a group reads the count only through that guard, its fact images need not repair peers.
  private def throughCountGuard(group: Aggregate, groupKey: Expression): Option[(LogicalPlan, Expression)] = {
    def descend(
        node: LogicalPlan,
        key: Expression,
        used: AttributeSet,
        positive: AttributeSet
    ): Option[(LogicalPlan, Expression)] = node match {
      case a: SubqueryAlias => descend(a.child, key, used, positive)
      case f: Filter =>
        val (guards, other) = splitConjunctivePredicates(f.condition).partition {
          case GreaterThan(_: Attribute, Literal(0L, _))                                             => true
          case GreaterThan(_: Attribute, c: Cast) if c.dataType == LongType && c.child == Literal(0) => true
          case _                                                                                     => false
        }
        descend(f.child, key, used ++ AttributeSet(other), positive ++ AttributeSet(guards.flatMap(_.references)))
      case p: Project =>
        val needed             = p.projectList.filter(e => used.contains(e.toAttribute))
        val tested             = p.projectList.filter(e => positive.contains(e.toAttribute)).map(strip)
        val (direct, computed) = tested.partition(_.isInstanceOf[Attribute])
        descend(
          p.child,
          through(key, p.output, p.projectList),
          AttributeSet((needed ++ computed).flatMap(_.references)),
          AttributeSet(direct.collect { case a: Attribute => a })
        )
      case w: Window
          if w.windowExpressions.exists(e => positive.contains(e.toAttribute)) &&
            w.windowExpressions.forall { e =>
              !used.contains(e.toAttribute) && (!positive.contains(e.toAttribute) || countsPartition(e))
            } && key.references.subsetOf(w.child.outputSet) =>
        Some(w.child -> key)
      case _ => None
    }
    descend(group.child, groupKey, group.references, AttributeSet.empty)
  }

  def equalities(
      join: Join,
      side: LogicalPlan,
      supported: DataType => Boolean = CdfNetChangeGrouping.lossless
  ): Seq[(Expression, Expression, Boolean)] = {
    val terms = join.condition.toSeq.flatMap(splitConjunctivePredicates)
    terms
      .flatMap {
        case EqualTo(a, b)       => Seq((a, b, false), (b, a, false))
        case EqualNullSafe(a, b) => Seq((a, b, true), (b, a, true))
        case _                   => Nil
      }
      .collect {
        case (a, b, nullSafe)
            if a.dataType == b.dataType && supported(a.dataType) &&
              b.references.nonEmpty && b.references.subsetOf(side.outputSet) =>
          (a, b, nullSafe)
      }
  }

  // A right-side preimage can reopen an older match. Probe both images
  // with the original endpoint tests, including an open-ended interval.
  private def temporalBounds(join: Join, owner: LogicalPlan, images: LogicalPlan): Option[Expression] = {
    def temporal(e: Expression): Boolean = e.dataType == DateType || e.dataType == TimestampType
    def point(e: Expression): Boolean = e match {
      case a: Attribute                                        => temporal(a) && owner.outputSet.contains(a)
      case c: Cast if temporal(c)                              => point(c.child)
      case DateAdd(start, _: Literal)                          => point(start)
      case DateAdd(start, ExtractANSIIntervalDays(_: Literal)) => point(start)
      case DateSub(start, _: Literal)                          => point(start)
      case shift: BinaryExpression if Set("TimeAdd", "TimestampAddInterval")(shift.getClass.getSimpleName) =>
        point(shift.left) && shift.right.isInstanceOf[Literal]
      case _ => false
    }
    def endpoint(e: Expression): Boolean = e match {
      case a: Attribute => temporal(a) && images.outputSet.contains(a)
      case _            => false
    }
    def bound(e: Expression): Option[(Expression, Expression)] = e match {
      case _: GreaterThan | _: GreaterThanOrEqual | _: LessThan | _: LessThanOrEqual =>
        val l    = e.children.head
        val r    = e.children.last
        val axis = if (point(l) && endpoint(r)) Some(0) else if (point(r) && endpoint(l)) Some(1) else None
        axis.map { i =>
          val value = e.children(i)
          val predicate = value match {
            case _: Attribute => e
            case _ =>
              val safe       = TryEval(value)
              val comparison = e.withNewChildren(e.children.updated(i, safe))
              // A probe can read facts the final query filters out. Never prune on arithmetic overflow.
              Or(comparison, And(IsNull(safe), IsNotNull(value.references.head)))
          }
          e.children(1 - i) -> predicate
        }
      case _ => None
    }
    join.condition.toSeq
      .flatMap(splitConjunctivePredicates)
      .flatMap {
        case Or(test, isNull @ IsNull(e)) =>
          bound(test).collect { case (edge, predicate) if edge.semanticEquals(e) => Or(predicate, isNull) }
        case Or(isNull @ IsNull(e), test) =>
          bound(test).collect { case (edge, predicate) if edge.semanticEquals(e) => Or(predicate, isNull) }
        case test => bound(test).map(_._2)
      }
      .reduceOption(And(_, _))
  }

  // Multi-DISTINCT expands one fact into several independent sets. Repair
  // whole groups so deleting one copy need not retract a still-present value.
  def distinctCounts(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate if a.groupingExpressions.nonEmpty =>
      a.aggregateExpressions.count(_.exists {
        case AggregateExpression(_: Count, _, true, _, _) => true
        case _                                            => false
      }) > 1
    case _ => false
  }

  def windowSlices(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      changed: Set[String],
      facts: => Seq[BoundedLeftJoinFact],
      locked: Map[String, DataFrame],
      cdf: String => DataFrame
  ): Either[String, Slice] =
    repair(spark, query, sources, changed, facts, locked, cdf, windowSlice = true) match {
      case Left("no_common_key") if sources.size == 1 && locked.contains(sources.head) && changed == sources.toSet =>
        val source = sources.head
        SelfJoinWindowKeys.plan(spark, query, source, locked(source), cdf(source)).toRight("no_common_key")
      case result => result.map { case (keys, current) => Slice(keys, current, _ => current) }
    }

  def repair(
      spark: SparkSession,
      analyzed: => LogicalPlan,
      sources: Seq[String],
      changedSources: Set[String],
      facts: => Seq[BoundedLeftJoinFact],
      upstream: Map[String, DataFrame],
      cdf: String => DataFrame,
      windowSlice: Boolean = false,
      grid: Boolean = false,
      bindCalendar: Option[LogicalPlan => LogicalPlan] = None,
      calendarDomain: Option[CalendarDomain] = None,
      eligibleKeys: Option[Set[String]] = None,
      partitionGroups: Set[String] = Set.empty,
      useCurrentOwner: Boolean = false,
      allowTaggedOwners: Boolean = false,
      filterDistinctImages: Boolean = false,
      filterExistenceImages: Boolean = false,
      priorOwner: => Option[LogicalPlan] = None
  ): Either[String, (DataFrame, DataFrame)] = try {
    val inlined = InlineCTE(alwaysInline = true)(analyzed)
    val root =
      if (upstream.nonEmpty && inlined.exists(_.isInstanceOf[Union])) WindowActiveKeys.decorrelateLookup(inlined)
      else inlined
    if (
      (!windowSlice && upstream.isEmpty && sources.size != 1 && !root.exists(_.isInstanceOf[Union])) ||
      root.exists(
        _.expressions
          .exists(e => !AppendOnlyProjection.rowLocal(e) || e.exists(FullSourceSnapshot.changesWithoutCommit))
      )
    )
      return Left("query_shape")
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    final case class Lookup(
        owner: LogicalPlan,
        joinKey: Expression,
        output: Expression,
        includeImages: Boolean = false,
        matches: (Expression, Expression) => Expression = EqualNullSafe.apply,
        previous: Option[Lookup] = None,
        bounds: Option[Expression] = None
    )
    final case class Arm(
        source: String,
        key: Expression,
        attributes: Seq[Attribute],
        lookup: Option[Lookup] = None,
        replay: Option[LogicalPlan] = None
    )

    def equiKeys(join: Join, side: LogicalPlan): Seq[(Attribute, Expression, Boolean)] =
      equalities(join, side).collect { case (a: Attribute, b, safe) => (a, b, safe) }
    val joins              = root.collect { case j: Join => j }
    val windows            = root.collect { case w: Window => w }
    val guardExistenceKeys = filterExistenceImages && joins.exists(_.joinType.isInstanceOf[ExistenceJoin])
    def partialCast(key: Expression): Boolean = key.exists {
      case c: Cast => c.ansiEnabled && !Cast.canUpCast(c.child.dataType, c.dataType)
      case _       => false
    }
    def filteredSource(filter: Filter): Option[String] = {
      var source = Option.empty[String]
      AppendOnlyProjection
        .rewriteInputs(filter, allowUnion = false) { leaf =>
          source = sourceOf(leaf)
          source.map(_ => leaf)
        }
        .flatMap(_ => source)
    }
    // A dimension can reach every day of its owner. When the fact also changed, enumerate those
    // keys on the pinned preserved side; fact images already cover vanished or moved resource-days.
    val mixedCountGroups = bindCalendar.nonEmpty && eligibleKeys.isEmpty && changedSources.size > 1 &&
      root.exists(_.isInstanceOf[Union]) && windows.nonEmpty && windows.forall(
        _.windowExpressions.forall(countsPartition)
      )
    val partitionRepair =
      windowSlice && bindCalendar.nonEmpty && eligibleKeys.nonEmpty && windows.nonEmpty && !useCurrentOwner
    // A changed direct fact can be bounded by its groups only if the
    // other inputs cannot change an owner outside those groups.
    val rankedFact = !windowSlice && upstream.nonEmpty && (sources.toSet -- upstream.keySet).size == 1 &&
      windows.nonEmpty && joins.nonEmpty && !root.exists(_.isInstanceOf[Union]) &&
      root.exists(_.isInstanceOf[Aggregate]) && (changedSources -- upstream.keySet).nonEmpty
    val changed = if (rankedFact) {
      def occurrences(plan: LogicalPlan): Seq[String] = sourceOf(plan) match {
        case Some(s) => Seq(s)
        case None    => plan.children.flatMap(occurrences)
      }
      val refs    = occurrences(root)
      val lookups = changedSources.intersect(upstream.keySet)
      if (
        !lookups.forall { source =>
          refs.count(_ == source) == 1 && joins.exists { j =>
            j.joinType == LeftOuter && occurrences(j.right) == Seq(source) &&
            WindowRankOne.unchangedLookup(j.right, upstream(source), cdf(source))
          }
        }
      ) return Left("ranked_lookup_changed")
      changedSources -- lookups
    } else changedSources
    val singleJoin  = upstream.nonEmpty && joins.size == 1
    val joinedGroup = singleJoin && root.exists(_.isInstanceOf[Aggregate]) && windows.isEmpty
    val rankedLookup = singleJoin && windows.size == 1 && joins.head.joinType == LeftOuter &&
      joins.head.left.exists(_.isInstanceOf[Window]) && !root.exists(_.isInstanceOf[Union])
    // A changed lookup row can refer to an owner other than the one a fresh
    // ranking picks (ties). Include every potential owner in the current input,
    // without calculating the window. Left-side changes cover removed owners.
    // A non-null equality lookup can only match the THEN arm when the
    // alternative is NULL. A group MIN/MAX is one of its input values.
    // Following the input enumerates a superset, including losing rows.
    def candidate(e: Expression, nonNull: Boolean): Expression = e match {
      case CaseWhen(Seq((_, value)), otherwise) if nonNull && otherwise.forall {
            case Literal(null, _) => true
            case _                => false
          } =>
        value
      case _ => e
    }

    @scala.annotation.tailrec
    def beforeRank(
        node: LogicalPlan,
        id: Expression,
        key: Expression,
        includeImages: Boolean = false,
        nonNull: Boolean = false
    ): Lookup = {
      require(windowSlice || (id.isInstanceOf[Attribute] && key.isInstanceOf[Attribute]))
      require(id.references.nonEmpty && id.references.subsetOf(node.outputSet))
      require(key.references.nonEmpty && key.references.subsetOf(node.outputSet))
      node match {
        case n if sourceOf(n).exists(s => windowSlice || upstream.contains(s)) => Lookup(n, id, key, includeImages)
        case a: SubqueryAlias            => beforeRank(a.child, id, key, includeImages, nonNull)
        case f: Filter                   => beforeRank(f.child, id, key, includeImages, nonNull)
        case w: Window if !includeImages => beforeRank(w.child, id, key, includeImages, nonNull)
        case j: Join
            if windowSlice && !includeImages &&
              (j.joinType == Inner || j.joinType == LeftOuter) &&
              id.references.subsetOf(j.left.outputSet) && key.references.subsetOf(j.left.outputSet) =>
          beforeRank(j.left, id, key, nonNull = nonNull)
        case a: Aggregate if windowSlice && !includeImages && a.groupingExpressions.nonEmpty =>
          val term  = through(id, a.output, a.aggregateExpressions)
          val value = through(key, a.output, a.aggregateExpressions)
          require(functionOf(value, a.groupingExpressions))
          val lookup = term match {
            case AggregateExpression(Min(arg), Complete, false, None, _) if nonNull => arg
            case AggregateExpression(Max(arg), Complete, false, None, _) if nonNull => arg
            case _ =>
              require(functionOf(term, a.groupingExpressions))
              term
          }
          beforeRank(a.child, lookup, value, nonNull = nonNull)
        case p: Project =>
          beforeRank(
            p.child,
            candidate(through(id, p.output, p.projectList), nonNull),
            through(key, p.output, p.projectList),
            includeImages,
            nonNull
          )
        case _ => throw new IllegalArgumentException(node.nodeName)
      }
    }

    def trace(node: LogicalPlan, key: Expression): Seq[Arm] = {
      require(key.references.subsetOf(node.outputSet))
      node match {
        case leaf if sourceOf(leaf).nonEmpty =>
          val name = sourceOf(leaf).get
          if (changed(name)) Seq(Arm(name, key, leaf.output)) else Nil
        case a: SubqueryAlias => trace(a.child, key)
        case p: Project       => trace(p.child, through(key, p.output, p.projectList))
        // Apply the original row-local guard to both CDF images before evaluating
        // a grouping expression such as an ANSI cast that is partial outside the filter.
        case f: Filter if filterDistinctImages && sources.size == 1 =>
          Seq(Arm(sources.head, key, f.output, replay = Some(f)))
        case f: Filter if guardExistenceKeys =>
          filteredSource(f) match {
            case Some(source) =>
              if (changed(source)) Seq(Arm(source, key, f.output, replay = Some(f))) else Nil
            case None =>
              require(!partialCast(key), "cannot replay the filter guarding a repair key")
              trace(f.child, key)
          }
        case f: Filter                                                               => trace(f.child, key)
        case s: Sort if bindCalendar.nonEmpty && !s.global                           => trace(s.child, key)
        case g: Generate if bindCalendar.nonEmpty && g.generator.isInstanceOf[Stack] =>
          // STACK expands a single row. An inherited owner still covers every
          // output, including a change to the number of unpivoted rows.
          trace(g.child, key)
        case g: Generate if bindCalendar.nonEmpty && g.generator.isInstanceOf[Explode] =>
          // Both images must expand before deriving a partition key which
          // includes an array element. Only row-local inputs are admissible.
          require(g.output.map(_.name).distinct.size == g.output.size)
          val names = g.collect { case n if sourceOf(n).nonEmpty => sourceOf(n).get }.distinct
          require(names.size == 1)
          val source = names.head
          if (changed(source)) Seq(Arm(source, key, g.output, replay = Some(g))) else Nil
        case g: Generate if grid && g.generator.isInstanceOf[org.apache.spark.sql.catalyst.expressions.Explode] =>
          // Only inherited key columns survive the child output check.
          trace(g.child, key)
        case d: Distinct => trace(d.child, key)
        // A GROUPING SETS expansion preserves a partition only when all
        // alternatives carry the same key. A subtotal that drops it must decline.
        case e: Expand if calendarDomain.nonEmpty =>
          val mapped = e.projections.map(p => through(key, e.output, p))
          require(mapped.forall(_.semanticEquals(mapped.head)))
          trace(e.child, mapped.head)
        case j: Join if calendarDomain.exists(_.join == j) =>
          // The grid contributes no per-source keys. Changes to its shared
          // bounds contribute all of the literal keys in CalendarDomain.
          require(key.semanticEquals(j.left.output.head))
          Nil
        // A constant UNION arm has no changes of its own. It still participates
        // in replacement when its key coincides with a changed group.
        case _: OneRowRelation if bindCalendar.nonEmpty                                           => Nil
        case l: LocalRelation if bindCalendar.nonEmpty && eligibleKeys.nonEmpty && !l.isStreaming => Nil
        case u: Union if !u.byName && !u.allowMissingCol =>
          u.children.flatMap(c => trace(c, through(key, u.output, c.output)))
        case a: Aggregate if a.groupingExpressions.nonEmpty =>
          val childKey = through(key, a.output, a.aggregateExpressions)
          childKey match {
            case field @ GetStructField(AggregateExpression(MaxBy(value, order), _, false, None, _), _, _)
                if !order.nullable =>
              // A new winner can move a group to a different owner. The old
              // winner must still be in the current group or in a signed image.
              val source = sourceOf(a.child).get
              require(upstream.contains(source) && changed(source) && a.groupingExpressions.size == 1)
              val id = a.groupingExpressions.head
              require(CdfNetChangeGrouping.lossless(id.dataType))
              val owner = field.copy(child = value)
              Seq(Arm(source, id, a.child.output, Some(Lookup(a.child, id, owner, includeImages = true))))
            case _ =>
              require(!childKey.exists(_.isInstanceOf[AggregateExpression]))
              require(functionOf(childKey, a.groupingExpressions))
              val local =
                if (bindCalendar.nonEmpty && !filterDistinctImages) throughCountGuard(a, childKey) else None
              local.fold(trace(a.child, childKey)) { case (input, key) => trace(input, key) }
          }
        case w: Window if partitionLocal(w, key, windowSlice) =>
          trace(w.child, key)
        case _: Window if bindCalendar.nonEmpty => throw new IllegalArgumentException("key crosses partitions")
        case w: Window if windowSlice && w.child.exists(_.isInstanceOf[Aggregate]) =>
          // Both images identify disappearing groups. A count or rank
          // change can also affect surviving peers of the same partition.
          // Trace its partition key as well, then find those peers before
          // the grouping and joins. No hash-injectivity assumption.
          val id  = w.partitionSpec.find(e => e.references.nonEmpty && CdfNetChangeGrouping.lossless(e.dataType)).get
          val all = beforeRank(w.child, id, key)
          trace(w.child, key) ++ trace(w.child, id).map { arm =>
            arm.copy(lookup = Some(all.copy(previous = arm.lookup)))
          }
        case w: Window if windowSlice =>
          // A winner can move to a different parent group. Include all
          // current candidates plus both images of changes to the partition.
          val id     = w.partitionSpec.find(e => e.references.nonEmpty && CdfNetChangeGrouping.lossless(e.dataType)).get
          val lookup = beforeRank(w.child, id, key, includeImages = true)
          val source = sourceOf(lookup.owner).get
          if (changed(source)) Seq(Arm(source, lookup.joinKey, lookup.owner.output, Some(lookup))) else Nil
        case j: Join if windowSlice && j.joinType == FullOuter =>
          // Both a matched pair and either unmatched image carry the same
          // coalesced equality key. This also covers NULLs and match changes.
          val pair = key.asInstanceOf[Coalesce].children
          require(pair.size == 2)
          val a      = pair.head.asInstanceOf[Attribute]
          val b      = pair.last.asInstanceOf[Attribute]
          val (l, r) = if (j.left.outputSet.contains(a)) a -> b else b -> a
          require(j.left.outputSet.contains(l) && j.right.outputSet.contains(r))
          require(equiKeys(j, j.right).exists { case (x, y, _) => x.semanticEquals(l) && y.semanticEquals(r) })
          trace(j.left, l) ++ trace(j.right, r)
        case Join(left, right, Inner, Some(RLike(text: Attribute, pattern: Attribute)), _)
            if bindCalendar.nonEmpty && left.outputSet.contains(text) && right.outputSet.contains(pattern) &&
              sourceOf(right).nonEmpty && key.references.nonEmpty && key.references.subsetOf(left.outputSet) =>
          // A changed pattern affects all matching owners, including losers
          // below a rank filter. Missing old owners are covered by their own trace.
          val byPattern = Lookup(left, text, key, matches = RLike.apply)
          trace(left, key) ++ trace(right, pattern).map(_.copy(lookup = Some(byPattern)))
        case j: Join if j.joinType == LeftAnti && bindCalendar.nonEmpty =>
          // Every candidate match of a conjunctive anti join shares the
          // preserved equality key, even when other predicates reject it.
          val pairs    = equiKeys(j, j.right).filter(pair => j.left.outputSet.contains(pair._1))
          val bindings = AttributeMap(pairs.map { case (a, b, _) => a -> b })
          require(key.references.nonEmpty)
          val foreign = equalities(j, j.right)
            .collectFirst { case (e, right, _) if key.semanticEquals(e) => right }
            .orElse {
              if (key.references.forall(bindings.contains)) Some(key.transformUp { case a: Attribute => bindings(a) })
              else None
            }
          val owners = foreign match {
            case Some(id) => trace(j.right, id)
            case None     =>
              // A computed equality such as lower(id) cannot recover the original owner spelling. Probe the
              // accepted left cut for every matching owner; disappearing or moved left rows have their own images.
              val (id, fk) = WindowActiveKeys.antiJoinEquality(j).get
              require(upstream.keySet == sources.toSet)
              trace(j.right, fk).map { arm =>
                require(arm.lookup.isEmpty)
                arm.copy(lookup = Some(Lookup(j.left, id, key)))
              }
          }
          trace(j.left, key) ++ owners
        case j: Join if j.joinType == LeftAnti && upstream.keySet == sources.toSet =>
          val own           = trace(j.left, key)
          val (id, foreign) = WindowActiveKeys.antiJoinEquality(j).get
          val others        = trace(j.right, foreign)
          own ++ others.map { arm =>
            require(arm.lookup.isEmpty)
            arm.copy(lookup = Some(Lookup(j.left, id, key)))
          }
        case j: Join
            if bindCalendar.nonEmpty && j.joinType == Cross &&
              j.right.collectLeaves().forall(_.isInstanceOf[OneRowRelation]) =>
          // A constant parameter row contributes no independent changes.
          trace(j.left, key)
        case j: Join
            if j.joinType == Inner || j.joinType == LeftOuter || (grid && j.joinType == Cross) ||
              (bindCalendar.nonEmpty && j.joinType.isInstanceOf[ExistenceJoin]) =>
          val reverse = j.joinType == Inner && key.references.nonEmpty && key.references.subsetOf(j.right.outputSet)
          val (owner, other) = if (reverse) (j.right, j.left) else (j.left, j.right)
          val own            = trace(owner, key)
          if (!other.exists(n => sourceOf(n).exists(changed))) own
          else {
            val pairs    = equiKeys(j, other).filter(pair => owner.outputSet.contains(pair._1))
            val bindings = AttributeMap(pairs.map { case (a, b, _) => a -> b })
            // A probe key need not satisfy the owner's filter. Evaluate partial keys only on matched owners.
            val guardedLookup = guardExistenceKeys && j.joinType.isInstanceOf[ExistenceJoin] && partialCast(key)
            val opposite = if (!guardedLookup && key.references.forall(bindings.contains)) {
              trace(other, key.transformUp { case a: Attribute => bindings(a) })
            } else {
              // A change on the opposite side may identify a join key, but not the
              // output group. Look it up on the current owner. Any old owner missing
              // there (including a changed output key) is already covered by its CDF.
              require(windowSlice || (pairs.size == 1 && ((joinedGroup && j.joinType == Inner) || rankedLookup)))
              val (id, foreign, nullSafe) =
                if (bindCalendar.isEmpty) pairs.head
                else
                  equalities(j, other).find { case (e, _, _) =>
                    e.references.nonEmpty && e.references.subsetOf(owner.outputSet)
                  }.get
              def equality(safe: Boolean): (Expression, Expression) => Expression =
                if (safe) EqualNullSafe.apply else EqualTo.apply
              val lookup =
                if (guardedLookup) Lookup(owner, id, key)
                else if (useCurrentOwner && owner.exists(_.isInstanceOf[Window])) {
                  // Match the projected owner after its ranking. A missing
                  // or changed owner is already covered by its own trace.
                  require(
                    bindCalendar.nonEmpty && id.references.nonEmpty &&
                      id.references.subsetOf(owner.outputSet) && key.references.nonEmpty &&
                      key.references.subsetOf(owner.outputSet)
                  )
                  Lookup(owner, id, key)
                } else if (
                  rankedLookup || (windowSlice && !partitionRepair &&
                    !(mixedCountGroups && own.nonEmpty && j.joinType == LeftOuter) && owner.exists(
                      _.isInstanceOf[Window]
                    ))
                )
                  beforeRank(owner, id, key, nonNull = windowSlice && !nullSafe)
                else {
                  // Prior LEFT JOINs can repeat preserved rows, but never
                  // remove them. DISTINCT on the final keys discards those
                  // copies. Keep a bridge if either expression reads it.
                  @scala.annotation.tailrec
                  def required(node: LogicalPlan): LogicalPlan = node match {
                    case prev: Join
                        if (prev.joinType.isInstanceOf[ExistenceJoin] || prev.joinType == LeftOuter) &&
                          (id.references ++ key.references).subsetOf(prev.left.outputSet) =>
                      required(prev.left)
                    case other => other
                  }
                  val needed = required(owner)
                  // For fact LEFT JOIN b ON fact.k = b.k LEFT JOIN dim ON
                  // b.id = dim.id, a matched dimension always has a bridge
                  // row. The bridge alone supplies the affected keys. A
                  // null-safe match could also read a null-extended row.
                  val bridge = needed match {
                    case j: Join
                        if bindCalendar.nonEmpty && eligibleKeys.nonEmpty && !nullSafe &&
                          id.isInstanceOf[Attribute] && j.joinType == LeftOuter &&
                          id.references.subsetOf(j.right.outputSet) && key.references.subsetOf(j.left.outputSet) =>
                      equiKeys(j, j.right).iterator
                        .flatMap {
                          case (left, right: Attribute, _) if key.semanticEquals(left) =>
                            Some(Lookup(j.right, id, right))
                          // A different partition key needs one more semi join.
                          // Trace it before the ranking, while both columns
                          // are still available in the input.
                          case (left, right: Attribute, safe) if partitionRepair =>
                            scala.util.Try {
                              val facts = beforeRank(j.left, left, key, nonNull = !safe)
                              facts.copy(matches = equality(safe), previous = Some(Lookup(j.right, id, right)))
                            }.toOption
                          case _ => None
                        }
                        .take(1)
                        .toList
                        .headOption
                    case _ => None
                  }
                  // For a rolling aggregate, read the grouping columns directly
                  // when they determine both sides of the lookup. The owner
                  // probe needs the keys, not another copy of the daily sums.
                  bridge.getOrElse {
                    val grouped =
                      if (partitionRepair && needed.exists(_.isInstanceOf[Aggregate]))
                        scala.util.Try(beforeRank(needed, id, key, nonNull = !nullSafe)).toOption
                      else None
                    grouped.getOrElse {
                      require(!partitionRepair || !needed.exists(_.isInstanceOf[Window]))
                      Lookup(needed, id, key)
                    }
                  }
                }
              trace(other, foreign).map { arm =>
                require(windowSlice || arm.lookup.isEmpty)
                val bounds =
                  if (
                    bindCalendar.nonEmpty && !useCurrentOwner && j.joinType == LeftOuter && windows.isEmpty &&
                    sourceOf(lookup.owner).nonEmpty && sourceOf(other).nonEmpty &&
                    lookup.previous.isEmpty && !lookup.includeImages && arm.lookup.isEmpty && arm.replay.isEmpty
                  )
                    temporalBounds(j, lookup.owner, other)
                  else None
                def link(step: Lookup): Lookup = step.previous match {
                  case Some(prev) => step.copy(previous = Some(link(prev)))
                  case None       => step.copy(matches = equality(nullSafe), previous = arm.lookup, bounds = bounds)
                }
                arm.copy(lookup = Some(link(lookup)))
              }
            }
            if (reverse) opposite ++ own else own ++ opposite
          }
        case _ => throw new IllegalArgumentException(node.nodeName)
      }
    }
    def projectedRankOrJoin: Boolean = {
      val joined = joins.nonEmpty
      val union  = root.exists(_.isInstanceOf[Union])
      if (upstream.isEmpty) joined && windows.isEmpty
      else if (!joined) union && windows.nonEmpty
      else if (union) windows.nonEmpty && (grid || joins.forall(_.joinType == LeftAnti))
      else {
        // A single ranked owner can drive a lookup. Keep independent
        // rankings joined after filtering on their existing plan.
        val grouped    = root.exists(_.isInstanceOf[Aggregate])
        val rankedJoin = windows.exists(_.child.exists(_.isInstanceOf[Join]))
        rankedLookup || (windows.size > 1 && rankedJoin) || grouped
      }
    }
    val plainUnion = upstream.nonEmpty && root.exists(_.isInstanceOf[Union]) &&
      !root.exists(n => n.isInstanceOf[Window] || n.isInstanceOf[Join])
    val projectedExtrema = sources.size == 1 && joins.isEmpty && windows.isEmpty &&
      !root.exists(_.isInstanceOf[Union]) && root.exists {
        case a: Aggregate =>
          a.aggregateExpressions.exists(_.exists {
            case _: MaxBy | _: Min | _: Max => true
            case _                          => false
          })
        case _ => false
      }
    def directField(e: Expression): Boolean = strip(e) match {
      case _: Attribute => true
      case c: Cast      => c.child.dataType == c.dataType && c.child.isInstanceOf[Attribute]
      case _            => false
    }
    // A digest need not identify a unique row. The same predicate replaces
    // the complete bucket in every branch, including collisions and copies.
    def digest(e: Expression): Boolean = strip(e) match {
      case _: Md5 | _: Sha2 => true
      case _                => false
    }
    val signedUnion = plainUnion && !windowSlice && root.isInstanceOf[Project] &&
      !root.exists(n => n.isInstanceOf[Aggregate] || n.isInstanceOf[Distinct])
    val (input, candidates) = root match {
      case s: Sort if bindCalendar.nonEmpty && !s.global => s.child -> s.output
      case p: Project if (windowSlice && windows.nonEmpty) || bindCalendar.nonEmpty =>
        p.child -> p.projectList.filter(_.references.nonEmpty)
      case u: Union if bindCalendar.nonEmpty && !u.byName && !u.allowMissingCol => u -> u.output
      case a: Aggregate
          if windowSlice && (windows.nonEmpty || bindCalendar.nonEmpty) && a.groupingExpressions.nonEmpty =>
        a -> a.output
      case u: Union if upstream.nonEmpty && !u.byName && !u.allowMissingCol =>
        if (u.exists(_.isInstanceOf[Window])) u -> u.output.filter(_.dataType == org.apache.spark.sql.types.StringType)
        else u                                  -> u.output.filter(_.dataType == org.apache.spark.sql.types.DateType)
      case a: Aggregate
          if a.groupingExpressions.nonEmpty &&
            ((partitionGroups.nonEmpty && sources.size == 1) ||
              (upstream.isEmpty && root.exists(_.isInstanceOf[Window])) ||
              (joinedGroup && !root.exists(_.isInstanceOf[Union])) || plainUnion || projectedExtrema) =>
        a.child -> a.aggregateExpressions.filter(e => a.groupingExpressions.exists(_.semanticEquals(strip(e))))
      case p: Project
          if projectedExtrema || (plainUnion && p.exists(n => n.isInstanceOf[Aggregate] || n.isInstanceOf[Distinct])) =>
        // Prefer the physical keys before any lossy public projection. If none
        // are stored, a visible group column bounds a superset of changed rows.
        val hidden  = p.projectList.filter(_.name.matches("openivm_group_key_[0-9]+"))
        val visible = p.projectList.filter(e => e.dataType == StringType && directField(e))
        // A lossy projection can leave only boolean flags as hidden keys.
        // Prefer visible string keys to repairing every row with the same flags.
        val flagsOnly = hidden.forall(_.dataType == BooleanType)
        p.child -> (if (flagsOnly && visible.nonEmpty) visible else hidden)
      case p: Project if signedUnion =>
        val hashes = p.projectList.filter(digest)
        // Repeated reads of one feed can share a scan when the same
        // physical attributes reach the output in all branches.
        p.child -> (if (hashes.nonEmpty || sources.size > 1) hashes else p.projectList.filter(directField))
      case p: Project if projectedRankOrJoin =>
        p.child -> p.projectList.filter(e => strip(e).isInstanceOf[Attribute] || (rankedFact && directField(e)))
      case _ => return Left("query_shape")
    }
    if (partitionGroups.nonEmpty) root match {
      case a: Aggregate
          if candidates.exists(e => partitionGroups(e.name)) &&
            a.groupingExpressions.forall(g => candidates.exists(e => g.semanticEquals(strip(e)))) =>
        ()
      case _ => return Left("partition_not_group_key")
    }
    val allowed = eligibleKeys.fold(candidates)(keys => candidates.filter(e => keys(e.name)))
    val attempts = allowed.filter(e => CdfNetChangeGrouping.lossless(e.dataType)).flatMap { output =>
      scala.util.Try {
        val arms = trace(input, strip(output))
        require(arms.map(_.source).toSet == changed)
        require(!signedUnion || digest(output) || arms.forall(_.key.isInstanceOf[Attribute]))
        // A projected constant is not a direct partition key. Prefer a
        // reverse lookup to letting it hide a usable group identifier.
        // A constant grid or a tagged clock boundary can also supply
        // literal groups. In the latter case each feed directly supplies
        // its own tag, without a reverse lookup.
        require(
          !windowSlice || calendarDomain.nonEmpty || arms.exists(
            _.key.references.nonEmpty
          ) || (allowTaggedOwners && arms.forall(a => a.key.foldable && a.lookup.isEmpty))
        )
        output.toAttribute -> arms
      }.toOption
    }
    val simple = attempts.filterNot(_._2.exists(_.lookup.isDefined))
    val proofs = if (simple.nonEmpty) simple else attempts.take(1)
    if (partitionGroups.nonEmpty && proofs.size != candidates.size) return Left("partial_group_key")
    // In a clocked repair, an input that traces every key column directly keeps its own groups when each other
    // changed input reaches the remaining columns through one lookup of its owners, as a dimension reaches a fact's
    // days: that lookup supplies every key column of the owners it matches.
    def matchKind(step: Lookup): Option[Class[_]] = step.matches(step.joinKey, step.joinKey) match {
      case e @ (_: EqualNullSafe | _: EqualTo) => Some(e.getClass)
      case _                                   => None
    }
    val widened = bindCalendar.nonEmpty && !useCurrentOwner && attempts.size > proofs.size && {
      val indices = attempts.head._2.indices
      attempts.forall(_._2.size == indices.size) &&
      ((simple.nonEmpty && indices.exists(i => attempts.forall(_._2(i).lookup.isEmpty))) ||
        indices.forall(i => attempts.forall(_._2(i).lookup.forall(_.bounds.nonEmpty)))) &&
      indices.forall { i =>
        val arms  = attempts.map(_._2(i))
        val steps = arms.flatMap(_.lookup)
        arms.map(a => (a.source, a.attributes, a.replay)).distinct.size == 1 && (steps.isEmpty || {
          val first = steps.head
          steps.forall { step =>
            step.previous.isEmpty && !step.includeImages && (step.owner eq first.owner) &&
            step.joinKey.semanticEquals(first.joinKey) && matchKind(step).nonEmpty &&
            matchKind(step) == matchKind(first) && step.bounds == first.bounds
          } && arms.forall(_.key.semanticEquals(arms.head.key))
        })
      }
    }
    if (
      proofs.isEmpty || (!allowTaggedOwners && calendarDomain.isEmpty && !proofs.exists(
        _._2.exists(_.key.references.nonEmpty)
      ))
    )
      return Left("no_common_key")
    val direct = facts.map(f => f.name -> f).toMap
    if (direct.keySet ++ upstream.keySet != sources.toSet) return Left("indirect_source")
    def pin(plan: LogicalPlan): LogicalPlan = {
      val bound = bindCalendar.fold(direct.values.foldLeft(plan)((query, fact) => fact.bind(query, sourceOf)))(_(plan))
      require(!bound.exists(n => sourceOf(n).exists(direct.contains)))
      bound
    }
    val current = pin(root)

    // Each preserved owner contributes at least one row to a chain of
    // LEFT JOINs. The old output therefore supplies both lookup columns for
    // every unchanged owner. New or moved owners have their own CDF trace.
    lazy val retained = priorOwner
    def retainedLookup(
        owner: LogicalPlan,
        id: Expression,
        key: Expression
    ): Option[(LogicalPlan, Attribute, Attribute)] = {
      def index(column: Expression): Option[Int] = {
        def visible(p: LogicalPlan): Option[Attribute] = p match {
          case n if n eq owner => Some(column).collect { case a: Attribute if n.outputSet.contains(a) => a }
          case j: Join if j.joinType == LeftOuter => visible(j.left)
          case s: SubqueryAlias                   => visible(s.child)
          case q: Project =>
            visible(q.child).flatMap(a => q.projectList.find(e => strip(e).semanticEquals(a)).map(_.toAttribute))
          case _ => None
        }
        visible(root).flatMap(a => root.output.indices.find(i => root.output(i).exprId == a.exprId))
      }
      for {
        i    <- index(id)
        k    <- index(key)
        plan <- retained
        if plan.output.size == root.output.size
        if plan.output(i).dataType == id.dataType && plan.output(k).dataType == key.dataType
        if plan.output(i).name == root.output(i).name && plan.output(k).name == root.output(k).name
      } yield RefreshProfile.timeActiveStep("ordinal_retained_lookup") {
        (plan, plan.output(i), plan.output(k))
      }
    }

    // Each trace visits the changed leaves in the same order. Keep all the
    // columns proved on every branch, then deduplicate equivalent CDF scans.
    val feeds = changed.iterator.map { source =>
      source -> direct.get(source).flatMap(_.changes).getOrElse(cdf(source)).queryExecution.analyzed
    }.toMap
    def scans(proofs: Seq[(Attribute, Seq[Arm])], widen: Boolean) = proofs.head._2.indices.map { index =>
      val Arm(source, _, attrs, lookup, replay) = proofs.head._2(index)
      val delta = replay.fold(feeds(source)) { plan =>
        AppendOnlyProjection
          .rewriteInputs(plan, allowUnion = false, allowExplode = true) { leaf =>
            if (!sourceOf(leaf).contains(source)) None
            else {
              val feed = feeds(source)
              val cols = leaf.output.map(a => feed.output.find(b => a.name == b.name && a.dataType == b.dataType).get)
              Some(Project(cols, feed))
            }
          }
          .get
      }
      val columns = attrs.map(a => delta.output.find(d => d.name == a.name && d.dataType == a.dataType).get)
      val keys = proofs.map { case (output, arms) =>
        val Arm(other, key, inputs, _, otherReplay) = arms(index)
        require(source == other && inputs == attrs && replay == otherReplay)
        Alias(through(key, attrs, columns), output.name)()
      }
      val projected = Project(keys, delta)
      def matchingOwners(step: Lookup, probe: LogicalPlan, relation: LogicalPlan, joinOn: Expression): LogicalPlan = {
        val equality = step.matches(joinOn, probe.output.head)
        val (effect, condition) = step.bounds match {
          case Some(bounds) =>
            val imageRefs = attrs.filter(bounds.references.contains)
            val aliases = imageRefs.map { a =>
              Alias(through(a, attrs, columns), s"openivm_interval_${a.name}")()
            }
            val expanded = probe match {
              case p: Project => p.copy(projectList = p.projectList ++ aliases)
              case _          => throw new IllegalStateException("Temporal lookup requires direct change images")
            }
            val refs  = AttributeMap(imageRefs.zip(aliases.map(_.toAttribute)))
            val range = bounds.transformUp { case a: Attribute if refs.contains(a) => refs(a) }
            expanded -> And(equality, range)
          case _ => probe -> equality
        }
        Join(relation, effect, LeftSemi, Some(condition), JoinHint.NONE)
      }
      def owners(step: Option[Lookup]): LogicalPlan = step match {
        case None => projected
        case Some(step @ Lookup(owner, id, key, includeImages, _, previous, _)) =>
          val foreignKeys = owners(previous)
          val saved =
            if (useCurrentOwner && !includeImages && previous.isEmpty && owner.exists(_.isInstanceOf[Window]))
              retainedLookup(owner, id, key)
            else None
          val (relation, joinOn, project) = saved.getOrElse((pin(owner), id, key))
          val matched                     = matchingOwners(step, foreignKeys, relation, joinOn)
          val name                        = proofs.head._1.name
          val currentKeys                 = Project(Seq(Alias(project, name)()), matched)
          if (includeImages) {
            val changedKeys = Project(Seq(Alias(through(key, attrs, columns), name)()), delta)
            Union(Seq(currentKeys, changedKeys))
          } else currentKeys
      }
      proofs.flatMap(_._2(index).lookup).headOption.filter(_ => widen) match {
        case Some(step) =>
          // The owners the changed keys match, with every key column. A column this input reads directly is the
          // join key itself, which every matched owner equals.
          val probe =
            Project(Seq(Alias(through(proofs.head._2(index).key, attrs, columns), "openivm_lookup_key")()), delta)
          val matched =
            matchingOwners(step, probe, pin(step.owner), step.joinKey)
          Project(
            proofs.map { case (output, arms) => Alias(arms(index).lookup.fold(step.joinKey)(_.output), output.name)() },
            matched
          )
        case None => owners(lookup)
      }
    }
    def keyRelation(proofs: Seq[(Attribute, Seq[Arm])], widen: Boolean): DataFrame = {
      val unique = scans(proofs, widen).groupBy(_.canonicalized).values.map(_.head).toSeq
      StreamingDatasetAccess.ofRows(spark, Distinct(Union(unique)))
    }
    // A widened proof only refines the keys of a proof that holds without it.
    val changes =
      if (widened) scala.util.Try(keyRelation(attempts, widen = true)).getOrElse(keyRelation(proofs, widen = false))
      else keyRelation(proofs, widen = false)
    val rows = StreamingDatasetAccess.ofRows(spark, current)
    Right(changes -> rows)
  } catch {
    case NonFatal(e) =>
      // Avoid exception messages, which can contain query text and input data.
      val site = e.getStackTrace.iterator
        .find(_.getClassName.startsWith("org.openivm.spark."))
        .map(f => s"_${f.getClassName.split('.').last.takeWhile(_ != '$')}_${f.getLineNumber}")
        .getOrElse("")
      Left("proof_failed_" + e.getClass.getSimpleName + site)
  }

  def matches(keys: DataFrame, current: DataFrame, target: StructType): Boolean = {
    val resolve                    = current.sparkSession.sessionState.conf.resolver
    def fields(schema: StructType) = schema.fields.map(f => f.name -> f.dataType).toSeq
    fields(current.schema) == fields(target) && keys.schema.fields.forall { key =>
      val matched = target.fields.filter(f => resolve(f.name, key.name))
      matched.length == 1 && matched.head.dataType == key.dataType
    }
  }

  // The staged tuple can contain both a digest and its inputs. Move the entire null-safe match, never
  // invert the digest. Moving it past a filter must not evaluate a partial expression on rejected rows.
  private def restrictPartitions(
      plan: LogicalPlan,
      terms: Seq[Expression],
      keys: LogicalPlan,
      staged: DataFrame
  ): Option[LogicalPlan] = {
    def safe(e: Expression): Boolean = e match {
      case _: Attribute | _: Literal        => true
      case _: Md5 | _: Coalesce | _: Concat => e.children.forall(safe)
      case c: Cast =>
        val from = c.child.dataType
        val to   = c.dataType
        (from == to || (from == StringType && to == BinaryType) ||
          ((from == IntegerType || from == LongType) && to == StringType)) && safe(c.child)
      case _ => false
    }
    def descend(node: LogicalPlan, on: Seq[Expression]): Option[LogicalPlan] = node match {
      case p: Project if on.forall(_.references.forall(a => p.output.count(_.exprId == a.exprId) == 1)) =>
        descend(p.child, on.map(through(_, p.output, p.projectList))).map(child => p.copy(child = child))
      case a: SubqueryAlias                       => descend(a.child, on).map(child => a.copy(child = child))
      case f: Filter if f.condition.deterministic => descend(f.child, on).map(child => f.copy(child = child))
      case j: Join if j.joinType == LeftOuter && on.forall(_.references.subsetOf(j.left.outputSet)) =>
        descend(j.left, on).map(left => j.copy(left = left))
      case w: Window
          if on.forall(e =>
            safe(e) && e.references.subsetOf(w.child.outputSet) &&
              partitionLocal(w, e, expandProject = false)
          ) && w.child.outputSet.intersect(keys.outputSet).isEmpty =>
        // A lag may cross days. Continue to an inner rank only if the same tuple also preserves its partitions.
        Some(w.copy(child = descend(w.child, on).getOrElse(matchKeys(w.child, on, keys, staged, exclude = false))))
      case _ => None
    }
    descend(plan, terms)
  }

  private def matchKeys(
      plan: LogicalPlan,
      terms: Seq[Expression],
      keys: LogicalPlan,
      staged: DataFrame,
      exclude: Boolean
  ): LogicalPlan = {
    val pairs      = terms.zip(keys.output)
    val conditions = pairs.map { case (term, key) => EqualNullSafe(term, key): Expression }
    // Below a rank, probe only raw key columns. Compute the digest for survivors and still
    // compare the complete tuple: neither the filter nor the digest proves equality.
    val direct        = pairs.collect { case (a: Attribute, key) => a -> key }
    val (input, held) = if (exclude || direct.isEmpty) (plan, None) else prefiltered(plan, staged, keys, direct)
    val checked       = held.fold(keys)(filter => Filter(KeyHeld(filter, direct.map(_._2)), keys))
    Join(input, checked, if (exclude) LeftAnti else LeftSemi, Some(conditions.reduce(And(_, _))), JoinHint.NONE)
  }

  def restrict(
      current: DataFrame,
      keys: DataFrame,
      exclude: Boolean = false,
      rankedLookup: Boolean = false
  ): DataFrame = {
    val plan = current.queryExecution.analyzed
    val raw  = keys.queryExecution.analyzed
    // A key grouped from current can still have its output ID. Give it a distinct
    // right-side attribute before building the null-safe equality.
    val changePlan =
      if (raw.output.exists(plan.outputSet.contains)) Project(raw.output.map(a => Alias(a, a.name)()), raw)
      else raw
    val resolve = current.sparkSession.sessionState.conf.resolver
    val terms   = changePlan.output.map(key => plan.output.find(a => resolve(a.name, key.name)).get)
    val pushed  = if (rankedLookup && !exclude) restrictPartitions(plan, terms, changePlan, keys) else None
    StreamingDatasetAccess.ofRows(
      current.sparkSession,
      pushed.getOrElse(matchKeys(plan, terms, changePlan, keys, exclude))
    )
  }

  /** The key columns a key filter tests at most. Catalyst keeps the filter as a constraint and copies it for every key
    * column a projection renames, doubling the copies with each column (#831).
    */
  private val MaxPrefilteredKeyColumns = 4

  /** The bytes a restricted plan must read before a Bloom filter of its keys pays off: 1 GiB unless the session sets
    * another. A smaller input sorts as quickly as the keys are counted and the filter is built.
    */
  val PrefilterInputBytesKey = "spark.openivm.refresh.keyPrefilterInputBytes"

  private def prefilterInputBytes(spark: SparkSession): Long =
    spark.conf
      .getOption(PrefilterInputBytesKey)
      .flatMap(v => scala.util.Try(v.trim.toLong).toOption)
      .getOrElse(1L << 30)

  /** `plan` without the rows of keys a filter of the cached `keys` rules out, and that filter. Catalyst pushes the
    * filter below the windows the keys partition, the groups they form and the joins that keep them, down to the scans: a
    * few changed keys then sort their own history, not every key's. The filter is OpenIVM's own expression, built and
    * evaluated in the JVM, never partly in a native engine, and it passes every key before it is used. A false positive
    * only keeps a row for the exact semi-join above, which reads its keys through [[KeyHeld]] of the same filter. The
    * refresh profile records why an input of at least the threshold is not filtered.
    */
  private def prefiltered(
      plan: LogicalPlan,
      keys: DataFrame,
      changePlan: LogicalPlan,
      pairs: Seq[(Attribute, Attribute)]
  ): (LogicalPlan, Option[KeyFilter.Held]) =
    if (ShuffleSizing.inputBytes(plan) < prefilterInputBytes(keys.sparkSession)) (plan, None)
    else {
      val unfit =
        if (keys.storageLevel == StorageLevel.NONE) Some("uncached")
        else if (pairs.size > MaxPrefilteredKeyColumns) Some("columns")
        else if (!pairs.forall { case (output, key) => KeyFilter.matches(output, key) }) Some("types")
        else if (!KeyFilter.keepsValues(plan)) Some("values")
        else None
      lazy val count = keys.count()
      unfit.orElse(Some(s"keys=$count").filter(_ => count == 0L || count > KeyFilter.MaxKeys)) match {
        case Some(reason) =>
          KeyFilter.skipped("restrict", reason)
          (plan, None)
        case None =>
          val held = KeyFilter.of(keys.sparkSession, changePlan, pairs.map(_._2), count, "restrict")
          (Filter(KeyFilter(held, pairs.map(_._1)), plan), Some(held))
      }
    }
}
