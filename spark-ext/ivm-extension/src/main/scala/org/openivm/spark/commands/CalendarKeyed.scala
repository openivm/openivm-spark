package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullupCorrelatedPredicates, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, FullOuter, Inner, JoinType, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.window.WindowRepairPlanning
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{BooleanType, DateType, IntegerType, StringType, TimestampType}
import org.openivm.spark.common.{RefreshPolicy, RefreshTypeCode}

import java.time.{Instant, ZoneId}
import scala.util.Try

/** A change to a calendar filter is another source of affected keys. Only
  * trace a date predicate to a preserved input, never to the nullable side
  * of an outer join. A new day can change an unmatched row there.
  */
private[commands] object CalendarKeyed extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}

  val OrderedOverwriteStep = "ordered_history_overwrite"

  private final case class Boundary(source: String, columns: Seq[Attribute], condition: Expression)

  private def at(e: Expression, day: Int): Expression =
    e.transform { case _: CurrentDate => Literal(day, DateType) }

  // A time-dependent age or flag can change without a source commit. Follow direct
  // aliases through row-preserving operators so its inputs or the branch
  // condition are available on every stored row. A filter above this point
  // could hide rows that become eligible tomorrow.
  private final case class DayFlag(changed: Expression, stable: Set[String], perRefresh: Boolean) {
    def affected(input: Inputs, frozen: LogicalPlan, keys: DataFrame): DataFrame = {
      val old      = StatementClockProjection.previousRows(input.spark, input.meta).queryExecution.analyzed
      val outputs  = AttributeMap(frozen.output.zip(old.output))
      val crossing = changed.transformUp { case a: Attribute => outputs(a) }
      val fields   = keys.columns.toSeq.map(name => old.output.find(_.name == name).get)
      StreamingDatasetAccess.ofRows(input.spark, Project(fields, Filter(crossing, old)))
    }
  }

  private def dated(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentDate])

  private def instant(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentTimestamp])
  private def dayFlag(
      root: LogicalPlan,
      micros: Long,
      timestampFlags: Boolean,
      zone: String,
      clockLabel: Expression => Boolean
  ): Option[DayFlag] = {
    @scala.annotation.tailrec
    def trace(node: LogicalPlan, visible: AttributeMap[Attribute]): Option[DayFlag] = node match {
      case a: SubqueryAlias     => trace(a.child, visible)
      case s: Sort if !s.global => trace(s.child, visible)
      case w: Window            => trace(w.child, visible)
      case p: Project =>
        val inputs = AttributeMap(p.projectList.flatMap {
          case a: Attribute                => visible.get(a).map(a -> _)
          case a @ Alias(in: Attribute, _) => visible.get(a.toAttribute).map(in -> _)
          case _                           => None
        })
        p.projectList.filter(clockLabel) match {
          case Nil => trace(p.child, inputs)
          case labels =>
            val changes = labels.collect {
              // A live age in a conditional branch changes only for the open
              // rows. A transition in either direction is also in the feed.
              case Alias(CaseWhen(Seq((guard, value)), None), _)
                  if guard.references.nonEmpty && !dated(guard) && !instant(guard) &&
                    (instant(value) || dated(value)) && value
                      .collect { case c: CurrentDate => c }
                      .forall(_.timeZoneId.forall(_ == zone)) =>
                guard.transformUp { case col: Attribute => inputs(col) }
              case a: Alias
                  if (a.dataType == BooleanType && (timestampFlags || !instant(
                    a
                  ))) || (a.dataType == IntegerType && !instant(a)) =>
                require(
                  a.references.nonEmpty && a.collect { case c: CurrentDate => c }.forall(_.timeZoneId.forall(_ == zone))
                )
                val now = EvaluationClock.bind(a.child, zone, micros).transformUp { case col: Attribute => inputs(col) }
                Not(EqualNullSafe(visible(a.toAttribute), now)): Expression
            }
            require(changes.size == labels.size)
            Some(DayFlag(changes.reduceLeft(Or), inputs.values.map(_.name).toSet, labels.exists(instant)))
        }
      case _ => None
    }
    trace(root, AttributeMap(root.output.map(a => a -> a)))
  }

  private def joinedGroups(plan: LogicalPlan): Boolean = {
    def joinsOfType(kinds: JoinType*): Boolean = plan.exists {
      case j: Join => kinds.contains(j.joinType)
      case _       => false
    }
    // A UNION of observed keys can also drive outer joins back to each
    // metric. The key proof must cover both the union and the aggregates.
    plan.exists(_.isInstanceOf[Aggregate]) && (
      if (!plan.exists(_.isInstanceOf[Union])) joinsOfType(FullOuter, Cross)
      else
        !plan.exists(_.isInstanceOf[Window]) && joinsOfType(LeftOuter) && plan.exists {
          case Distinct(_: Union) => true
          case _                  => false
        }
    )
  }

  // A range join can move every window for a changed owner, including the
  // unmatched row of a left join. Only admit it when the group proof below
  // can trace a stable output key through every occurrence of both inputs.
  private def groupedInterval(plan: LogicalPlan): Boolean = plan.exists(_.isInstanceOf[Aggregate]) && plan.exists {
    case Join(left, right, Inner | LeftOuter, Some(condition), _) =>
      val terms = splitConjunctivePredicates(condition)
      terms.exists(_.isInstanceOf[EqualTo]) && terms.exists {
        case GreaterThanOrEqual(hi: Attribute, at: Attribute)
            if (at.dataType == TimestampType || at.dataType == DateType) &&
              left.outputSet.contains(hi) && right.outputSet.contains(at) =>
          terms.exists {
            case LessThanOrEqual(lo: Attribute, t: Attribute) =>
              left.outputSet.contains(lo) && at.semanticEquals(t)
            case _ => false
          }
        case _ => false
      }
    case _ => false
  }

  // A changed boundary also changes its predecessor's range. The key
  // proof checks all input occurrences, including the partition of LEAD.
  def historyJoin(plan: LogicalPlan): Boolean = plan.exists {
    case w: Window if w.partitionSpec.nonEmpty => w.windowExpressions.exists(_.exists(_.isInstanceOf[Lead]))
    case _                                     => false
  } && plan.exists {
    case Join(_, _, LeftOuter, Some(_), _) => true
    case _                                 => false
  }

  // Numbering a history can change every later position in a partition.
  // Leave filtered winners to the dedicated rank-one path. The key proof
  // below must cover the old and new partitions of every changed input.
  private def orderedRows(plan: LogicalPlan): Boolean = plan match {
    case p: Project => orderedRows(p.child)
    case w: Window =>
      w.partitionSpec.nonEmpty && w.windowExpressions.forall(_.exists(_.isInstanceOf[RowNumber])) &&
      !w.child.exists {
        case _: Aggregate | _: Join | _: Window | _: Filter | _: Union => true
        case _                                                         => false
      }
    case _ => false
  }

  def groupProjectionEnabled(spark: SparkSession): Boolean =
    spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.groupProjectionAffectedKeys.enabled", true)

  // Lookups after a grouped fact may multiply rows. Trace every lookup back
  // to the preserved group, then replace the entire group including duplicates.
  private def projectedGroups(plan: LogicalPlan): Boolean = {
    @scala.annotation.tailrec
    def fact(node: LogicalPlan): Boolean = node match {
      case p: Project       => fact(p.child)
      case f: Filter        => fact(f.child)
      case a: SubqueryAlias => fact(a.child)
      // A lookup aggregated on its join columns can gain or lose its
      // last match. Trace the left key through both sides before admitting it.
      case Join(_, right, LeftOuter, Some(_), _) if !right.exists(_.isInstanceOf[Join]) && right.exists {
            case a: Aggregate => a.groupingExpressions.nonEmpty
            case _            => false
          } =>
        true
      case Join(l, r, LeftOuter | Inner, Some(_: EqualTo), _) if !r.exists(_.isInstanceOf[Join]) => fact(l)
      case a: Aggregate => a.groupingExpressions.nonEmpty && !a.child.exists(_.isInstanceOf[Join])
      case _            => false
    }
    plan match {
      case _ if pairedLookups(plan) || UnionRepairKeys.distinctCounts(plan) => true
      // Events from different UNION arms can affect the same running
      // balance. The key must survive grouping and be constant over the
      // whole window partition, including rows after the changed event.
      case p: Project if p.exists {
            case w: Window if w.partitionSpec.nonEmpty =>
              w.child.exists {
                case a: Aggregate if a.groupingExpressions.nonEmpty =>
                  a.child.exists(_.isInstanceOf[Union]) && a.child.exists(_.isInstanceOf[Join])
                case _ => false
              }
            case _ => false
          } =>
        true
      // A repeated fact can carry its windowed history on the lookup
      // side. Only keys constant in every group and partition pass trace.
      case _ if plan.exists {
            case Join(left, right, LeftOuter, Some(_), _) =>
              left.exists(_.isInstanceOf[Aggregate]) && right.exists(_.isInstanceOf[Window]) &&
              right.exists(_.isInstanceOf[Aggregate])
            case _ => false
          } =>
        true
      // A grouped join and an ungrouped projection can share an owner key.
      // Trace it through every arm so a row may move from one to the other.
      case u: Union if !u.byName && !u.allowMissingCol && !u.exists(_.isInstanceOf[Window]) =>
        u.children.exists { a =>
          a.exists(_.isInstanceOf[Aggregate]) && a.exists(_.isInstanceOf[Join])
        } && u.children.exists(a => !a.exists(n => n.isInstanceOf[Aggregate] || n.isInstanceOf[Join]))
      case _ =>
        // A UNION below the aggregate can supply the same group through
        // several columns. The key proof must still cover every occurrence.
        plan.exists(_.isInstanceOf[Join]) && !plan.exists(_.isInstanceOf[Window]) && fact(plan)
    }
  }

  // A pair of dimension lookups can expose both raw bridge keys. Replacing
  // a complete key group also handles the loss of its last matching pair.
  private def pairedLookups(plan: LogicalPlan): Boolean = plan match {
    case Project(cols, Join(Join(base, _, Inner, Some(a: EqualTo), _), _, Inner, Some(b: EqualTo), _)) =>
      val direct = AttributeSet(cols.collect {
        case k: Attribute           => k
        case Alias(k: Attribute, _) => k
      })
      val keys = Seq(a, b).map(_.references.intersect(base.outputSet))
      keys.forall(k => k.size == 1 && k.subsetOf(direct)) && keys.head != keys.last &&
      !plan.exists {
        case _: Aggregate | _: Window | _: Union => true
        case _                                   => false
      }
    case _ => false
  }

  // A date transition includes departing rows, even though today's filter rejects them.
  private def filterDistinctImages(plan: LogicalPlan, boundaries: Seq[Boundary]): Boolean =
    boundaries.isEmpty && UnionRepairKeys.distinctCounts(plan)

  // Look through a permutation of the child's columns for admission only. Repair still traces the
  // original plan, including the output names and order that determine the stored key.
  private def projectsExists(plan: LogicalPlan): Boolean = plan match {
    case a: SubqueryAlias => projectsExists(a.child)
    case Project(cols, child) =>
      cols.exists(_.exists(_.isInstanceOf[Exists])) || {
        val refs = cols.collect {
          case a: Attribute           => a
          case Alias(a: Attribute, _) => a
        }
        refs.size == cols.size && refs.size == child.output.size && child.outputSet.size == refs.size &&
        AttributeSet(refs) == child.outputSet && projectsExists(child)
      }
    case _ => false
  }

  // Strict plans can share the same source pinning and partition repair
  // without a clock when their keys cover all input occurrences.
  def static(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      sourceLocal: Boolean = false
  ): Option[Plan] =
    query match {
      case p: Project if sources.size >= 2 && projectsExists(p) =>
        // A projected EXISTS contributes one boolean even for duplicate matches.
        Try(RewritePredicateSubquery(PullupCorrelatedPredicates(p))).toOption.flatMap { exposed =>
          val joins = exposed.collect { case j: Join => j }
          if (joins.nonEmpty && joins.forall(_.joinType.isInstanceOf[ExistenceJoin]))
            build(spark, exposed, sources, now, staticKeys = true)
          else None
        }
      case plan if plan.exists { case w: Window => w.partitionSpec.isEmpty; case _ => false } =>
        // A rank that depends on a hidden tie-breaker uses the ordinary keyed repair.
        // Discovering that repair must not change a seed's Delta-log input contract.
        build(spark, plan, sources, now, staticKeys = true, globalRank = true, sourceLocal = sourceLocal)
      // In a dimension chain a projected digest can identify an affected
      // group without identifying a unique row. The key proof below covers
      // every join input and repair replaces the whole group, including ties.
      case p: Project if p.projectList.exists {
            case Alias(_: Md5, _) => true
            case _                => false
          } =>
        val joins = p.collect { case j: Join => j }
        if (joins.size > 1 && joins.forall(_.joinType == LeftOuter))
          build(spark, p, sources, now, staticKeys = true)
        else None
      // A grouped join can expose the same key on both sides of a
      // full outer join or attach a constant parameter row. The key
      // tracer must prove every branch after inlining CTEs. For a window
      // it requires a key constant over each partition, so inserting or
      // removing a row also repairs neighbors that read it with LEAD.
      case plan if (sources.size >= 2 && joinedGroups(plan)) || groupedInterval(plan) =>
        build(spark, plan, sources, now, staticKeys = true)
      case plan if plan.exists(_.isInstanceOf[Window]) && plan.exists(_.isInstanceOf[Union]) =>
        // A grouped window over joined UNION ALL arms can reuse the same
        // per-partition repair when each branch exposes a common output key.
        def groupedWindow(a: LogicalPlan): Boolean =
          a.exists(_.isInstanceOf[Join]) && a.exists(_.isInstanceOf[Window]) && a.exists(_.isInstanceOf[Aggregate])
        Try(InlineCTE(alwaysInline = true)(plan)).toOption.flatMap {
          case p if p.exists {
                case Join(_, _, Inner, Some(_: RLike), _) => true
                case _                                    => false
              } =>
            build(spark, p, sources, now, staticKeys = true)
          case p: Project if groupProjectionEnabled(spark) && projectedGroups(p) =>
            build(spark, p, sources, now, staticKeys = true)
          case u: Union if u.children.forall(groupedWindow) =>
            build(spark, u, sources, now, staticKeys = true)
          case _ => None
        }
      case plan if groupProjectionEnabled(spark) && ((sources.size == 1 && orderedRows(plan)) || historyJoin(plan)) =>
        build(spark, plan, sources, now, staticKeys = true)
      case plan if sources.size == 1 && groupProjectionEnabled(spark) && plan.exists(UnionRepairKeys.distinctCounts) =>
        Try(InlineCTE(alwaysInline = true)(plan)).toOption
          .filter(UnionRepairKeys.distinctCounts)
          .flatMap(p => build(spark, p, sources, now, staticKeys = true))
      case plan
          if sources.size > 1 && groupProjectionEnabled(spark) && plan.exists(_.isInstanceOf[Join]) &&
            (plan.exists(_.isInstanceOf[Aggregate]) || plan.exists {
              case Join(_: Join, _, Inner, _, _) => true
              case _                             => false
            }) =>
        Try(InlineCTE(alwaysInline = true)(plan)).toOption
          .filter(projectedGroups)
          .flatMap(p => build(spark, p, sources, now, staticKeys = true))
      case _ => None
    }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] =
    build(spark, query, sources, now, staticKeys = false)

  def timestampFlag(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] =
    build(spark, query, sources, now, staticKeys = false, timestampFlags = true).collect {
      case p: Keyed if p.flag.exists(_.perRefresh) => p
    }

  def sourceKeys(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] =
    build(spark, query, sources, now, staticKeys = true).map { plan =>
      if (sources.size == 1) WindowPartitionKeys.groupedInput(plan.frozen).getOrElse(plan)
      else plan
    }

  private def build(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      staticKeys: Boolean,
      globalRank: Boolean = false,
      sourceLocal: Boolean = false,
      timestampFlags: Boolean = false
  ): Option[Plan] = Try {
    val normalized = if (timestampFlags) query.transformAllExpressions { case _: Now => CurrentTimestamp() }
    else query
    val inlined = InlineCTE(alwaysInline = true)(normalized)
    // Expose an anti-join's inputs to both the source snapshot and the key
    // tracer. Leaving a correlated source inside an expression would miss it.
    val original = WindowActiveKeys.decorrelateLookup(inlined).transformAllExpressions {
      case s: ScalarSubquery if s.children.isEmpty => CalendarDomain.constant(s)
      case c: Cast if c.dataType == TimestampType && c.child.isInstanceOf[CurrentTimestamp] => c.child
    }
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    val zone     = spark.sessionState.conf.sessionLocalTimeZone

    val clockRank =
      if (
        !staticKeys && original.exists {
          case w: Window => w.partitionSpec.isEmpty
          case _         => false
        }
      ) Some(RetainedClock.analyze(original, now, zone))
      else None
    val root = clockRank.fold(original)(_.frozen)
    def boundary(node: LogicalPlan, predicate: Expression): Boundary = {
      require(predicate.references.nonEmpty && predicate.references.subsetOf(node.outputSet))
      node match {
        case n if sourceOf(n).isDefined => Boundary(sourceOf(n).get, n.output, predicate)
        case a: SubqueryAlias           => boundary(a.child, predicate)
        case f: Filter                  => boundary(f.child, predicate)
        case j: Join
            if (j.joinType == Inner || j.joinType == LeftOuter) && predicate.references.subsetOf(j.left.outputSet) =>
          boundary(j.left, predicate)
        case p: Project =>
          val byColumn = AttributeMap(p.output.zip(p.projectList.map {
            case a: Alias => a.child
            case other    => other
          }))
          boundary(p.child, predicate.transformUp { case a: Attribute => byColumn(a) })
        case _ => throw new IllegalArgumentException("Date filter has no preserved source")
      }
    }
    val boundaries = root.collect {
      case f: Filter if dated(f.condition) =>
        splitConjunctivePredicates(f.condition).filter(dated).map { e =>
          require(e.collect { case c: CurrentDate => c }.forall(_.timeZoneId.forall(_ == zone)))
          boundary(f.child, e)
        }
    }.flatten
    // A final projected statement clock is uniform and never determines
    // membership, ranking, or key identity. Advance it on retained rows in
    // the same Delta commit that replaces the affected groups.
    // UNION may insert a Project to align other columns' types. The clock
    // itself must be a direct output in the same position of every arm.
    def clockIndex(arm: LogicalPlan): Option[Int] = {
      val clock = StatementClockProjection
        .clock(arm)
        .orElse(arm match {
          case p: Project if root.isInstanceOf[Union] =>
            StatementClockProjection.clock(p.child).filter { c =>
              p.output.exists(_.exprId == c.exprId) && p.projectList.forall {
                case a: Attribute if a.exprId == c.exprId => true
                case other                                => !other.references.contains(c)
              }
            }
          case _ => None
        })
      clock.map { c =>
        require(arm.collect { case n =>
          n.expressions.flatMap(_.collect { case t: CurrentTimestamp => t }).size
        }.sum == 1)
        require(arm.output.count(_.exprId == c.exprId) == 1)
        arm.output.indexWhere(_.exprId == c.exprId)
      }
    }
    val columnIndex = root match {
      case u: Union if !u.byName && !u.allowMissingCol =>
        clockIndex(u.children.head).filter(i => u.children.tail.forall(arm => clockIndex(arm).contains(i)))
      case _ => clockIndex(root)
    }
    val micros = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(now)
    val projected = columnIndex.map { i =>
      val a = root.output(i)
      require(root.output.count(_.name.equalsIgnoreCase(a.name)) == 1)
      a.name -> micros
    }
    // Delta-key expansion replays the generator and its input on both
    // images. A changing filter below it would hide yesterday's elements.
    require(!root.exists {
      case g: Generate => g.child.exists(_.expressions.exists(dated))
      case _           => false
    })
    val timeZone                           = ZoneId.of(zone, ZoneId.SHORT_IDS)
    val today                              = now.atZone(timeZone).toLocalDate.toEpochDay.toInt
    def clockLabel(e: Expression): Boolean = dated(e) || (projected.isEmpty && instant(e))
    val flags                              = root.collect { case p: Project if p.projectList.exists(clockLabel) => p }
    val extrema = flags match {
      case Seq(p) if projected.isEmpty && p.projectList.exists(instant) && !root.exists(_.expressions.exists(dated)) =>
        ClockComparison.plan(root, p, sourceOf, micros)
      case _ => None
    }
    val flag =
      if (flags.isEmpty || extrema.nonEmpty) None
      else {
        val proof = dayFlag(root, micros, timestampFlags, zone, clockLabel)
        require(flags.size == 1 && proof.isDefined)
        proof
      }
    require(
      boundaries.nonEmpty || projected.nonEmpty || flag.nonEmpty || extrema.nonEmpty || staticKeys || clockRank.nonEmpty
    )
    val bounded = root.transformDown {
      case p: Project if (flag.nonEmpty || extrema.nonEmpty) && p.projectList.exists(clockLabel) =>
        p.copy(projectList = p.projectList.map {
          case a: Alias if clockLabel(a) =>
            at(a, today)
              .transform { case _: CurrentTimestamp =>
                Literal(micros, TimestampType)
              }
              .asInstanceOf[NamedExpression]
          case other => other
        })
      case f: Filter if dated(f.condition) => f.copy(condition = at(f.condition, today))
    }
    val frozen =
      if (projected.isEmpty) {
        require(!bounded.exists(_.expressions.exists(instant)))
        bounded
      } else
        bounded.transformAllExpressions { case _: CurrentTimestamp =>
          Literal(micros, TimestampType)
        }
    val grid = CalendarDomain.find(frozen)
    grid.foreach { d =>
      require(boundaries.isEmpty && flag.isEmpty && d.bounds.collect {
        case n if sourceOf(n).isDefined => sourceOf(n).get
      }.toSet == sources.toSet)
    }
    // Reject unsupported key paths at CREATE even if the first batch would
    // change only a subset of the inputs. No data are read for this proof.
    val empty = root.collect {
      case leaf if sourceOf(leaf).nonEmpty =>
        sourceOf(leaf).get -> StreamingDatasetAccess.ofRows(spark, LocalRelation(leaf.output.map(_.newInstance())))
    }.toMap
    require(empty.keySet == sources.toSet)
    val ordinal =
      if (globalRank || clockRank.nonEmpty) {
        val rolling = frozen.exists {
          case w: Window => w.partitionSpec.nonEmpty
          case _         => false
        }
        val projectedRank =
          globalRank && groupProjectionEnabled(spark) && (sources.size == 1 || frozen.exists(n =>
            n.isInstanceOf[Join] || n.isInstanceOf[Union]
          )) &&
            !frozen.exists {
              case j: Join => j.joinType != LeftOuter && !(rolling && j.joinType == Inner)
              case _       => false
            }
        if (
          projectedRank && clockRank.isEmpty && !sourceLocal &&
          !sources.exists(org.openivm.spark.common.LogInputs.logOf(spark, _).isDefined)
        )
          Some(OrdinalSuffix.keyedRank(frozen).get)
        else Some(OrdinalSuffix.analyze(frozen, clockRank, composite = projectedRank).get)
      } else None
    val (keys, rows) = UnionRepairKeys
      .repair(
        spark,
        ordinal.fold(frozen)(_.unnumbered),
        sources,
        sources.toSet,
        Nil,
        empty,
        empty,
        windowSlice = true,
        bindCalendar = Some(identity),
        calendarDomain = grid,
        eligibleKeys = ordinal.map(_.order.toSet).orElse(flag.map(_.stable)).orElse(extrema.map(_.keys)),
        allowTaggedOwners = extrema.nonEmpty,
        filterDistinctImages = filterDistinctImages(frozen, boundaries),
        useCurrentOwner = ordinal.exists(_.clock.isDefined)
      )
      .toOption
      .get
    require(UnionRepairKeys.matches(keys, rows, root.schema))
    require(grid.isEmpty || keys.columns.length == 1)
    require(projected.forall(c => !keys.columns.exists(_.equalsIgnoreCase(c._1))))
    // The label may affect scores and ranking, never partition identity.
    flag.foreach(f => require(keys.columns.forall(f.stable)))
    Keyed(frozen, timeZone, today, boundaries, projected, grid, flag, ordinal, extrema, keys.columns.toSeq)
  }.toOption

  def projectsClock(plan: Plan): Boolean = plan match {
    case p: Keyed => p.projected.nonEmpty
    case _        => false
  }

  def dateLookups(plan: Plan): Boolean = plan match {
    case p: Keyed => p.dateLookups
    case _        => false
  }

  private final case class Keyed(
      frozen: LogicalPlan,
      zone: ZoneId,
      today: Int,
      boundaries: Seq[Boundary],
      projected: Option[(String, Long)],
      grid: Option[CalendarDomain],
      flag: Option[DayFlag],
      ordinal: Option[OrdinalSuffix],
      extrema: Option[ClockComparison.Proof],
      ownerKeys: Seq[String]
  ) extends Plan {
    override val byteExactOrder: Boolean = ordinal.exists(_.order.exists(k => frozen.schema(k).dataType == StringType))
    private val numberedHistory          = orderedRows(frozen) || historyJoin(frozen)
    private val joinedLookup             = joinedGroups(frozen)
    private val groupedLookup            = groupedInterval(frozen) || projectedGroups(frozen)
    private lazy val leftLookup = frozen.exists {
      case j: Join => j.joinType == LeftOuter
      case _       => false
    }
    val reason =
      if (extrema.nonEmpty) "timestamp_boundary_repair"
      else if (ordinal.nonEmpty) "ordinal_suffix_repair"
      else if (grid.nonEmpty) "calendar_grid_repair"
      else if (flag.nonEmpty) "calendar_flag_repair"
      else if (projected.isDefined) "keyed_clock_repair"
      else if (boundaries.nonEmpty) "calendar_keyed_repair"
      else if (numberedHistory) "ordered_partition_repair"
      else if (joinedLookup || groupedLookup) "scoped_group_repair"
      else if (frozen.isInstanceOf[Union]) "union_partition_repair"
      else if (leftLookup) "digest_key_repair"
      else "membership_key_repair"
    private val ranked = frozen.exists(_.isInstanceOf[Window])
    private def groupDelta(sources: Seq[String], sourceOf: LogicalPlan => Option[String]): Option[RankedGroupDelta] =
      ordinal
        .filter(o =>
          o.clock.isEmpty && !o.hasConstant && sources.size == 1 &&
            boundaries.isEmpty && projected.isEmpty && grid.isEmpty && flag.isEmpty && extrema.isEmpty
        )
        .flatMap(o => RankedGroupDelta.analyze(o.unnumbered, o.order, sourceOf))
    lazy val dateLookups: Boolean =
      (boundaries.nonEmpty || flag.nonEmpty) && projected.isEmpty && !ranked &&
        frozen.collect { case j: Join if j.joinType == LeftOuter => j }.size > 1
    private val exactCalendar   = reason == "calendar_keyed_repair" || reason == "calendar_flag_repair"
    override val publishesWhole = projected.isEmpty
    // A changed row of an ordered history makes its repair read and write the whole history.
    override def unknownMs: Long =
      if (exactCalendar) 120000L else if (reason == "ordered_partition_repair") 600000L else 0L
    val refreshType                  = if (ranked) RefreshTypeCode.WindowPartition else RefreshTypeCode.GroupRecompute
    val refreshTypeName              = if (ranked) "WINDOW_PARTITION" else "GROUP_RECOMPUTE"
    private def day(t: Instant): Int = t.atZone(zone).toLocalDate.toEpochDay.toInt
    override def unchanged(previous: Instant): Boolean =
      ordinal.flatMap(_.clock).forall(c => !c.continuous && day(previous) == today) &&
        extrema.isEmpty && projected.isEmpty && !flag.exists(_.perRefresh) &&
        ((boundaries.isEmpty && flag.isEmpty) || day(previous) == today)

    private def overwriteDenseHistory(input: Inputs, keys: DataFrame): Option[Update] = {
      val spark = input.spark
      val meta  = input.meta
      val conf  = spark.sessionState.conf
      val eligible = reason == "ordered_partition_repair" && meta.refreshPolicy == RefreshPolicy.IncrementalStrict &&
        !meta.usesBackingDataTable && !input.pinned.hasLogicalInputs &&
        !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles &&
        conf.parquetOutputTimestampType != SQLConf.ParquetOutputTimestampType.TIMESTAMP_MILLIS &&
        RepairLimit.repeatable(meta, frozen)
      if (!eligible || !(new RepairLimit.Costs(spark, meta)).denseOverwriteCostsLess) return None
      input.calendarFeedTarget
        .filterNot(_.metadata.partitionSchema.exists(_.dataType == StringType))
        .filter { head =>
          val prior = StatementClockProjection.previousRows(spark, meta)
          val (affected, total) = input.profile.timeStep("ordered_history_coverage") {
            val scoped = UnionRepairKeys.restrict(prior, keys)
            val count = ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(scoped.queryExecution.analyzed)) {
              scoped.count()
            }
            (count, prior.count())
          }
          val dense = affected > total / 2
          input.profile.appendStep(
            "ordered_history_cost",
            s"affected_rows=$affected;target_rows=$total;decision=${if (dense) "overwrite" else "repair"}",
            0L
          )
          dense
        }
        .map { head =>
          Update(
            OrderedOverwriteStep,
            () => {
              val rows   = input.pinned.initialRows(spark, frozen)
              val sizing = WriteSizing.loadConf(spark, head.metadata.configuration, rows.queryExecution.optimizedPlan)
              ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(rows.queryExecution.analyzed)) {
                MvCommandHelper.withSessionConf(spark, sizing) {
                  CompactCdfWrite.publishWindowReplacement(rows, meta, head.version, None)
                }
              }
            }
          )
        }
    }

    override def byteExactOwnerProbes: Boolean      = ranked && projected.nonEmpty
    override def beforeImagePlans: Seq[LogicalPlan] = grid.toSeq.map(_.bounds)

    def changes(input: Inputs): Option[Update] = {
      if (input.reconcileOwners) return Some(input.reconcile(this, ownerKeys, projected))
      val spark     = input.spark
      val sources   = input.meta.sourceTables
      val sourceOf  = WindowRefreshSources.resolve(spark, sources).get
      val snapshots = scala.collection.mutable.Map.empty[(String, Seq[ExprId]), LogicalPlan]
      // Owner discovery and payload repair read the same lookup snapshots.
      // Bound the key probe separately so payload joins keep their parallelism.
      // Digest-key lookups also read their dimensions both to find affected owners and to rebuild them.
      // Keep the existing size, table identity and version checks of the pinned scan.
      val digestLookups =
        !ranked && projected.isEmpty && boundaries.isEmpty && !frozen.isInstanceOf[Union] && leftLookup
      val localLookup =
        spark.sparkContext.isLocal && (flag.nonEmpty || ordinal.nonEmpty || groupedLookup || joinedLookup || dateLookups ||
          digestLookups || (ranked && frozen.isInstanceOf[Union]))
      val reuseLookups =
        (spark.sparkContext.isLocal && (numberedHistory || ordinal.exists(_.clock.isEmpty))) || frozen.exists {
          case j: Join => j.joinType.isInstanceOf[ExistenceJoin] || localLookup
          case _       => false
        }
      input.pinned.bind(
        spark,
        frozen,
        (rows, s) => {
          val scan =
            if (reuseLookups)
              LockedDeltaScan.pinned(StreamingDatasetAccess.ofRows(spark, rows), s.version).queryExecution.analyzed
            else rows
          snapshots.update((s.name, rows.output.map(_.exprId)), scan)
        }
      )
      def bind(plan: LogicalPlan): LogicalPlan = sourceOf(plan) match {
        case Some(name) => snapshots((name, plan.output.map(_.exprId)))
        case None       => plan.mapChildren(bind)
      }
      val current = snapshots.iterator.map { case ((name, _), p) =>
        name -> StreamingDatasetAccess.ofRows(spark, p)
      }.toMap
      val previous = day(input.previous)
      // An input read as an empty relation, kept or with every image cancelled, changed no row the view reads.
      // Counted as changed, it would key the repair on the columns it shares with the other inputs: every day of a
      // fact key that changed on one day.
      def emptyRelation(rows: DataFrame): Boolean = rows.queryExecution.analyzed match {
        case relation: LocalRelation => relation.data.isEmpty
        case _                       => false
      }
      // A certificate covers only the source clocks. A day boundary or
      // any data change must still take the partition repair path below.
      val forwarded =
        if (
          !input.pinned.hasLogicalInputs && flag.nonEmpty && previous == today && projected.nonEmpty && input.batches.nonEmpty
        )
          ForwardedClock.onPinned(input, frozen)
        else None
      // Checking the marker above verifies each changed source's exact one-commit range.
      // Reading and cancelling images for that same range would shuffle the whole clock update.
      val signed  = if (forwarded.isDefined) Nil else input.batches.map(b => b.baseTable -> input.read(b))
      val changed = signed.filterNot { case (_, rows) => emptyRelation(rows) }
      val cdf = (if (changed.isEmpty) signed else changed).map { case (name, rows) =>
        name -> rows.drop("_change_type")
      }
      // A deleted or moved row is already covered by its old CDF image.
      // For retained rows, compare membership at the two instants on the
      // pinned end snapshot. Both false and unknown exclude a row.
      val clock =
        if (previous == today) Nil
        else
          boundaries.map { b =>
            def included(d: Int) = Coalesce(Seq(at(b.condition, d), Literal(false)))
            val rows             = snapshots((b.source, b.columns.map(_.exprId)))
            val crossing         = Filter(Not(EqualTo(included(previous), included(today))), rows)
            b.source -> StreamingDatasetAccess.ofRows(spark, crossing)
          }
      val dayChange = flag.filter(f => f.perRefresh || previous != today)
      val events = extrema.toSeq.flatMap { proof =>
        val thenMicros = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(input.previous)
        proof.crossings.groupBy(e => (e.source, e.columns.map(_.exprId))).toSeq.map { case (token, locations) =>
          val crossed = locations
            .map { b =>
              def value(t: Long) = b.condition.transformDown { case _: CurrentTimestamp => Literal(t, TimestampType) }
              Not(EqualNullSafe(value(thenMicros), value(proof.micros))): Expression
            }
            .reduceLeft(Or)
          token._1 -> StreamingDatasetAccess.ofRows(spark, Filter(crossed, snapshots(token)))
        }
      }
      val updates =
        (cdf ++ clock ++ events).groupBy(_._1).map { case (n, parts) => n -> parts.map(_._2).reduce(_ unionByName _) }
      // A grouped UNION may change only on its literal-key arm. Preserve
      // the CREATE proof using empty feeds for the other arms, as on a date tick.
      val groupedUnion = groupedLookup && frozen.isInstanceOf[Union] && updates.nonEmpty
      val feeds =
        if (dayChange.isEmpty && extrema.isEmpty && !groupedUnion) updates
        else
          current.map { case (name, rows) =>
            name -> updates.getOrElse(
              name,
              StreamingDatasetAccess.ofRows(
                spark,
                LocalRelation(rows.queryExecution.analyzed.output.map(_.newInstance()))
              )
            )
          }
      if (forwarded.isEmpty && feeds.isEmpty && ordinal.nonEmpty) return ordinal.flatMap(_.tick(input))
      if (feeds.isEmpty || forwarded.nonEmpty) return projected.map { case (column, micros) =>
        Update(
          if (forwarded.isDefined) "clock_column_forward" else "clock_column_advance",
          () => {
            // Every row gets the same new timestamp. Reuse the pinned values
            // and let Delta report removed and added files through CDF instead
            // of producing separate UPDATE images for every row.
            val old = forwarded.getOrElse(StatementClockProjection.previousRows(spark, input.meta))
            val rows = LockedDeltaScan
              .wholeTarget(old, input.meta.lastVersion)
              .withColumn(column, org.apache.spark.sql.functions.expr(s"timestamp_micros($micros)"))
            CompactCdfWrite.publishClock(rows, input.meta)
          },
          // A propagated input stamp can change another output column.
          uniformClock = if (forwarded.isDefined) None else Some(ForwardedClock.Stamp(column, Some(micros)))
        )
      }
      for {
        pair <- UnionRepairKeys
          .repair(
            spark,
            ordinal.fold(frozen)(_.unnumbered),
            sources,
            feeds.keySet,
            Nil,
            current,
            feeds,
            windowSlice = true,
            bindCalendar = Some(bind),
            calendarDomain = grid,
            eligibleKeys = ordinal.map(_.order.toSet).orElse(flag.map(_.stable)).orElse(extrema.map(_.keys)),
            allowTaggedOwners = extrema.nonEmpty,
            filterDistinctImages = filterDistinctImages(frozen, boundaries),
            useCurrentOwner = ordinal.exists(_.clock.isDefined),
            priorOwner = if (previous == today && spark.sparkContext.isLocal) {
              val old = StatementClockProjection.previousRows(spark, input.meta)
              Some(LockedDeltaScan.pinned(old, input.meta.lastVersion).queryExecution.analyzed)
            } else None
          )
          .toOption
        (changes, rows) = pair
        keys = dayChange match {
          case None => grid.fold(changes)(_.affected(input, bind, changes))
          case Some(f) =>
            require(changes.columns.forall(f.stable))
            changes.unionByName(f.affected(input, frozen, changes)).distinct()
        }
        if UnionRepairKeys.matches(keys, rows, frozen.schema)
        if projected.forall(c => !keys.columns.exists(_.equalsIgnoreCase(c._1)))
        // A lookup change can match many rows in each UNION arm. Collapse
        // repeated keys before applying the driver's row budget. Direct
        // images still take the cheaper bounded scan.
        expanded = frozen.isInstanceOf[Union] && keys.queryExecution.analyzed.exists {
          case j: Join => j.joinType == LeftSemi
          case _       => false
        }
        packed = if (expanded && ranked && ordinal.isEmpty) CompactCdfWrite.forUnionLookupKeys(keys) else None
      } yield overwriteDenseHistory(input, keys).getOrElse(
        Update(
          if (packed.isDefined) "union_compact_lookups" else reason,
          () =>
            WindowRepairPlanning.scoped(spark, ranked) {
              ordinal.fold {
                val probe = packed.getOrElse {
                  if (reuseLookups && keys.queryExecution.analyzed.exists(_.isInstanceOf[Join]))
                    CompactCdfWrite.forLookupKeys(keys).getOrElse(keys)
                  else keys
                }
                input.replaceKeys(
                  probe,
                  _ => rows,
                  projected,
                  keepDistinct = grid.isDefined || expanded,
                  exactCalendar = exactCalendar
                ) { staged =>
                  UnionRepairKeys.restrict(rows, staged)
                }
              } { o =>
                val moved = groupDelta(sources, sourceOf).exists {
                  _.write(input, signed.map(_._2).reduce(_ unionByName _), sourceOf, bind)(o.write(input, _, _))
                }
                if (!moved) o.write(input, keys, rows)
              }
            }
        )
      )
    }
  }
}
