package org.openivm.spark.commands

import com.fasterxml.jackson.databind.node.ArrayNode
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  BoolAnd,
  BoolOr,
  Complete,
  Count,
  CountIf,
  Max,
  MaxBy,
  MaxMinBy,
  Min,
  MinBy,
  Sum
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Expand,
  Filter,
  Generate,
  Join,
  LocalRelation,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.catalyst.util.toPrettySQL
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile}
import org.apache.spark.sql.expressions.{Window => Over}
import org.apache.spark.sql.functions.{coalesce, col, greatest, least, lit, max, min, row_number, sum, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  ArrayType,
  ByteType,
  DataType,
  IntegerType,
  LongType,
  MapType,
  ShortType,
  StructField,
  StructType
}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.{
  CdfChangeAvailability,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  FeatureGate,
  LakehouseRoots,
  MvMetadata,
  MvProjectionSource,
  SourceColumns,
  StatementSnapshots
}

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

/** Keeps an input that a CLOCK_WINDOW_RECOMPUTE view reads whole only to aggregate it as state next to the view.
  *
  * A summary is a clock-free aggregate of MIN, MAX, COUNT and integral SUM, grouped or global, over projections and
  * filters of one read of a lookup, a probe or a windowed view. COUNT_IF, BOOL_OR and BOOL_AND count as the COUNT, MAX
  * and MIN Spark runs them as ([[normalized]]), a COUNT(DISTINCT) once split as Spark splits it, and an output that is
  * an expression of the keys and aggregates once computed above them ([[split]]). GROUPING SETS, ROLLUP and CUBE
  * expand each row into one row per grouping set, which the summary groups by the set's ID too. A summary may also read
  * several such reads through the branches of a UNION ALL, of one input or several, as one state, and through one
  * filter on each path that compares the rows with the clock, such as `start < CURRENT_TIMESTAMP()` ([[flips]]), whose
  * state also records the instant it holds at. Under [[withRankedAggregates]] it may also be a MAX_BY or MIN_BY. Its
  * state at an input version holds that aggregate over
  * the rows the view reads from the input at that version, so it is a pure function of the version, the definition and
  * the view's target table. A refresh takes the state at the version it pins: the generation written for that version,
  * or the newest earlier one with the input's accepted changes since then applied, or a rebuild from the pinned read when
  * there is no such generation, a commit replaces the table, or a delete removes an extremum no inserted row restores.
  * The recompute then reads the state instead of the input. [[SlicedReads]] keeps an aggregate's groups one slice at a
  * time, and [[RankedReads]] keeps the first rows of a read the view only ranks to keep each partition's first row.
  */
private[commands] object MaintainedReads extends Logging {

  /** How a view replays an input's changes: its change-feed mode, whether it skips change commits, the columns it
    * reads, and whether OpenIVM maintains the input. Only a replay asks the last, so only a replay looks it up.
    */
  final class Policy(val mode: String, val skip: Boolean, val read: Option[Set[String]], isManaged: () => Boolean) {
    lazy val managed: Boolean = isManaged()
  }

  /** A summarized read of `input`: `node` is the aggregate whose output the state replaces, or the window of a `ranked`
    * read, and `leaf` the read of the input below it. A sliced summary also reads the other inputs of its `slice`, and
    * the summary of a UNION ALL the read of each of its branches (`union`), the first of which are `input` and `leaf`.
    * A `clocked` summary reads its branches, or its one read, through a filter that compares the rows with the clock.
    */
  final case class Summary(
      input: String,
      node: LogicalPlan,
      leaf: LogicalPlan,
      keys: Seq[String],
      slice: Option[SlicedReads.Slice] = None,
      ranked: Option[RankedReads.Ranked] = None,
      union: Seq[(String, LogicalPlan)] = Nil,
      clocked: Boolean = false
  ) {
    private val output = node.output.map(_.exprId)

    def matches(plan: LogicalPlan): Boolean = (plan, node) match {
      case (a: Aggregate, _: Aggregate) => a.output.map(_.exprId) == output
      case (w: Window, _: Window)       => w.output.map(_.exprId) == output
      case _                            => false
    }

    def shape: String =
      if (ranked.isDefined) "ranked"
      else if (slice.isDefined) "sliced"
      else if (clocked) "clocked"
      else if (union.nonEmpty) "union"
      else "aggregate"

    def inputs: Seq[String] =
      slice.fold(if (union.isEmpty) Seq(input) else union.map(_._1).distinct)(_.reads.map(_.input).distinct)

    def leaves: Seq[LogicalPlan] = slice.fold(if (union.isEmpty) Seq(leaf) else union.map(_._2))(_.reads.map(_.leaf))
  }

  /** What a view keeps as state: its summaries, the reads they cover, and the inputs whose every whole read they cover.
    * `summarized` holds every read that some summary covers, kept or not: a read outside it is one no summary takes.
    */
  final case class Detection(
      summaries: Seq[Summary],
      covered: java.util.Set[LogicalPlan],
      inputs: Set[String],
      summarized: java.util.Set[LogicalPlan]
  )

  object Detection {
    val Empty: Detection = Detection(Nil, identities(Nil), Set.empty, identities(Nil))
  }

  /** Where an output of a summarized aggregate comes from in its state: a grouping key or an aggregate value. */
  private sealed trait Slot
  private final case class Key(index: Int)   extends Slot
  private final case class Value(index: Int) extends Slot

  /** The refresh profile step, and the refresh evidence entry, that records how a refresh brought one summary's state
    * to the version it pinned: `reused`, `updated` from the generation of an earlier version, `rebuilt` from the input
    * for a typed `reason`, or `unavailable` when the refresh read the input whole instead.
    */
  val Step = "maintained_read"

  private[commands] final case class Outcome(
      input: String,
      outcome: String,
      reason: Option[String],
      version: Long,
      from: Option[Long],
      details: Seq[(String, Long)] = Nil,
      shape: Option[String] = None
  ) {
    def json: String = {
      val node = mapper.createObjectNode().put("input", input).put("outcome", outcome).put("version", version)
      reason.fold(node.putNull("reason"))(node.put("reason", _))
      from.fold(node.putNull("from_version"))(node.put("from_version", _))
      shape.foreach(node.put("shape", _))
      details.foreach { case (key, value) => node.put(key, value) }
      mapper.writeValueAsString(node)
    }
  }

  private val mapper     = new com.fasterxml.jackson.databind.ObjectMapper()
  private val ChangeType = "_change_type"
  private val Rows       = "_ivm_rows"

  private[commands] def clocked(e: Expression): Boolean =
    e.exists(MvDeterminism.isTimeDependent) || e.exists {
      case _: CurrentTimestamp | _: Now | _: CurrentDate | _: LocalTimestamp => true
      case _                                                                 => false
    }

  private[commands] def plain(e: Expression): Boolean =
    e.deterministic && !SubqueryExpression.hasSubquery(e) && !clocked(e)

  /** `plan` with each COUNT_IF, BOOL_OR (ANY, SOME) and BOOL_AND (EVERY) as the COUNT of `NULLIF(p, false)`, the MAX
    * and the MIN Spark's optimizer runs it as, so a summary keeps it as state like the aggregates it reads.
    */
  private[commands] def normalized(plan: LogicalPlan): LogicalPlan =
    if (older.get) plan
    else
      plan.transformDownWithSubqueries { case node =>
        node.transformExpressions { case ae: AggregateExpression =>
          replacement(ae.aggregateFunction).fold(ae)(f => ae.copy(aggregateFunction = f))
        }
      }

  private val older = new ThreadLocal[java.lang.Boolean] {
    override def initialValue(): java.lang.Boolean = java.lang.Boolean.FALSE
  }

  /** Runs `body` detecting maintained reads as an engine without [[normalized]] did, which kept no COUNT_IF, BOOL_OR or
    * BOOL_AND as state, so tests can cover the state such an engine wrote.
    */
  private[commands] def asOlderEngine[T](body: => T): T = {
    older.set(java.lang.Boolean.TRUE)
    try body
    finally older.set(java.lang.Boolean.FALSE)
  }

  private val ranking = new ThreadLocal[java.lang.Boolean] {
    override def initialValue(): java.lang.Boolean = java.lang.Boolean.FALSE
  }

  /** Runs `body` keeping MAX_BY and MIN_BY as state too, with the extremum of each one's ordering beside its value. Only
    * a caller that admits views CREATE found tie-free may: an ordering two rows share then orders values alike, so the
    * merge may keep either one, as [[AppendState]] does (#522).
    */
  private[commands] def withRankedAggregates[T](body: => T): T = {
    val previous = ranking.get
    ranking.set(java.lang.Boolean.TRUE)
    try body
    finally ranking.set(previous)
  }

  private def replacement(f: AggregateFunction): Option[AggregateFunction] =
    (f match {
      case c: CountIf => Some(c.replacement)
      case o: BoolOr  => Some(o.replacement)
      case a: BoolAnd => Some(a.replacement)
      case _          => None
    }).collect { case replaced: AggregateFunction => replaced }

  private def supported(ae: AggregateExpression): Boolean =
    ae.mode == Complete && !ae.isDistinct && ae.filter.isEmpty && (ae.aggregateFunction match {
      case m: Max   => plain(m.child)
      case m: Min   => plain(m.child)
      case c: Count => c.children.size == 1 && plain(c.children.head)
      case s: Sum =>
        plain(s.child) && s.dataType == LongType && (s.child.dataType match {
          case ByteType | ShortType | IntegerType | LongType => true
          case _                                             => false
        })
      // The merge reads each tag's value as its maximum, so the value must be orderable, and the state must store it.
      case m: MaxMinBy =>
        ranking.get && plain(m.valueExpr) && plain(m.orderingExpr) && RowOrdering.isOrderable(m.valueExpr.dataType) &&
        storable(m.valueExpr.dataType)
      case _ => false
    })

  private def argument(f: AggregateFunction): Expression = f match {
    case m: Max      => m.child
    case m: Min      => m.child
    case s: Sum      => s.child
    case c: Count    => c.children.head
    case m: MaxMinBy => m.orderingExpr
    case other       => throw new IllegalArgumentException(s"Unsupported maintained aggregate ${other.prettyName}")
  }

  // The extremum of a MAX_BY's or MIN_BY's ordering, which its state keeps beside its value.
  private def ordering(f: AggregateFunction): Option[AggregateFunction] = f match {
    case m: MaxBy => Some(Max(m.orderingExpr))
    case m: MinBy => Some(Min(m.orderingExpr))
    case _        => None
  }

  // Delta stores no struct that repeats a field name in any case, as an ordering such as STRUCT(rank, *) can.
  private def storable(t: DataType): Boolean = t match {
    case s: StructType =>
      s.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).distinct.length == s.fields.length &&
      s.fields.forall(f => storable(f.dataType))
    case a: ArrayType => storable(a.elementType)
    case m: MapType   => storable(m.keyType) && storable(m.valueType)
    case _            => true
  }

  // `t` with each struct field named by its position, which Delta stores. Spark orders structs field by field, so an
  // ordering keeps its order under these names.
  private def positional(t: DataType): DataType = t match {
    case s: StructType =>
      StructType(s.fields.zipWithIndex.map { case (f, i) => StructField(s"_$i", positional(f.dataType), f.nullable) })
    case a: ArrayType => a.copy(elementType = positional(a.elementType))
    case other        => other
  }

  /** Where each output of `a` comes from in its state, and its aggregate values, when every output is a grouping key or
    * a supported aggregate.
    */
  private def slots(a: Aggregate): Option[(Seq[Slot], Seq[AggregateExpression])] = {
    val values = mutable.ArrayBuffer.empty[AggregateExpression]
    def key(e: Expression): Option[Slot] = a.groupingExpressions.indexWhere(_.semanticEquals(e)) match {
      case -1 => None
      case j  => Some(Key(j))
    }
    val mapped = a.aggregateExpressions.map {
      case Alias(ae: AggregateExpression, _) if supported(ae) =>
        values += ae
        Some(Value(values.size - 1))
      case Alias(child, _) => key(child)
      case other           => key(other)
    }
    if (mapped.forall(_.isDefined) && a.groupingExpressions.forall(plain)) Some(mapped.flatten -> values.toSeq)
    else None
  }

  /** The whole read that `plan` passes on row by row, through projections and filters of plain expressions and the
    * Expand of GROUPING SETS, ROLLUP, CUBE or a COUNT(DISTINCT) split, which turns each row into rows of plain
    * expressions of it.
    */
  private def chain(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      whole: java.util.Set[LogicalPlan]
  ): Option[(String, LogicalPlan)] =
    branches(plan, sourceOf, whole.contains).collect { case Seq(read) => read }

  /** The reads that `plan` passes on row by row as [[chain]] walks it, also through each branch of a UNION ALL, when
    * every read it reaches is one that `accepts`. With `clocks`, each path may also pass one filter that [[flips]].
    */
  private def branches(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      accepts: LogicalPlan => Boolean,
      clocks: Boolean = false
  ): Option[Seq[(String, LogicalPlan)]] = {
    def walk(plan: LogicalPlan, passed: Boolean): Option[Seq[(String, LogicalPlan)]] =
      sourceOf(plan) match {
        case Some(input) => if (accepts(plan)) Some(Seq(input -> plan)) else None
        case None =>
          plan match {
            case p: Project if p.projectList.forall(plain)            => walk(p.child, passed)
            case f: Filter if plain(f.condition)                      => walk(f.child, passed)
            case f: Filter if clocks && !passed && flips(f.condition) => walk(f.child, passed = true)
            case s: SubqueryAlias                                     => walk(s.child, passed)
            case v: View                                              => walk(v.child, passed)
            case e: Expand if expands(e)                              => walk(e.child, passed)
            case u: Union if !u.byName && !u.allowMissingCol =>
              val reads = u.children.map(walk(_, passed))
              if (reads.forall(_.isDefined)) Some(reads.flatMap(_.get)) else None
            case _ => None
          }
      }
    walk(plan, passed = false)
  }

  /** Whether `condition` reads the clock only where a conjunct compares a plain value of the row with a value of the
    * clock alone, such as `start < CURRENT_TIMESTAMP()`. The rows such a filter admits at one instant and not at
    * another are then the rows whose compared value lies between the clock's values at the two, a range of that value.
    */
  private def flips(condition: Expression): Boolean = {
    def term(e: Expression): Boolean = e.foldable && clocked(e)
    def row(e: Expression): Boolean  = plain(e) && !e.foldable
    val all                          = conjuncts(condition)
    all.exists(c => !plain(c)) && all.forall {
      case c if plain(c) => true
      case c @ (_: LessThan | _: LessThanOrEqual | _: GreaterThan | _: GreaterThanOrEqual | _: EqualTo) =>
        val b = c.asInstanceOf[BinaryComparison]
        (row(b.left) && term(b.right)) || (term(b.left) && row(b.right))
      case _ => false
    }
  }

  private def expands(e: Expand): Boolean = e.projections.forall(_.forall(plain))

  private[commands] def identities(plans: Seq[LogicalPlan]): java.util.Set[LogicalPlan] = {
    val set = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean])
    plans.foreach(set.add)
    set
  }

  private def render(e: Expression): String =
    Try(e.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql).getOrElse(e.toString)

  /** The summaries in `plan` of the inputs whose every whole read, among `whole`, a summary covers, with the reads among
    * `whole` and `keyed` that those summaries cover. A summary may also cover a read that keys restrict.
    */
  def detect(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      whole: Seq[(String, LogicalPlan)],
      keyed: Seq[(String, LogicalPlan)]
  ): Detection =
    if (whole.isEmpty && keyed.isEmpty) Detection.Empty
    else {
      val candidates = identities((whole ++ keyed).map(_._2))
      val found      = mutable.ArrayBuffer.empty[Summary]
      def visit(p: LogicalPlan): Unit = {
        val summary = p match {
          case a: Aggregate =>
            slots(a)
              .flatMap(_ => chain(a.child, sourceOf, candidates))
              .map { case (input, leaf) => Summary(input, a, leaf, a.groupingExpressions.map(render)) }
              .orElse(SlicedReads.detect(a, sourceOf, candidates).map { slice =>
                val first = slice.reads.find(r => candidates.contains(r.leaf)).get
                Summary(first.input, a, first.leaf, a.groupingExpressions.map(render), Some(slice))
              })
              .orElse(
                slots(a)
                  .flatMap(_ => branches(a.child, sourceOf, candidates.contains))
                  .filter(_.size > 1)
                  .map { reads =>
                    Summary(reads.head._1, a, reads.head._2, a.groupingExpressions.map(render), union = reads)
                  }
              )
              .orElse(
                slots(a)
                  .filter(_ => a.child.exists { case f: Filter => !plain(f.condition); case _ => false })
                  .flatMap(_ => branches(a.child, sourceOf, candidates.contains, clocks = true))
                  .map { reads =>
                    val keys = a.groupingExpressions.map(render)
                    Summary(reads.head._1, a, reads.head._2, keys, union = reads, clocked = true)
                  }
              )
          case f: Filter =>
            RankedReads
              .detect(f, sourceOf, candidates)
              .map(r => Summary(r.input, r.window, r.leaf, r.keys.map(render), ranked = Some(r)))
          case _ => None
        }
        def below(): Unit = {
          p.children.foreach(visit)
          p.expressions.foreach(_.foreach {
            case s: SubqueryExpression => visit(s.plan)
            case _                     => ()
          })
        }
        summary match {
          case Some(s) =>
            found += s
            // The other sides of a ranked read's joins may hold summaries of their own.
            if (s.ranked.isDefined) below()
          case None => below()
        }
      }
      visit(plan)
      // The candidate reads each summary covers. A sliced summary also reads bounded inputs, which stay bounds.
      def reads(s: Summary): Seq[(String, LogicalPlan)] =
        s.slice.fold(if (s.union.isEmpty) Seq(s.input -> s.leaf) else s.union)(_.reads.collect {
          case r if candidates.contains(r.leaf) => r.input -> r.leaf
        })
      val covered = identities(found.flatMap(reads).map(_._2).toSeq)
      def whollyCovered(input: String): Boolean = whole.forall { case (read, leaf) =>
        read != input || covered.contains(leaf)
      }
      val kept = found.filter(s => reads(s).forall { case (input, _) => whollyCovered(input) })
      // Inlining a CTE read twice copies its aggregate, output IDs and all; one state serves every copy.
      val distinct = mutable.LinkedHashMap.empty[Seq[ExprId], Summary]
      kept.foreach(s => distinct.getOrElseUpdate(s.node.output.map(_.exprId), s))
      val keptReads = kept.flatMap(reads).toVector
      Detection(distinct.values.toVector, identities(keptReads.map(_._2)), keptReads.map(_._1).toSet, covered)
    }

  /** A COUNT(DISTINCT) the split keeps as state: no FILTER, and arguments that are plain and not constant. */
  private def separable(ae: AggregateExpression): Boolean =
    ae.isDistinct && ae.mode == Complete && ae.filter.isEmpty && (ae.aggregateFunction match {
      case c: Count => c.children.nonEmpty && c.children.forall(e => !e.foldable && plain(e))
      case _        => false
    })

  /** `plan` with each aggregate over a whole read among `candidates` that no summary takes (`summarized`) split into an
    * aggregate a summary keeps as state and what a refresh computes from that state: as Spark's optimizer splits
    * distinct aggregates when it has a COUNT(DISTINCT) ([[distinctSplit]]), or into its keys and aggregates under a
    * projection when an output is an expression of them ([[lifted]]).
    */
  def split(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan],
      summarized: java.util.Set[LogicalPlan]
  ): LogicalPlan =
    plan.transformDownWithSubqueries {
      case a: Aggregate if branches(a.child, sourceOf, candidates.contains, clocks = true).exists(_.exists {
            case (_, read) =>
              !summarized.contains(read)
          }) =>
        distinctSplit(a).orElse(lifted(a)).getOrElse(a)
    }

  private def unique[E <: Expression](es: Seq[E]): Vector[E] =
    es.foldLeft(Vector.empty[E])((seen, e) => if (seen.exists(_.semanticEquals(e))) seen else seen :+ e)

  private def at(es: Seq[Expression], e: Expression): Int = es.indexWhere(_.semanticEquals(e))

  private def named(e: Expression): String = e match {
    case n: NamedExpression => n.name
    case other              => Try(toPrettySQL(other)).getOrElse("key")
  }

  /** `a`, whose keys are plain and whose aggregates are supported or a COUNT(DISTINCT) the split keeps, split as
    * Spark's optimizer splits distinct aggregates: an Expand of each row into one row per argument set of its
    * COUNT(DISTINCT)s and one for its other aggregates, the aggregate of those rows by its keys, those arguments and the
    * set, which a summary keeps as state, and the aggregate of that by its keys, which a refresh computes from the
    * state. A delete that removes the last row of a value removes the value's group, so each count stays exact.
    */
  private def distinctSplit(a: Aggregate): Option[Aggregate] = {
    val aggregates = a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    def nulled(e: Expression): Expression = Literal.create(null, e.dataType)
    val keyed = a.groupingExpressions.forall(plain) && a.aggregateExpressions.forall {
      case attribute: Attribute => at(a.groupingExpressions, attribute) >= 0
      case _                    => true
    }
    if (!keyed || !aggregates.exists(_.isDistinct) || !aggregates.forall(ae => supported(ae) || separable(ae))) None
    else {
      val sets      = unique(aggregates.filter(_.isDistinct)).map(ae => ExpressionSet(ae.aggregateFunction.children))
      val distinct  = sets.distinct
      val arguments = unique(distinct.flatMap(_.toSeq))
      val regular   = unique(aggregates.filterNot(_.isDistinct))
      val inputs    = unique(regular.flatMap(_.aggregateFunction.children))
      val keys      = a.groupingExpressions.map(k => AttributeReference(named(k), k.dataType, k.nullable)())
      val values    = arguments.map(e => AttributeReference(named(e), e.dataType, nullable = true)())
      val set       = AttributeReference("distinct_set", IntegerType, nullable = false)()
      val fed = inputs.zipWithIndex.map { case (e, i) =>
        AttributeReference(s"input_$i", e.dataType, nullable = true)()
      }
      // Set 0 carries the arguments of the other aggregates; set i the arguments of the i-th COUNT(DISTINCT) set.
      val projections =
        (if (regular.isEmpty) Nil
         else Seq(a.groupingExpressions ++ arguments.map(nulled) ++ Seq(Literal(0)) ++ inputs)) ++
          distinct.zipWithIndex.map { case (args, i) =>
            a.groupingExpressions ++ arguments.map(e => if (args.contains(e)) e else nulled(e)) ++ Seq(
              Literal(i + 1)
            ) ++
              inputs.map(nulled)
          }
      val expand = Expand(projections, keys ++ values ++ Seq(set) ++ fed, a.child)
      val partials = regular.zipWithIndex.map { case (ae, i) =>
        val f = ae.aggregateFunction.withNewChildren(ae.aggregateFunction.children.map(c => fed(at(inputs, c))))
        Alias(
          ae.copy(aggregateFunction = f.asInstanceOf[AggregateFunction], resultId = NamedExpression.newExprId),
          s"partial_$i"
        )()
      }
      val grouping = keys ++ values :+ set
      val first    = Aggregate(grouping, grouping ++ partials, expand)
      // The other aggregates come from the one row of set 0 of each key; a COUNT(DISTINCT) counts the rows of its set.
      def finished(ae: AggregateExpression): Expression =
        if (ae.isDistinct) {
          val id = Literal(distinct.indexOf(ExpressionSet(ae.aggregateFunction.children)) + 1)
          val f = ae.aggregateFunction.withNewChildren(ae.aggregateFunction.children.map { c =>
            If(EqualTo(set, id), values(at(arguments, c)), nulled(c))
          })
          ae.copy(
            aggregateFunction = f.asInstanceOf[AggregateFunction],
            isDistinct = false,
            resultId = NamedExpression.newExprId
          )
        } else {
          val partial = partials(at(regular, ae)).toAttribute
          val picked  = Max(If(EqualTo(set, Literal(0)), partial, nulled(partial))).toAggregateExpression()
          ae.aggregateFunction.defaultResult.fold[Expression](picked)(d => Coalesce(Seq(picked, d)))
        }
      val held = mutable.Map.empty[ExprId, Expression]
      val outputs = a.aggregateExpressions.map {
        case attribute: Attribute =>
          Alias(keys(at(a.groupingExpressions, attribute)), attribute.name)(
            exprId = attribute.exprId,
            qualifier = attribute.qualifier
          )
        case output =>
          output
            .transformDown { case ae: AggregateExpression =>
              val placeholder = AttributeReference("aggregate", ae.dataType, ae.nullable)()
              held(placeholder.exprId) = finished(ae)
              placeholder
            }
            .transformDown {
              case e if !e.isInstanceOf[Attribute] && at(a.groupingExpressions, e) >= 0 =>
                keys(at(a.groupingExpressions, e))
            }
            .transformDown {
              case e: Attribute if at(a.groupingExpressions, e) >= 0 => keys(at(a.groupingExpressions, e))
              case p: AttributeReference if held.contains(p.exprId)  => held(p.exprId)
            }
            .asInstanceOf[NamedExpression]
      }
      Some(Aggregate(keys, outputs, first))
    }
  }

  /** `a` as the aggregate of its keys and aggregates alone, which a summary keeps as state, under a projection that
    * computes each output from them, when its keys are plain, its aggregates supported, and an output is an expression
    * of them that no slot holds, such as `COUNT(*) > 1`, `COALESCE(SUM(n), 0)` or `UPPER(key)`. Each output keeps its
    * ID, so the operators above it read it as before. An output may read the clock: a refresh computes the projection
    * at the instant it freezes, as it computes the rest of the view.
    */
  private def lifted(a: Aggregate): Option[LogicalPlan] = {
    val aggregates = a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    val computable = a.aggregateExpressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
    if (slots(a).isDefined || !computable || !a.groupingExpressions.forall(plain) || !aggregates.forall(supported))
      None
    else {
      val values                        = unique(aggregates)
      val keys                          = a.groupingExpressions.map(k => Alias(k, named(k))())
      val held                          = values.map(ae => Alias(ae, named(ae))())
      def key(e: Expression): Attribute = keys(at(a.groupingExpressions, e)).toAttribute
      val outputs = a.aggregateExpressions.map {
        case attribute: Attribute if at(a.groupingExpressions, attribute) >= 0 =>
          Alias(key(attribute), attribute.name)(exprId = attribute.exprId, qualifier = attribute.qualifier)
        case output =>
          output
            .transformDown {
              case ae: AggregateExpression                => held(at(values, ae)).toAttribute
              case e if at(a.groupingExpressions, e) >= 0 => key(e)
            }
            .asInstanceOf[NamedExpression]
      }
      val inner = Aggregate(a.groupingExpressions, keys ++ held, a.child)
      if (outputs.forall(_.references.subsetOf(inner.outputSet))) Some(Project(outputs, inner)) else None
    }
  }

  /** Why no summary keeps `input` as state, from the first of its whole `reads` that no summary takes: what reads it
    * before, or instead of, an aggregate a refresh can update from the input's changes.
    */
  def blocker(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      input: String,
      reads: Seq[LogicalPlan],
      summarized: java.util.Set[LogicalPlan]
  ): Option[String] =
    reads.iterator
      .filterNot(summarized.contains)
      .map(read => above(plan, read).flatMap(why(_, sourceOf, input)))
      .collectFirst { case Some(reason) => reason }

  /** A node above a read: an operator, or the subquery expression whose plan holds the read. */
  private sealed trait Above
  private final case class Parent(node: LogicalPlan)            extends Above
  private final case class Nested(subquery: SubqueryExpression) extends Above

  /** The nodes above `read` in `plan`, nearest first, through subqueries. */
  private def above(plan: LogicalPlan, read: LogicalPlan): Option[List[Above]] =
    if (plan eq read) Some(Nil)
    else
      plan.children.iterator
        .map(child => above(child, read).map(_ :+ Parent(plan)))
        .collectFirst { case Some(path) => path }
        .orElse(
          plan.expressions.iterator
            .flatMap(_.collect { case s: SubqueryExpression => s })
            .map(s => above(s.plan, read).map(_ ++ List(Nested(s), Parent(plan))))
            .collectFirst { case Some(path) => path }
        )

  // The first operator above a read that a summary does not read through, as `branches` walks it, and why. A UNION ALL
  // whose every branch it walks is no reason itself: another read of it is, when nothing above is.
  private def why(path: List[Above], sourceOf: LogicalPlan => Option[String], input: String): Option[String] = {
    // One filter on the path may compare the rows with the clock, as `branches` lets one.
    var readsClock = false
    val (passed, rest) = path.span {
      case Parent(p: Project)                      => p.projectList.forall(plain)
      case Parent(f: Filter) if plain(f.condition) => true
      case Parent(f: Filter) if !readsClock && flips(f.condition) =>
        readsClock = true
        true
      case Parent(_: SubqueryAlias)        => true
      case Parent(_: View)                 => true
      case Parent(e: Expand) if expands(e) => true
      case Parent(u: Union)                => branches(u, sourceOf, _ => true).isDefined
      case _                               => false
    }
    val reason = rest match {
      case Nil                   => Some("the view returns its rows rather than aggregating them")
      case Nested(subquery) :: _ => Some(s"${subqueryKind(subquery)} subquery reads it")
      case Parent(node) :: _ =>
        node match {
          case p: Project =>
            p.projectList.find(e => !plain(e)).map(e => s"the expression ${shown(e)} above it ${impurity(e)}")
          case f: Filter =>
            conjuncts(f.condition).find(c => !plain(c)).map(c => s"the condition ${shown(c)} above it ${impurity(c)}")
          case a: Aggregate => aggregated(a)
          case j: Join =>
            j.collect { case read => sourceOf(read) }.flatten.distinct.filterNot(_ == input) match {
              case Nil    => Some(s"a ${j.joinType.sql} JOIN reads it before any aggregate does")
              case others => Some(s"it is joined with ${others.mkString(", ")} before any aggregate reads it")
            }
          case _: Union => Some("a UNION combines it with other reads before any aggregate reads it")
          case e: Expand =>
            e.projections.flatten
              .find(x => !plain(x))
              .map(x => s"the expression ${shown(x)} of GROUPING SETS, ROLLUP or CUBE above it ${impurity(x)}")
          case _: Generate => Some("a generator such as explode() reads it before any aggregate does")
          case _: Window   => Some("a window function reads it before any aggregate does")
          case other       => Some(s"${other.nodeName} reads it before any aggregate does")
        }
    }
    reason.orElse(
      passed.collectFirst { case Parent(_: Union) => "a UNION combines it with a read that is not kept as state" }
    )
  }

  // Why `a`, the first operator above a read, is no summary: a GROUP BY key, an aggregate or an output.
  private def aggregated(a: Aggregate): Option[String] =
    a.groupingExpressions
      .find(k => !plain(k))
      .map(k => s"its GROUP BY key ${shown(k)} ${impurity(k)}")
      .orElse(
        a.aggregateExpressions
          .flatMap(_.collect { case ae: AggregateExpression if !supported(ae) && !separable(ae) => ae })
          .headOption
          .map(ae =>
            s"the aggregate over it computes ${shown(ae)}, which a refresh can't update from the input's changes " +
              "(it keeps MIN, MAX, COUNT, COUNT(DISTINCT), integer SUM, COUNT_IF, BOOL_OR and BOOL_AND)"
          )
      )
      .orElse(
        // An output computed from the keys and aggregates is no reason: the split computes it above them.
        if (lifted(a).isDefined) None
        else
          a.aggregateExpressions
            .find(SubqueryExpression.hasSubquery)
            .map(e => s"the aggregate over it outputs ${shown(e)}, which has a subquery")
            .orElse(a.aggregateExpressions.find(e => !slotted(a, e)).map { e =>
              s"the aggregate over it outputs ${shown(e)}, which is neither an aggregate nor a GROUP BY key; " +
                "compute it in an outer query instead"
            })
      )

  // Whether an output of `a` is a supported aggregate or a grouping key, as `slots` maps it.
  private def slotted(a: Aggregate, e: NamedExpression): Boolean = e match {
    case Alias(ae: AggregateExpression, _) if supported(ae) => true
    case Alias(child, _)                                    => a.groupingExpressions.exists(_.semanticEquals(child))
    case other                                              => a.groupingExpressions.exists(_.semanticEquals(other))
  }

  private def impurity(e: Expression): String =
    if (clocked(e)) "reads the clock"
    else if (SubqueryExpression.hasSubquery(e)) "has a subquery"
    else "is not deterministic"

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  private def subqueryKind(subquery: SubqueryExpression): String = subquery match {
    case _: Exists         => "an EXISTS"
    case _: ListQuery      => "an IN"
    case _: ScalarSubquery => "a scalar"
    case _                 => "a"
  }

  // An expression as the error shows it: Spark's SQL for a column name, without an alias, cut short when long.
  private def shown(e: Expression): String = {
    val bare = e match {
      case Alias(child, _) => child
      case other           => other
    }
    val sql = Try(toPrettySQL(bare)).getOrElse(render(bare))
    if (sql.length <= 120) sql else sql.take(117) + "..."
  }

  def report(summaries: Seq[Summary], array: ArrayNode): Unit =
    summaries.foreach { s =>
      val node = array.addObject().put("input", s.input).put("shape", s.shape)
      val keys = node.putArray("keys")
      s.keys.foreach(key => keys.add(key))
      s.ranked.flatMap(_.slice).foreach(slice => node.put("slice", slice.name))
      s.slice.foreach(slice => node.put("slice", slice.column.name))
      if (s.slice.isDefined || s.union.nonEmpty) {
        val inputs = node.putArray("inputs")
        s.inputs.foreach(input => inputs.add(input))
      }
    }

  private def sha(parts: Seq[String]): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    parts.foreach { part =>
      digest.update(part.getBytes(StandardCharsets.UTF_8))
      digest.update(0.toByte)
    }
    digest.digest().map(b => f"$b%02x").mkString
  }

  private[commands] def rootOf(spark: SparkSession, location: String): Path =
    new Path(s"${LakehouseRoots.workRoot(spark).stripSuffix("/")}/_ivm/whole_reads/${sha(Seq(location))}")

  // What the state of `summary` holds: each operator from its aggregate or window down to its reads, with their
  // expressions and output columns, and the columns of each read. No two summaries that keep different state share it,
  // whatever their position among the view's summaries, so an engine that keeps other reads never reads their state.
  private def content(summary: Summary): Seq[String] = {
    val reads                           = identities(summary.leaves)
    def columns(p: LogicalPlan): String = p.output.map(a => s"${a.name}:${a.dataType.catalogString}").mkString(", ")
    def sql(e: Expression): String =
      Try(e.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql).getOrElse(e.canonicalized.toString)
    def walk(p: LogicalPlan): Seq[String] =
      if (reads.contains(p)) Seq(s"read(${columns(p)})")
      else s"${p.nodeName}(${p.expressions.map(sql).mkString(", ")}) -> (${columns(p)})" +: p.children.flatMap(walk)
    walk(summary.node)
  }

  // The generation of one summary is a function of everything this signs. A new target table, after DROP and CREATE or
  // a replacement, signs another folder, so no view adopts the state of an earlier one.
  private def signature(
      spark: SparkSession,
      meta: MvMetadata,
      index: Int,
      summary: Summary,
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)]
  ): String = {
    val conf = spark.sessionState.conf
    def signed(source: CdfCreateSnapshots.Source, policy: Policy): Seq[String] =
      Seq(
        source.dataPath,
        source.tableId,
        SourceColumns.withoutComments(SourceColumns.readOnly(source.schema, policy.read)).json,
        policy.mode,
        policy.skip.toString
      )
    val read = (summary.slice, summary.ranked) match {
      case (Some(slice), _) =>
        slice.column.name +: inputs.sortBy(_._1.name).flatMap { case (source, policy) =>
          source.name +: signed(source, policy)
        }
      // The rows a ranked state keeps follow from how the read was classified, which the definition alone does not fix.
      case (None, Some(ranked)) =>
        (ranked.keys ++ ranked.terms ++ ranked.filters).map(render) ++ ranked.slice.map(_.name).toSeq ++
          signed(inputs.head._1, inputs.head._2)
      case (None, None) if summary.union.nonEmpty =>
        inputs.sortBy(_._1.name).flatMap { case (source, policy) => source.name +: signed(source, policy) }
      case (None, None) => signed(inputs.head._1, inputs.head._2)
    }
    sha(
      Seq(
        summary.shape match {
          case "ranked"  => "openivm-maintained-read-ranked-v2"
          case "sliced"  => "openivm-maintained-read-sliced-v2"
          case "union"   => "openivm-maintained-read-union-v1"
          case "clocked" => "openivm-maintained-read-clocked-v1"
          case _         => "openivm-maintained-read-v2"
        },
        meta.properties.getOrElse(MvMetadata.TargetDeltaTableIdKey, ""),
        meta.querySql,
        index.toString,
        summary.input
      ) ++ content(summary) ++ read ++ baselines(meta, inputs) ++ Seq(
        spark.version,
        conf.ansiEnabled.toString,
        conf.caseSensitiveAnalysis.toString,
        conf.sessionLocalTimeZone,
        spark.conf.get("spark.sql.storeAssignmentPolicy")
      )
    )
  }

  // A skipping input's accepted rows restart at its baseline, which a RESUME or an AUTO rebuild moves without a commit
  // the input's changes would show, so state kept before such a move signs another folder and is never bridged.
  private def baselines(meta: MvMetadata, inputs: Seq[(CdfCreateSnapshots.Source, Policy)]): Seq[String] = {
    val skipping = inputs.collect { case (source, policy) if policy.skip => source.name }.sorted
    if (skipping.isEmpty) Nil
    else {
      val recorded = meta.properties.get(DeltaSourcePolicy.Property).toVector.flatMap { cut =>
        Try(mapper.readTree(cut).path("sources").elements().asScala.toVector).getOrElse(Vector.empty)
      }
      skipping.map { name =>
        val baseline = recorded.find(_.path("name").asText() == name).fold(-1L)(_.path("baseline_version").asLong(-1L))
        s"baseline:$name:$baseline"
      }
    }
  }

  private[commands] final case class Generation(version: Long, path: Path)

  private val GenerationName = """v(\d{20})-[0-9a-f-]{36}""".r

  private[commands] def list(fs: FileSystem, dir: Path): Seq[Generation] =
    Try(fs.listStatus(dir).toSeq)
      .getOrElse(Nil)
      .filter(_.isDirectory)
      .flatMap { status =>
        status.getPath.getName match {
          case GenerationName(version) => Some(Generation(version.toLong, status.getPath))
          case _                       => None
        }
      }
      .sortBy(g => -g.version)

  private val DeltaName = """d(\d{20})-[0-9a-f-]{36}""".r

  // A chain of deltas grows to at most this many deltas with rows, this many deltas, and this share of its base's rows.
  // The refresh that would pass a bound writes a new base instead.
  private val MaxDepth = 8
  private val MaxHops  = 32
  private val MaxShare = 0.25

  /** A generation of a grouped aggregate's state under [[FeatureGate.MaintainedDeltasEnabledKey]] (#529): a base holds
    * every group, and a delta only the groups one refresh changed on top of its `parent`, each row of which replaces
    * its group's row in the generations below it. A group the changes left without rows keeps a row that counts none.
    * `depth` counts the deltas with rows from the base up, `hops` every delta, `chain` the rows they hold, and `base`
    * the base's rows, when known.
    */
  private final case class Layer(
      generation: Generation,
      parent: Option[String],
      depth: Int,
      hops: Int,
      chain: Long,
      base: Option[Long]
  )

  // Every generation in `dir`, bases and deltas, newest first. An engine that lists only the bases never reads a delta
  // as a whole state: it replays the input's changes since its newest base instead.
  private def layered(fs: FileSystem, dir: Path): Seq[(Generation, Boolean)] =
    Try(fs.listStatus(dir).toSeq)
      .getOrElse(Nil)
      .filter(_.isDirectory)
      .flatMap(status => named(dir, status.getPath.getName))
      .sortBy { case (g, _) => -g.version }

  // The generation of `dir` named `name`, and whether it is a delta.
  private def named(dir: Path, name: String): Option[(Generation, Boolean)] = name match {
    case GenerationName(version) => Some(Generation(version.toLong, new Path(dir, name)) -> false)
    case DeltaName(version)      => Some(Generation(version.toLong, new Path(dir, name)) -> true)
    case _                       => None
  }

  // The first commit of the generation at `path`, which records what the generation was written as.
  private def firstCommit(spark: SparkSession, path: Path): Option[CommitInfo] =
    Try(
      DeltaLog
        .forTable(spark, path)
        .getChanges(0L, failOnDataLoss = true)
        .take(1)
        .toList
        .flatMap(_._2)
        .collectFirst { case info: CommitInfo => info }
    ).toOption.flatten

  private def layerOf(spark: SparkSession, generation: Generation, delta: Boolean): Option[Layer] = {
    val info = firstCommit(spark, generation.path)
    if (!delta) {
      val rows = info.flatMap(_.operationMetrics).flatMap(_.get("numOutputRows")).flatMap(n => Try(n.toLong).toOption)
      Some(Layer(generation, None, 0, 0, 0L, rows))
    } else
      for {
        written <- info.flatMap(_.userMetadata)
        node    <- Try(mapper.readTree(written)).toOption
        parent  <- Option(node.get("parent")).map(_.asText())
      } yield Layer(
        generation,
        Some(parent),
        node.path("depth").asInt(),
        node.path("hops").asInt(),
        node.path("chain").asLong(),
        Option(node.get("base_rows")).map(_.asLong())
      )
  }

  /** The layers the generation `top` reads, its base first, each with its rows, or None when one is missing,
    * unreadable or newer than the one above it.
    */
  private def chainOf(
      spark: SparkSession,
      dir: Path,
      top: Generation,
      delta: Boolean
  ): Option[Vector[(Layer, DataFrame)]] = {
    @scala.annotation.tailrec
    def walk(g: Generation, isDelta: Boolean, above: List[(Layer, DataFrame)]): Option[Vector[(Layer, DataFrame)]] =
      (layerOf(spark, g, isDelta), read(spark, g)) match {
        case (Some(layer), Some(rows))
            if above.size <= MaxHops && above.headOption.forall(_._1.generation.version >= g.version) =>
          layer.parent match {
            case None => Some(((layer, rows) :: above).toVector)
            case Some(name) =>
              named(dir, name) match {
                case Some((parent, parentDelta)) => walk(parent, parentDelta, (layer, rows) :: above)
                case None                        => None
              }
          }
        case _ => None
      }
    walk(top, delta, Nil)
  }

  /** A grouped state over `layers`, its base first: each group's row in the newest layer that holds one, unless that
    * row counts no input rows. Each delta holds at most one row per group.
    */
  private def composed(layers: Seq[DataFrame], keys: Seq[String]): DataFrame =
    if (layers.size == 1) layers.head
    else {
      val deltas = layers.tail.zipWithIndex
        .map { case (rows, i) => rows.withColumn("_ivm_layer", lit(i)) }
        .reduce(_.unionByName(_))
      val newest = deltas
        .withColumn("_ivm_rank", row_number().over(Over.partitionBy(keys.map(col): _*).orderBy(col("_ivm_layer").desc)))
        .where(col("_ivm_rank") === 1)
        .drop("_ivm_rank", "_ivm_layer")
      val replaced = newest.select(keys.map(k => col(k).as(s"_ivm_d$k")): _*)
      layers.head
        .join(replaced, keys.map(k => col(k) <=> col(s"_ivm_d$k")).reduce(_ && _), "left_anti")
        .unionByName(newest.where(col(Rows) > 0))
    }

  // The generations of `dir` that the generations named `roots` read, by name, them included.
  private def readBy(spark: SparkSession, dir: Path, roots: Seq[String]): Set[String] = {
    val seen = mutable.Set.empty[String]
    var todo = roots.toList
    while (todo.nonEmpty) {
      val name = todo.head
      todo = todo.tail
      if (seen.add(name))
        named(dir, name)
          .filter(_._2)
          .flatMap { case (g, _) => layerOf(spark, g, delta = true) }
          .flatMap(_.parent)
          .foreach(parent => todo = parent :: todo)
    }
    seen.toSet
  }

  // A generation is written once. Data-preserving maintenance such as OPTIMIZE may rewrite its files afterwards.
  private[commands] def read(spark: SparkSession, generation: Generation): Option[DataFrame] =
    Try {
      val log      = DeltaLog.forTable(spark, generation.path)
      val snapshot = StatementSnapshots.latest(log)
      require(snapshot.version >= 0L, s"No state at ${generation.path}")
      val preserved = snapshot.version == 0L || log
        .getChanges(1L, failOnDataLoss = true)
        .take(snapshot.version.toInt)
        .forall(_._2.forall {
          case add: AddFile       => !add.dataChange
          case remove: RemoveFile => !remove.dataChange
          case _: CommitInfo      => true
          case _                  => false
        })
      require(preserved, s"The rows of the state at ${generation.path} changed after it was written")
      spark.read
        .format("delta")
        .option("ignoreMissingFiles", "false")
        .option("ignoreCorruptFiles", "false")
        .option("versionAsOf", snapshot.version)
        .load(generation.path.toString)
    }.toOption

  private[commands] def delete(spark: SparkSession, fs: FileSystem, path: Path): Unit =
    try {
      fs.delete(path, true)
      DeltaLog.invalidateCache(spark, path)
    } catch { case NonFatal(e) => logWarning(s"[openivm-mv] Could not remove maintained state at $path: $e") }

  /** Removes the state a view at `location` kept, as DROP MATERIALIZED VIEW does with the view. */
  def retire(spark: SparkSession, location: String): Unit =
    try {
      val root = rootOf(spark, location)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      if (fs.exists(root)) {
        fs.listStatus(root)
          .foreach(folder => list(fs, folder.getPath).foreach(g => DeltaLog.invalidateCache(spark, g.path)))
        delete(spark, fs, root)
      }
    } catch { case NonFatal(e) => logWarning(s"[openivm-mv] Could not remove the maintained state of $location: $e") }

  private[commands] def rowsOf(spark: SparkSession, plan: LogicalPlan): DataFrame =
    StreamingDatasetAccess.ofRows(spark, plan)

  private[commands] def locate(plan: LogicalPlan, summary: Summary): Option[Aggregate] =
    plan.collectWithSubqueries { case a: Aggregate if summary.matches(a) => a }.headOption

  /** The aggregate `a` keeps as state over `child`: its keys, each value with the count of its non-null arguments (and,
    * for a MAX_BY or MIN_BY, the extremum of its ordering), and the count of rows.
    */
  private def partial(a: Aggregate, values: Seq[AggregateExpression], child: LogicalPlan): LogicalPlan = {
    val keys = a.groupingExpressions.zipWithIndex.map { case (g, j) => Alias(g, s"k$j")() }
    val measured = values.zipWithIndex.flatMap { case (ae, i) =>
      Seq(
        Alias(ae.aggregateFunction.toAggregateExpression(), s"v$i")(),
        Alias(Count(argument(ae.aggregateFunction)).toAggregateExpression(), s"c$i")()
      ) ++ ordering(ae.aggregateFunction).map(o =>
        Alias(Cast(o.toAggregateExpression(), positional(o.dataType)), s"o$i")()
      )
    }
    a.copy(
      aggregateExpressions = keys ++ measured :+ Alias(Count(Literal(1)).toAggregateExpression(), Rows)(),
      child = child
    )
  }

  /** `chain`, which reads `leaf`, reading `rows` in its place, aligned to the leaf's columns by name. */
  private def over(chain: LogicalPlan, leaf: LogicalPlan, rows: DataFrame): Option[LogicalPlan] = {
    val plan = rows.queryExecution.analyzed
    val columns = leaf.output.map { expected =>
      plan.output.filter(_.name.equalsIgnoreCase(expected.name)) match {
        case Seq(found) if found.dataType == expected.dataType =>
          Some(
            Alias(found, expected.name)(
              exprId = expected.exprId,
              qualifier = expected.qualifier,
              explicitMetadata = Some(expected.metadata)
            )
          )
        case _ => None
      }
    }
    if (columns.exists(_.isEmpty)) None else substituted(chain, leaf, Project(columns.flatten, plan))
  }

  /** `chain`, which reads `leaf`, reading `replacement`, whose output is the leaf's, in its place. */
  private def substituted(chain: LogicalPlan, leaf: LogicalPlan, replacement: LogicalPlan): Option[LogicalPlan] = {
    val ids  = leaf.output.map(_.exprId)
    var done = false
    val result = chain.transformDown {
      case node if !done && node.getClass == leaf.getClass && node.output.map(_.exprId) == ids =>
        done = true
        replacement
    }
    if (done) Some(result) else None
  }

  /** The state after applying `inserts` and `deletes`, the summarized rows a change added and removed, to `state`,
    * written by `save`. None when a delete removed an extremum no inserted value restores, once the inserts and deletes
    * of the same values cancel, or the state disagrees with the changes.
    */
  private def merge(
      spark: SparkSession,
      a: Aggregate,
      values: Seq[AggregateExpression],
      state: DataFrame,
      inserts: LogicalPlan,
      deletes: LogicalPlan,
      save: DataFrame => DataFrame,
      changed: Boolean = false
  ): Option[DataFrame] = {
    val keys = a.groupingExpressions.indices.map(j => s"k$j")
    val metrics = Rows +: values.indices.flatMap { i =>
      Seq(s"v$i", s"c$i") ++ ordering(values(i).aggregateFunction).map(_ => s"o$i")
    }
    val extrema          = values.indices.filter(i => extremum(values(i).aggregateFunction))
    val (added, removed) = (rowsOf(spark, partial(a, values, inserts)), rowsOf(spark, partial(a, values, deletes)))
    // With `changed`, only the groups the changes reach, each kept even once it counts no rows, as a delta keeps them.
    val held =
      if (!changed || keys.isEmpty) state
      else {
        val reached = added
          .select(keys.map(col): _*)
          .union(removed.select(keys.map(col): _*))
          .distinct()
          .select(keys.map(k => col(k).as(s"_ivm_r$k")): _*)
        state.join(reached, keys.map(k => col(k) <=> col(s"_ivm_r$k")).reduce(_ && _), "left_semi")
      }
    val tagged =
      Seq(held, added, removed).zipWithIndex
        .map { case (rows, tag) => rows.select((keys ++ metrics).map(col) :+ lit(tag).as("_ivm_t"): _*) }
    val all = {
      val summed = tagged.reduce(_.union(_))
      if (extrema.isEmpty) summed
      else summed.unionByName(netted(spark, a, values, extrema, inserts, deletes), allowMissingColumns = true)
    }
    // Each of the three holds at most one row per group, so its value is the maximum over that tag's rows. Only the
    // netted extrema, one row per group, set `a$i` and `r$i`.
    val gathered = {
      val columns =
        (for (tag <- 0 to 2; metric <- metrics)
          yield max(when(col("_ivm_t") === tag, col(metric))).as(s"${metric}_$tag")) ++
          extrema.flatMap(i => Seq(s"a$i", s"r$i")).map(c => max(col(c)).as(c))
      all.groupBy(keys.map(col): _*).agg(columns.head, columns.tail: _*)
    }
    def z(c: String): Column = coalesce(col(c), lit(0L))
    val rows                 = z(s"${Rows}_0") + z(s"${Rows}_1") - z(s"${Rows}_2")
    var invalid              = rows < 0
    val measured             = mutable.ArrayBuffer.empty[Column]
    values.zipWithIndex.foreach { case (ae, i) =>
      val (old, put, taken) = (col(s"v${i}_0"), col(s"a$i"), col(s"r$i"))
      val count             = z(s"c${i}_0") + z(s"c${i}_1") - z(s"c${i}_2")
      invalid = invalid || count < 0 || count > rows
      val value = ae.aggregateFunction match {
        case _: Count => count
        case _: Sum =>
          when(count === 0, lit(null).cast(LongType)).otherwise(z(s"v${i}_0") + z(s"v${i}_1") - z(s"v${i}_2"))
        case _: Max =>
          // Net of each other, a delete takes a row the state holds and an insert puts a row the input holds. A delete
          // below the old maximum leaves it, an insert at or above it is the new one, and a delete above it or with no
          // old maximum disagrees with the state.
          invalid = invalid ||
            (taken.isNotNull && (old.isNull || taken > old || (taken === old && (put.isNull || put < old))))
          when(count === 0, lit(null).cast(ae.dataType)).otherwise(greatest(old, put))
        case _: Min =>
          invalid = invalid ||
            (taken.isNotNull && (old.isNull || taken < old || (taken === old && (put.isNull || put > old))))
          when(count === 0, lit(null).cast(ae.dataType)).otherwise(least(old, put))
        case f: MaxMinBy =>
          val (stored, added) = (col(s"o${i}_0"), col(s"o${i}_1"))
          // The state keeps no other row of a group to take over from a winner a delete takes.
          invalid = invalid || z(s"c${i}_2") > 0
          val (extreme, kept) = f match {
            case _: MaxBy => (greatest(stored, added), stored > added)
            case _        => (least(stored, added), stored < added)
          }
          measured += extreme.as(s"o$i")
          // Spark's merge of two MAX_BY buffers, which keeps the earlier value only when its ordering is strictly
          // better. An ordering both share orders the values alike in a view CREATE found tie-free.
          when(stored.isNull, col(s"v${i}_1")).when(added.isNull, old).when(kept, old).otherwise(col(s"v${i}_1"))
        case other => throw new IllegalArgumentException(s"Unsupported maintained aggregate ${other.prettyName}")
      }
      measured += value.as(s"v$i")
      measured += count.as(s"c$i")
    }
    val merged = gathered.select(
      keys.map(col) ++ measured :+ rows.as(Rows) :+ coalesce(invalid, lit(true)).as("_ivm_invalid"): _*
    )
    // One pass over the state and the changes both checks the merge and writes it.
    val kept =
      (if (keys.isEmpty || changed) merged else merged.where(col(Rows) > 0 || col("_ivm_invalid")))
        .persist(StorageLevel.MEMORY_AND_DISK)
    try if (kept.where(col("_ivm_invalid")).count() > 0) None else Some(save(kept.drop("_ivm_invalid")))
    finally kept.unpersist()
  }

  private def extremum(f: AggregateFunction): Boolean = f match {
    case _: Max | _: Min => true
    case _               => false
  }

  /** Per group of `a`, the largest argument of each MAX in `extrema` of `values`, or the smallest of each MIN, among the
    * rows `inserts` adds, `a$i`, and among those `deletes` removes, `r$i`, once the rows with the same keys and extremum
    * arguments on both sides cancel: an insert a later commit of the same changes deletes, or an update that keeps
    * them. Each delete left then takes a row the state holds, and each insert left puts a row the input still holds.
    */
  private def netted(
      spark: SparkSession,
      a: Aggregate,
      values: Seq[AggregateExpression],
      extrema: Seq[Int],
      inserts: LogicalPlan,
      deletes: LogicalPlan
  ): DataFrame = {
    def side(plan: LogicalPlan, sign: Long): DataFrame = {
      val keys      = a.groupingExpressions.zipWithIndex.map { case (g, j) => Alias(g, s"k$j")() }
      val arguments = extrema.map(i => Alias(argument(values(i).aggregateFunction), s"x$i")())
      rowsOf(spark, Project(keys ++ arguments :+ Alias(Literal(sign), "_ivm_s")(), plan))
    }
    val keys = a.groupingExpressions.indices.map(j => col(s"k$j"))
    val net = side(inserts, 1L)
      .union(side(deletes, -1L))
      .groupBy(keys ++ extrema.map(i => col(s"x$i")): _*)
      .agg(sum(col("_ivm_s")).as("_ivm_n"))
    val ends = extrema.flatMap { i =>
      val end: Column => Column = values(i).aggregateFunction match {
        case _: Max => c => max(c)
        case _      => c => min(c)
      }
      Seq(end(when(col("_ivm_n") > 0, col(s"x$i"))).as(s"a$i"), end(when(col("_ivm_n") < 0, col(s"x$i"))).as(s"r$i"))
    }
    net.groupBy(keys: _*).agg(ends.head, ends.tail: _*)
  }

  /** The state of `summary`, aggregate `frozen` over the input relation, at the version the cut pins, written by `save`,
    * or by `delta` as the groups the changes reach, none when no change is accepted, or the reason a rebuild is
    * needed.
    */
  private def bridge(
      input: ClockedCdf.Inputs,
      summary: Summary,
      frozen: Aggregate,
      values: Seq[AggregateExpression],
      source: CdfCreateSnapshots.Source,
      policy: Policy,
      from: Long,
      state: DataFrame,
      save: DataFrame => DataFrame,
      delta: Option[DataFrame => DataFrame] = None
  ): Either[String, DataFrame] = {
    val spark = input.spark
    val changes = DeltaSourceChanges.plan(
      input.pinned.verifiedLog(spark, source),
      source.tableId,
      from,
      source.version,
      policy.mode,
      policy.skip,
      policy.managed,
      policy.read
    )
    if (changes.overwrites.nonEmpty) Left("input_replaced")
    else if (changes.accepted.isEmpty) Right(delta.fold(save(state))(write => write(state.limit(0))))
    else {
      val raw = changes.read(spark)
      // Both sides of the changes come from one read of them.
      val projected = MvProjectionSource
        .project(raw, source.schema, Seq(ChangeType), MvProjectionSource.outputNames(spark, source.name))
        .persist(StorageLevel.MEMORY_AND_DISK)
      try {
        def signed(images: String*): DataFrame => DataFrame = _.where(col(ChangeType).isin(images: _*))
        val sides = Seq(Seq("insert", "update_postimage"), Seq("delete", "update_preimage")).map { images =>
          over(frozen.child, summary.leaf, signed(images: _*)(projected))
        }
        if (sides.exists(_.isEmpty)) Left("input_columns_changed")
        else
          merge(spark, frozen, values, state, sides.head.get, sides(1).get, delta.getOrElse(save), delta.isDefined)
            .toRight("extremum_deleted")
      } finally projected.unpersist()
    }
  }

  private val Versions   = "versions"
  private val InstantKey = "micros"

  /** The input versions a generation holds its aggregate at, and for a summary that reads the clock the instant. */
  private final case class Held(versions: Map[String, Long], micros: Option[Long])

  private def heldJson(held: Held): String = {
    val node     = mapper.createObjectNode()
    val versions = node.putObject(Versions)
    held.versions.toSeq.sortBy(_._1).foreach { case (name, version) => versions.put(name, version) }
    held.micros.foreach(micros => node.put(InstantKey, micros))
    mapper.writeValueAsString(node)
  }

  // What the generation at `path` holds its aggregate at, which its first commit records.
  private def heldOf(spark: SparkSession, path: Path): Option[Held] =
    Try {
      val written = DeltaLog
        .forTable(spark, path)
        .getChanges(0L, failOnDataLoss = true)
        .take(1)
        .toList
        .flatMap(_._2)
        .collectFirst { case info: CommitInfo => info.userMetadata }
        .flatten
        .get
      val node  = mapper.readTree(written)
      val held  = node.get(Versions)
      val names = held.fieldNames()
      val read  = mutable.Map.empty[String, Long]
      while (names.hasNext) {
        val name = names.next()
        read(name) = held.get(name).asLong()
      }
      Held(read.toMap, Option(node.get(InstantKey)).map(_.asLong()))
    }.toOption

  /** `node`'s child with each filter that compares the rows with the clock keeping only the rows it decides differently
    * at `to` than at `from`: those it admits at `to` alone when `entering`, else those it admits at `from` alone. A
    * row a comparison leaves undecided, such as one with a null value, is admitted at neither instant, as a filter
    * keeps it.
    */
  private def flipped(
      spark: SparkSession,
      node: LogicalPlan,
      from: Long,
      to: Long,
      entering: Boolean
  ): Option[LogicalPlan] =
    for {
      before <- ClockWindow.freeze(spark, node, from)
      after  <- ClockWindow.freeze(spark, node, to)
    } yield {
      def zip(open: LogicalPlan, at0: LogicalPlan, at1: LogicalPlan): LogicalPlan = (open, at0, at1) match {
        case (f: Filter, f0: Filter, f1: Filter) if !plain(f.condition) =>
          val (admitted, refused) = if (entering) (f1.condition, f0.condition) else (f0.condition, f1.condition)
          val (all, frozen)       = (conjuncts(f.condition), conjuncts(refused))
          // Where the condition admits the row now, its other conjuncts admitted it before too.
          val compared =
            if (all.size == frozen.size) all.zip(frozen).collect { case (c, at) if !plain(c) => outside(at) }
            else Seq(Not(Coalesce(Seq(refused, Literal.FalseLiteral))))
          Filter(And(admitted, compared.reduce(Or)), zip(f.child, f0.child, f1.child))
        case _ =>
          at1.withNewChildren(open.children.indices.map(i => zip(open.children(i), at0.children(i), at1.children(i))))
      }
      zip(node, before, after).children.head
    }

  /** Whether a row fails `c`, a conjunct with the clock's value folded in, or `c` leaves it undecided. A comparison of
    * the row with a value reads as its opposite or a null row, which data skipping bounds as a range.
    */
  private def outside(c: Expression): Expression = {
    def opposite(b: BinaryComparison): Option[Expression] = b match {
      case LessThan(l, r)           => Some(GreaterThanOrEqual(l, r))
      case LessThanOrEqual(l, r)    => Some(GreaterThan(l, r))
      case GreaterThan(l, r)        => Some(LessThanOrEqual(l, r))
      case GreaterThanOrEqual(l, r) => Some(LessThan(l, r))
      case EqualTo(l, r)            => Some(Not(EqualTo(l, r)))
      case _                        => None
    }
    val ranged = c match {
      case b: BinaryComparison =>
        (b.left, b.right) match {
          case (row, value: Literal) if value.value != null => opposite(b).map(Or(_, IsNull(row)))
          case (value: Literal, row) if value.value != null => opposite(b).map(Or(_, IsNull(row)))
          case _                                            => None
        }
      case _ => None
    }
    ranged.getOrElse(Not(Coalesce(Seq(c, Literal.FalseLiteral))))
  }

  // One plan of the rows of `plans`, which share `chain`'s output, or no rows.
  private def joined(spark: SparkSession, plans: Seq[LogicalPlan], chain: LogicalPlan): LogicalPlan = plans match {
    case Seq()     => LocalRelation(chain.output)
    case Seq(only) => only
    case _         => plans.map(rowsOf(spark, _)).reduce(_.union(_)).queryExecution.analyzed
  }

  /** The state of `summary`, aggregate `frozen` over the branches of a UNION ALL or through a filter on the clock,
    * moved from what `held` records to the versions the cut pins and the instant `micros`. Each input's accepted
    * changes pass through its own branches as the filters admitted rows at the instant the state holds, and every other
    * branch reads no rows. A `clocked` summary also takes from the pinned inputs the rows its filters decide
    * differently at `micros`: those they admit now as inserts, and those they no longer admit as deletes. Written by
    * `save`, None when nothing changed at the same versions, or the reason a rebuild is needed.
    */
  private def bridgeUnion(
      input: ClockedCdf.Inputs,
      summary: Summary,
      frozen: Aggregate,
      values: Seq[AggregateExpression],
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)],
      held: Held,
      micros: Long,
      state: DataFrame,
      save: DataFrame => DataFrame
  ): Either[String, Option[DataFrame]] = {
    val spark    = input.spark
    val versions = inputs.map { case (source, _) => source.name -> source.version }.toMap
    // The chain a change passes, at the instant the state holds, and the rows the clock moved into and out of it.
    val clock: Either[String, (LogicalPlan, Seq[LogicalPlan])] =
      if (!summary.clocked) Right(frozen.child -> Nil)
      else
        held.micros.toRight("clock_unrecorded").flatMap { from =>
          (for {
            at       <- ClockWindow.freeze(spark, summary.node, from)
            entering <- flipped(spark, summary.node, from, micros, entering = true)
            leaving  <- flipped(spark, summary.node, from, micros, entering = false)
          } yield at.children.head -> Seq(entering, leaving).map(input.pinned.bind(spark, _, (_, _) => ())))
            .toRight("clock_unbounded")
        }
    clock.flatMap { case (chain, moved) =>
      val planned = inputs.collect {
        case (source, policy) if held.versions(source.name) < source.version =>
          source -> DeltaSourceChanges.plan(
            input.pinned.verifiedLog(spark, source),
            source.tableId,
            held.versions(source.name),
            source.version,
            policy.mode,
            policy.skip,
            policy.managed,
            policy.read
          )
      }
      val changed = planned.filter(_._2.accepted.nonEmpty)
      if (planned.exists(_._2.overwrites.nonEmpty)) Left("input_replaced")
      else if (changed.isEmpty && moved.forall(rowsOf(spark, _).isEmpty))
        Right(if (held.versions == versions) None else Some(save(state)))
      else {
        // Both sides of each input's changes come from one read of them.
        val projected = changed.map { case (source, changes) =>
          source.name -> MvProjectionSource
            .project(
              changes.read(spark),
              source.schema,
              Seq(ChangeType),
              MvProjectionSource.outputNames(spark, source.name)
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        }.toMap
        try {
          val sides = Seq(Seq("insert", "update_postimage"), Seq("delete", "update_preimage")).map { images =>
            if (changed.isEmpty) Some(Nil)
            else
              summary.union
                .foldLeft(Option(chain)) { case (plan, (name, leaf)) =>
                  plan.flatMap { p =>
                    projected.get(name) match {
                      case Some(rows) => over(p, leaf, rows.where(col(ChangeType).isin(images: _*)))
                      case None       => substituted(p, leaf, LocalRelation(leaf.output))
                    }
                  }
                }
                .map(Seq(_))
          }
          if (sides.exists(_.isEmpty)) Left("input_columns_changed")
          else {
            // Each side holds its changes, then the rows the clock moved to it.
            val rows = sides.map(_.get).zipWithIndex.map { case (side, i) =>
              joined(spark, side ++ moved.lift(i).toSeq, chain)
            }
            merge(spark, frozen, values, state, rows.head, rows(1), save).map(Some(_)).toRight("extremum_deleted")
          }
        } finally projected.values.foreach(_.unpersist())
      }
    }
  }

  /** The state of `summary`, an aggregate over the branches of a UNION ALL or through a filter on the clock, at the
    * versions the cut pins of its `inputs`, and at the instant `micros` when it reads the clock, with how to read it in
    * place of its aggregate. Each generation records every input's version and that instant. A refresh takes the newest
    * one no later than the pinned version of every input and brings it forward ([[bridgeUnion]]); a replaced input
    * rebuilds it.
    */
  private def prepareUnion(
      input: ClockedCdf.Inputs,
      bound: LogicalPlan,
      frozen: LogicalPlan,
      summary: Summary,
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)],
      micros: Long,
      dir: Path,
      fs: FileSystem,
      recorded: mutable.ArrayBuffer[Outcome]
  ): Option[(Summary, Aggregate => LogicalPlan)] = {
    val spark = input.spark
    for {
      pinned            <- locate(bound, summary)
      unbound           <- locate(frozen, summary)
      (slotted, values) <- slots(unbound)
    } yield {
      val versions = inputs.map { case (source, _) => source.name -> source.version }.toMap
      // A summary that reads the clock holds its state at an instant too.
      val at = if (summary.clocked) Some(micros) else None
      def outcome(kind: String, reason: Option[String], from: Option[Map[String, Long]]): Unit =
        recorded += Outcome(
          summary.input,
          kind,
          reason,
          versions(summary.input),
          from.flatMap(_.get(summary.input)),
          shape = Some(summary.shape)
        )
      // The generation this refresh reads, which no cleanup may remove.
      var current = Option.empty[Path]
      def save(rows: DataFrame): DataFrame = {
        val path = new Path(dir, f"v$micros%020d-${UUID.randomUUID()}")
        rows.write.format("delta").option("userMetadata", heldJson(Held(versions, at))).save(path.toString)
        current = Some(path)
        read(spark, Generation(micros, path))
          .getOrElse(throw new IllegalStateException(s"Cannot read the state written at $path"))
      }
      def rebuild(reason: String, from: Option[Map[String, Long]]): DataFrame = {
        outcome("rebuilt", Some(reason), from)
        save(rowsOf(spark, partial(pinned, values, pinned.child)))
      }
      val base = list(fs, dir).view
        .flatMap(g => read(spark, g).flatMap(state => heldOf(spark, g.path).map(held => (g, state, held))))
        .find { case (_, _, held) =>
          held.versions.keySet == versions.keySet &&
          held.versions.forall { case (name, version) => version <= versions(name) }
        }
      val state = base match {
        case Some((g, old, held)) if held.versions == versions && held.micros == at =>
          outcome("reused", None, Some(held.versions))
          current = Some(g.path)
          old
        case Some((g, old, held)) =>
          val bridged =
            try bridgeUnion(input, summary, unbound, values, inputs, held, micros, old, save)
            catch {
              case NonFatal(e) if CdfChangeAvailability.isChangeDataUnavailable(e) => Left("history_unavailable")
              case NonFatal(e) =>
                logWarning(s"[openivm-mv] ${input.meta.name} cannot replay ${summary.inputs.mkString(", ")}: $e")
                Left("replay_failed")
            }
          bridged match {
            case Right(Some(rows)) =>
              outcome("updated", None, Some(held.versions))
              rows
            // Nothing the state holds moved since its instant: the next refresh brings it forward from there.
            case Right(None) =>
              outcome("reused", None, Some(held.versions))
              current = Some(g.path)
              old
            case Left(reason) => rebuild(reason, Some(held.versions))
          }
        case None => rebuild("no_state", None)
      }
      // The two newest generations stay, so a reader of the previous one never loses it, and so does this one.
      list(fs, dir).drop(2).filterNot(g => current.contains(g.path)).foreach(g => delete(spark, fs, g.path))
      // Another copy of the aggregate reads the state again, so no two copies share its columns' IDs.
      def again(): DataFrame =
        current
          .flatMap(path => read(spark, Generation(micros, path)))
          .getOrElse(
            throw new IllegalStateException(s"Cannot read the state of ${summary.inputs.mkString(", ")} again")
          )
      (summary, (a: Aggregate) => splice(a, slotted, if (summary.matches(a)) state else again()))
    }
  }

  /** The rows of `frozen`, a recompute plan frozen at `micros` whose `summaries` are aggregates of whole reads, over
    * `input`'s pinned cut, each summary read from its state. A summary whose state cannot be prepared reads its inputs,
    * as without state.
    */
  def rows(input: ClockedCdf.Inputs, frozen: LogicalPlan, summaries: Seq[Summary], micros: Long): DataFrame = {
    val spark    = input.spark
    val bound    = input.pinned.bind(spark, frozen, (_, _) => ())
    val root     = rootOf(spark, input.meta.location)
    val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
    val recorded = mutable.ArrayBuffer.empty[Outcome]
    // A summary the refresh cannot keep reads its inputs whole, and the evidence says why.
    def unavailable(summary: Summary, reason: String, version: Long): None.type = {
      recorded += Outcome(summary.input, "unavailable", Some(reason), version, None)
      None
    }
    // Spark gives each further copy of an inlined CTE new IDs, so each copy is a summary of its own. Copies keep one
    // state: the first prepares it, and every other copy reads it under its own IDs.
    val copies = mutable.LinkedHashMap.empty[LogicalPlan, Vector[Summary]]
    summaries.foreach { summary =>
      val content = Try(summary.node.canonicalized).getOrElse(summary.node)
      copies(content) = copies.getOrElse(content, Vector.empty) :+ summary
    }
    // Strict, so every summary records its outcome before the outcomes are reported.
    val signed = copies.values.toVector.zipWithIndex.flatMap { case (group, index) =>
      val summary = group.head
      val inputs = summary.inputs.flatMap { name =>
        for {
          source <- input.pinned.sources.find(_.name == name)
          policy <- input.policies.get(name)
        } yield (source, policy)
      }
      if (inputs.size != summary.inputs.size) unavailable(summary, "no_replay_policy", -1L)
      else Some((group, inputs, signature(spark, input.meta, index, summary, inputs)))
    }
    val ready = signed.flatMap { case (group, inputs, folder) =>
      val summary = group.head
      val dir     = new Path(root, folder)
      val version = inputs.find(_._1.name == summary.input).fold(-1L)(_._1.version)
      // Each state replaces its node, an aggregate or a ranked read's window.
      def aggregate(f: Aggregate => LogicalPlan): Summary => LogicalPlan => LogicalPlan = _ => {
        case a: Aggregate => f(a)
        case other        => other
      }
      try {
        val state = (summary.slice, summary.ranked) match {
          case (Some(slice), _) =>
            SlicedReads
              .prepare(input, bound, summary, slice, inputs, micros, dir, fs, recorded)
              .map { case (_, f) => aggregate(f) }
          case (_, Some(ranked)) =>
            RankedReads
              .prepare(input, bound, summary, ranked, inputs.head._1, inputs.head._2, dir, fs, recorded)
              .map(_._2)
          case _ if summary.union.nonEmpty =>
            prepareUnion(input, bound, frozen, summary, inputs, micros, dir, fs, recorded)
              .map { case (_, f) => aggregate(f) }
          case _ =>
            prepare(input, bound, frozen, summary, inputs.head._1, inputs.head._2, dir, fs, recorded)
              .map { case (_, f) => aggregate(f) }
        }
        state match {
          case Some(splice) => group.map(copy => copy -> splice(copy))
          case None         => unavailable(summary, "plan_changed", version).toVector
        }
      } catch {
        case NonFatal(e) =>
          logWarning(s"[openivm-mv] ${input.meta.name} reads ${summary.inputs.mkString(", ")} whole this refresh: $e")
          unavailable(summary, e.getClass.getSimpleName, version).toVector
      }
    }
    Try(fs.listStatus(root).toSeq).getOrElse(Nil).foreach { folder =>
      if (folder.isDirectory && !signed.exists(_._3 == folder.getPath.getName)) delete(spark, fs, folder.getPath)
    }
    recorded.foreach(outcome => input.profile.appendStep(Step, outcome.json, 0L))
    val spliced = bound.transformDownWithSubqueries {
      case node if ready.exists(_._1.matches(node)) => ready.find(_._1.matches(node)).get._2(node)
    }
    rowsOf(spark, spliced)
  }

  /** The state of `summary`, with how to read it in place of its aggregate. */
  private def prepare(
      input: ClockedCdf.Inputs,
      bound: LogicalPlan,
      frozen: LogicalPlan,
      summary: Summary,
      source: CdfCreateSnapshots.Source,
      policy: Policy,
      dir: Path,
      fs: FileSystem,
      recorded: mutable.ArrayBuffer[Outcome]
  ): Option[(Summary, Aggregate => LogicalPlan)] = {
    val spark = input.spark
    for {
      pinned            <- locate(bound, summary)
      unbound           <- locate(frozen, summary)
      (slotted, values) <- slots(unbound)
    } yield {
      val version = source.version
      val keys    = unbound.groupingExpressions.indices.map(j => s"k$j")
      // A grouped state may keep each refresh's changed groups as a delta on the generations before it (#529).
      val deltas = keys.nonEmpty && FeatureGate.maintainedDeltasEnabled(spark)
      val base =
        if (deltas)
          layered(fs, dir).view
            .filter(_._1.version <= version)
            .flatMap { case (g, delta) =>
              chainOf(spark, dir, g, delta).map(chain => (g, composed(chain.map(_._2), keys), chain))
            }
            .headOption
        else
          list(fs, dir).view
            .filter(_.version <= version)
            .flatMap(g => read(spark, g).map(rows => (g, rows, Vector.empty[(Layer, DataFrame)])))
            .headOption
      // The generation this refresh reads, which no cleanup may remove.
      var current = Option.empty[Path]
      // How this refresh wrote the state, which its outcome records.
      var wrote = Seq.empty[(String, Long)]
      // The state the generation at `path` holds.
      def stateAt(path: Path): Option[DataFrame] =
        named(dir, path.getName).flatMap {
          case (g, true)  => chainOf(spark, dir, g, delta = true).map(chain => composed(chain.map(_._2), keys))
          case (g, false) => read(spark, g)
        }
      def save(rows: DataFrame): DataFrame = {
        val path = new Path(dir, f"v$version%020d-${UUID.randomUUID()}")
        rows.write.format("delta").save(path.toString)
        current = Some(path)
        read(spark, Generation(version, path))
          .getOrElse(throw new IllegalStateException(s"Cannot read the state written at $path"))
      }
      def rebuild(reason: String, from: Option[Long]): DataFrame = {
        recorded += Outcome(summary.input, "rebuilt", Some(reason), version, from)
        save(rowsOf(spark, partial(pinned, values, pinned.child)))
      }
      // The groups a refresh changed on top of `chain`, as a delta, or with every other group as a new base once the
      // chain would pass a bound.
      def extend(chain: Vector[(Layer, DataFrame)], rows: DataFrame): DataFrame = {
        val top          = chain.last._1
        val changed      = rows.count()
        val bottom       = chain.head._1.base.getOrElse(chain.head._2.count())
        val depth        = top.depth + (if (changed > 0) 1 else 0)
        val (hops, held) = (top.hops + 1, top.chain + changed)
        if (depth > MaxDepth || hops > MaxHops || held > bottom * MaxShare) {
          wrote = Seq("compacted" -> 1L)
          save(composed(chain.map(_._2) :+ rows, keys))
        } else {
          val path = new Path(dir, f"d$version%020d-${UUID.randomUUID()}")
          val node = mapper
            .createObjectNode()
            .put("parent", top.generation.path.getName)
            .put("depth", depth)
            .put("hops", hops)
            .put("chain", held)
            .put("base_rows", bottom)
          rows.write.format("delta").option("userMetadata", mapper.writeValueAsString(node)).save(path.toString)
          current = Some(path)
          wrote = Seq("delta_rows" -> changed, "delta_depth" -> depth.toLong)
          stateAt(path).getOrElse(throw new IllegalStateException(s"Cannot read the state written at $path"))
        }
      }
      val state = base match {
        case Some((g, old, _)) if g.version == version =>
          recorded += Outcome(summary.input, "reused", None, version, Some(g.version))
          current = Some(g.path)
          old
        case Some((g, old, chain)) =>
          val write = if (deltas) Some((rows: DataFrame) => extend(chain, rows)) else None
          val bridged =
            try bridge(input, summary, unbound, values, source, policy, g.version, old, save, write)
            catch {
              case NonFatal(e) if CdfChangeAvailability.isChangeDataUnavailable(e) => Left("history_unavailable")
              case NonFatal(e) =>
                logWarning(s"[openivm-mv] ${input.meta.name} cannot replay ${summary.input} since ${g.version}: $e")
                Left("replay_failed")
            }
          bridged match {
            case Right(rows) =>
              recorded += Outcome(summary.input, "updated", None, version, Some(g.version), wrote)
              rows
            case Left(reason) => rebuild(reason, Some(g.version))
          }
        case None => rebuild("no_state", None)
      }
      // The two newest generations up to this version stay, so a reader of the previous one never loses it. With
      // deltas, so does the one this refresh started from, every later one, and each generation a kept one reads.
      if (deltas) {
        val (later, upTo) = layered(fs, dir).partition(_._1.version > version)
        val roots         = (later ++ upTo.take(2)).map(_._1) ++ base.map(_._1)
        val kept          = readBy(spark, dir, roots.map(_.path.getName) ++ current.map(_.getName))
        upTo.filterNot { case (g, _) => kept(g.path.getName) }.foreach { case (g, _) => delete(spark, fs, g.path) }
      } else {
        val kept = list(fs, dir).filter(_.version <= version).take(2).map(_.path).toSet ++ current
        list(fs, dir).filter(g => g.version <= version && !kept(g.path)).foreach(g => delete(spark, fs, g.path))
      }
      // Another copy of the aggregate reads the state again, so no two copies share its columns' IDs.
      def again(): DataFrame =
        current
          .flatMap(stateAt)
          .getOrElse(throw new IllegalStateException(s"Cannot read the state of ${summary.input} again"))
      (summary, (a: Aggregate) => splice(a, slotted, if (summary.matches(a)) state else again()))
    }
  }

  private def splice(a: Aggregate, slotted: Seq[Slot], state: DataFrame): LogicalPlan = {
    val relation = state.queryExecution.analyzed
    def column(name: String): Attribute =
      relation.output.find(_.name == name).getOrElse(throw new IllegalStateException(s"State lacks column $name"))
    val projected = a.aggregateExpressions.zip(slotted).map { case (out, slot) =>
      val read = slot match {
        case Key(j)   => column(s"k$j")
        case Value(i) => column(s"v$i")
      }
      require(read.dataType == out.dataType, s"State column ${read.name} is ${read.dataType}, not ${out.dataType}")
      Alias(read, out.name)(exprId = out.exprId, qualifier = out.qualifier, explicitMetadata = Some(out.metadata))
    }
    Project(projected, relation)
  }
}
