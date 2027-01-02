package org.openivm.spark.commands

import org.openivm.spark.common.SparkRelease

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
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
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
import org.openivm.spark.common.DeltaCommits._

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
  * and MIN Spark runs them as ([[normalized]]), and a COUNT(DISTINCT) once split as Spark splits it
  * ([[splitDistinct]]). Its state at an input version holds that aggregate over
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
  final class Policy(
      val mode: String,
      val skip: Boolean,
      val read: Option[Set[String]],
      isManaged: () => Boolean,
      val retainedCopy: Boolean = false
  ) {
    lazy val managed: Boolean = isManaged()
  }

  /** A summarized read of `input`: `node` is the aggregate whose output the state replaces, or the window of a `ranked`
    * read, and `leaf` the read of the input below it. A sliced summary also reads the other inputs of its `slice`.
    */
  final case class Summary(
      input: String,
      node: LogicalPlan,
      leaf: LogicalPlan,
      keys: Seq[String],
      slice: Option[SlicedReads.Slice] = None,
      ranked: Option[RankedReads.Ranked] = None,
      windowed: Option[WindowedReads.Windowed] = None
  ) {
    private val output = node.output.map(_.exprId)

    def matches(plan: LogicalPlan): Boolean = (plan, node) match {
      case (a: Aggregate, _: Aggregate) => a.output.map(_.exprId) == output
      case (w: Window, _: Window)       => w.output.map(_.exprId) == output
      case (f: Filter, original: Filter) =>
        f.output.map(_.exprId) == output && f.condition.semanticEquals(original.condition)
      case _ => false
    }

    def joinedRank: Boolean = node.isInstanceOf[Filter] && slice.nonEmpty
    def shape: String =
      if (joinedRank) "joined_rank"
      else if (windowed.isDefined) "windowed"
      else if (ranked.isDefined) "ranked"
      else if (slice.isDefined) "sliced"
      else "aggregate"

    def inputs: Seq[String] =
      windowed.fold(slice.fold(Seq(input))(_.reads.map(_.input).distinct))(_.reads.map(_._1).distinct)

    def leaves: Seq[LogicalPlan] = windowed.fold(slice.fold(Seq(leaf))(_.reads.map(_.leaf)))(_.reads.map(_._2))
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

  // Only built-ins that finish each input row independently can be replayed on separate change images.
  private[commands] def rowLocal(g: Generate): Boolean = g.generator match {
    case pos: PosExplode                   => pos.child.dataType.isInstanceOf[ArrayType] && plain(pos)
    case _: Stack | _: Explode | _: Inline => plain(g.generator)
    case _                                 => false
  }

  /** The whole read beneath a chain of deterministic row-local transformations. */
  private def chain(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      whole: java.util.Set[LogicalPlan]
  ): Option[(String, LogicalPlan)] =
    sourceOf(plan) match {
      case Some(input) => if (whole.contains(plan)) Some(input -> plan) else None
      case None =>
        plan match {
          case g: Generate if rowLocal(g)                  => chain(g.child, sourceOf, whole)
          case p: Project if p.projectList.forall(plain)   => chain(p.child, sourceOf, whole)
          case f: Filter if plain(f.condition)             => chain(f.child, sourceOf, whole)
          case s: SubqueryAlias                            => chain(s.child, sourceOf, whole)
          case v: View                                     => chain(v.child, sourceOf, whole)
          case e: Expand if e.getTagValue(Split).isDefined => chain(e.child, sourceOf, whole)
          case _                                           => None
        }
    }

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
      spark: SparkSession,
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
              .orElse(slots(a).flatMap(_ => WindowedReads.detect(a.child, sourceOf, candidates)).map { w =>
                val (input, leaf) = w.reads.head
                Summary(input, a, leaf, w.window.partitionSpec.map(render), windowed = Some(w))
              })
              .orElse(SlicedReads.detect(a, sourceOf, candidates).map { slice =>
                val first = slice.reads.find(r => candidates.contains(r.leaf)).get
                Summary(first.input, a, first.leaf, a.groupingExpressions.map(render), Some(slice))
              })
          case f: Filter =>
            RankedReads
              .detect(f, sourceOf, candidates)
              .map(r => Summary(r.input, r.window, r.leaf, r.keys.map(render), ranked = Some(r)))
              .orElse(SlicedReads.joinedRank(spark, f, sourceOf, candidates).map { slice =>
                val first = slice.reads.head
                Summary(first.input, f, first.leaf, Seq(render(slice.column)), Some(slice))
              })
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
        s.windowed
          .map(_.reads)
          .getOrElse(s.slice.fold(Seq(s.input -> s.leaf))(_.reads.collect {
            case r if candidates.contains(r.leaf) => r.input -> r.leaf
          }))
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

  /** Scalar COUNT, MIN and MAX of a positional UNION ALL combine the branches' counts or extrema, even when every
    * branch is empty. Each branch keeps its own ordinary single-source generation at its own pinned version; only
    * their one-row results are combined. Never apply this to a distinct union or aggregate.
    */
  def splitUnionCounts(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): LogicalPlan = {
    def union(p: LogicalPlan): Option[Union] = p match {
      case s: SubqueryAlias                            => union(s.child)
      case u: Union if !u.byName && !u.allowMissingCol => Some(u)
      case _                                           => None
    }
    plan.transformDownWithSubqueries {
      case a: Aggregate if a.groupingExpressions.isEmpty =>
        (a.aggregateExpressions, union(a.child)) match {
          case (Seq(alias @ Alias(ae: AggregateExpression, _)), Some(u)) if supported(ae) =>
            val argument = ae.aggregateFunction match {
              case Count(Seq(value)) if value.isInstanceOf[Attribute] || value == Literal(1) => Some(value)
              case Min(value: Attribute)                                                     => Some(value)
              case Max(value: Attribute)                                                     => Some(value)
              case _                                                                         => None
            }
            argument
              .map { argument =>
                val index = argument match {
                  case column: Attribute => u.output.indexWhere(_.exprId == column.exprId)
                  case _                 => -1
                }
                val reads = u.children.flatMap(chain(_, sourceOf, candidates))
                if ((argument.isInstanceOf[Attribute] && index < 0) || reads.map(_._1).distinct.size != u.children.size)
                  a
                else {
                  val partials = u.children.map { branch =>
                    val value = if (index >= 0) branch.output(index) else argument
                    val measure =
                      ae.aggregateFunction.withNewChildren(Seq(value)).asInstanceOf[AggregateFunction]
                    val name = if (measure.isInstanceOf[Count]) "partial_count" else "partial_extremum"
                    Aggregate(Nil, Seq(Alias(measure.toAggregateExpression(), name)()), branch)
                  }
                  val combined = u.withNewChildren(partials)
                  val total = ae.aggregateFunction match {
                    case _: Count =>
                      Coalesce(Seq(Sum(combined.output.head).toAggregateExpression(), Literal(0L)))
                    case extremum =>
                      extremum
                        .withNewChildren(Seq(combined.output.head))
                        .asInstanceOf[AggregateFunction]
                        .toAggregateExpression()
                  }
                  Aggregate(Nil, Seq(alias.withNewChildren(Seq(total)).asInstanceOf[Alias]), combined)
                }
              }
              .getOrElse(a)
          case _ => a
        }
    }
  }

  /** Marks an Expand that [[splitDistinct]] built, which a summary reads through as it reads through a projection. */
  private val Split = TreeNodeTag[Unit]("openivm.maintainedRead.distinctSplit")

  /** A COUNT(DISTINCT) the split keeps as state: no FILTER, and arguments that are plain and not constant. */
  private def separable(ae: AggregateExpression): Boolean =
    ae.isDistinct && ae.mode == Complete && ae.filter.isEmpty && (ae.aggregateFunction match {
      case c: Count => c.children.nonEmpty && c.children.forall(e => !e.foldable && plain(e))
      case _        => false
    })

  /** `plan` with each aggregate over a whole read among `candidates` that no summary takes (`summarized`), whose keys
    * are plain and whose aggregates are supported or a COUNT(DISTINCT) the split keeps, split as Spark's optimizer
    * splits distinct aggregates: an Expand of each row into one row per argument set of its COUNT(DISTINCT)s and one for
    * its other aggregates, the aggregate of those rows by its keys, those arguments and the set, which a summary keeps
    * as state, and the aggregate of that by its keys, which a refresh computes from the state. A delete that removes the
    * last row of a value removes the value's group, so each count stays exact.
    */
  def splitDistinct(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan],
      summarized: java.util.Set[LogicalPlan]
  ): LogicalPlan =
    plan.transformDownWithSubqueries {
      case a: Aggregate if chain(a.child, sourceOf, candidates).exists { case (_, read) =>
            !summarized.contains(read)
          } =>
        split(a).getOrElse(a)
    }

  private def split(a: Aggregate): Option[Aggregate] = {
    val aggregates = a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    def unique[E <: Expression](es: Seq[E]): Vector[E] =
      es.foldLeft(Vector.empty[E])((seen, e) => if (seen.exists(_.semanticEquals(e))) seen else seen :+ e)
    def at(es: Seq[Expression], e: Expression): Int = es.indexWhere(_.semanticEquals(e))
    def nulled(e: Expression): Expression           = Literal.create(null, e.dataType)
    def named(e: Expression): String = e match {
      case n: NamedExpression => n.name
      case other              => Try(toPrettySQL(other)).getOrElse("key")
    }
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
      expand.setTagValue(Split, ())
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

  // The first operator above a read that a summary does not read through, as `chain` walks it, and why.
  private def why(path: List[Above], sourceOf: LogicalPlan => Option[String], input: String): Option[String] =
    path.dropWhile {
      case Parent(g: Generate)                                 => rowLocal(g)
      case Parent(p: Project)                                  => p.projectList.forall(plain)
      case Parent(f: Filter)                                   => plain(f.condition)
      case Parent(_: SubqueryAlias)                            => true
      case Parent(_: View)                                     => true
      case Parent(e: Expand) if e.getTagValue(Split).isDefined => true
      case _                                                   => false
    } match {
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
          case _: Union  => Some("a UNION combines it with other reads before any aggregate reads it")
          case _: Expand => Some("GROUPING SETS, ROLLUP or CUBE reads it before the aggregate does")
          case g: Generate =>
            Some(s"the generator ${shown(g.generator)} cannot be replayed independently on each changed row")
          case _: Window => Some("a window function reads it before any aggregate does")
          case other     => Some(s"${other.nodeName} reads it before any aggregate does")
        }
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
      .orElse(a.aggregateExpressions.find(e => !slotted(a, e)).map { e =>
        s"the aggregate over it outputs ${shown(e)}, which is neither an aggregate nor a GROUP BY key; compute it " +
          "in an outer query instead"
      })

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
      s.windowed.foreach { _ =>
        val inputs = node.putArray("inputs")
        s.inputs.foreach(input => inputs.add(input))
      }
      s.slice.foreach { slice =>
        node.put("slice", slice.column.name)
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
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)],
      release: String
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
      case (None, None) if summary.windowed.nonEmpty =>
        summary.windowed.get.reads.map(_._1) ++ inputs.flatMap { case (source, policy) =>
          source.name +: signed(source, policy)
        }
      case (None, None) => signed(inputs.head._1, inputs.head._2)
    }
    sha(
      Seq(
        summary.shape match {
          case "windowed"    => "openivm-maintained-read-windowed-v1"
          case "ranked"      => "openivm-maintained-read-ranked-v2"
          case "sliced"      => "openivm-maintained-read-sliced-v2"
          case "joined_rank" => "openivm-maintained-read-joined-rank-v1"
          case _             => "openivm-maintained-read-v2"
        },
        meta.properties.getOrElse(MvMetadata.TargetDeltaTableIdKey, ""),
        meta.querySql,
        index.toString,
        summary.input
      ) ++ content(summary) ++ read ++ baselines(meta, inputs) ++ Seq(
        release,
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

  @volatile private[commands] var exactBuildForTesting = false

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
  private[commands] def firstCommit(spark: SparkSession, path: Path): Option[CommitInfo] =
    Try(
      DeltaLog
        .forTable(spark, path)
        .commits(0L, failOnDataLoss = true)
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
  private def readBy(spark: SparkSession, dir: Path, roots: Seq[String]): Option[Set[String]] = {
    val seen = mutable.Set.empty[String]
    var todo = roots.toList
    while (todo.nonEmpty) {
      val name = todo.head
      todo = todo.tail
      if (seen.add(name))
        named(dir, name) match {
          case Some((g, true)) =>
            val parent = for {
              layer <- layerOf(spark, g, delta = true)
              name  <- layer.parent
              below <- named(dir, name) if below._1.version < g.version
            } yield name
            if (parent.isEmpty) return None
            todo = parent.toList ::: todo
          case Some((_, false)) =>
          case None             => return None
        }
    }
    Some(seen.toSet)
  }

  // A generation is written once. Data-preserving maintenance such as OPTIMIZE may rewrite its files afterwards.
  private[commands] def read(spark: SparkSession, generation: Generation): Option[DataFrame] =
    Try {
      val log      = DeltaLog.forTable(spark, generation.path)
      val snapshot = StatementSnapshots.latest(log)
      require(snapshot.version >= 0L, s"No state at ${generation.path}")
      val preserved = snapshot.version == 0L || log
        .commits(1L, failOnDataLoss = true)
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
    if (columns.exists(_.isEmpty)) None
    else {
      val replacement = Project(columns.flatten, plan)
      val ids         = leaf.output.map(_.exprId)
      var replaced    = false
      val result = chain.transformDown {
        case node if !replaced && node.getClass == leaf.getClass && node.output.map(_.exprId) == ids =>
          replaced = true
          replacement
      }
      if (replaced) Some(result) else None
    }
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
      imagesAt: mutable.Map[(String, Long), DataFrame],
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
      val projected = imagesAt.getOrElseUpdate(
        (source.name, from),
        MvProjectionSource
          .project(
            changes.read(spark),
            source.schema,
            Seq(ChangeType),
            MvProjectionSource.outputNames(spark, source.name)
          )
          .persist(StorageLevel.MEMORY_AND_DISK)
      )
      def signed(images: String*): DataFrame => DataFrame = _.where(col(ChangeType).isin(images: _*))
      val sides = Seq(Seq("insert", "update_postimage"), Seq("delete", "update_preimage")).map { images =>
        over(frozen.child, summary.leaf, signed(images: _*)(projected))
      }
      if (sides.exists(_.isEmpty)) Left("input_columns_changed")
      else
        merge(spark, frozen, values, state, sides.head.get, sides(1).get, delta.getOrElse(save), delta.isDefined)
          .toRight("extremum_deleted")
    }
  }

  private def copiesOf(summaries: Seq[Summary]): Vector[Vector[Summary]] = {
    val copies = mutable.LinkedHashMap.empty[LogicalPlan, Vector[Summary]]
    summaries.foreach { summary =>
      val content = Try(summary.node.canonicalized).getOrElse(summary.node)
      copies(content) = copies.getOrElse(content, Vector.empty) :+ summary
    }
    copies.values.toVector
  }

  private def folderOf(
      input: ClockedCdf.Inputs,
      index: Int,
      summary: Summary,
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)],
      root: Path,
      fs: FileSystem
  ): String = {
    val spark                           = input.spark
    def folder(release: String): String = signature(spark, input.meta, index, summary, inputs, release)
    val current = folder(if (exactBuildForTesting) spark.version else SparkRelease.of(spark, summary.node))
    // Keep an earlier engine's exact-build folder in place; stores need not rename folders atomically.
    Seq(current, folder(spark.version))
      .find(name => Try(fs.exists(new Path(root, name))).getOrElse(false))
      .getOrElse(current)
  }

  /** Read-only state at exactly `cut`, not a newer generation left by an interrupted refresh. */
  def storedAggregate(
      input: ClockedCdf.Inputs,
      summaries: Seq[Summary],
      aggregate: Aggregate,
      cut: CdfCreateSnapshots.Captured
  ): Option[LogicalPlan] = {
    val spark = input.spark
    val root  = rootOf(spark, input.meta.location)
    val fs    = root.getFileSystem(spark.sessionState.newHadoopConf())
    for {
      (group, index) <- copiesOf(summaries).zipWithIndex.find(_._1.exists(_.matches(aggregate)))
      summary = group.head
      if summary.shape == "aggregate"
      (slotted, _) <- slots(aggregate)
      inputs = summary.inputs.flatMap { name =>
        for {
          source <- cut.sources.find(_.name == name)
          policy <- input.policies.get(name)
        } yield (source, policy)
      }
      if inputs.size == summary.inputs.size
      source <- inputs.find(_._1.name == summary.input).map(_._1)
      dir = new Path(root, folderOf(input, index, summary, inputs, root, fs))
      chain <- layered(fs, dir).view
        .filter(_._1.version == source.version)
        .flatMap { case (generation, delta) => chainOf(spark, dir, generation, delta) }
        .headOption
    } yield splice(
      aggregate,
      slotted,
      composed(chain.map(_._2), aggregate.groupingExpressions.indices.map(j => s"k$j"))
    )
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
    def unavailable(summary: Summary, reason: String, version: Long): None.type = {
      recorded += Outcome(summary.input, "unavailable", Some(reason), version, None)
      require(!summary.joinedRank, s"Cannot maintain joined rank for ${summary.inputs.mkString(", ")}: $reason")
      None
    }
    // Spark gives each further copy of an inlined CTE new IDs, so each copy is a summary of its own. Copies keep one
    // state: the first prepares it, and every other copy reads it under its own IDs.
    // Strict, so every summary records its outcome before the outcomes are reported.
    val signed = copiesOf(summaries).zipWithIndex.flatMap { case (group, index) =>
      val summary = group.head
      val inputs = summary.inputs.flatMap { name =>
        for {
          source <- input.pinned.sources.find(_.name == name)
          policy <- input.policies.get(name)
        } yield (source, policy)
      }
      if (inputs.size != summary.inputs.size) unavailable(summary, "no_replay_policy", -1L)
      else Some((group, inputs, folderOf(input, index, summary, inputs, root, fs)))
    }
    // The cut and policy are fixed for each input; summaries can start from different generations.
    val imagesAt = mutable.Map.empty[(String, Long), DataFrame]
    val ready =
      try {
        signed.flatMap { case (group, inputs, folder) =>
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
                  .map(f => (_: Summary) => f)
              case (_, Some(ranked)) =>
                RankedReads
                  .prepare(input, bound, summary, ranked, inputs.head._1, inputs.head._2, dir, fs, recorded)
                  .map(_._2)
              case _ if summary.windowed.nonEmpty =>
                for {
                  pinned            <- locate(bound, summary)
                  unbound           <- locate(frozen, summary)
                  (slotted, values) <- slots(unbound)
                } yield {
                  val generation = WindowedReads.prepare(
                    input,
                    pinned,
                    unbound,
                    summary,
                    inputs,
                    dir,
                    fs,
                    recorded,
                    child => rowsOf(spark, partial(unbound, values, child)),
                    (old, added, removed, save) => merge(spark, unbound, values, old, added, removed, save)
                  )
                  aggregate(a => splice(a, slotted, read(spark, generation).get))
                }
              case _ =>
                prepare(input, bound, frozen, summary, inputs.head._1, inputs.head._2, dir, fs, recorded, imagesAt)
                  .map { case (_, f) => aggregate(f) }
            }
            state match {
              case Some(splice) => group.map(copy => copy -> splice(copy))
              case None         => unavailable(summary, "plan_changed", version).toVector
            }
          } catch {
            case NonFatal(e) =>
              if (summary.joinedRank) throw e
              logWarning(
                s"[openivm-mv] ${input.meta.name} reads ${summary.inputs.mkString(", ")} whole this refresh: $e"
              )
              unavailable(summary, e.getClass.getSimpleName, version).toVector
          }
        }
      } finally imagesAt.valuesIterator.foreach(_.unpersist())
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
      recorded: mutable.ArrayBuffer[Outcome],
      imagesAt: mutable.Map[(String, Long), DataFrame]
  ): Option[(Summary, Aggregate => LogicalPlan)] = {
    val spark = input.spark
    for {
      pinned            <- locate(bound, summary)
      unbound           <- locate(frozen, summary)
      (slotted, values) <- slots(unbound)
    } yield {
      val version = source.version
      val keys    = unbound.groupingExpressions.indices.map(j => s"k$j")
      lazy val whole = list(fs, dir).view
        .filter(_.version <= version)
        .flatMap(g => read(spark, g).map(rows => (g, rows, Vector.empty[(Layer, DataFrame)])))
        .headOption
      // A grouped state may keep each refresh's changed groups as a delta on the generations before it (#529).
      // Admit automatically only above a scan partition and file-open budget, using the readable whole base's
      // checksum or write metrics, never an eager row count or file scan. Measuring a delta would oscillate admission.
      val deltas = keys.nonEmpty && FeatureGate.maintainedDeltasEnabled(
        spark,
        whole.exists { case (g, _, _) =>
          val conf = spark.sessionState.conf
          val bytes = Try(StatementSnapshots.latest(DeltaLog.forTable(spark, g.path)).checksumOpt).toOption.flatten
            .map(_.tableSizeBytes)
            .filter(_ >= 0L)
            .orElse(
              firstCommit(spark, g.path)
                .flatMap(_.operationMetrics)
                .flatMap(_.get("numOutputBytes"))
                .flatMap(n => Try(n.toLong).toOption)
            )
          bytes.exists(_ > math.max(conf.filesMaxPartitionBytes, conf.filesOpenCostInBytes))
        }
      )
      val base =
        if (deltas)
          layered(fs, dir).view
            .filter(_._1.version <= version)
            .flatMap { case (g, delta) =>
              chainOf(spark, dir, g, delta).map(chain => (g, composed(chain.map(_._2), keys), chain))
            }
            .headOption
        else whole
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
            try bridge(input, summary, unbound, values, source, policy, g.version, old, save, imagesAt, write)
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
      // Whole-mode readers also need two whole generations, even if the preceding refresh wrote a delta.
      val (later, upTo) = layered(fs, dir).partition(_._1.version > version)
      val wholeRoots    = if (deltas) Nil else upTo.filterNot(_._2).take(2)
      val roots         = (later ++ upTo.take(2) ++ wholeRoots).map(_._1) ++ base.map(_._1)
      readBy(spark, dir, roots.map(_.path.getName) ++ current.map(_.getName)).foreach { kept =>
        upTo.filterNot { case (g, _) => kept(g.path.getName) }.foreach { case (g, _) => delete(spark, fs, g.path) }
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
      require(
        DataType.equalsIgnoreNullability(read.dataType, out.dataType),
        s"State column ${read.name} is ${read.dataType}, not ${out.dataType}"
      )
      Alias(read, out.name)(exprId = out.exprId, qualifier = out.qualifier, explicitMetadata = Some(out.metadata))
    }
    Project(projected, relation)
  }
}
