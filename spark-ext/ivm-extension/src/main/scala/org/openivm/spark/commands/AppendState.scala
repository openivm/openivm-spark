package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Ascending,
  Attribute,
  CreateNamedStruct,
  EqualNullSafe,
  EqualTo,
  ExprId,
  Expression,
  GreaterThanOrEqual,
  LessThanOrEqual,
  Literal,
  NamedExpression,
  NullsFirst,
  RowNumber,
  SortOrder,
  SubqueryExpression,
  WindowExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  BoolAnd,
  BoolOr,
  Complete,
  Count,
  CountIf,
  Max,
  Min,
  Sum
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LocalRelation,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, ShortType, StringType}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.{AppendStateTargetIndexStore, FeatureGate, RefreshTypeCode}

import java.util.UUID
import scala.util.Try

/** Refreshes a view whose every input skips change commits from the view's own rows or kept state (#522).
  *
  * Between resets such an input only grows: a refresh's accepted rows are those its view last read plus the rows its
  * feed appended. When the view keeps the first row of each partition of a `ROW_NUMBER`, or groups counts, integral
  * sums and extremes, over projections, filters and `UNION ALL` of those inputs, each key the appends reach takes its
  * new row from its stored row and the appended rows alone. One `MERGE` inserts a new key,
  * replaces a stored winner that an appended row now ranks before, or adds an appended count, sum or extreme to a stored
  * group. A view of per-key aggregates its rows don't hold, such as a `MAX_BY` of each key alone or joined to another
  * on that key, keeps each aggregate as a maintained summary of its input instead where summaries are enabled, and replaces the reached keys' rows
  * recomputed from the summaries. Either way the refresh reads none of the inputs' history. A reset, a replacement, an
  * AUTO rebuild or a resumed input arrives as an overwrite, which recomputes the view and never reaches this path. Any
  * other view or refresh keeps its plan, and the refresh profile and evidence say why under `append_state`.
  */
private[commands] object AppendState extends Logging {
  import ClockedCdf.{Inputs, Plan, Update}

  val Step = "append_state"

  private val mapper = new ObjectMapper()

  /** How a stored column of a grouped view takes its new value from its stored row and the appended rows' group. */
  private sealed trait Measure
  private case object GroupKey extends Measure
  private case object Counted  extends Measure
  private case object Summed   extends Measure
  private case object Greatest extends Measure
  private case object Least    extends Measure

  /** A term of a ranking's order, rebuilt from the stored columns: a column, or a struct of terms. */
  private sealed trait Term
  private final case class Stored(column: String)              extends Term
  private final case class Struct(fields: Seq[(String, Term)]) extends Term

  /** A view this path maintains, and the stored columns that identify a key. */
  private sealed trait Shape {
    def name: String
    def keys: Seq[String]
  }

  /** A view kept as its own rows: its query `root` and the row-local `input` its top operator reads. */
  private sealed trait Kept extends Shape {
    def root: LogicalPlan
    def input: LogicalPlan
  }

  private final case class Ranked(
      root: LogicalPlan,
      input: LogicalPlan,
      keys: Seq[String],
      order: Seq[(Term, SortOrder)]
  ) extends Kept {
    def name: String = "ranked"
  }

  private final case class Grouped(
      root: LogicalPlan,
      input: LogicalPlan,
      keys: Seq[String],
      measures: Seq[(String, Measure)]
  ) extends Kept {
    def name: String = "grouped"
  }

  /** A view of `aggregates` that each group by one shared key, alone or joined on it, each kept as a maintained summary
    * of its input: an output row of a key reads only that key's row of each aggregate.
    */
  private final case class Summarized(
      root: LogicalPlan,
      keys: Seq[String],
      aggregates: Seq[Aggregate],
      summaries: Seq[MaintainedReads.Summary]
  ) extends Shape {
    def name: String = "summarized"
  }

  /** The update of a refresh whose every input is append-only, from the view's query as written, or None to keep
    * `plan`'s.
    */
  def changes(plan: Plan, definition: LogicalPlan, input: Inputs, partitions: Seq[String]): Option[Update] = {
    val sources = input.meta.sourceTables
    // Clock windows keep their own state of skipping inputs, and other plans read no input whole.
    val keyed =
      plan.refreshType == RefreshTypeCode.WindowPartition || plan.refreshType == RefreshTypeCode.GroupRecompute
    if (
      !keyed || input.batches.isEmpty || sources.isEmpty ||
      !sources.forall(s => input.policies.get(s).exists(_.skip))
    ) return None
    val spark = input.spark
    val chosen = for {
      _ <- check(FeatureGate.appendStateEnabled(spark), "disabled")
      _ <- check(input.insertOnly, "not_append_only")
      _ <- check(
        !input.reconcileOwners && input.originalTables.isEmpty && input.agedPrior.isEmpty && !input.checkOutput,
        "prior_reads"
      )
      query <- Try(InlineCTE(alwaysInline = true)(definition)).toOption
        .filter(q => q.output.map(a => a.name -> a.dataType) == plan.frozen.output.map(a => a.name -> a.dataType))
        .toRight("plan")
      clocked    = EvaluationClock.dependsOn(query)
      maintained = if (clocked) plan.frozen else query
      _        <- check(!EvaluationClock.dependsOn(maintained), "clock")
      _        <- check(tieFree(input, query), "tie_dependent")
      sourceOf <- WindowRefreshSources.resolve(spark, sources).toRight("ambiguous_inputs")
      shape    <- shaped(spark, maintained, sourceOf, FeatureGate.appendStateSummariesEnabled(spark))
      _ <- check(!clocked || (shape.isInstanceOf[Ranked] && CalendarRanking.winnersSurvive(plan, input)), "clock")
      // A retained copy already supports keyed repair; a cold summary would aggregate its entire history instead.
      _     <- check(!shape.isInstanceOf[Summarized] || !input.policies.values.exists(_.retainedCopy), "retained_copy")
      write <- prepared(input, shape, sourceOf, partitions)
    } yield (shape, write, !clocked && shape.isInstanceOf[Kept])
    chosen match {
      case Left(reason) =>
        record(input, mapper.createObjectNode().put("applied", false).put("reason", reason))
        None
      case Right((shape, write, keepsHistory)) =>
        val node = mapper.createObjectNode().put("applied", true).put("shape", shape.name)
        val keys = node.putArray("keys")
        shape.keys.foreach(keys.add(_))
        record(input, node)
        logInfo(s"[openivm-mv] ${input.meta.name} refreshes its ${shape.name} rows from its state and appends")
        Some(Update(plan.reason, write, keepsHistory = keepsHistory))
    }
  }

  // A view kept as its own rows when its top operator allows, else as maintained summaries where those are enabled. A
  // view that is neither gives the first reason, unless its top is no operator its own rows can keep.
  private def shaped(
      spark: SparkSession,
      query: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      summaries: Boolean
  ): Either[String, Shape] =
    analyze(query, sourceOf) match {
      case Left(kept) =>
        summarized(spark, MaintainedReads.normalized(query), sourceOf) match {
          case Right(_) if !summaries => Left("summaries_disabled")
          case found                  => found.left.map(other => if (kept == "query_shape") other else kept)
        }
      case shape => shape
    }

  /** The write of `shape`'s update, built from this refresh's appends. */
  private def prepared(
      input: Inputs,
      shape: Shape,
      sourceOf: LogicalPlan => Option[String],
      partitions: Seq[String]
  ): Either[String, () => Unit] = shape match {
    case kept: Kept =>
      appended(input, kept.input, sourceOf).map { delta =>
        val rows = kept.root.transformDown { case node if node eq kept.input => delta }
        () => merge(input, kept, StreamingDatasetAccess.ofRows(input.spark, rows), partitions)
      }
    case s: Summarized =>
      val key = s.keys.head
      all(s.aggregates) { a =>
        appended(input, a.child, sourceOf).map(delta => Project(Seq(Alias(a.groupingExpressions.head, key)()), delta))
      }.flatMap { reached =>
        check(reached.map(_.output.head.dataType).distinct.size == 1, "group_key").map { _ => () =>
          {
            val spark = input.spark
            val keys =
              StreamingDatasetAccess.ofRows(spark, Distinct(if (reached.size == 1) reached.head else Union(reached)))
            val rows = MaintainedReads.withRankedAggregates(
              MaintainedReads.rows(input, s.root, s.summaries, 0L)
            )
            WindowActiveKeys.replaceKeys(input.target, keys, UnionRepairKeys.restrict(rows, keys))
          }
        }
      }
  }

  private def check(holds: Boolean, reason: String): Either[String, Unit] = if (holds) Right(()) else Left(reason)

  private def all[A, B](items: Seq[A])(f: A => Either[String, B]): Either[String, Seq[B]] =
    items.foldLeft[Either[String, Vector[B]]](Right(Vector.empty)) { (done, item) =>
      done.flatMap(found => f(item).map(found :+ _))
    }

  private def record(input: Inputs, node: ObjectNode): Unit =
    input.profile.appendStep(Step, mapper.writeValueAsString(node), 0L)

  // A tie broken either way could pick another winner than the stored one, so only a view CREATE found tie-free, or
  // whose plan is tie-free now when CREATE recorded nothing, keeps its winners.
  private def tieFree(input: Inputs, frozen: LogicalPlan): Boolean =
    input.meta.properties.get(TieOrder.DependentKey) match {
      case Some(recorded) => recorded.trim.equalsIgnoreCase("false")
      case None           => Try(TieOrder.findings(input.spark, frozen).isEmpty).getOrElse(false)
    }

  private def local(e: Expression): Boolean =
    AppendOnlyProjection.rowLocal(e) && !e.exists(FullSourceSnapshot.changesWithoutCommit)

  /** Whether `plan` reads the appended rows of its inputs row by row: projections, filters and UNION ALL of them. */
  private def linear(plan: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Boolean =
    sourceOf(plan).isDefined || (plan match {
      case p: Project       => p.projectList.forall(local) && linear(p.child, sourceOf)
      case f: Filter        => local(f.condition) && linear(f.child, sourceOf)
      case s: SubqueryAlias => linear(s.child, sourceOf)
      case u: Union         => !u.byName && !u.allowMissingCol && u.children.forall(linear(_, sourceOf))
      case _                => false
    })

  /** The stored column each attribute below `list` keeps as is, from the stored columns of the attributes it outputs.
    * A column the projection computes, or one that repeats another, keeps none.
    */
  private def through(list: Seq[NamedExpression], exposed: Map[ExprId, String]): Map[ExprId, String] =
    list.foldLeft(Map.empty[ExprId, String]) { (kept, item) =>
      (exposed.get(item.exprId), item) match {
        case (Some(name), a: Attribute) if !kept.contains(a.exprId)           => kept + (a.exprId -> name)
        case (Some(name), Alias(a: Attribute, _)) if !kept.contains(a.exprId) => kept + (a.exprId -> name)
        case _                                                                => kept
      }
    }

  private def analyze(root: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Either[String, Shape] = {
    // `exposed` maps each attribute of `node` the view stores as is to its stored column; `complete` holds while every
    // stored column is one of them.
    @scala.annotation.tailrec
    def descend(
        node: LogicalPlan,
        exposed: Map[ExprId, String],
        complete: Boolean,
        rank: Option[Expression]
    ): Either[String, Shape] = node match {
      case p: Project if p.projectList.forall(local) =>
        val next = through(p.projectList, exposed)
        // A projection that renames the rank, as an inlined CTE reference can, passes the filter on under its child.
        val renamed = p.projectList.collect { case a @ Alias(child: Attribute, _) => a.exprId -> child }.toMap
        val carried = rank.map(_.transform { case a: Attribute if renamed.contains(a.exprId) => renamed(a.exprId) })
        descend(p.child, next, complete && next.size == exposed.size, carried)
      case s: SubqueryAlias                                => descend(s.child, exposed, complete, rank)
      case f: Filter if rank.isEmpty && local(f.condition) => descend(f.child, exposed, complete, Some(f.condition))
      case w: Window          => rank.toRight("unranked_window").flatMap(ranked(root, w, _, exposed, sourceOf))
      case _ if rank.nonEmpty => Left("filtered_rows")
      case _ if !complete     => Left("computed_column")
      case a: Aggregate       => grouped(root, a, exposed, sourceOf)
      case _                  => Left("query_shape")
    }
    val stored = root.output.map(a => a.exprId -> a.name).toMap
    descend(root, stored, stored.size == root.output.size, None)
  }

  private def firstRow(condition: Expression, rank: Attribute): Boolean = {
    def ranks(e: Expression): Boolean = e match {
      case a: Attribute => a.exprId == rank.exprId
      case _            => false
    }
    def one(e: Expression): Boolean = e match {
      case Literal(1, IntegerType) => true
      case _                       => false
    }
    condition match {
      case EqualTo(l, r)            => (ranks(l) && one(r)) || (one(l) && ranks(r))
      case LessThanOrEqual(l, r)    => ranks(l) && one(r)
      case GreaterThanOrEqual(l, r) => one(l) && ranks(r)
      case _                        => false
    }
  }

  // The expression each projection above the input's first UNION ALL defines an attribute by.
  private def definitions(plan: LogicalPlan): Map[ExprId, Expression] = plan match {
    case p: Project       => definitions(p.child) ++ p.projectList.collect { case a: Alias => a.exprId -> a.child }
    case f: Filter        => definitions(f.child)
    case s: SubqueryAlias => definitions(s.child)
    case _                => Map.empty
  }

  // An ordering term rebuilt from the stored columns, through the projections that derive it from them.
  private def term(e: Expression, stored: Map[ExprId, String], derived: Map[ExprId, Expression]): Option[Term] =
    e match {
      case a: Attribute =>
        stored.get(a.exprId).map(Stored(_): Term).orElse(derived.get(a.exprId).flatMap(term(_, stored, derived)))
      case s: CreateNamedStruct =>
        val names  = s.nameExprs.collect { case Literal(name, StringType) if name != null => name.toString }
        val fields = s.valExprs.flatMap(term(_, stored, derived))
        if (names.size == s.nameExprs.size && fields.size == s.valExprs.size) Some(Struct(names.zip(fields)))
        else None
      case _ => None
    }

  private def ranked(
      root: LogicalPlan,
      w: Window,
      condition: Expression,
      exposed: Map[ExprId, String],
      sourceOf: LogicalPlan => Option[String]
  ): Either[String, Shape] =
    for {
      rank <- (w.windowExpressions match {
        case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => Right(a.toAttribute)
        case _                                                    => Left("window_functions")
      })
      _ <- check(firstRow(condition, rank), "rank_filter")
      _ <- check(w.partitionSpec.nonEmpty, "unpartitioned_rank")
      _ <- check(linear(w.child, sourceOf), "input_shape")
      keys <- all(w.partitionSpec) {
        case a: Attribute if exposed.contains(a.exprId) && CdfNetChangeGrouping.lossless(a.dataType) =>
          Right(exposed(a.exprId))
        case _ => Left("partition_key")
      }
      derived = definitions(w.child)
      order <- all(w.orderSpec)(o => term(o.child, exposed, derived).map(_ -> o).toRight("order_not_reconstructible"))
    } yield Ranked(root, w.child, keys, order)

  private def integral(e: Expression): Boolean = e.dataType match {
    case ByteType | ShortType | IntegerType | LongType => true
    case _                                             => false
  }

  // An aggregate whose value over appended rows combines with its stored value into its value over both.
  private def measure(e: Expression): Option[Measure] = e match {
    case ae: AggregateExpression if ae.mode == Complete && !ae.isDistinct && ae.filter.forall(local) =>
      ae.aggregateFunction match {
        case _: Count | _: CountIf => Some(Counted)
        // The MERGE adds in the session's arithmetic, which only a sum created under it shares.
        case s: Sum if s.dataType == LongType && integral(s.child) && s == new Sum(s.child) => Some(Summed)
        case _: Max | _: BoolOr                                                             => Some(Greatest)
        case _: Min | _: BoolAnd                                                            => Some(Least)
        case _                                                                              => None
      }
    case _ => None
  }

  private def grouped(
      root: LogicalPlan,
      a: Aggregate,
      exposed: Map[ExprId, String],
      sourceOf: LogicalPlan => Option[String]
  ): Either[String, Shape] =
    for {
      _ <- check(a.groupingExpressions.nonEmpty, "global_aggregate")
      _ <- check(linear(a.child, sourceOf), "input_shape")
      columns <- all(a.aggregateExpressions.filter(e => exposed.contains(e.exprId))) { item =>
        val name = exposed(item.exprId)
        val value = item match {
          case Alias(child, _) => child
          case other           => other
        }
        if (!a.groupingExpressions.exists(_.semanticEquals(value)))
          measure(value).map(name -> _).toRight("aggregate")
        else if (CdfNetChangeGrouping.lossless(item.dataType)) Right(name -> (GroupKey: Measure))
        else Left("group_key")
      }
      // A group the view stores no key of could share its stored key with another.
      _ <- check(
        a.groupingExpressions.forall { g =>
          a.aggregateExpressions.exists { e =>
            exposed.contains(e.exprId) && (e match {
              case Alias(child, _) => child.semanticEquals(g)
              case other           => other.semanticEquals(g)
            })
          }
        },
        "group_key"
      )
    } yield Grouped(root, a.child, columns.collect { case (name, GroupKey) => name }, columns)

  /** The aggregates below `node` that each group by the one expression `key` holds, through projections and filters
    * that keep `key` and joins on its equality with one more such aggregate: each output row of a key then reads only
    * that key's row of each aggregate.
    */
  private def perKey(node: LogicalPlan, key: Attribute): Option[Seq[Aggregate]] = node match {
    case p: Project if p.projectList.forall(local) =>
      p.projectList.find(_.exprId == key.exprId).flatMap {
        case a: Attribute           => perKey(p.child, a)
        case Alias(a: Attribute, _) => perKey(p.child, a)
        case _                      => None
      }
    case f: Filter if local(f.condition) => perKey(f.child, key)
    case s: SubqueryAlias                => perKey(s.child, key)
    case j: Join if (j.joinType == Inner || j.joinType == LeftOuter) && j.left.outputSet.contains(key) =>
      val other = j.condition.collect {
        case EqualTo(l: Attribute, r: Attribute) if l.exprId == key.exprId       => r
        case EqualTo(r: Attribute, l: Attribute) if l.exprId == key.exprId       => r
        case EqualNullSafe(l: Attribute, r: Attribute) if l.exprId == key.exprId => r
        case EqualNullSafe(r: Attribute, l: Attribute) if l.exprId == key.exprId => r
      }
      for {
        r     <- other.filter(a => j.right.outputSet.contains(a))
        left  <- perKey(j.left, key)
        right <- perKey(j.right, r)
      } yield left ++ right
    case a: Aggregate if a.groupingExpressions.size == 1 =>
      a.aggregateExpressions
        .find(_.exprId == key.exprId)
        .filter {
          case Alias(child, _) => child.semanticEquals(a.groupingExpressions.head)
          case other           => other.semanticEquals(a.groupingExpressions.head)
        }
        .map(_ => Seq(a))
    case _ => None
  }

  // The topmost read of each input, as maintained summaries take their reads.
  private def reads(plan: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Seq[(String, LogicalPlan)] =
    sourceOf(plan) match {
      case Some(name) => Seq(name -> plan)
      case None =>
        plan.children.flatMap(reads(_, sourceOf)) ++
          plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan }).flatMap(reads(_, sourceOf))
    }

  private def summarized(
      spark: SparkSession,
      root: LogicalPlan,
      sourceOf: LogicalPlan => Option[String]
  ): Either[String, Shape] = {
    val keyed = root.output.iterator
      .filter(a => CdfNetChangeGrouping.lossless(a.dataType))
      .flatMap(a => perKey(root, a).map(a -> _))
      .toSeq
      .headOption
    for {
      found <- keyed.toRight("query_shape")
      key        = found._1
      aggregates = found._2
      _ <- check(aggregates.forall(a => linear(a.child, sourceOf)), "input_shape")
      whole     = reads(root, sourceOf)
      detection = MaintainedReads.withRankedAggregates(MaintainedReads.detect(spark, root, sourceOf, whole, Nil))
      _ <- check(whole.forall { case (_, read) => detection.covered.contains(read) }, "unsummarized_read")
      _ <- check(detection.summaries.forall(_.shape == "aggregate"), "summary_shape")
      _ <- check(aggregates.forall(a => detection.summaries.exists(_.matches(a))), "unsummarized_aggregate")
    } yield Summarized(root, Seq(key.name), aggregates, detection.summaries)
  }

  /** `input` over the rows this refresh's inputs appended, under `input`'s own output attributes. An input without
    * changes reads no rows; a change row that isn't an append fails the refresh instead of being read as one.
    */
  private def appended(
      input: Inputs,
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String]
  ): Either[String, LogicalPlan] = {
    val resolver = input.spark.sessionState.conf.resolver
    val feeds = input.batches.groupBy(_.baseTable).map { case (name, batches) =>
      val rows = batches.map(input.read).reduce(_.unionByName(_))
      val appends = rows
        .where(
          when(NetProjection.changeWeight === 1, lit(true))
            .otherwise(raise_error(lit(s"A change of append-only input $name is not an append")))
        )
        .drop("_change_type")
      name -> appends.queryExecution.analyzed
    }
    val rebound = AppendOnlyProjection.rewriteInputs(plan, allowUnion = true) { leaf =>
      sourceOf(leaf).flatMap { name =>
        feeds.get(name) match {
          case None => Some(LocalRelation(leaf.output.map(_.newInstance())))
          case Some(feed) =>
            val columns =
              leaf.output.map(a => feed.output.find(b => resolver(b.name, a.name) && b.dataType == a.dataType))
            if (columns.exists(_.isEmpty)) None
            else Some(Project(columns.flatten.zip(leaf.output).map { case (b, a) => Alias(b, a.name)() }, feed))
        }
      }
    }
    rebound
      .filter(_.output.map(_.dataType) == plan.output.map(_.dataType))
      .toRight("input_columns")
      .map { rows =>
        Project(
          plan.output.zip(rows.output).map { case (o, n) =>
            Alias(n, o.name)(exprId = o.exprId, qualifier = o.qualifier)
          },
          rows
        )
      }
  }

  private def quote(name: String): String = DistinctPresence.quote(name)

  private def column(side: String, name: String): String = s"$side.${quote(name)}"

  private def rendered(term: Term, side: String): String = term match {
    case Stored(name) => column(side, name)
    case Struct(fields) =>
      fields
        .map { case (name, value) => s"${Literal(name).sql}, ${rendered(value, side)}" }
        .mkString("named_struct(", ", ", ")")
  }

  // Whether the window's ordering puts `x` strictly before `y` in this term.
  private def precedes(x: String, y: String, order: SortOrder): String = {
    val nulls =
      if (order.nullOrdering == NullsFirst) s"$x IS NULL AND $y IS NOT NULL" else s"$x IS NOT NULL AND $y IS NULL"
    val values = if (order.direction == Ascending) s"$x < $y" else s"$x > $y"
    s"(($nulls) OR coalesce($values, false))"
  }

  /** Whether the appended winner `s` ranks before the stored winner `t`. Equal terms keep `t`: a tie-free ordering only
    * ties rows the view stores alike.
    */
  private def ranksBefore(order: Seq[(Term, SortOrder)]): String =
    order.indices
      .map { i =>
        val ties = order.take(i).map { case (term, o) =>
          val (s, t) = (rendered(term, "s"), rendered(term, "t"))
          s"NOT ${precedes(s, t, o)} AND NOT ${precedes(t, s, o)}"
        }
        val (term, o) = order(i)
        (ties :+ precedes(rendered(term, "s"), rendered(term, "t"), o)).mkString("(", " AND ", ")")
      }
      .mkString(" OR ")

  private def combined(name: String, measure: Measure): String = {
    val (t, s) = (column("t", name), column("s", name))
    measure match {
      case Counted  => s"$t + $s"
      case Summed   => s"CASE WHEN $t IS NULL THEN $s WHEN $s IS NULL THEN $t ELSE $t + $s END"
      case Greatest => s"greatest($t, $s)"
      case Least    => s"least($t, $s)"
      case GroupKey => t
    }
  }

  /** Replace only touched rows of an unpartitioned target whose complete key index is valid at its current version. */
  private def tryIndexedMerge(input: Inputs, shape: Kept, rows: DataFrame): Boolean = {
    val spark  = input.spark
    val log    = DeltaLog.forTable(spark, new Path(input.meta.location))
    val head   = log.update()
    val schema = rows.schema
    if (
      head.metadata.partitionColumns.nonEmpty || !AppendStateTargetIndex.compatibleSchema(head.metadata.schema, schema)
    )
      return false
    if (!LocatedReplace.canLocate(spark, head, 0L, allowDistributed = true, schema.fieldNames.toSeq)) return false
    val view       = MvCommandHelper.metaName(input.meta.name)
    val targetRows = AppendStateTargetIndex.targetLogicalRows(head).getOrElse(return false)
    val allowSeed  = AppendStateTargetIndex.allowAutomaticSeed(targetRows)
    def indexReady(seed: Boolean): Boolean =
      AppendStateTargetIndex.loadOrSeed(
        spark,
        view,
        input.meta.location,
        head,
        schema,
        shape.keys,
        allowSeed = seed
      )
    val readyBeforeKeys = !allowSeed && indexReady(seed = false)
    if (!allowSeed && !readyBeforeKeys) return false
    val touched = AppendStateTargetIndex.changedKeys(rows, shape.keys).getOrElse(return false)
    if (touched.isEmpty) return true
    if (!AppendStateTargetIndex.belowTouchLimit(targetRows, touched.size.toLong)) return false
    val ready = readyBeforeKeys || indexReady(seed = allowSeed)
    if (!ready) return false

    val source   = s"openivm_append_source_${UUID.randomUUID().toString.replace("-", "_")}"
    val target   = s"openivm_append_index_${UUID.randomUUID().toString.replace("-", "_")}"
    val keysView = s"openivm_append_keys_${UUID.randomUUID().toString.replace("-", "_")}"
    val lookupToken = AppendStateTargetIndex
      .lookupTokenAt(spark, view, input.meta.location, head, schema, shape.keys, touched)
      .getOrElse(return false)
    val stored = AppendStateTargetIndex.frame(spark, schema, lookupToken.entries)
    rows.createOrReplaceTempView(source)
    stored.createOrReplaceTempView(target)
    try {
      val on      = shape.keys.map(k => s"${column("t", k)} <=> ${column("s", k)}").mkString(" AND ")
      val columns = schema.fieldNames.toSeq
      val projected = shape match {
        case _: Ranked => columns.map(c => s"${column("s", c)} AS ${quote(c)}")
        case grouped: Grouped =>
          val measures = grouped.measures.toMap
          columns.map { c =>
            val value = measures.get(c) match {
              case Some(GroupKey) => column("s", c)
              case Some(measure) =>
                s"CASE WHEN t.${quote(AppendStateTargetIndex.FileColumn)} IS NULL THEN " +
                  s"${column("s", c)} ELSE ${combined(c, measure)} END"
              case None => column("s", c)
            }
            s"$value AS ${quote(c)}"
          }
      }
      val rowFilter = shape match {
        case ranked: Ranked =>
          s"WHERE t.${quote(AppendStateTargetIndex.FileColumn)} IS NULL OR (${ranksBefore(ranked.order)})"
        case grouped: Grouped =>
          val changes = grouped.measures.collect { case (name, measure) if measure != GroupKey => name -> measure }
          if (changes.isEmpty) s"WHERE t.${quote(AppendStateTargetIndex.FileColumn)} IS NULL"
          else {
            val unchanged = changes
              .map { case (name, measure) =>
                s"(${combined(name, measure)}) <=> ${column("t", name)}"
              }
              .mkString(" AND ")
            s"WHERE t.${quote(AppendStateTargetIndex.FileColumn)} IS NULL OR NOT ($unchanged)"
          }
      }
      val candidate = spark.sql(
        s"SELECT ${projected.mkString(", ")}, " +
          s"t.${quote(AppendStateTargetIndex.FileColumn)} AS ${quote(AppendStateTargetIndex.FileColumn)}, " +
          s"t.${quote(AppendStateTargetIndex.PositionColumn)} AS ${quote(AppendStateTargetIndex.PositionColumn)} " +
          s"FROM ${quote(source)} AS s LEFT JOIN ${quote(target)} AS t ON $on $rowFilter"
      )
      val writeRows = candidate.select(columns.map(c => col(quote(c))): _*).persist(StorageLevel.MEMORY_AND_DISK)
      try {
        if (writeRows.take(1).isEmpty) {
          return true
        }
        val changedOption = AppendStateTargetIndex.changedKeys(writeRows, shape.keys)
        val changed       = changedOption.getOrElse(return false)
        val keyColumns    = shape.keys.map(k => col(quote(k))).toArray
        writeRows.select(keyColumns.toSeq: _*).distinct().createOrReplaceTempView(keysView)
        val removed = spark.sql(
          s"SELECT ${columns.map(c => s"t.${quote(c)} AS ${quote(c)}").mkString(", ")}, " +
            s"t.${quote(AppendStateTargetIndex.FileColumn)}, t.${quote(AppendStateTargetIndex.PositionColumn)} " +
            s"FROM ${quote(target)} AS t INNER JOIN ${quote(keysView)} AS k ON " +
            shape.keys.map(k => s"${column("t", k)} <=> ${column("k", k)}").mkString(" AND ")
        )
        val writers = writeRows.rdd.getNumPartitions.min(spark.sparkContext.defaultParallelism).max(1)
        LocatedReplace.commitIndexed(
          log,
          head,
          removed,
          writeRows,
          writers,
          AppendStateTargetIndex.fileCounts(spark, view)
        ) match {
          case None => false
          case Some((_, files)) =>
            val next = log.update()
            val indexed = AppendStateTargetIndex.update(
              spark,
              view,
              input.meta.location,
              head,
              next,
              schema,
              shape.keys,
              changed,
              lookupToken,
              files
            )
            if (!indexed && (next.version != head.version || files.nonEmpty))
              AppendStateTargetIndexStore.clear(spark, view)
            true
        }
      } finally writeRows.unpersist()
    } finally {
      spark.catalog.dropTempView(keysView)
      spark.catalog.dropTempView(target)
      spark.catalog.dropTempView(source)
    }
  }

  /** One MERGE of the appended rows' result, `rows`, into the view: a new key is inserted, and a stored key keeps its
    * row unless the appended rows change it.
    */
  private def merge(input: Inputs, shape: Kept, rows: DataFrame, partitions: Seq[String]): Unit = {
    if (tryIndexedMerge(input, shape, rows)) return
    val spark   = input.spark
    val source  = s"openivm_append_${UUID.randomUUID().toString.replace("-", "_")}"
    val columns = rows.schema.fieldNames.toSeq
    val on      = shape.keys.map(k => s"${column("t", k)} <=> ${column("s", k)}").mkString(" AND ")
    val matched = shape match {
      case r: Ranked =>
        Some(
          s"WHEN MATCHED AND (${ranksBefore(r.order)}) THEN UPDATE SET " +
            columns.map(c => s"${quote(c)} = ${column("s", c)}").mkString(", ")
        )
      case g: Grouped =>
        val values = g.measures.collect { case (name, m) if m != GroupKey => name -> combined(name, m) }
        if (values.isEmpty) None
        else
          Some(
            s"WHEN MATCHED AND NOT (${values.map { case (c, v) => s"($v) <=> ${column("t", c)}" }.mkString(" AND ")}) " +
              s"THEN UPDATE SET ${values.map { case (c, v) => s"${quote(c)} = $v" }.mkString(", ")}"
          )
    }
    // With deletion vectors Delta tests the null-safe ON condition again on null-padded rows, where an unmatched
    // all-NULL key would match, as in WindowActiveKeys.replaceKeys. Only a result that holds such a key writes
    // copy-on-write, which rewrites every file holding a key the MERGE matches, so the result is kept to look.
    val nullable = shape.keys.forall(k => rows.schema(k).nullable)
    val layout = shape.keys
      .filter(k =>
        partitions.contains(k) && (rows.schema(k).dataType match {
          case ByteType | ShortType | IntegerType | LongType => true
          case _                                             => false
        })
      )
      .take(1)
    val cache = nullable || layout.nonEmpty
    val kept  = if (cache) rows.persist(StorageLevel.MEMORY_AND_DISK) else rows
    try {
      // A static target-only predicate lets Delta prune before matching. Use only partition columns that
      // participate in the null-safe key; a payload partition can differ between the old and new winner.
      val scope =
        if (layout.isEmpty) None
        else {
          val keys = kept.select(layout.map(k => col(quote(k))): _*).distinct()
          WindowActiveKeys.literalPredicate(keys, layout, maxRows = 64, maxBytes = 8192, qualifier = "t.")
        }
      val sql =
        s"MERGE INTO ${input.target} AS t USING ${quote(source)} AS s ON $on " +
          scope.fold("")(p => s"AND ($p) ") + matched.fold("")(_ + " ") +
          s"WHEN NOT MATCHED THEN INSERT (${columns.map(quote).mkString(", ")}) " +
          s"VALUES (${columns.map(column("s", _)).mkString(", ")})"
      val overrides =
        if (nullable && !kept.where(shape.keys.map(k => col(quote(k)).isNull).reduce(_ && _)).isEmpty)
          Map("spark.databricks.delta.merge.deletionVectors.persistent" -> "false")
        else Map.empty[String, String]
      kept.createOrReplaceTempView(source)
      try MvCommandHelper.withSessionConf(spark, overrides)(spark.sql(sql).collect())
      finally spark.catalog.dropTempView(source)
    } finally if (cache) kept.unpersist()
    ()
  }
}
