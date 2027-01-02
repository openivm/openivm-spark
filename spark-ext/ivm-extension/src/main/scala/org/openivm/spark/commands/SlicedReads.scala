package org.openivm.spark.commands

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{
  ByteType,
  DataType,
  DateType,
  IntegerType,
  LongType,
  ShortType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common.{CdfChangeAvailability, DeltaSourceChanges, MvProjectionSource}
import org.openivm.spark.common.DeltaCommits._

import java.util.UUID
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/** Keeps the groups of an aggregate, sliced by one of its grouping columns, as state a refresh recomputes one slice at
  * a time.
  *
  * The slice column must reach every input read below the aggregate unchanged, through projections, filters and UNION
  * ALL branches, and each filter may read the clock only by comparing that column with it. Every row then belongs to
  * one slice, the slice of an unchanged row keeps its value, and a comparison with the clock changes its outcome only
  * for slices between the values the clock term takes at the two instants. So the groups of a slice that no input
  * change touches and no clock term crosses are the groups the state already holds, and a refresh recomputes only the
  * others, each from all of its rows, whatever its aggregates: floating-point sums too.
  */
private[commands] object SlicedReads extends Logging {

  /** A read of `input` by `leaf`, which carries the slice in `column`. */
  final case class Read(input: String, leaf: LogicalPlan, column: String)

  /** The slice `column`, a grouping attribute of the aggregate, the input reads below it, and the clock terms its
    * filters compare the slice with.
    */
  final case class Slice(column: Attribute, reads: Seq[Read], bounds: Seq[Expression])

  // The input versions and the instant a generation holds the groups at.
  private final case class Cut(versions: Map[String, Long], micros: Long)

  private val SliceColumn = "_ivm_slice"
  // Beyond this many changed slices, the refresh recomputes every slice.
  private val MaxSlices = 10000
  private val mapper    = new com.fasterxml.jackson.databind.ObjectMapper()

  private def sliceable(dataType: DataType): Boolean = dataType match {
    case DateType | TimestampType | TimestampNTZType | ByteType | ShortType | IntegerType | LongType => true
    case _                                                                                           => false
  }

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  /** The clock terms `condition` compares the slice `s` with, when it reads the clock no other way. */
  private def clockTerms(condition: Expression, s: ExprId): Option[Seq[Expression]] = {
    val terms = mutable.ArrayBuffer.empty[Expression]
    def slice(e: Expression): Boolean = e match {
      case a: Attribute => a.exprId == s
      case _            => false
    }
    def term(e: Expression): Boolean = e.foldable && MaintainedReads.clocked(e)
    val rest = condition.transformDown {
      case c: BinaryComparison if slice(c.left) && term(c.right) =>
        terms += c.right
        Literal.TrueLiteral
      case c: BinaryComparison if slice(c.right) && term(c.left) =>
        terms += c.left
        Literal.TrueLiteral
    }
    if (MaintainedReads.plain(rest)) Some(terms.toSeq) else None
  }

  /** The reads below `plan` that carry its output `s` unchanged, with the clock terms its filters compare `s` with. */
  private def trace(
      plan: LogicalPlan,
      s: ExprId,
      sourceOf: LogicalPlan => Option[String],
      joined: Boolean = false
  ): Option[(Seq[Read], Seq[Expression])] =
    sourceOf(plan) match {
      case Some(input) => plan.output.find(_.exprId == s).map(column => (Seq(Read(input, plan, column.name)), Nil))
      case None =>
        plan match {
          case p: Project if p.projectList.forall(MaintainedReads.plain) =>
            p.projectList
              .collectFirst {
                case column: Attribute if column.exprId == s                  => column.exprId
                case alias @ Alias(column: Attribute, _) if alias.exprId == s => column.exprId
              }
              .flatMap(trace(p.child, _, sourceOf, joined))
          case f: Filter =>
            val terms = conjuncts(f.condition).map(clockTerms(_, s))
            if (terms.exists(_.isEmpty)) None
            else
              trace(f.child, s, sourceOf, joined).map { case (reads, bounds) =>
                (reads, terms.flatMap(_.get) ++ bounds)
              }
          case j @ Join(l, r, Inner, Some(EqualTo(a: Attribute, b: Attribute)), _) if joined =>
            val pair =
              if (l.outputSet.contains(a) && r.outputSet.contains(b)) Some(a -> b)
              else if (l.outputSet.contains(b) && r.outputSet.contains(a)) Some(b -> a)
              else None
            pair.flatMap { case (left, right) =>
              if (
                (left.exprId != s && right.exprId != s) || left.dataType != right.dataType || !j.output.exists(
                  _.exprId == s
                )
              ) None
              else
                for {
                  lhs <- trace(l, left.exprId, sourceOf)
                  rhs <- trace(r, right.exprId, sourceOf)
                  if lhs._1.size == 1 && rhs._1.size == 1 && lhs._1.head.input != rhs._1.head.input
                } yield (lhs._1 ++ rhs._1, lhs._2 ++ rhs._2)
            }
          case _: Union if joined => None
          case u: Union if !u.byName && !u.allowMissingCol =>
            val i = u.output.indexWhere(_.exprId == s)
            val branches =
              if (i < 0) Nil else u.children.map(branch => trace(branch, branch.output(i).exprId, sourceOf))
            if (branches.isEmpty || branches.exists(_.isEmpty)) None
            else Some(branches.flatMap(_.get._1) -> branches.flatMap(_.get._2))
          case alias: SubqueryAlias => trace(alias.child, s, sourceOf, joined)
          case view: View           => trace(view.child, s, sourceOf, joined)
          case _                    => None
        }
    }

  /** The slice of `a` when one of its grouping columns qualifies and a read among `candidates` lies below it. */
  def detect(
      a: Aggregate,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): Option[Slice] =
    if (
      !a.groupingExpressions.forall(MaintainedReads.plain) ||
      !a.aggregateExpressions
        .forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e) && !MaintainedReads.clocked(e))
    ) None
    else
      a.groupingExpressions.iterator
        .collect { case column: Attribute if sliceable(column.dataType) => column }
        .flatMap(column =>
          trace(a.child, column.exprId, sourceOf).map { case (reads, bounds) => Slice(column, reads, bounds) }
        )
        .find(_.reads.exists(read => candidates.contains(read.leaf)))

  // Inlining a CTE may copy both the owner and the rank under fresh output IDs.
  private def copiedWindow(plan: LogicalPlan): Option[(Window, Map[ExprId, ExprId])] = plan match {
    case w: Window        => Some(w -> w.output.map(a => a.exprId -> a.exprId).toMap)
    case s: SubqueryAlias => copiedWindow(s.child)
    case p: Project =>
      val direct = UniqueKeys.passThrough(p)
      if (!p.output.forall(a => direct.contains(a.exprId))) None
      else
        copiedWindow(p.child).map { case (w, ids) =>
          w -> direct.flatMap { case (out, in) => ids.get(in).map(out -> _) }
        }
    case _ => None
  }

  /** The join key is also a window partition key on both reads. A change to either side can only
    * displace winners for its old and new keys, even when many rows match on either side.
    */
  def joinedRank(
      spark: SparkSession,
      f: Filter,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): Option[Slice] = for {
    copied <- copiedWindow(f.child) if MaintainedReads.plain(f.condition)
    (w, ids) = copied
    rank <- w.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => Some(a.toAttribute)
      case _                                                    => None
    }
    if f.output.exists(a => ids.get(a.exprId).contains(rank.exprId) && RankedReads.keepsFirst(f.condition, a)) &&
      w.orderSpec.forall(MaintainedReads.plain) &&
      w.partitionSpec.forall(MaintainedReads.plain) && w.child.exists(_.isInstanceOf[Join])
    slice <- w.partitionSpec
      .collect { case a: Attribute if sliceable(a.dataType) => a }
      .iterator
      .flatMap(a =>
        for {
          owner  <- f.output.find(out => ids.get(out.exprId).contains(a.exprId))
          traced <- trace(w.child, a.exprId, sourceOf, joined = true)
          (reads, bounds) = traced
          if reads.size == 2 && bounds.isEmpty && reads.forall(r => candidates.contains(r.leaf))
        } yield Slice(owner, reads, Nil)
      )
      .toSeq
      .headOption
    if TieOrder.findings(spark, w).isEmpty
  } yield slice

  private def json(cut: Cut): String = {
    val node     = mapper.createObjectNode().put("micros", cut.micros)
    val versions = node.putObject("versions")
    cut.versions.toSeq.sortBy(_._1).foreach { case (input, version) => versions.put(input, version) }
    mapper.writeValueAsString(node)
  }

  private def cutOf(spark: SparkSession, path: Path): Option[Cut] =
    Try {
      val written = DeltaLog
        .forTable(spark, path)
        .commits(0L, failOnDataLoss = true)
        .take(1)
        .toList
        .flatMap(_._2)
        .collectFirst { case info: CommitInfo => info.userMetadata }
        .flatten
        .get
      val node     = mapper.readTree(written)
      val versions = node.get("versions")
      val names    = versions.fieldNames()
      val read     = mutable.Map.empty[String, Long]
      while (names.hasNext) {
        val input = names.next()
        read(input) = versions.get(input).asLong()
      }
      Cut(read.toMap, node.get("micros").asLong())
    }.toOption

  /** The value `term` takes at `micros`, when only the clock it reads moves it. */
  private def valueAt(spark: SparkSession, term: Expression, micros: Long): Option[Any] =
    Try(EvaluationClock.bind(term, spark.sessionState.conf.sessionLocalTimeZone, micros)).toOption
      .filterNot(MaintainedReads.clocked)
      .flatMap(bound => Try(bound.eval()).toOption)
      .filter(_ != null)

  private def ordered(values: (Any, Any)): (Any, Any) = values match {
    case (a: Number, b: Number) if a.longValue() > b.longValue() => (b, a)
    case other                                                   => other
  }

  /** Whether the slice `column` names a slice a refresh recomputes: a null one, a changed one or one a clock term
    * crosses.
    */
  private def dirty(column: Expression, changed: Seq[Literal], ranges: Seq[(Literal, Literal)]): Expression =
    (Seq[Expression](IsNull(column)) ++ (if (changed.isEmpty) Nil else Seq(In(column, changed))) ++ ranges.map {
      case (low, high) => And(GreaterThanOrEqual(column, low), LessThanOrEqual(column, high))
    }).reduce(Or)

  /** The slices a refresh from `cut` to the pinned versions at `micros` recomputes, or why it recomputes them all. */
  private def changes(
      input: ClockedCdf.Inputs,
      slice: Slice,
      inputs: Seq[(CdfCreateSnapshots.Source, MaintainedReads.Policy)],
      cut: Cut,
      micros: Long
  ): Either[String, (Seq[Literal], Seq[(Literal, Literal)])] = {
    val spark    = input.spark
    val dataType = slice.column.dataType
    try {
      val changed = inputs.foldLeft[Either[String, Set[Any]]](scala.util.Right(Set.empty)) {
        case (scala.util.Right(found), (source, policy)) if cut.versions(source.name) < source.version =>
          val plan = DeltaSourceChanges.plan(
            input.pinned.verifiedLog(spark, source),
            source.tableId,
            cut.versions(source.name),
            source.version,
            policy.mode,
            policy.skip,
            policy.managed,
            policy.read
          )
          if (plan.overwrites.nonEmpty) scala.util.Left("input_replaced")
          else if (plan.accepted.isEmpty) scala.util.Right(found)
          else {
            val rows = MvProjectionSource
              .project(plan.read(spark), source.schema, names = MvProjectionSource.outputNames(spark, source.name))
            val values = slice.reads
              .filter(_.input == source.name)
              .map(_.column)
              .distinct
              .map(column => rows.select(col(s"`${column.replace("`", "``")}`")))
              .reduce(_.union(_))
              .distinct()
              .limit(MaxSlices + 1)
              .collect()
              .map(_.get(0))
            val all = found ++ values
            if (all.size > MaxSlices) scala.util.Left("too_many_slices") else scala.util.Right(all)
          }
        case (other, _) => other
      }
      changed.flatMap { values =>
        val ranges = slice.bounds.map { term =>
          (valueAt(spark, term, cut.micros), valueAt(spark, term, micros)) match {
            case (Some(before), Some(now)) => Some(ordered(before -> now))
            case _                         => None
          }
        }
        if (ranges.exists(_.isEmpty)) scala.util.Left("clock_unbounded")
        else
          scala.util.Right(
            values.toVector.filter(_ != null).map(Literal.create(_, dataType)) ->
              ranges.flatten.distinct.collect {
                case (low, high) if low != high => Literal(low, dataType) -> Literal(high, dataType)
              }
          )
      }
    } catch {
      case NonFatal(e) if CdfChangeAvailability.isChangeDataUnavailable(e) => scala.util.Left("history_unavailable")
      case NonFatal(e) =>
        logWarning(s"[openivm-mv] ${input.meta.name} cannot replay ${inputs.map(_._1.name).mkString(", ")}: $e")
        scala.util.Left("replay_failed")
    }
  }

  /** The state of sliced `summary` at the pinned versions and the instant `micros`, under `dir`, with how to read it in
    * place of its aggregate.
    */
  def prepare(
      input: ClockedCdf.Inputs,
      bound: LogicalPlan,
      summary: MaintainedReads.Summary,
      slice: Slice,
      inputs: Seq[(CdfCreateSnapshots.Source, MaintainedReads.Policy)],
      micros: Long,
      dir: Path,
      fs: FileSystem,
      recorded: mutable.ArrayBuffer[MaintainedReads.Outcome]
  ): Option[LogicalPlan => LogicalPlan] = {
    val spark = input.spark
    bound.collectWithSubqueries { case p if summary.matches(p) => p }.headOption.map { pinned =>
      val versions = inputs.map { case (source, _) => source.name -> source.version }.toMap
      val columns = pinned match {
        case a: Aggregate => a.groupingExpressions
        case _            => pinned.output
      }
      val column = columns
        .collectFirst { case a: Attribute if a.exprId == slice.column.exprId => a }
        .getOrElse(throw new IllegalStateException(s"${slice.column.name} no longer groups ${summary.input}"))
      val values = pinned match {
        case a: Aggregate => a.aggregateExpressions
        case _            => pinned.output
      }
      val outputs = values.zipWithIndex.map {
        case (Alias(child, _), i) => Alias(child, s"o$i")()
        case (other, i)           => Alias(other, s"o$i")()
      }
      def slices(where: Option[Expression]): DataFrame =
        MaintainedReads.rowsOf(
          spark,
          pinned match {
            case a: Aggregate =>
              Aggregate(
                a.groupingExpressions,
                outputs :+ Alias(column, SliceColumn)(),
                where.fold(a.child)(Filter(_, a.child))
              )
            case f: Filter =>
              Project(outputs :+ Alias(column, SliceColumn)(), where.fold[LogicalPlan](f)(Filter(_, f)))
            case _ => throw new IllegalStateException("Unknown sliced operator")
          }
        )
      def outcome(kind: String, reason: Option[String], from: Option[Cut], details: Seq[(String, Long)] = Nil): Unit =
        recorded += MaintainedReads.Outcome(
          summary.input,
          kind,
          reason,
          versions(summary.input),
          from.flatMap(_.versions.get(summary.input)),
          details,
          Some(summary.shape)
        )
      // The generation this refresh reads, which no cleanup may remove.
      var current = Option.empty[Path]
      def save(rows: DataFrame): DataFrame = {
        val path = new Path(dir, f"v$micros%020d-${UUID.randomUUID()}")
        rows.write.format("delta").option("userMetadata", json(Cut(versions, micros))).save(path.toString)
        current = Some(path)
        MaintainedReads
          .read(spark, MaintainedReads.Generation(micros, path))
          .getOrElse(throw new IllegalStateException(s"Cannot read the state written at $path"))
      }
      def rebuild(reason: String, from: Option[Cut]): DataFrame = {
        outcome("rebuilt", Some(reason), from)
        save(slices(None))
      }
      // The newest state no later than the pinned version of every input.
      val base = MaintainedReads
        .list(fs, dir)
        .view
        .flatMap { generation =>
          MaintainedReads
            .read(spark, generation)
            .flatMap(state => cutOf(spark, generation.path).map(cut => (generation, state, cut)))
        }
        .find { case (_, _, cut) =>
          cut.versions.keySet == versions.keySet && cut.versions.forall { case (name, v) => v <= versions(name) }
        }
      val state = base match {
        case Some((generation, old, cut)) if cut.versions == versions && cut.micros == micros =>
          outcome("reused", None, Some(cut))
          current = Some(generation.path)
          old
        case Some((generation, old, cut)) =>
          changes(input, slice, inputs, cut, micros) match {
            case scala.util.Left(reason) => rebuild(reason, Some(cut))
            // No slice to recompute: the state it holds is the state at the pinned cut.
            case scala.util.Right((changed, ranges)) if changed.isEmpty && ranges.isEmpty =>
              outcome("reused", None, Some(cut))
              current = Some(generation.path)
              old
            case scala.util.Right((changed, ranges)) =>
              val held = old.queryExecution.analyzed
              val kept = held.output
                .find(_.name == SliceColumn)
                .getOrElse(throw new IllegalStateException(s"State lacks column $SliceColumn"))
              val next = save(
                MaintainedReads
                  .rowsOf(spark, Filter(Not(dirty(kept, changed, ranges)), held))
                  .unionByName(slices(Some(dirty(column, changed, ranges))))
              )
              outcome(
                "updated",
                None,
                Some(cut),
                Seq("changed_slices" -> changed.size.toLong, "clock_ranges" -> ranges.size.toLong)
              )
              next
          }
        case None => rebuild("no_state", None)
      }
      // The two newest generations stay, so a reader of the previous one never loses it, and so does this one.
      MaintainedReads
        .list(fs, dir)
        .drop(2)
        .filterNot(g => current.contains(g.path))
        .foreach(g => MaintainedReads.delete(spark, fs, g.path))
      // Another copy of the aggregate reads the state again, so no two copies share its columns' IDs.
      def again(): DataFrame =
        current
          .flatMap(path => MaintainedReads.read(spark, MaintainedReads.Generation(micros, path)))
          .getOrElse(throw new IllegalStateException(s"Cannot read the slices of ${summary.input} again"))
      (p: LogicalPlan) => splice(p, if (summary.matches(p)) state else again())
    }
  }

  private def splice(a: LogicalPlan, state: DataFrame): LogicalPlan = {
    val relation = state.queryExecution.analyzed
    val projected = a.output.zipWithIndex.map { case (out, i) =>
      val read = relation.output
        .find(_.name == s"o$i")
        .getOrElse(throw new IllegalStateException(s"State lacks column o$i"))
      require(read.dataType == out.dataType, s"State column ${read.name} is ${read.dataType}, not ${out.dataType}")
      Alias(read, out.name)(exprId = out.exprId, qualifier = out.qualifier, explicitMetadata = Some(out.metadata))
    }
    Project(projected, relation)
  }
}
