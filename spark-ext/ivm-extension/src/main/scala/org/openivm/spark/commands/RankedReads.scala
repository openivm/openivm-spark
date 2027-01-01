package org.openivm.spark.commands

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, JoinType, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{BinaryType, StringType}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.unsafe.types.UTF8String
import org.openivm.spark.common.{CdfChangeAvailability, DeltaPaths, DeltaSourceChanges, MvProjectionSource}

import java.util.UUID
import scala.collection.mutable
import scala.util.control.NonFatal

/** Keeps the first rows of an input that a clock-window view reads whole only to rank them and keep each partition's
  * first row, such as each node's latest status before the window starts.
  *
  * The view keeps `rn = 1` of `ROW_NUMBER() OVER (PARTITION BY keys ORDER BY terms)` over the read, which reaches the
  * window through projections, filters and inner joins. Each of their conditions reads the input's columns either
  * alone and without the clock, so the state applies it first, or only through columns that are themselves partition
  * keys and at most one more column, the slice, such as a month compared with the clock or a key matched to another
  * side. A key computed from a column, such as `LOWER(node_key)`, puts rows whose column differs in one partition, so a
  * condition on that column makes it the slice. So the rows of one partition and slice meet the same rows of the other
  * sides, and the rows of a partition that reach the window are whole slices of it. Against any one row of the other
  * sides, the ranking's terms over the input's columns alone decide which row of a slice comes first, because the
  * other terms are equal for all of them; a term that mixes both refuses the read. The first row of a partition is then
  * the first of its slices' first rows, so the state holds the first row of each partition and slice, and the view
  * reads it in place of the input.
  *
  * A refresh merges the rows the input's accepted changes added into the state. A change that removed a row which
  * passes the state's conditions recomputes the slices it touched from the input, or the whole state without a slice.
  */
private[commands] object RankedReads extends Logging {

  /** A read of `input` by `leaf` whose rows reach the view only as the first row by `terms` of a partition by `keys` of
    * `window`, after the clock-free `filters`, through conditions that may also read the `slice`.
    */
  final case class Ranked(
      input: String,
      leaf: LogicalPlan,
      window: Window,
      keys: Seq[Expression],
      terms: Seq[SortOrder],
      filters: Seq[Expression],
      slice: Option[Attribute]
  )

  private val ChangeType = "_change_type"
  private val Rank       = "_ivm_rank"
  // Beyond this many slices that removed rows touch, the refresh rebuilds the state.
  private val MaxSlices = 10000
  // The joins a read may reach its window through: each passes or drops the read's rows by its conditions alone.
  private val Joined: Set[JoinType] = Set(Inner, Cross, LeftSemi)

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  private def ids(plan: LogicalPlan): Seq[ExprId] = plan.output.map(_.exprId)

  private def windowOf(plan: LogicalPlan): Option[Window] = plan match {
    case w: Window                                                     => Some(w)
    case s: SubqueryAlias                                              => windowOf(s.child)
    case p: Project if p.projectList.forall(_.isInstanceOf[Attribute]) => windowOf(p.child)
    case _                                                             => None
  }

  // Whether `condition` keeps only the rows `rank` puts first, and reads the rank nowhere else.
  private[commands] def keepsFirst(condition: Expression, rank: Attribute): Boolean = {
    def one(e: Expression): Boolean = e match {
      case Literal(v: Int, _) => v == 1
      case _                  => false
    }
    val ranked = conjuncts(condition).filter(_.references.exists(_.exprId == rank.exprId))
    ranked.nonEmpty && ranked.forall {
      case EqualTo(a: Attribute, v) => a.exprId == rank.exprId && one(v)
      case EqualTo(v, a: Attribute) => a.exprId == rank.exprId && one(v)
      case _                        => false
    }
  }

  private def checked(e: Expression): Boolean = e.deterministic && !SubqueryExpression.hasSubquery(e)

  // What lies between the window and the read: the definitions of projected columns, and the conditions of the filters
  // and joins, each over the columns of its own level.
  private final case class Route(
      input: String,
      leaf: LogicalPlan,
      defs: Map[ExprId, Expression],
      conditions: Seq[Expression]
  )

  private def route(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): Option[Route] =
    sourceOf(plan) match {
      case Some(input) => if (candidates.contains(plan)) Some(Route(input, plan, Map.empty, Nil)) else None
      case None =>
        plan match {
          case p: Project if p.projectList.forall(checked) =>
            route(p.child, sourceOf, candidates).map(found =>
              found.copy(defs = found.defs ++ p.projectList.collect { case a: Alias => a.exprId -> a.child })
            )
          case f: Filter if checked(f.condition) =>
            route(f.child, sourceOf, candidates).map(found =>
              found.copy(conditions = found.conditions ++ conjuncts(f.condition))
            )
          case s: SubqueryAlias => route(s.child, sourceOf, candidates)
          case v: View          => route(v.child, sourceOf, candidates)
          // The read lies on one side. The other side's rows reach the window only through the join's conditions.
          case j: Join if Joined(j.joinType) && j.condition.forall(checked) =>
            val sides =
              route(j.left, sourceOf, candidates) +: (if (j.joinType == LeftSemi) Nil
                                                      else Seq(route(j.right, sourceOf, candidates)))
            sides.flatten match {
              case Seq(found) => Some(found.copy(conditions = found.conditions ++ j.condition.toSeq.flatMap(conjuncts)))
              case _          => None
            }
          case _ => None
        }
    }

  private def classify(found: Route, window: Window): Option[Ranked] = {
    val own = found.leaf.outputSet
    def resolve(e: Expression): Expression = e.transformUp {
      case a: Attribute if found.defs.contains(a.exprId) => resolve(found.defs(a.exprId))
    }
    def alone(e: Expression): Boolean  = e.references.subsetOf(own) && MaintainedReads.plain(e)
    def shared(e: Expression): Boolean = !e.references.exists(own.contains)
    val keys                           = window.partitionSpec.map(resolve)
    // A term over other sides orders rows a whole partition shares, so only the terms over the input order its rows.
    def term(order: SortOrder): Option[Option[SortOrder]] = {
      def kept(e: Expression) = Some(Some(SortOrder(e, order.direction, order.nullOrdering, Seq.empty)))
      val e                   = resolve(order.child)
      if (shared(e)) Some(None)
      else if (alone(e)) kept(e)
      else
        e match {
          // A struct compares its fields in turn, such as the STRUCT(*) of a tie break.
          case s: CreateNamedStruct if s.valExprs.forall(v => shared(v) || alone(v)) =>
            val fields = s.nameExprs.zip(s.valExprs).filterNot { case (_, v) => shared(v) }
            if (fields.isEmpty) Some(None) else kept(CreateNamedStruct(fields.flatMap { case (n, v) => Seq(n, v) }))
          case _ => None
        }
    }
    val terms = window.orderSpec.map(term)
    val (filters, linked) =
      found.conditions.map(resolve).filterNot(shared).partition(alone)
    // Only a key that is a column gives every row of a partition one value of it.
    val keyed = AttributeSet(keys.collect { case a: Attribute => a })
    val extra = AttributeSet(linked.flatMap(_.references)).filter(a => own.contains(a) && !keyed.contains(a))
    if (
      !keys.forall(alone) || terms.exists(_.isEmpty) || terms.forall(_.get.isEmpty) || extra.size > 1 ||
      !linked.forall(checked)
    ) None
    else Some(Ranked(found.input, found.leaf, window, keys, terms.flatMap(_.get), filters, extra.headOption))
  }

  /** The ranked read `filter` keeps the first rows of, when it reads one of `candidates` as such a read can. */
  def detect(
      filter: Filter,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): Option[Ranked] =
    for {
      window <- windowOf(filter.child)
      rank <- window.windowExpressions match {
        case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => Some(a.toAttribute)
        case _                                                    => None
      }
      if keepsFirst(filter.condition, rank)
      found  <- route(window.child, sourceOf, candidates)
      ranked <- classify(found, window)
    } yield ranked

  // The lowest node of `plan` that outputs the read's columns: the read, below the filters that keep its columns.
  private def lowest(plan: LogicalPlan, read: Seq[ExprId]): Option[LogicalPlan] =
    plan.children.iterator.flatMap(lowest(_, read)).toSeq.headOption.orElse(Some(plan).filter(ids(_) == read))

  /** `rows` with the read's columns, by name, under the read's IDs or, when `fresh`, new ones. */
  private def columns(leaf: LogicalPlan, rows: DataFrame, fresh: Boolean): Option[LogicalPlan] = {
    val plan = rows.queryExecution.analyzed
    val aligned = leaf.output.map { expected =>
      plan.output.filter(_.name.equalsIgnoreCase(expected.name)) match {
        case Seq(found) if found.dataType == expected.dataType =>
          Some(
            if (fresh) Alias(found, expected.name)()
            else
              Alias(found, expected.name)(
                exprId = expected.exprId,
                qualifier = expected.qualifier,
                explicitMetadata = Some(expected.metadata)
              )
          )
        case _ => None
      }
    }
    if (aligned.exists(_.isEmpty)) None else Some(Project(aligned.flatten, plan))
  }

  private def renewed(plan: LogicalPlan): LogicalPlan = Project(plan.output.map(a => Alias(a, a.name)()), plan)

  /** The state of `ranked` at the version the cut pins, with how to read it in place of the input below its window. */
  def prepare(
      input: ClockedCdf.Inputs,
      bound: LogicalPlan,
      summary: MaintainedReads.Summary,
      ranked: Ranked,
      source: CdfCreateSnapshots.Source,
      policy: MaintainedReads.Policy,
      dir: Path,
      fs: FileSystem,
      recorded: mutable.ArrayBuffer[MaintainedReads.Outcome]
  ): Option[(MaintainedReads.Summary, MaintainedReads.Summary => LogicalPlan => LogicalPlan)] = {
    val spark = input.spark
    val read  = ids(ranked.leaf)
    for {
      window <- bound.collectWithSubqueries { case w: Window if summary.matches(w) => w }.headOption
      pinned <- lowest(window.child, read)
    } yield {
      val version = source.version
      def outcome(kind: String, reason: Option[String], from: Option[Long], details: Seq[(String, Long)] = Nil): Unit =
        recorded += MaintainedReads.Outcome(summary.input, kind, reason, version, from, details, Some("ranked"))
      def aligned(rows: DataFrame, fresh: Boolean = false): LogicalPlan =
        columns(ranked.leaf, rows, fresh).getOrElse(
          throw new IllegalStateException(s"The ranked state of ${summary.input} lacks the input's columns")
        )
      // The first row of each partition and slice of `rows`, which carry the read's IDs, that passes the filters.
      def firsts(rows: LogicalPlan): LogicalPlan = {
        val kept      = ranked.filters.reduceOption(And).fold(rows)(Filter(_, rows))
        val partition = ranked.keys ++ ranked.slice.toSeq
        val frame     = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)
        val rank =
          Alias(WindowExpression(RowNumber(), WindowSpecDefinition(partition, ranked.terms, frame)), Rank)()
        Project(
          rows.output,
          Filter(EqualTo(rank.toAttribute, Literal(1)), Window(Seq(rank), partition, ranked.terms, kept))
        )
      }
      // The generation this refresh reads, which no cleanup may remove.
      var current = Option.empty[Path]
      def save(rows: LogicalPlan): DataFrame = {
        val path = new Path(dir, f"v$version%020d-${UUID.randomUUID()}")
        DeltaPaths.writer(MaintainedReads.rowsOf(spark, rows)).save(path.toString)
        current = Some(path)
        MaintainedReads
          .read(spark, MaintainedReads.Generation(version, path))
          .getOrElse(throw new IllegalStateException(s"Cannot read the state written at $path"))
      }
      def rebuild(reason: String, from: Option[Long]): DataFrame = {
        outcome("rebuilt", Some(reason), from)
        save(firsts(pinned))
      }
      val base = MaintainedReads
        .list(fs, dir)
        .view
        .filter(_.version <= version)
        .flatMap(g => MaintainedReads.read(spark, g).map(g -> _))
        .headOption
      val state = base match {
        case Some((g, old)) if g.version == version =>
          outcome("reused", None, Some(g.version))
          current = Some(g.path)
          old
        case Some((g, old)) =>
          val bridged =
            try bridge(input, ranked, source, policy, g.version, aligned(old), pinned, firsts, save)
            catch {
              case NonFatal(e) if CdfChangeAvailability.isChangeDataUnavailable(e) =>
                scala.util.Left("history_unavailable")
              case NonFatal(e) =>
                logWarning(s"[openivm-mv] ${input.meta.name} cannot replay ${summary.input} since ${g.version}: $e")
                scala.util.Left("replay_failed")
            }
          bridged match {
            case scala.util.Right((rows, details)) =>
              outcome("updated", None, Some(g.version), details)
              rows
            case scala.util.Left(reason) => rebuild(reason, Some(g.version))
          }
        case None => rebuild("no_state", None)
      }
      // The two newest generations up to this version stay, so a reader of the previous one never loses it.
      val kept = MaintainedReads.list(fs, dir).filter(_.version <= version).take(2).map(_.path).toSet ++ current
      MaintainedReads
        .list(fs, dir)
        .filter(g => g.version <= version && !kept(g.path))
        .foreach(g => MaintainedReads.delete(spark, fs, g.path))
      val replacement = aligned(state)
      // Each copy of the read takes the state under its own leaf's IDs, and another copy reads it again, so no two
      // copies share the state's IDs.
      def splice(copy: MaintainedReads.Summary): LogicalPlan => LogicalPlan = {
        val leaf = copy.ranked.fold(ranked.leaf)(_.leaf)
        val own  = ids(leaf)
        val taken =
          if (copy eq summary) replacement
          else
            current
              .flatMap(path => MaintainedReads.read(spark, MaintainedReads.Generation(version, path)))
              .flatMap(columns(leaf, _, fresh = false))
              .getOrElse(throw new IllegalStateException(s"Cannot read the ranked state of ${summary.input} again"))
        val spliced: LogicalPlan => LogicalPlan = {
          case w: Window =>
            w.withNewChildren(Seq(w.child.transformUp {
              case node if ids(node) == own && !node.children.exists(ids(_) == own) => taken
            }))
          case other => other
        }
        spliced
      }
      (summary, splice _)
    }
  }

  /** The state after the input's accepted changes since `from` applied to `state`, written by `save`, with details for
    * the evidence, or why the state must be rebuilt.
    */
  private def bridge(
      input: ClockedCdf.Inputs,
      ranked: Ranked,
      source: CdfCreateSnapshots.Source,
      policy: MaintainedReads.Policy,
      from: Long,
      state: LogicalPlan,
      pinned: LogicalPlan,
      firsts: LogicalPlan => LogicalPlan,
      save: LogicalPlan => DataFrame
  ): Either[String, (DataFrame, Seq[(String, Long)])] = {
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
    if (changes.overwrites.nonEmpty) scala.util.Left("input_replaced")
    else if (changes.accepted.isEmpty) scala.util.Right(save(state) -> Nil)
    else {
      val projected = MvProjectionSource
        .project(
          ExactChanges.read(spark, changes),
          source.schema,
          Seq(ChangeType),
          MvProjectionSource.outputNames(spark, source.name)
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
      try {
        def side(images: String*): DataFrame = projected.where(col(ChangeType).isin(images: _*)).drop(ChangeType)

        val added   = columns(ranked.leaf, side("insert", "update_postimage"), fresh = true)
        val removed = columns(ranked.leaf, side("delete", "update_preimage"), fresh = false)
        if (added.isEmpty || removed.isEmpty) scala.util.Left("input_columns_changed")
        else {
          val merged = Union(Seq(state, added.get))
          // Only a removed row that passes the filters could have come first in its partition.
          val lost = ranked.filters.reduceOption(And).fold(removed.get)(Filter(_, removed.get))
          if (MaintainedReads.rowsOf(spark, lost).isEmpty) scala.util.Right(save(firsts(merged)) -> Nil)
          else
            ranked.slice match {
              case None        => scala.util.Left("rows_deleted")
              case Some(slice) =>
                // A text slice is collected as its bytes: a Java string turns bytes that aren't valid UTF-8 into
                // U+FFFD, which names another slice (#562).
                val text  = slice.dataType == StringType
                val named = if (text) Alias(Cast(slice, BinaryType), slice.name)() else slice
                val values = MaintainedReads
                  .rowsOf(spark, Project(Seq(named), lost))
                  .distinct()
                  .limit(MaxSlices + 1)
                  .collect()
                  .map(_.get(0))
                if (values.length > MaxSlices) scala.util.Left("too_many_slices")
                else {
                  val touched = values.toSeq.filter(_ != null).map {
                    case bytes: Array[Byte] if text => Literal(UTF8String.fromBytes(bytes), StringType)
                    case value                      => Literal.create(value, slice.dataType)
                  }
                  val dirty = (IsNull(slice) +: (if (touched.isEmpty) Nil else Seq(In(slice, touched)))).reduce(Or)
                  val clean = firsts(Filter(Not(dirty), merged))
                  val again = renewed(firsts(Filter(dirty, pinned)))
                  scala.util.Right(save(Union(Seq(clean, again))) -> Seq("changed_slices" -> values.length.toLong))
                }
            }
        }
      } finally projected.unpersist()
    }
  }
}
