package org.openivm.spark.commands

import java.util.concurrent.TimeUnit

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.functions.{col, count, lit, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DataType, DateType, StringType, StructType, TimestampType}

/** A physical subscription retains the union of the rows its occurrences can use. Never move a filter across a
  * ranking or infer one from a lookup. A clock predicate is frozen only as a [[RetainedFloor]].
  */
private[spark] final case class RetainedProjection(
    columns: Seq[String],
    predicate: Option[Expression],
    floor: Option[RetainedFloor] = None
) {
  import DistinctPresence.quote

  def filterSql: Option[String]            = predicate.map(_.sql)
  def schema(full: StructType): StructType = StructType(columns.map(full(_)))

  // The predicate and floor bound over `frame`'s columns, matched by name and type, and the plan it filters.
  private def condition(frame: DataFrame): Option[(Expression, LogicalPlan)] = {
    val bound = floor.flatMap(_.bound(frame.sparkSession.sessionState.conf.sessionLocalTimeZone))
    (predicate.toSeq ++ bound).reduceOption(And).map { condition =>
      val plan = frame.queryExecution.analyzed
      val rebound = condition.transformUp { case a: Attribute =>
        val matches = plan.output.filter(x => x.name == a.name && x.dataType == a.dataType)
        require(matches.size == 1, s"Retained predicate column '${a.name}' changed")
        matches.head
      }
      rebound -> plan
    }
  }

  def select(frame: DataFrame): DataFrame = {
    val filtered = condition(frame).fold(frame) { case (rebound, plan) =>
      StreamingDatasetAccess.ofRows(frame.sparkSession, Filter(rebound, plan))
    }
    filtered.select(columns.map(n => col(quote(n))): _*)
  }

  /** How many rows `frame` holds, and how many of them [[select]] drops under each of `floors`, counted in one pass. */
  def dropped(frame: DataFrame, floors: Seq[RetainedFloor]): (Long, Seq[Long]) = {
    val conditions = floors.map(f => copy(floor = Some(f)).condition(frame))
    if (conditions.forall(_.isEmpty)) frame.count() -> floors.map(_ => 0L)
    else {
      val plan = frame.queryExecution.analyzed
      val kept = conditions.zipWithIndex.map { case (condition, i) =>
        Alias(condition.fold[Expression](Literal(true))(c => Coalesce(Seq(c._1, Literal(false)))), s"kept_$i")()
      }
      val counts = kept.indices.map(i => count(when(!col(s"kept_$i"), 1)))
      val row = StreamingDatasetAccess
        .ofRows(frame.sparkSession, Project(kept, plan))
        .agg(count(lit(1)), counts: _*)
        .head()
      row.getLong(0) -> kept.indices.map(i => row.getLong(i + 1))
    }
  }

  def restore(frame: DataFrame, full: StructType): DataFrame =
    frame.select(full.fields.toSeq.map { f =>
      if (columns.contains(f.name)) col(quote(f.name)) else lit(null).cast(f.dataType).as(f.name, f.metadata)
    }: _*)
}

/** A lower bound on the clock that every use of an input applies to it directly. It only tightens as local time
  * advances: a row it rejects at `micros` it rejects at every later local time. A daylight-saving change can step
  * local time back, so the rows retained from `micros` on cover only evaluations at least `SettleMicros` later. A
  * capture sets `micros`; until then the floor only describes the bound. `raised` marks a floor a refresh raised
  * above the one its capture froze, which dropped the retained rows below it. `counted` is the latest count that
  * kept this floor where it is.
  */
private[spark] final case class RetainedFloor(
    condition: Expression,
    micros: Option[Long],
    raised: Boolean = false,
    counted: Option[RetainedFloor.Count] = None
) {
  def sql: String                             = condition.sql
  def at(instant: Long): RetainedFloor        = copy(micros = Some(instant))
  def covers(clock: Long): Boolean            = micros.forall(_ + RetainedFloor.SettleMicros <= clock)
  def bound(zone: String): Option[Expression] = micros.map(EvaluationClock.bind(condition, zone, _))

  /** The floor a refresh evaluating at `clock`, after its view last evaluated at `previous`, may raise this one to,
    * as [[RetainedFloor.next]] places it. None when the floor would rise less than `StepMicros` or the bound would
    * give a row the same threshold.
    */
  def raise(clock: Long, previous: Long, wall: Long, zone: String): Option[RetainedFloor] =
    for {
      current <- micros
      next    <- RetainedFloor.next(clock, previous, wall)
      higher = RetainedFloor(condition, Some(next), raised = true)
      if next >= current + RetainedFloor.StepMicros
      if higher.bound(zone).map(RetainedFloor.folded) != bound(zone).map(RetainedFloor.folded)
    } yield higher

  /** Whether a count of the rows raising this floor to `higher` drops can find a quarter of those held: not before
    * `higher` reaches the floor the latest count expected that of.
    */
  def due(higher: RetainedFloor): Boolean = counted.forall(c => higher.micros.exists(_ >= c.due))
}

private[spark] object RetainedFloor {

  /** How long before its capture's clock a floor is frozen. */
  val MarginMicros: Long = TimeUnit.HOURS.toMicros(48)

  /** How long after a floor an evaluation must be to rely on it: more than local time ever steps back. With the
    * margin, a refresh clock up to a day behind its capture's clock still relies on it.
    */
  val SettleMicros: Long = TimeUnit.HOURS.toMicros(24)

  /** The least a refresh raises a floor by, so a bound on a timestamp rewrites the rows above it at most twice a day. */
  val StepMicros: Long = TimeUnit.HOURS.toMicros(12)

  /** Whether a raised floor that drops `dropped` of the `held` rows an input retains is worth rewriting the rest: it
    * drops at least a quarter of them. Each rewrite so writes at most three rows per row it drops, and an input holds
    * at most a third more rows than the floor it could rise to keeps.
    */
  def worthRaising(held: Long, dropped: Long): Boolean = dropped > 0L && dropped * 4L >= held

  // Rungs above a candidate floor, each about a fifth higher than the last, up to about five years above it.
  private val Rungs = 48

  /** `candidate`, then the floors a count also tries above it, rising from `StepMicros` above it. */
  def ladder(candidate: RetainedFloor): Seq[RetainedFloor] =
    candidate +: (0 until Rungs).map { i =>
      candidate.copy(micros = candidate.micros.map(_ + (StepMicros * math.pow(2.0, i / 4.0)).toLong))
    }

  /** A refresh's count of the `held` rows an input retains, too few of which (`dropped`) a floor raised to `micros`
    * drops. `due` is the floor at which the next count can expect to drop a quarter of the rows held then.
    */
  final case class Count(micros: Long, held: Long, dropped: Long, due: Long)

  object Count {

    /** The count of `held` rows that each floor of a [[ladder]], at `floors`, drops `dropped` of. After a `previous`
      * count of the same floor, the input holds rows appended since as the floor moves. The next count is due at the
      * floor below the lowest that drops a quarter of the rows held then, so the ladder's spacing never delays it past
      * that floor; without one, at the highest.
      */
    def of(floors: Seq[Long], held: Long, dropped: Seq[Long], previous: Option[Count]): Count = {
      val candidate = floors.head
      val growth = previous
        .filter(p => candidate > p.micros && held >= p.held)
        .fold(0.0)(p => (held - p.held).toDouble / (candidate - p.micros))
      val quarter = floors.zip(dropped).indexWhere { case (at, rows) =>
        at > candidate && 4.0 * rows >= held + growth * (at - candidate)
      }
      Count(candidate, held, dropped.head, if (quarter < 0) floors.last else floors(quarter - 1))
    }
  }

  /** Why a refresh refused a clock too far behind the floor its input's rows were dropped below. */
  val ClockRegression = "RETAINED_FLOOR_CLOCK_REGRESSION"

  /** The highest floor a refresh evaluating at `clock` can drop an input's rows below, after its view last evaluated
    * at `previous`: `MarginMicros` before the earlier of `clock` and `wall`, the actual time, and `SettleMicros`
    * before `previous`. Every evaluation that refresh makes, at `clock` or `previous`, and every later one at or after
    * `clock` still finds its rows, while a clock set ahead of the actual time never drops a row. None when the clock
    * went back: only a clock that keeps moving forward may drop rows.
    */
  def next(clock: Long, previous: Long, wall: Long): Option[Long] =
    if (clock < previous) None else Some(math.min(math.min(clock, wall) - MarginMicros, previous - SettleMicros))

  /** A refresh evaluating at a clock too far behind the floor below which its input keeps no rows, so it could select
    * rows that are gone. `detail` says why they cannot be read again.
    */
  final class Regression(
      view: String,
      input: String,
      val clock: Long,
      val floor: Long,
      detail: String = "",
      cause: Throwable = null
  ) extends IllegalStateException(
        s"$ClockRegression: The refresh clock ${DateTimeUtils.microsToInstant(clock)} of materialized view '$view' " +
          s"is too far behind the floor ${DateTimeUtils.microsToInstant(floor)} below which its input $input keeps " +
          s"no rows$detail, so this refresh could select rows that are gone. Correct the driver clock, or DROP and " +
          "CREATE the view again. No source cursor or target rows were advanced.",
        cause
      )

  /** Refuses a refresh of `view` evaluating at `clock` unless the rows of `input` kept above `floor` cover it. */
  def requireCovers(view: String, input: String, floor: Long, clock: Long): Unit =
    if (clock < floor + SettleMicros) throw new Regression(view, input, clock, floor)

  // The bound with each constant subexpression evaluated, so two clocks compare by the threshold they give a row.
  private def folded(bound: Expression): String =
    scala.util
      .Try {
        bound
          .transformUp { case replaced: RuntimeReplaceable => replaced.replacement }
          .transformDown {
            case constant if constant.foldable && !constant.isInstanceOf[Literal] =>
              Literal(constant.eval(), constant.dataType)
          }
          .sql
      }
      .getOrElse(bound.sql)
}

private[spark] object RetainedProjection extends PredicateHelper {
  private def stable(term: Expression): Boolean =
    // OuterReference is a leaf and is not in references: a correlated condition cannot filter an input in isolation.
    AppendOnlyProjection.rowLocal(term) && !term.exists(e =>
      e.isInstanceOf[OuterReference] || FullSourceSnapshot.changesWithoutCommit(e)
    )

  // NULLIF renders its original parameters but Catalyst traverses only its replacement.
  // Bind both so the displayed, hashed predicate describes the executed leaf predicate.
  private def rewrite(e: Expression)(attribute: Attribute => Expression): Expression = e match {
    case a: Attribute if a.resolved => attribute(a)
    case n: NullIf                  =>
      // Inlining a reused CTE rekeys the analyzed replacement, not the hidden arguments.
      def parameter(a: Attribute): Expression = {
        val refs = n.replacement.references
        val resolved = refs.find(_.exprId == a.exprId).getOrElse {
          val matches = refs.filter(x => x.name == a.name && x.dataType == a.dataType)
          require(matches.size == 1, s"Cannot bind NULLIF parameter '${a.name}' to one physical input")
          matches.head
        }
        attribute(resolved)
      }
      n.copy(
        left = rewrite(n.left)(parameter),
        right = rewrite(n.right)(parameter),
        replacement = rewrite(n.replacement)(attribute)
      )
    case other => other.mapChildren(child => rewrite(child)(attribute))
  }

  def derive(query: LogicalPlan, identify: LogicalPlan => Option[String]): Map[String, RetainedProjection] = {
    val inputs = scala.collection.mutable.Map.empty[String, Vector[(Seq[String], Option[Expression])]]
    def ids(cols: Iterable[Attribute]): Set[ExprId]     = cols.iterator.map(_.exprId).toSet
    def uses(expressions: Seq[Expression]): Set[ExprId] = expressions.iterator.flatMap(e => ids(e.references)).toSet
    def visit(plan: LogicalPlan, required: Set[ExprId], predicates: Seq[Expression]): Unit = {
      val filters = predicates.filter(p => stable(p) && p.references.subsetOf(plan.outputSet))
      val needed  = required ++ uses(filters)
      def through(child: LogicalPlan, mapping: Seq[Expression]): Unit = {
        require(plan.output.size == mapping.size, "Unresolved source projection")
        val mapped   = AttributeMap(plan.output.zip(mapping))
        val selected = plan.output.filter(a => needed(a.exprId)).map(mapped(_))
        val rebound  = filters.map(e => rewrite(e)(a => mapped.getOrElse(a, a)))
        visit(child, uses(selected), rebound)
      }
      val subqueries = plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan })
      subqueries.foreach(sub => visit(sub, ids(sub.output), Nil))
      identify(plan) match {
        case Some(key) =>
          val names     = plan.output.filter(a => needed(a.exprId)).map(_.name)
          val condition = filters.reduceOption(And).map(e => rewrite(e)(a => a.withQualifier(Nil)))
          inputs.update(key, inputs.getOrElse(key, Vector.empty) :+ (names -> condition))
        case None if subqueries.nonEmpty =>
          plan.children.foreach(child => visit(child, ids(child.output), Nil))
        case None =>
          plan match {
            case p: Project =>
              through(p.child, p.projectList.map { case a: Alias => a.child; case other => other })
            case a: SubqueryAlias => through(a.child, a.child.output)
            case v: View          => through(v.child, v.child.output)
            case f: Filter =>
              visit(f.child, needed ++ ids(f.condition.references), splitConjunctivePredicates(f.condition) ++ filters)
            case u: Union if !u.byName && !u.allowMissingCol => u.children.foreach(c => through(c, c.output))
            case j: Join =>
              val both  = j.joinType == Inner || j.joinType == Cross
              val terms = j.condition.toSeq.flatMap(splitConjunctivePredicates)
              val left =
                if (both || j.joinType == LeftOuter || j.joinType == LeftSemi || j.joinType == LeftAnti) filters
                else Nil
              val right = if (both || j.joinType == RightOuter) filters else Nil
              val keys  = needed ++ uses(terms)
              visit(j.left, keys, left ++ (if (both || j.joinType == RightOuter) terms else Nil))
              visit(j.right, keys, right ++ (if (both || j.joinType == LeftOuter) terms else Nil))
            case a: Aggregate =>
              val values = a.aggregateExpressions.filter(e => needed(e.exprId))
              visit(a.child, uses(a.groupingExpressions ++ values), Nil)
            case w: Window   => visit(w.child, needed ++ uses(w.expressions), Nil)
            case s: Sort     => visit(s.child, needed ++ uses(s.expressions), filters)
            case g: Generate => visit(g.child, needed ++ uses(g.expressions), Nil)
            case other       => other.children.foreach(c => visit(c, ids(c.output), Nil))
          }
      }
    }
    val root = InlineCTE(alwaysInline = true)(query)
    visit(root, ids(root.output), Nil)
    inputs.iterator.map { case (name, uses) =>
      val columns = uses.flatMap(_._1).distinct
      val filter =
        if (uses.exists(_._2.isEmpty)) None
        else uses.flatMap(_._2).groupBy(_.sql).toSeq.sortBy(_._1).map(_._2.head).reduceOption(Or)
      name -> RetainedProjection(columns, filter)
    }.toMap
  }

  // Their text sorts as the instants they render, for four-digit years.
  private val SortableFormats = Set(
    "yyyy",
    "yyyyMM",
    "yyyy-MM",
    "yyyyMMdd",
    "yyyy-MM-dd",
    "yyyyMMddHH",
    "yyyy-MM-dd HH",
    "yyyyMMddHHmm",
    "yyyy-MM-dd HH:mm",
    "yyyyMMddHHmmss",
    "yyyy-MM-dd HH:mm:ss"
  )

  // Never decreases as the clock advances: the clock through constant shifts, truncations and sortable renderings.
  // `current` also passes a cast to the type it already has, which views created before it did not.
  private def rising(e: Expression, current: Boolean): Boolean = {
    def up(e: Expression): Boolean = rising(e, current)
    e match {
      case _: CurrentDate | _: CurrentTimestamp | _: Now => true
      case DateAdd(start, days)                          => days.foldable && up(start)
      case DateSub(start, days)                          => days.foldable && up(start)
      case AddMonths(start, months)                      => months.foldable && up(start)
      case DateAddInterval(start, interval, _, _)        => interval.foldable && up(start)
      // Spark 4 renamed TimeAdd to TimestampAddInterval.
      case shift if Set("TimeAdd", "TimestampAddInterval")(shift.getClass.getSimpleName) =>
        shift.children match {
          case Seq(start, interval) => interval.foldable && up(start)
          case _                    => false
        }
      case TruncDate(date, format)              => format.foldable && up(date)
      case TruncTimestamp(format, timestamp, _) => format.foldable && up(timestamp)
      case DateFormatClass(value, format: Literal, _) =>
        format.dataType == StringType && format.value != null && SortableFormats(format.value.toString) && up(value)
      case Cast(child, target, _, _) if current && child.dataType == target => up(child)
      case Cast(child, DateType, _, _)      => Set[DataType](DateType, TimestampType)(child.dataType) && up(child)
      case Cast(child, TimestampType, _, _) => child.dataType == DateType && up(child)
      case Cast(child, StringType, _, _)    => child.dataType == DateType && up(child)
      case replaced: RuntimeReplaceable     => up(replaced.replacement)
      case _                                => false
    }
  }

  // A row value at or above a rising clock bound: once false for a row, false at every later clock.
  private def floor(condition: Expression, current: Boolean): Boolean = {
    def bounded(row: Expression, clock: Expression) =
      Set[DataType](DateType, TimestampType, StringType)(row.dataType) && stable(row) && rising(clock, current)
    condition match {
      case GreaterThanOrEqual(row, clock) => bounded(row, clock)
      case GreaterThan(row, clock)        => bounded(row, clock)
      case LessThanOrEqual(clock, row)    => bounded(row, clock)
      case LessThan(clock, row)           => bounded(row, clock)
      case _                              => false
    }
  }

  // The conjuncts of `condition`. Spark 4 keeps `v BETWEEN lo AND hi` as one expression, whose lower bound `current`
  // also splits out as `v >= lo`; CTE inlining rebinds its children but not its parameter list.
  private def conjuncts(condition: Expression, current: Boolean): Seq[Expression] =
    splitConjunctivePredicates(condition).flatMap {
      case b: RuntimeReplaceable with InheritAnalysisRules
          if current && b.prettyName == "between" && b.parameters.length == 3 =>
        val value = b.parameters.head match {
          case _: Attribute if b.references.size == 1 => b.references.head
          case other                                  => other
        }
        Seq(b, GreaterThanOrEqual(value, b.parameters(1)))
      case other => Seq(other)
    }

  /** The [[RetainedFloor]] condition of each input that every occurrence bounds from below by the clock, with
    * top-level conjuncts filtering the input itself or every branch of a UNION ALL above it: never through a join,
    * aggregate, window or subquery. `current = false` derives the floor as views created before UNION ALL branches,
    * casts to their own type and Spark 4's BETWEEN were followed did, so those views keep the floor they recorded.
    */
  def floors(
      query: LogicalPlan,
      identify: LogicalPlan => Option[String],
      current: Boolean = true
  ): Map[String, Expression] = {
    val inputs = scala.collection.mutable.Map.empty[String, Vector[Option[Expression]]]
    def visit(plan: LogicalPlan, bounds: Seq[Expression]): Unit = {
      plan.expressions.foreach(_.foreach {
        case s: SubqueryExpression => visit(s.plan, Nil)
        case _                     => ()
      })
      identify(plan) match {
        case Some(key) =>
          val own = bounds.filter(_.references.subsetOf(plan.outputSet)).map(e => rewrite(e)(_.withQualifier(Nil)))
          inputs.update(key, inputs.getOrElse(key, Vector.empty) :+ own.reduceOption(And))
        case None =>
          // A projected column may read the clock itself, so a rewritten bound must still be a floor.
          def through(child: LogicalPlan, mapping: Seq[Expression]): Unit = {
            val mapped = AttributeMap(plan.output.zip(mapping))
            visit(child, bounds.map(e => rewrite(e)(a => mapped.getOrElse(a, a))).filter(floor(_, current)))
          }
          plan match {
            case p: Project if p.projectList.forall(_.deterministic) =>
              through(p.child, p.projectList.map { case a: Alias => a.child; case other => other })
            case a: SubqueryAlias => through(a.child, a.child.output)
            case v: View          => through(v.child, v.child.output)
            case f: Filter =>
              visit(f.child, bounds ++ conjuncts(f.condition, current).filter(floor(_, current)))
            // A UNION ALL filtered above filters every row of each branch.
            case u: Union if current && !u.byName && !u.allowMissingCol => u.children.foreach(c => through(c, c.output))
            case other                                                  => other.children.foreach(visit(_, Nil))
          }
      }
    }
    visit(InlineCTE(alwaysInline = true)(query), Nil)
    inputs.iterator.collect {
      case (name, uses) if uses.forall(_.nonEmpty) =>
        name -> uses.flatten.groupBy(_.sql).toSeq.sortBy(_._1).map(_._2.head).reduce(Or)
    }.toMap
  }
}
