package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.{col, count, max, min, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval
import org.openivm.spark.common.{
  CdfChangeBatch,
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaTableVersion,
  MvMetadata,
  MvProjectionSource
}

import java.time.{LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.collection.mutable
import scala.util.Try

/** The rows of a clock-window view that one refresh can change, so the refresh rewrites only those (#506).
  *
  * With its inputs unchanged, a row of the view changes between two instants only if a comparison with a clock value
  * decides it differently at the second. On the row-local spine of the plan (projections, filters, UNION ALL
  * branches, inner joins, and the preserved side of outer and semi joins), each output row comes from one row of each
  * input on its path, so whether it exists and what it holds depend only on those rows and on the comparisons of clock
  * values with them. When the compared value reaches the output unchanged, the rows such a comparison decides
  * differently are a region of the output: those whose value lies between the clock value at the first instant and at
  * the second. A row that an input's change adds or removes holds the values that the changed row gives the output's
  * columns, so the value ranges of a column that maps to that input bound those rows too. Outside the region the stored
  * rows are already the rows at the second instant, so a refresh compares only the region: the recompute restricted to
  * it with the stored rows in it.
  *
  * A comparison that every output row satisfies, such as a rising window floor, is a fact. No row at the second instant
  * lies where it flipped away from its value at the first, so those rows are read from the stored view alone. The rows a
  * rising ceiling admits are read from the recompute alone, which reads them through its windows.
  *
  * A window of the spine partitioned by a column whose rising functions output columns hold, a slice such as a day,
  * keeps each value's rows apart: rows of its child reach only the output rows of their own values. The rows a clock
  * value or an input change under the window singles out, found by running the window's child on them alone, bound the
  * region by their values, and so does a clock comparison of the column itself. A change to the side of an outer join
  * that only matches the spine's rows reaches no row when that side holds the same rows before and after it. A clock
  * value that moves anywhere else, an input change it cannot bound, or two changed inputs joined to each other leave the
  * refresh to recompute the whole view.
  */
private[commands] object ClockDelta extends PredicateHelper {

  /** How a comparison decides a row: `row op value`. */
  private[commands] sealed abstract class Op {
    def apply(row: Expression, value: Expression): Expression
  }
  private case object Ge extends Op { def apply(row: Expression, value: Expression) = GreaterThanOrEqual(row, value) }
  private case object Gt extends Op { def apply(row: Expression, value: Expression) = GreaterThan(row, value)        }
  private case object Le extends Op { def apply(row: Expression, value: Expression) = LessThanOrEqual(row, value)    }
  private case object Lt extends Op { def apply(row: Expression, value: Expression) = LessThan(row, value)           }
  private case object Eq extends Op { def apply(row: Expression, value: Expression) = EqualTo(row, value)            }

  /** A clock value of the plan, `value`, which reads only the clock and constants, at `place`. On the row-local spine
    * (`spine`) it can decide rows through `compared`: `row op value`, with `row` over the view's output columns. `fact`
    * when every output row satisfies that comparison. `slice` is such a comparison of a slice instead, and `below` how
    * a clock value under a window partitioned by a slice decides rows.
    */
  private[commands] final case class Site(
      value: Expression,
      place: String,
      spine: Boolean,
      compared: Option[(Op, Expression)],
      fact: Boolean,
      slice: Option[(Op, Slice)] = None,
      below: Option[Below] = None
  )

  /** A column of a node, `key`, that reaches the view's output only as values of `outputs`: each output column holds
    * a function of the key that never decreases as the key grows, such as the key formatted as 'yyyyMMdd'. The rows
    * whose key lies in a range are then rows whose each such column lies between its values at the range's ends. A
    * strict function, such as a date cast to a timestamp, never maps two keys to one value, so its column's range
    * holds the key's range exactly.
    */
  private[commands] final case class Slice(key: Attribute, outputs: Seq[(Attribute, Expression, Boolean)]) {
    def strict: Boolean = outputs.exists(_._3)
  }

  /** A window of the spine partitioned by the keys of `slices`, which keeps the rows of each combination of their values
    * apart: rows of its child reach only the output rows of their own values.
    */
  private[commands] final case class Sliced(window: Window, slices: Seq[Slice])

  /** How a clock value under `sliced`'s window decides rows of its child: those a filter at `node` (above it, or
    * between it and its child) admits differently by `compared`, `row op value` over that filter's input, or else whose
    * `decision` takes another value.
    */
  private[commands] final case class Below(
      sliced: Sliced,
      node: LogicalPlan,
      above: Boolean,
      decision: Option[Expression],
      compared: Option[(Op, Expression)]
  )

  /** A read of `input`. On the spine, `columns` holds each output column, by ID, that takes its value from the read's
    * row, as an expression over the read's columns. Under a window partitioned by a slice, `sliced` is that window.
    */
  private[commands] final case class Read(
      input: String,
      spine: Boolean,
      columns: Map[ExprId, Expression],
      sliced: Option[Sliced] = None
  )

  /** A side of a join of the spine whose rows only match the spine's, `plan`, which reads `inputs`. Each of `keys` is
    * an output column and the expression over `plan`'s rows that the join equates with it: a spine row whose column
    * holds a value no changed row of `plan` gives that expression matches the same rows before and after a change.
    */
  private[commands] final case class Lookup(plan: LogicalPlan, inputs: Set[String], keys: Seq[(Attribute, Expression)])

  /** Where a view's clock values and input rows reach its output. `pairs` holds the inputs on each side of each inner
    * join of the spine, and `lookups` each other side of a join of the spine.
    */
  final case class Shape(
      output: Seq[Attribute],
      sites: Seq[Site],
      reads: Seq[Read],
      pairs: Seq[(Set[String], Set[String])],
      lookups: Seq[Lookup] = Nil,
      sourceOf: LogicalPlan => Option[String] = _ => None,
      prefixWindow: Boolean = false
  )

  /** A condition over the view's output columns. `sql` renders it over the MERGE target `v` when it is a range of a
    * column with exact literal bounds. `slices` holds keys of a node and ranges that every row the condition admits has
    * its key in.
    */
  private[commands] final case class Piece(
      condition: Expression,
      sql: Option[String],
      slices: Seq[(ExprId, Literal, Literal)] = Nil
  )

  /** What of a node's output reaches the view's output unchanged: `up` maps each such column to the output column it
    * becomes, and `ups` each such expression over the node's columns to the output column that holds its value.
    */
  private final case class Lineage(up: Map[ExprId, Attribute], ups: Seq[(Expression, Attribute)]) {
    def within(side: AttributeSet): Lineage =
      Lineage(up.filter { case (id, _) => side.exists(_.exprId == id) }, ups.filter(_._1.references.subsetOf(side)))
  }

  private object Lineage {
    val Empty: Lineage = Lineage(Map.empty, Nil)
  }

  /** The stored rows a refresh compares, and the recomputed rows it compares them with: conditions over `output`, the
    * view's columns.
    */
  final case class Region(output: Seq[Attribute], stored: Seq[Piece], recomputed: Seq[Piece], detail: String) {

    /** A condition on the target's rows that holds for every stored row in the region, so a MERGE that deletes only
      * those rows can skip the target's other files.
      */
    def scope: Option[String] =
      if (stored.isEmpty || stored.exists(_.sql.isEmpty)) None
      else Some(stored.map(piece => s"(${piece.sql.get})").mkString(" OR "))
  }

  private def isValue(e: Expression): Boolean =
    e.references.isEmpty && MaintainedReads.clocked(e) && !SubqueryExpression.hasSubquery(e)

  private def named(e: Expression, name: String): Boolean = e.getClass.getSimpleName == name

  private def commonId(e: Expression): Any = e.getClass.getMethod("id").invoke(e)

  /** `e` with each common expression Spark 4 shares through `With`, such as the value BETWEEN compares twice, written
    * out at each of its references, so a comparison reads its operands directly.
    */
  private[commands] def inlineCommon(e: Expression): Expression =
    e.transformUp {
      case w if named(w, "With") =>
        val defined = w.children.tail.collect {
          case d if named(d, "CommonExpressionDef") => commonId(d) -> d.children.head
        }.toMap
        w.children.head.transformUp {
          case r if named(r, "CommonExpressionRef") && defined.contains(commonId(r)) => defined(commonId(r))
        }
    }

  private def conjuncts(e: Expression): Seq[Expression] =
    splitConjunctivePredicates(inlineCommon(e)).flatMap {
      // Spark 4 keeps BETWEEN as one expression; its replacement holds its two comparisons.
      case r: RuntimeReplaceable if r.dataType == BooleanType => conjuncts(r.replacement)
      case other                                              => Seq(other)
    }

  /** Where `plan`'s clock values and input rows reach its output. `constants` are the clock values that one-row
    * projections define, by attribute, which the plan's comparisons read as clock values.
    */
  def analyze(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      constants: Map[ExprId, Expression]
  ): Either[String, Shape] =
    Try {
      val sites        = mutable.ArrayBuffer.empty[Site]
      val reads        = mutable.ArrayBuffer.empty[Read]
      val pairs        = mutable.ArrayBuffer.empty[(Set[String], Set[String])]
      val lookups      = mutable.ArrayBuffer.empty[Lookup]
      val outputs      = plan.output.map(_.exprId).toSet
      var prefixWindow = false

      def bind(e: Expression): Expression =
        e.transform { case a: Attribute if constants.contains(a.exprId) => constants(a.exprId) }

      def inputs(p: LogicalPlan): Set[String] = sourceOf(p) match {
        case Some(input) => Set(input)
        case None =>
          (p.children.flatMap(inputs) ++
            p.expressions.flatMap(_.collect { case s: SubqueryExpression => inputs(s.plan) }.flatten)).toSet
      }

      // `r` over the output, when it reads only columns of `side`, each of which, or an expression of which in `ups`,
      // reaches the output unchanged.
      def output(
          r: Expression,
          up: Map[ExprId, Attribute],
          ups: Seq[(Expression, Attribute)],
          side: AttributeSet
      ): Option[Expression] =
        Some(r)
          .filter { r =>
            r.references.nonEmpty && r.deterministic && !MaintainedReads.clocked(r) &&
            !SubqueryExpression.hasSubquery(r) && r.references.subsetOf(side)
          }
          .map(_.transformDown {
            case e if ups.exists(_._1.semanticEquals(e)) => ups.find(_._1.semanticEquals(e)).get._2
            case a: Attribute if up.contains(a.exprId)   => up(a.exprId)
          })
          .filter(_.references.forall(a => outputs.contains(a.exprId)))

      // `c`'s comparison of `value` with a row expression, as `row op value`, with `row` through `map`.
      def comparison(c: Expression, value: Expression)(
          map: Expression => Option[Expression]
      ): Option[(Op, Expression)] = {
        def row(r: Expression, op: Op) = map(r).map(op -> _)
        c match {
          case GreaterThanOrEqual(r, v) if v eq value => row(r, Ge)
          case GreaterThanOrEqual(v, r) if v eq value => row(r, Le)
          case GreaterThan(r, v) if v eq value        => row(r, Gt)
          case GreaterThan(v, r) if v eq value        => row(r, Lt)
          case LessThanOrEqual(r, v) if v eq value    => row(r, Le)
          case LessThanOrEqual(v, r) if v eq value    => row(r, Ge)
          case LessThan(r, v) if v eq value           => row(r, Lt)
          case LessThan(v, r) if v eq value           => row(r, Gt)
          case EqualTo(r, v) if v eq value            => row(r, Eq)
          case EqualTo(v, r) if v eq value            => row(r, Eq)
          case _                                      => None
        }
      }

      def compared(
          c: Expression,
          value: Expression,
          up: Map[ExprId, Attribute],
          ups: Seq[(Expression, Attribute)],
          side: AttributeSet
      ): Option[(Op, Expression)] = comparison(c, value)(output(_, up, ups, side))

      // `r` itself, when it is a row expression of `side` that reads no clock.
      def rowOver(side: AttributeSet)(r: Expression): Option[Expression] =
        Some(r).filter { r =>
          r.references.nonEmpty && r.deterministic && !MaintainedReads.clocked(r) &&
          !SubqueryExpression.hasSubquery(r) && r.references.subsetOf(side)
        }

      // `key` as a slice, when output columns hold rising functions of it.
      def sliceOf(key: Attribute, lineage: Lineage): Option[Slice] =
        if (!orderable(key.dataType)) None
        else {
          val direct = lineage.up.get(key.exprId).map(column => (column, key: Expression, true)).toSeq
          val derived = lineage.ups.collect {
            case (e, column)
                if e.references.size == 1 && e.references.head.exprId == key.exprId &&
                  rising(e, key, strict = false) =>
              (column, e, rising(e, key, strict = true))
          }
          val outputs = (direct ++ derived).groupBy(_._1.exprId).values.map(_.maxBy(_._3)).toSeq
          Some(Slice(key, outputs.sortBy(_._1.name))).filter(_.outputs.exists(o => orderable(o._1.dataType)))
        }

      // `c`'s comparison of `value` with a column of `side` that is a slice.
      def slicedBy(c: Expression, value: Expression, lineage: Lineage, side: AttributeSet): Option[(Op, Slice)] =
        comparison(c, value) {
          case a: Attribute if side.contains(a) => Some(a)
          case _                                => None
        }.flatMap { case (op, key) => sliceOf(key.asInstanceOf[Attribute], lineage).map(op -> _) }

      // A fixed endpoint can cap the clock (LEAST/GREATEST) or take its place (COALESCE).
      // If the resulting stop changes, both stops lie between the two clock dates.
      def ceiling(e: Expression): Option[Expression] = {
        def fixed(x: Expression): Boolean =
          x.deterministic && !MaintainedReads.clocked(x) && !SubqueryExpression.hasSubquery(x)
        e match {
          case v if isValue(v) && v.dataType == DateType            => Some(v)
          case c: Coalesce if c.children.dropRight(1).forall(fixed) => ceiling(c.children.last)
          case _: Least | _: Greatest =>
            e.children.filterNot(fixed) match {
              case Seq(one) => ceiling(one)
              case _        => None
            }
          case _ => None
        }
      }

      def generatorCeiling(g: Generate, lineage: Lineage): Option[Site] = g.generator match {
        case Explode(s: Sequence) if !g.outer && g.generatorOutput.size == 1 && s.start.dataType == DateType =>
          val start  = bind(s.start)
          val stable = start.deterministic && !MaintainedReads.clocked(start) && !SubqueryExpression.hasSubquery(start)
          val daily = s.stepOpt.forall {
            case Literal(i: CalendarInterval, _)               => i.months == 0 && i.days == 1 && i.microseconds == 0
            case Literal(micros: Long, _: DayTimeIntervalType) => micros == 86400000000L
            case _                                             => false
          }
          for {
            // The sequence starts at the same day and uses the same step on both cuts.
            // Restrict explicit steps to positive literal days; a month interval can be calendar-dependent.
            stop  <- ceiling(bind(s.stop)) if stable && daily
            slice <- sliceOf(g.generatorOutput.head, lineage)
          } yield Site(stop, "day sequence", spine = true, None, fact = false, slice = Some(Le -> slice))
        case _ => None
      }

      def prefixCeiling(w: Window, lineage: Lineage): Boolean = {
        val key = w.orderSpec.headOption.collect {
          case order if order.direction == Ascending && order.child.isInstanceOf[Attribute] =>
            order.child.asInstanceOf[Attribute]
        }
        val aggregates = w.windowExpressions.forall {
          case Alias(WindowExpression(a: AggregateExpression, spec: WindowSpecDefinition), _) =>
            val supported = a.aggregateFunction match {
              case _: Count | _: Min | _: Max => true
              case sum: Sum =>
                Set[DataType](ByteType, ShortType, IntegerType, LongType).contains(sum.child.dataType)
              case _ => false
            }
            supported && (spec.frameSpecification match {
              case SpecifiedWindowFrame(_, UnboundedPreceding, CurrentRow) => true
              case _                                                       => false
            })
          case _ => false
        }
        key.exists { column =>
          aggregates && w.orderSpec.size == 1 && column.dataType == DateType &&
          sliceOf(column, lineage).exists(_.strict) &&
          !w.child.exists(node => node.isInstanceOf[Window] || node.isInstanceOf[Union]) &&
          analyze(w.child, sourceOf, constants).toOption.exists { child =>
            child.sites.size == 1 && child.sites.forall { site =>
              site.spine && (site.compared match {
                case Some((Le | Lt, a: Attribute)) => site.fact && a.exprId == column.exprId
                case _ =>
                  site.place == "day sequence" && site.slice.exists { case (op, slice) =>
                    op == Le && slice.outputs.exists { case (out, _, strict) =>
                      out.exprId == column.exprId && strict
                    } &&
                    w.child.exists {
                      case g: Generate if g.generatorOutput.exists(_.exprId == slice.key.exprId) =>
                        g.generator match {
                          case Explode(s: Sequence) => s.stepOpt.nonEmpty && isValue(bind(s.stop))
                          case _                    => false
                        }
                      case _ => false
                    }
                  }
              })
            }
          }
        }
      }

      // The clock values of `e`, an expression of a node at `place` over `side` that decides no row by itself, such as
      // a projected column: a comparison in it decides only the value it computes. Under a window partitioned by a
      // slice (`below`), a probe filters the node's input at `at` to the rows whose value moves.
      def walkValues(
          e: Expression,
          place: String,
          spine: Boolean,
          lineage: Lineage,
          side: AttributeSet,
          below: Option[Sliced] = None,
          at: Option[(LogicalPlan, Boolean)] = None
      ): Unit = {
        e.foreach {
          case s: SubqueryExpression => visit(s.plan, spine = false, fact = false, Lineage.Empty, Map.empty)
          case _                     => ()
        }
        val decision = (e match {
          case a: Alias                             => Some(a.child)
          case g: Generator if g.children.size == 1 => Some(g.children.head)
          case _: Generator                         => None
          case other                                => Some(other)
        }).map(d => inlineCommon(bind(d)))
        def walk(x: Expression, parent: Option[Expression]): Unit =
          if (isValue(x)) {
            if (below.nonEmpty) {
              val compared = parent.flatMap(comparison(_, x)(rowOver(side)))
              val probe = for {
                sliced        <- below if spine && (compared.nonEmpty || decision.nonEmpty)
                (node, above) <- at
              } yield Below(sliced, node, above, decision, compared)
              sites += Site(x, place, probe.nonEmpty, None, fact = false, below = probe)
            } else {
              val decides = if (spine) parent.flatMap(compared(_, x, lineage.up, lineage.ups, side)) else None
              val slice   = if (spine && decides.isEmpty) parent.flatMap(slicedBy(_, x, lineage, side)) else None
              sites += Site(x, place, spine, decides, fact = false, slice = slice)
            }
          } else x.children.foreach(walk(_, Some(x)))
        walk(inlineCommon(bind(e)), None)
      }

      // Filter conditions and join conditions: each conjunct a top-level comparison of its own. Under a window
      // partitioned by a slice (`below`), a probe filters at `at` to the rows a conjunct decides differently.
      def scanConjuncts(
          condition: Expression,
          place: String,
          spine: Boolean,
          fact: Boolean,
          lineage: Lineage,
          side: AttributeSet,
          below: Option[Sliced] = None,
          at: Option[(LogicalPlan, Boolean)] = None
      ): Unit = {
        condition.foreach {
          case s: SubqueryExpression => visit(s.plan, spine = false, fact = false, Lineage.Empty, Map.empty)
          case _                     => ()
        }
        conjuncts(bind(condition)).foreach { conjunct =>
          def probe(compared: Option[(Op, Expression)]): Option[Below] =
            for {
              sliced        <- below if spine
              (node, above) <- at
            } yield Below(sliced, node, above, Some(conjunct), compared)
          if (isValue(conjunct)) {
            val under = probe(None)
            sites += Site(
              conjunct,
              place,
              spine && (below.isEmpty || under.nonEmpty),
              None,
              fact = false,
              below = under
            )
          } else
            conjunct.children.foreach { child =>
              def walk(x: Expression, parent: Expression, parentTop: Boolean): Unit =
                if (isValue(x)) {
                  if (below.nonEmpty) {
                    val under = probe(comparison(parent, x)(rowOver(side)))
                    sites += Site(x, place, under.nonEmpty, None, fact = false, below = under)
                  } else {
                    val decides = if (spine) compared(parent, x, lineage.up, lineage.ups, side) else None
                    val slice   = if (spine && decides.isEmpty) slicedBy(parent, x, lineage, side) else None
                    sites += Site(x, place, spine, decides, fact && parentTop && decides.nonEmpty, slice = slice)
                  }
                } else x.children.foreach(walk(_, x, parentTop = false))
              walk(child, conjunct, parentTop = true)
            }
        }
      }

      def over(map: Map[ExprId, Expression], side: AttributeSet): Map[ExprId, Expression] =
        map.filter { case (_, e) => e.references.subsetOf(side) }

      // `lineage` holds what of `node`'s output reaches the view's output unchanged. `down` maps each output column to
      // an expression over `node`'s output, when the column takes its value from it. Under a window partitioned by a
      // slice (`below`), the spine continues through row-local nodes, whose rows reach only their own slices.
      def visit(
          node: LogicalPlan,
          spine: Boolean,
          fact: Boolean,
          lineage: Lineage,
          down: Map[ExprId, Expression],
          below: Option[Sliced] = None
      ): Unit = sourceOf(node) match {
        case Some(input) =>
          reads += Read(input, spine, if (spine && below.isEmpty) over(down, node.outputSet) else Map.empty, below)
        case None =>
          val under = below.filter(_ => spine)
          node match {
            case p: Project =>
              val defined: Map[ExprId, Expression] = p.projectList.map {
                case a: Alias => a.exprId     -> a.child
                case other    => other.exprId -> (other: Expression)
              }.toMap
              def substituted(e: Expression): Option[Expression] =
                if (!e.references.forall(a => defined.contains(a.exprId))) None
                else Some(e.transform { case a: Attribute if defined.contains(a.exprId) => defined(a.exprId) })
              val childLineage = Lineage(
                p.projectList.flatMap {
                  case a: Attribute                => lineage.up.get(a.exprId).map(a.exprId -> _)
                  case al @ Alias(a: Attribute, _) => lineage.up.get(al.exprId).map(a.exprId -> _)
                  case _                           => None
                }.toMap,
                p.projectList.flatMap {
                  case al @ Alias(e, _)
                      if !e.isInstanceOf[Attribute] && e.references.nonEmpty && e.deterministic &&
                        !MaintainedReads.clocked(e) && !SubqueryExpression.hasSubquery(e) =>
                    lineage.up.get(al.exprId).map(e -> _)
                  case _ => None
                } ++ lineage.ups.flatMap { case (e, column) => substituted(e).map(_ -> column) }
              )
              p.projectList.foreach {
                // A clock value of a one-row projection is read where a comparison uses it, unless it reaches the
                // output, where every row holds it.
                case n: NamedExpression if constants.contains(n.exprId) && !lineage.up.contains(n.exprId) => ()
                case item => walkValues(item, "SELECT", spine, childLineage, p.child.outputSet, under, Some(p -> false))
              }
              val childDown = down.flatMap { case (column, e) => substituted(e).map(column -> _) }
              visit(p.child, spine, fact, childLineage, childDown, under)
            case f: Filter =>
              scanConjuncts(f.condition, "WHERE", spine, fact, lineage, f.child.outputSet, under, Some(f -> false))
              visit(f.child, spine, fact, lineage, down, under)
            case u: Union if !u.byName && !u.allowMissingCol =>
              u.children.foreach { branch =>
                val position = u.output.map(_.exprId).zip(branch.output).toMap
                def positioned(e: Expression): Option[Expression] =
                  if (!e.references.forall(a => position.contains(a.exprId))) None
                  else Some(e.transform { case a: Attribute if position.contains(a.exprId) => position(a.exprId) })
                val branchLineage = Lineage(
                  u.output
                    .zip(branch.output)
                    .flatMap { case (o, b) => lineage.up.get(o.exprId).map(b.exprId -> _) }
                    .toMap,
                  lineage.ups.flatMap { case (e, column) => positioned(e).map(_ -> column) }
                )
                visit(
                  branch,
                  spine,
                  fact = false,
                  branchLineage,
                  down.flatMap { case (column, e) =>
                    positioned(e).map(column -> _)
                  },
                  under
                )
              }
            case j: Join =>
              val (left, right) = (j.left.outputSet, j.right.outputSet)
              def preserve(kept: LogicalPlan, side: AttributeSet, dropped: LogicalPlan): Unit = {
                j.condition.foreach { c =>
                  scanConjuncts(c, "JOIN", spine, fact = false, lineage, side, under, Some(j -> true))
                }
                visit(kept, spine, fact, lineage.within(side), over(down, side), under)
                visit(dropped, spine = false, fact = false, Lineage.Empty, Map.empty)
                if (spine && under.isEmpty) {
                  val keys = j.condition.toSeq
                    .flatMap(c => splitConjunctivePredicates(c))
                    .flatMap {
                      case EqualTo(a, b) if b.references.subsetOf(dropped.outputSet) => Seq(a -> b)
                      case EqualTo(b, a) if b.references.subsetOf(dropped.outputSet) => Seq(a -> b)
                      case _                                                         => Nil
                    }
                    .flatMap { case (a, b) =>
                      output(a, lineage.up, lineage.ups, side).collect {
                        case column: Attribute if orderable(column.dataType) && b.references.nonEmpty => column -> b
                      }
                    }
                  lookups += Lookup(dropped, inputs(dropped), keys)
                }
              }
              j.joinType match {
                case Inner | Cross =>
                  j.condition.foreach { c =>
                    scanConjuncts(c, "JOIN", spine, fact, lineage, left ++ right, under, Some(j -> true))
                  }
                  if (spine) pairs += inputs(j.left) -> inputs(j.right)
                  visit(j.left, spine, fact, lineage.within(left), over(down, left), under)
                  visit(j.right, spine, fact, lineage.within(right), over(down, right), under)
                case LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => preserve(j.left, left, j.right)
                case RightOuter                                         => preserve(j.right, right, j.left)
                case _ =>
                  j.condition.foreach { c =>
                    scanConjuncts(c, "JOIN", spine = false, fact = false, Lineage.Empty, left ++ right)
                  }
                  j.children.foreach(visit(_, spine = false, fact = false, Lineage.Empty, Map.empty))
              }
            case g: Generate =>
              val stop = if (spine && under.isEmpty) generatorCeiling(g, lineage) else None
              stop match {
                case Some(site) => sites += site
                case None       =>
                  // Above a window partitioned by a slice, a generator's clock values move every row it generates.
                  walkValues(
                    g.generator,
                    "generator",
                    under.nonEmpty,
                    Lineage.Empty,
                    g.child.outputSet,
                    under,
                    Some(g -> false)
                  )
              }
              val side = g.child.outputSet
              visit(g.child, spine, fact, lineage.within(side), over(down, side), under)
            // A window partitioned by a column that output columns hold rising functions of keeps the rows of each value
            // apart, so the rows a change or a clock value of its child singles out reach only the output rows of their
            // own values of it.
            case w: Window if spine && under.isEmpty && w.windowExpressions.forall(e => !MaintainedReads.clocked(e)) =>
              w.partitionSpec
                .collect { case a: Attribute if w.child.outputSet.contains(a) => a }
                .flatMap(sliceOf(_, lineage)) match {
                case Seq() if prefixCeiling(w, lineage) =>
                  prefixWindow = true
                  visit(w.child, spine = true, fact = false, lineage.within(w.child.outputSet), down)
                case Seq() =>
                  w.expressions.foreach(walkValues(_, w.nodeName, spine = false, Lineage.Empty, AttributeSet.empty))
                  visit(w.child, spine = false, fact = false, Lineage.Empty, Map.empty)
                case slices =>
                  visit(w.child, spine = true, fact = false, Lineage.Empty, Map.empty, Some(Sliced(w, slices)))
              }
            case _: SubqueryAlias | _: View | _: ResolvedHint | _: Sort | _: RepartitionOperation |
                _: RebalancePartitions =>
              node.expressions.foreach(walkValues(_, node.nodeName, spine = false, Lineage.Empty, AttributeSet.empty))
              visit(node.children.head, spine, fact, lineage, down, under)
            case other =>
              other.expressions.foreach(walkValues(_, other.nodeName, spine = false, Lineage.Empty, AttributeSet.empty))
              other.children.foreach(visit(_, spine = false, fact = false, Lineage.Empty, Map.empty))
          }
      }

      visit(
        plan,
        spine = true,
        fact = true,
        Lineage(plan.output.map(a => a.exprId -> a).toMap, Nil),
        plan.output.map(a => a.exprId -> (a: Expression)).toMap
      )
      Shape(plan.output, sites.toVector, reads.toVector, pairs.toVector, lookups.toVector, sourceOf, prefixWindow)
    }.toEither.left.map(failure => s"the plan could not be analyzed (${failure.getClass.getSimpleName})")

  /** `value` at `micros` in `zone`, as Catalyst holds it. */
  private[commands] def valueAt(spark: SparkSession, value: Expression, zone: String, micros: Long): Option[Any] = {
    val bound = EvaluationClock.bind(value, zone, micros).transformUp { case r: RuntimeReplaceable => r.replacement }
    if (bound.references.nonEmpty || MaintainedReads.clocked(bound)) None
    else
      Try(bound.eval()).toOption.orElse(Try {
        val row = StreamingDatasetAccess.ofRows(spark, Project(Seq(Alias(bound, "v")()), OneRowRelation())).head()
        Literal.create(row.get(0), value.dataType).value
      }.toOption)
  }

  private def same(a: Any, b: Any, dataType: DataType): Boolean =
    EqualNullSafe(Literal(a, dataType), Literal(b, dataType)).eval() == true

  private val Micros = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC)
  private val Local  = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS")

  /** `v` as a SQL literal that parses back to exactly its value in every session time zone. */
  private def sqlLiteral(v: Literal): Option[String] =
    Option(v.value).flatMap { value =>
      Try {
        v.dataType match {
          case TimestampType =>
            val instant = DateTimeUtils.microsToInstant(value.asInstanceOf[Long])
            require(instant.atZone(ZoneOffset.UTC).getYear >= 1 && instant.atZone(ZoneOffset.UTC).getYear <= 9999)
            s"TIMESTAMP '${Micros.format(instant)}'"
          case TimestampNTZType =>
            val local = DateTimeUtils.microsToLocalDateTime(value.asInstanceOf[Long])
            require(local.getYear >= 1 && local.getYear <= 9999)
            s"TIMESTAMP_NTZ '${Local.format(local)}'"
          case DateType =>
            val date = LocalDate.ofEpochDay(value.asInstanceOf[Int].toLong)
            require(date.getYear >= 1 && date.getYear <= 9999)
            s"DATE '$date'"
          case StringType | BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
              _: DecimalType =>
            v.sql
        }
      }.toOption
    }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  /** A moving floor on the stored timestamp removes every copy below it. A moving ceiling admits the
    * current cut above the old ceiling, including previously future rows. Only appended input rows
    * can contribute inside the overlap, so these two insert bags are disjoint.
    *
    * Another bound that moved, such as one on a column the view hides, rarely decides a row inside the overlap. Given
    * `was`, the plan at `from`, the timestamps of the rows it does decide are replaced as a whole.
    */
  def expire(
      input: ClockedCdf.Inputs,
      shape: Shape,
      frozen: LogicalPlan,
      was: Option[LogicalPlan],
      from: Long,
      to: Long
  ): Boolean = {
    val spark   = input.spark
    val appends = input.appended.getOrElse(return false)
    if (
      to <= from || !input.regional || !input.rowsProven || input.checkOutput ||
      input.originalTables.nonEmpty || input.reconcileOwners || input.agedPrior.nonEmpty ||
      frozen.exists(_.expressions.exists(SubqueryExpression.hasSubquery)) ||
      !spark.sessionState.conf.getConf(DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_ENABLED)
    ) return false
    val head = input.calendarFeedTarget.getOrElse(return false)
    if (head.version != input.meta.lastVersion || !ExactTextCdf.losslessGroupLoad(spark, frozen, head)) return false
    val (key, lower, ceiling, others) = expiryBounds(spark, shape, from, to).getOrElse(return false)
    if (lower.isEmpty && input.batches.isEmpty) return false
    if (!frozen.output.exists(a => a.exprId == key.exprId && a.name == key.name)) return false
    val name    = quote(key.name)
    val drivers = drivingInputs(shape, frozen).getOrElse(return false)
    val active  = input.batches.map(b => b.baseTable -> b).toMap
    if (active.size != input.batches.size || active.values.exists(!_.hasBaseline) || !active.keySet.subsetOf(drivers))
      return false
    val late = appendedRows(input, frozen, drivers, active, appends).getOrElse(return false)
    val decided =
      if (!others) Nil
      else {
        val overlap = (lower.map(v => s"$name >= $v") ++ ceiling.map(v => s"$name <= $v")).mkString(" AND ")
        val rows    = was.flatMap(redecided(spark, frozen, _, key, lower, ceiling)).getOrElse(return false)
        val times = rows.toSeq.flatMap { some =>
          val found = input.pinned.initialRows(spark, some).where(overlap).select(name).distinct()
          found.limit(MaxRedecided + 1).collect().map(r => sqlLiteral(Literal.create(r.get(0), TimestampType)))
        }
        if (times.size > MaxRedecided || times.exists(_.isEmpty)) return false
        times.flatten
      }
    val within  = if (decided.isEmpty) "false" else s"$name IN (${decided.mkString(", ")})"
    val current = input.pinned.initialRows(spark, frozen)
    val arrived = if (decided.isEmpty) late else late.where(s"NOT ($within)").union(current.where(within))
    val inserts = ceiling match {
      case Some(old) =>
        val fresh = current.where(s"$name > $old")
        if (active.isEmpty && decided.isEmpty) fresh else fresh.union(arrived.where(s"$name <= $old"))
      case None => arrived
    }
    require(
      DeltaTableVersion.requireLatest(spark, input.meta.location) == head.version,
      "Clock-window target changed after its rows were proven"
    )
    // Within an hour a truncated floor can stay fixed while the ceiling advances.
    if (lower.isEmpty && decided.isEmpty) {
      inserts.write
        .format("delta")
        .mode("append")
        .option("userMetadata", DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit))
        .save(input.meta.location)
      input.profile.appendStep("clock_window_region", s"ceiling_append=$name", 0L)
      input.profile.appendStep("clock_window_ceiling_append", s"column=$name;inputs=${active.size}", 0L)
      return true
    }
    // The insert bag lies outside the delete predicate. Delta must emit both sides in one CDF commit.
    val settings = Map(
      DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key    -> "true",
      "spark.databricks.delta.replaceWhere.constraintCheck.enabled" -> "false"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      inserts.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", (lower.map(v => s"$name < $v") ++ Some(within).filter(_ => decided.nonEmpty)).mkString(" OR "))
        .option("partitionOverwriteMode", "static")
        .option("userMetadata", DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit))
        .save(input.meta.location)
    }
    input.profile.appendStep("clock_window_region", s"range_expiry=$name", 0L)
    input.profile.appendStep(
      "clock_window_range_expiry",
      s"column=$name;inputs=${active.size}" + (if (others) s";redecided=${decided.size}" else ""),
      0L
    )
    true
  }

  private val MaxRedecided = 1000

  /** The rows of `now`, this refresh's plan, that a clock value which moved since `was`, the last one's, decides
    * differently in a filter, other than as the floor `lower` or the last `ceiling` of the view's column `key`. They may
    * be more than such rows, never fewer. None where anything else differs, and Some(None) where no such value moved.
    */
  private def redecided(
      spark: SparkSession,
      now: LogicalPlan,
      was: LogicalPlan,
      key: Expression,
      lower: Option[String],
      ceiling: Option[String]
  ): Option[Option[LogicalPlan]] = {
    def below(a: LogicalPlan, b: LogicalPlan, k: Expression) = redecided(spark, a, b, k, lower, ceiling)
    // The clock is bound, so a value computed from it alone is fixed.
    def fixed(e: Expression) =
      valueAt(spark, e, spark.sessionState.conf.sessionLocalTimeZone, 0L).filter(_ != null).map(Literal(_, e.dataType))
    def onKey(a: Expression, b: Expression) = (a, b) match {
      case (GreaterThanOrEqual(k, v), _: GreaterThanOrEqual) =>
        k.semanticEquals(key) && lower.nonEmpty && fixed(v).flatMap(sqlLiteral) == lower
      case (_: LessThanOrEqual, LessThanOrEqual(k, v)) =>
        k.semanticEquals(key) && ceiling.nonEmpty && fixed(v).flatMap(sqlLiteral) == ceiling
      case _ => false
    }
    // Both compare the same value, so neither is null for a row the other admits.
    def flips(a: Expression, b: Expression): Option[Expression] = (a, b) match {
      case (x: BinaryComparison, y: BinaryComparison)
          if x.getClass == y.getClass && x.left.fastEquals(y.left) && x.left.deterministic &&
            fixed(x.right).nonEmpty && fixed(y.right).nonEmpty =>
        Some(Or(And(x, Not(y)), And(y, Not(x))))
      case _ => None
    }
    (now, was) match {
      case _ if now.fastEquals(was) => Some(None)
      case (p: Project, q: Project) if p.projectList == q.projectList && key.references.subsetOf(p.outputSet) =>
        below(p.child, q.child, UnionRepairKeys.through(key, p.output, p.projectList))
          .map(_.map(rows => p.copy(child = rows)))
      case (a: SubqueryAlias, b: SubqueryAlias) => below(a.child, b.child, key).map(_.map(c => a.copy(child = c)))
      case (v: View, w: View)                   => below(v.child, w.child, key).map(_.map(c => v.copy(child = c)))
      case (_: Filter, _: Filter) =>
        // The bounds of the whole view are pushed beside those of each input.
        def stack(node: LogicalPlan): (Seq[Expression], LogicalPlan) = node match {
          case Filter(condition, child) => stack(child) match { case (more, rows) => (conjuncts(condition) ++ more, rows) }
          case rows                     => (Nil, rows)
        }
        val ((mine, rows), (theirs, before)) = (stack(now), stack(was))
        val (kept, moved) = mine.zip(theirs).partition { case (a, b) => a.fastEquals(b) || onKey(a, b) }
        val flipped       = moved.map { case (a, b) => flips(a, b) }
        if (mine.size != theirs.size || flipped.exists(_.isEmpty)) None
        else
          below(rows, before, key).flatMap {
            case inner if moved.isEmpty => Some(inner.map(Filter(mine.reduce(And), _)))
            case None => Some(Some(Filter((kept.map(_._1) :+ flipped.flatten.reduce(Or)).reduce(And), rows)))
            case _    => None
          }
      case (u: Union, v: Union) if u.children.size == v.children.size =>
        val parts =
          u.children.zip(v.children).map { case (a, b) =>
            below(a, b, UnionRepairKeys.through(key, u.output, a.output))
          }
        if (parts.exists(_.isEmpty)) None
        else if (parts.flatten.forall(_.isEmpty)) Some(None)
        else
          Some(Some(u.copy(children = parts.flatten.zip(u.children).map { case (rows, child) =>
            rows.getOrElse(LocalRelation(child.output))
          })))
      case (j: Join, k: Join)
          if (j.joinType == LeftOuter || j.joinType == Inner) && j.copy(left = k.left).fastEquals(k) &&
            key.references.subsetOf(j.left.outputSet) =>
        below(j.left, k.left, key).map(_.map(rows => j.copy(left = rows)))
      case _ => None
    }
  }

  // The timestamp whose bounds moved, its new floor, its old ceiling, and whether any other clock value moved.
  private def expiryBounds(
      spark: SparkSession,
      shape: Shape,
      from: Long,
      to: Long
  ): Option[(Attribute, Option[String], Option[String], Boolean)] = {
    val zone    = spark.sessionState.conf.sessionLocalTimeZone
    var floor   = Option.empty[(Attribute, String)]
    var ceiling = Option.empty[(Attribute, String)]
    var others  = false
    val sites   = shape.sites.iterator
    while (sites.hasNext) {
      val site   = sites.next()
      val kind   = site.value.dataType
      val before = valueAt(spark, site.value, zone, from).getOrElse(return None)
      val after  = valueAt(spark, site.value, zone, to).getOrElse(return None)
      if (!Try(same(before, after, kind)).getOrElse(false)) {
        val rises = site.fact && site.spine && kind == TimestampType && before != null && after != null &&
          LessThan(Literal(before, kind), Literal(after, kind)).eval() == true
        site.compared match {
          case Some((Ge, a: Attribute)) if rises && floor.isEmpty && a.dataType == TimestampType =>
            floor = Some(a -> sqlLiteral(Literal(after, kind)).getOrElse(return None))
          case Some((Le, a: Attribute)) if rises && ceiling.isEmpty && a.dataType == TimestampType =>
            ceiling = Some(a -> sqlLiteral(Literal(before, kind)).getOrElse(return None))
          case _ => others = true
        }
      }
    }
    floor match {
      case Some((key, lower)) if ceiling.forall(_._1.exprId == key.exprId) =>
        Some((key, Some(lower), ceiling.map(_._2), others))
      case None => ceiling.map { case (key, old) => (key, None, Some(old), others) }
      case _    => None
    }
  }

  private def drivingInputs(shape: Shape, frozen: LogicalPlan): Option[Set[String]] = {
    // Substitute the feed on every driving branch, including empty branches. Never substitute a
    // dimension, even if the same relation also appears on the preserved side of a join.
    def driving(node: LogicalPlan): Option[Set[String]] = shape.sourceOf(node) match {
      case Some(source) => Some(Set(source))
      case None =>
        node match {
          case _: Project | _: Filter | _: SubqueryAlias | _: View => driving(node.children.head)
          case u: Union if !u.byName && !u.allowMissingCol =>
            val branches = u.children.map(driving)
            if (branches.forall(_.isDefined)) Some(branches.flatten.flatten.toSet) else None
          case j: Join if j.joinType == LeftOuter || j.joinType == Inner =>
            driving(j.left)
          case _ => None
        }
    }
    driving(frozen).filterNot { drivers =>
      shape.reads.exists(r => drivers(r.input) && !r.spine) ||
      shape.pairs.exists { case (_, right) => right.exists(drivers) }
    }
  }

  private def appendedRows(
      input: ClockedCdf.Inputs,
      frozen: LogicalPlan,
      drivers: Set[String],
      active: Map[String, CdfChangeBatch],
      appends: CdfChangeBatch => DataFrame
  ): Option[DataFrame] = {
    val spark   = input.spark
    val sources = input.pinned.sources.filter(s => drivers(s.name))
    if (sources.map(_.name).toSet != drivers || sources.exists(s => MvProjectionSource.isProjection(spark, s.name)))
      return None
    var cut = input.pinned
    val it  = sources.iterator
    while (it.hasNext) {
      val source = it.next()
      val table  = source.name
      val rows = active.get(table) match {
        case None =>
          StreamingDatasetAccess.ofRows(
            spark,
            LocalRelation(
              source.schema.fields.toSeq.map(f => AttributeReference(f.name, f.dataType, f.nullable, f.metadata)())
            )
          )
        case Some(batch) =>
          if (batch.endVersionInclusive != source.version) return None
          appends(batch)
      }
      cut = cut.withInput(table, () => rows)
    }
    Some(cut.initialRows(spark, frozen))
  }

  /** The rows whose `row` lies between `lower` and `upper`, each with whether it is inclusive, or is null with `nulls`. */
  private def range(
      row: Expression,
      lower: Option[(Literal, Boolean)],
      upper: Option[(Literal, Boolean)],
      nulls: Boolean = false
  ): Piece = {
    val bounds = lower.toSeq.map { case (v, inclusive) =>
      if (inclusive) GreaterThanOrEqual(row, v) else GreaterThan(row, v)
    } ++ upper.toSeq.map { case (v, inclusive) => if (inclusive) LessThanOrEqual(row, v) else LessThan(row, v) }
    val within    = bounds.reduceOption(And).getOrElse(Literal.TrueLiteral)
    val condition = if (nulls) Or(within, IsNull(row)) else within
    val sql = row match {
      case a: Attribute =>
        val column = s"v.${quote(a.name)}"
        val parts = lower.toSeq.map { case (v, inclusive) =>
          sqlLiteral(v).map(s => s"$column ${if (inclusive) ">=" else ">"} $s")
        } ++ upper.toSeq.map { case (v, inclusive) =>
          sqlLiteral(v).map(s => s"$column ${if (inclusive) "<=" else "<"} $s")
        }
        if (parts.exists(_.isEmpty)) None
        else {
          val inside = if (parts.isEmpty) "TRUE" else parts.flatten.mkString(" AND ")
          Some(if (nulls) s"($inside) OR $column IS NULL" else inside)
        }
      case _ => None
    }
    Piece(condition, sql)
  }

  /** The rows `row op value` decides one way at the first instant (value `v0`) and the other at the second (`v1`): those
    * it admits at the first only, and those it admits at the second only.
    */
  private def flips(op: Op, row: Expression, v0: Literal, v1: Literal): (Seq[Piece], Seq[Piece]) =
    if (v0.value == null || v1.value == null) {
      def admits(v: Literal) = Coalesce(Seq(op(row, v), Literal.FalseLiteral))
      (Seq(Piece(And(admits(v0), Not(admits(v1))), None)), Seq(Piece(And(admits(v1), Not(admits(v0))), None)))
    } else
      op match {
        case Eq =>
          (Seq(range(row, Some(v0 -> true), Some(v0 -> true))), Seq(range(row, Some(v1 -> true), Some(v1 -> true))))
        case _ =>
          val rising   = LessThan(v0, v1).eval() == true
          val (lo, hi) = if (rising) (v0, v1) else (v1, v0)
          val between = op match {
            case Ge | Lt => range(row, Some(lo -> true), Some(hi -> false))
            case _       => range(row, Some(lo -> false), Some(hi -> true))
          }
          // As the value rises, rows a floor (`>=`, `>`) admitted leave and rows a ceiling (`<=`, `<`) refused enter.
          val leave = op match {
            case Ge | Gt => rising
            case _       => !rising
          }
          if (leave) (Seq(between), Nil) else (Nil, Seq(between))
      }

  private def orderable(dataType: DataType): Boolean = dataType match {
    case _: NumericType | DateType | TimestampType | TimestampNTZType | StringType | BooleanType | BinaryType => true
    case _                                                                                                    => false
  }

  // Date patterns that keep their order as strings; the day patterns also tell every date apart.
  private val SortableFormats = Set("yyyy", "yyyyMM", "yyyy-MM", "yyyyMMdd", "yyyy-MM-dd", "yyyy/MM/dd")
  private val DayFormats      = Set("yyyyMMdd", "yyyy-MM-dd", "yyyy/MM/dd")

  private def constantText(e: Expression): Option[String] =
    if (!e.foldable) None else Try(e.eval()).toOption.flatMap(Option(_)).map(_.toString)

  /** Whether `e`, which reads only `key`, never decreases as a key that is not null grows, such as the key cast to a
    * timestamp or formatted as 'yyyyMM'. With `strict`, whether it also maps no two keys to one value.
    */
  private[commands] def rising(e: Expression, key: Attribute, strict: Boolean): Boolean = e match {
    case a: Attribute => a.exprId == key.exprId
    case c: Cast =>
      ((c.child.dataType, c.dataType) match {
        case (a, b) if a == b                                         => true
        case (DateType, TimestampType) | (DateType, TimestampNTZType) => true
        case (TimestampType, DateType) | (TimestampNTZType, DateType) => !strict
        case _                                                        => false
      }) && rising(c.child, key, strict)
    case d: DateFormatClass =>
      // DATE_FORMAT reads a date as a timestamp at its first instant.
      val day = d.left match {
        case c: Cast => c.child.dataType == DateType
        case other   => other.dataType == DateType
      }
      constantText(d.right).exists(p => if (strict) day && DayFormats(p) else SortableFormats(p)) &&
      (d.left.dataType == DateType || d.left.dataType == TimestampType) && rising(d.left, key, strict)
    // A key that is not null keeps the first value.
    case c: Coalesce if c.children.nonEmpty && c.children.tail.forall(_.foldable) =>
      !strict && rising(c.children.head, key, strict)
    case d: DateAdd if d.days.foldable          => rising(d.startDate, key, strict)
    case d: DateSub if d.days.foldable          => rising(d.startDate, key, strict)
    case t: TruncDate if t.format.foldable      => !strict && rising(t.date, key, strict)
    case t: TruncTimestamp if t.format.foldable => !strict && rising(t.timestamp, key, strict)
    case r: RuntimeReplaceable                  => rising(r.replacement, key, strict)
    case _                                      => false
  }

  /** `f`, a function of `key`, at the key `value`, or None when it cannot be evaluated. */
  private def applied(spark: SparkSession, f: Expression, key: Attribute, value: Literal): Option[Literal] = {
    val bound = f.transform { case a: Attribute if a.exprId == key.exprId => value }.transformUp {
      case r: RuntimeReplaceable => r.replacement
    }
    Try(Literal.create(bound.eval(), f.dataType)).toOption
      .orElse(Try {
        val row = StreamingDatasetAccess.ofRows(spark, Project(Seq(Alias(bound, "v")()), OneRowRelation())).head()
        Literal.create(row.get(0), f.dataType)
      }.toOption)
      .filter(_.value != null)
  }

  /** The output rows whose `slice` key lies between `lo` and `hi`, as ranges of the output columns that hold functions
    * of it, or None when none can be evaluated there.
    */
  private def slicePiece(spark: SparkSession, slice: Slice, lo: Literal, hi: Literal): Option[Piece] = {
    val ranges = slice.outputs.flatMap { case (column, f, strict) =>
      for {
        from  <- applied(spark, f, slice.key, lo)
        until <- applied(spark, f, slice.key, hi)
      } yield range(column, Some(from -> true), Some(until -> true)) -> strict
    }
    if (ranges.isEmpty) None
    else
      Some(
        Piece(
          ranges.map(_._1.condition).reduce(And),
          if (ranges.exists(_._1.sql.isEmpty)) None else Some(ranges.map(r => s"(${r._1.sql.get})").mkString(" AND ")),
          if (ranges.exists(_._2)) Seq((slice.key.exprId, lo, hi)) else Nil
        )
      )
  }

  /** The rows every one of `pieces` admits. */
  private def all(pieces: Seq[Piece]): Piece =
    Piece(
      pieces.map(_.condition).reduce(And),
      if (pieces.exists(_.sql.isEmpty)) None else Some(pieces.map(p => s"(${p.sql.get})").mkString(" AND ")),
      pieces.flatMap(_.slices)
    )

  /** The changes of `batch`'s input as its view accepts them, or None when it accepted none. An input whose cut records
    * how it replays reads them as the cut does, so a skipping input yields only the rows its accepted commits appended.
    */
  private[commands] def changeRows(
      input: ClockedCdf.Inputs,
      batch: CdfChangeBatch
  ): Either[String, Option[DataFrame]] = {
    val spark = input.spark
    val name  = batch.baseTable
    input.policies.get(name) match {
      case Some(policy) =>
        input.pinned.sources.find(_.name == name) match {
          case Some(source) if source.version == batch.endVersionInclusive =>
            Try {
              val changes = DeltaSourceChanges.plan(
                input.pinned.verifiedLog(spark, source),
                source.tableId,
                batch.startVersionExclusive,
                source.version,
                policy.mode,
                policy.skip,
                policy.managed,
                policy.read
              )
              if (changes.overwrites.nonEmpty) scala.util.Left(s"$name was replaced")
              else if (changes.accepted.isEmpty) scala.util.Right(None)
              else
                scala.util.Right(
                  Some(
                    MvProjectionSource.project(
                      changes.read(spark),
                      source.schema,
                      Seq("_change_type"),
                      MvProjectionSource.outputNames(spark, name)
                    )
                  )
                )
            }.toEither.left
              .map(failure => s"the changes of $name cannot be read (${failure.getClass.getSimpleName})")
              .flatMap(identity)
          case _ => scala.util.Left(s"$name is not captured at the version its changes end")
        }
      case None =>
        Try(input.read(batch)).toEither
          .map(Some(_))
          .left
          .map(failure => s"the changes of $name cannot be read (${failure.getClass.getSimpleName})")
    }
  }

  /** The smallest and largest value `anchors`, expressions over an input's columns, take on `rows` of that input, and
    * whether any is null. None when `rows` is empty.
    */
  private def bounds(
      spark: SparkSession,
      rows: DataFrame,
      anchors: Seq[Expression]
  ): Either[String, Option[(Option[(Literal, Literal)], Boolean)]] =
    Try {
      val plan = rows.queryExecution.analyzed
      def column(a: Attribute): Attribute =
        plan.output.find(_.name.equalsIgnoreCase(a.name)).filter(_.dataType == a.dataType).getOrElse {
          throw new NoSuchElementException(a.name)
        }
      val values = anchors
        .map { anchor =>
          val bound = anchor.transform { case a: AttributeReference => column(a) }
          StreamingDatasetAccess.ofRows(spark, Project(Seq(Alias(bound, "openivm_anchor")()), plan))
        }
        .reduce(_.union(_))
      val anchor   = col("openivm_anchor")
      val stats    = values.agg(min(anchor), max(anchor), count(when(anchor.isNull, 1)), count("*")).head()
      val dataType = anchors.head.dataType
      if (stats.getLong(3) == 0L) None
      else {
        val range =
          if (stats.isNullAt(0)) None
          else Some(Literal.create(stats.get(0), dataType) -> Literal.create(stats.get(1), dataType))
        Some(range -> (stats.getLong(2) > 0L))
      }
    }.toEither.left.map(failure => s"the changed rows cannot be bounded (${failure.getClass.getSimpleName})")

  private def lower(a: Literal, b: Literal): Literal = if (LessThan(b, a).eval() == true) b else a
  private def upper(a: Literal, b: Literal): Literal = if (LessThan(a, b).eval() == true) b else a

  private def hull(a: Option[(Literal, Literal)], b: Option[(Literal, Literal)]): Option[(Literal, Literal)] =
    (a, b) match {
      case (Some((l1, h1)), Some((l2, h2))) => Some(lower(l1, l2) -> upper(h1, h2))
      case (one, None)                      => one
      case (None, other)                    => other
    }

  /** `plan`, the child of a window partitioned by slices, with only the rows a filter `condition` at `node` admits
    * (above it, or between it and its child), and each UNION ALL branch that does not hold `node` left empty.
    */
  private def singledOut(plan: LogicalPlan, node: LogicalPlan, above: Boolean, condition: Expression): LogicalPlan = {
    val marker =
      if (above) Filter(condition, node) else node.withNewChildren(Seq(Filter(condition, node.children.head)))
    plan
      .transformUp { case n if n eq node => marker }
      .transformUp {
        case u: Union if u.children.exists(_.exists(_ eq marker)) =>
          u.withNewChildren(u.children.map(b => if (b.exists(_ eq marker)) b else LocalRelation(b.output)))
      }
  }

  /** `plan` with each UNION ALL branch that does not read `name` left empty. */
  private def reading(plan: LogicalPlan, name: String, sourceOf: LogicalPlan => Option[String]): LogicalPlan = {
    def reads(p: LogicalPlan) = p.exists(n => sourceOf(n).contains(name))
    plan.transformUp {
      case u: Union if u.children.exists(reads) =>
        u.withNewChildren(u.children.map(b => if (reads(b)) b else LocalRelation(b.output)))
    }
  }

  /** For each slice of `sliced`, the smallest and largest key of the rows `plan`, a version of its window's child, yields
    * at any of `instants` over `cut`, and whether any key is null. None when it yields no row.
    */
  private def keyRanges(
      spark: SparkSession,
      sliced: Sliced,
      plan: LogicalPlan,
      cut: CdfCreateSnapshots.Captured,
      instants: Seq[Long]
  ): Option[Seq[(Option[(Literal, Literal)], Boolean)]] =
    instants
      .flatMap { micros =>
        val frozen = ClockWindow.freeze(spark, plan, micros).getOrElse {
          throw new IllegalStateException("the probe's clock values cannot be fixed")
        }
        val bound = cut.initialRows(spark, frozen).queryExecution.analyzed
        val keys = sliced.slices.map { slice =>
          bound.output.find(_.exprId == slice.key.exprId).getOrElse(throw new NoSuchElementException(slice.key.name))
        }
        val stats = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "rows")() +: keys.zipWithIndex.flatMap {
          case (key, i) =>
            Seq(
              Alias(Min(key).toAggregateExpression(), s"lo$i")(),
              Alias(Max(key).toAggregateExpression(), s"hi$i")(),
              Alias(
                Count(Seq(If(IsNull(key), Literal(1), Literal(null, IntegerType)))).toAggregateExpression(),
                s"n$i"
              )()
            )
        }
        val row = StreamingDatasetAccess.ofRows(spark, Aggregate(Nil, stats, bound)).head()
        if (row.getLong(0) == 0L) None
        else
          Some(keys.zipWithIndex.map { case (key, i) =>
            val at = 1 + 3 * i
            val span =
              if (row.isNullAt(at)) None
              else Some(Literal.create(row.get(at), key.dataType) -> Literal.create(row.get(at + 1), key.dataType))
            span -> (row.getLong(at + 2) > 0L)
          })
      }
      .reduceOption { (a, b) =>
        a.zip(b).map { case ((s1, n1), (s2, n2)) => hull(s1, s2) -> (n1 || n2) }
      }

  /** The output rows whose keys lie in `ranges`, one for each slice of `sliced`. */
  private def slicedPiece(
      spark: SparkSession,
      sliced: Sliced,
      ranges: Seq[(Option[(Literal, Literal)], Boolean)]
  ): Either[String, Piece] =
    if (ranges.exists(_._2)) scala.util.Left("a row with a null slice key changed")
    else {
      val pieces = sliced.slices.zip(ranges).flatMap { case (slice, (span, _)) =>
        span.flatMap { case (lo, hi) => slicePiece(spark, slice, lo, hi) }
      }
      if (pieces.isEmpty) scala.util.Left("no column of the view holds a function of a slice key")
      else scala.util.Right(all(pieces))
    }

  /** The output rows that a clock value under a window partitioned by slices, `probe`, can change between the instants
    * `from` (value `v0`) and `to` (value `v1`): those of the slices of the rows it decides differently.
    */
  private def probed(
      spark: SparkSession,
      input: ClockedCdf.Inputs,
      probe: Below,
      v0: Any,
      v1: Any,
      dataType: DataType,
      zone: String,
      from: Long,
      to: Long
  ): Either[String, Seq[Piece]] = {
    val condition: Either[String, Option[Expression]] = probe.compared match {
      case Some((op, row)) =>
        Try(flips(op, row, Literal(v0, dataType), Literal(v1, dataType))).toOption
          .map { case (left, entered) => (left ++ entered).map(_.condition).reduceOption(Or) }
          .toRight("a clock value moved out of order")
      case None =>
        probe.decision
          .map(d => Some(Not(EqualNullSafe(EvaluationClock.bind(d, zone, from), EvaluationClock.bind(d, zone, to)))))
          .toRight("a clock value decides rows that cannot be singled out")
    }
    condition.flatMap {
      case None => scala.util.Right(Nil)
      case Some(c) =>
        val plan = singledOut(probe.sliced.window.child, probe.node, probe.above, c)
        keyRanges(spark, probe.sliced, plan, input.pinned, Seq(from, to)) match {
          case None         => scala.util.Right(Nil)
          case Some(ranges) => slicedPiece(spark, probe.sliced, ranges).map(Seq(_))
        }
    }
  }

  /** The output rows that `rows`, changes of the input `name` that `sliced`'s window's child reads, can change: those of
    * the slices of the rows the changed rows give that child at either instant.
    */
  private def changedSlices(
      spark: SparkSession,
      shape: Shape,
      input: ClockedCdf.Inputs,
      sliced: Sliced,
      name: String,
      rows: DataFrame,
      from: Long,
      to: Long
  ): Either[String, Seq[Piece]] =
    input.pinned.sources.find(_.name == name) match {
      case None => scala.util.Left(s"$name is not captured")
      case Some(source) =>
        val fields = rows.schema.fieldNames
        val columns = source.schema.fieldNames.toSeq.map { field =>
          fields.find(_.equalsIgnoreCase(field)).getOrElse(return scala.util.Left(s"the changes of $name lack $field"))
        }
        val changed = rows.select(columns.map(c => col(quote(c))): _*)
        val cut     = input.pinned.withInput(name, () => changed)
        keyRanges(spark, sliced, reading(sliced.window.child, name, shape.sourceOf), cut, Seq(from, to)) match {
          case None         => scala.util.Right(Nil)
          case Some(ranges) => slicedPiece(spark, sliced, ranges).map(Seq(_))
        }
    }

  private def offSpine(name: String): String = s"$name changed and is read off the row-local spine"

  // The join sides that hold every read of the input `name`, none when a read lies elsewhere: no change of such an
  // input leaves a region.
  private def lookupsOf(shape: Shape, name: String): Seq[Lookup] = {
    def count(p: LogicalPlan): Int = shape.sourceOf(p) match {
      case Some(read) => if (read == name) 1 else 0
      case None =>
        p.children.map(count).sum + p.expressions.flatMap(_.collect { case s: SubqueryExpression => count(s.plan) }).sum
    }
    val holding = shape.lookups.filter(_.inputs.contains(name))
    if (holding.map(l => count(l.plan)).sum == shape.reads.count(_.input == name)) holding else Nil
  }

  /** The output rows that the changes of the input `name` can reach when only sides of joins of the spine that match
    * the spine's rows read it: none when each such side holds the same rows after the changes as before them, and else
    * the rows whose join key holds a value a changed row of that side gives it.
    */
  private def lookupChanges(
      spark: SparkSession,
      shape: Shape,
      input: ClockedCdf.Inputs,
      name: String,
      from: Long,
      to: Long
  ): Either[String, Seq[Piece]] = {
    val holding = lookupsOf(shape, name)
    if (holding.isEmpty) scala.util.Left(offSpine(name))
    else if (holding.exists(_.inputs.exists(read => input.policies.get(read).exists(_.skip))))
      scala.util.Left(s"$name changed and a lookup that reads it reads a skipping input")
    else {
      val pieces = holding.flatMap { lookup =>
        def at(cut: CdfCreateSnapshots.Captured, micros: Long) =
          cut.initialRows(
            spark,
            ClockWindow.freeze(spark, lookup.plan, micros).getOrElse {
              throw new IllegalStateException("the lookup's clock values cannot be fixed")
            }
          )
        val now     = at(input.pinned, to)
        val prior   = at(input.before, from)
        val changed = now.exceptAll(prior).union(prior.exceptAll(now))
        if (changed.isEmpty) Nil
        else
          lookup.keys.headOption match {
            case None => return scala.util.Left(s"$name changed rows of a lookup the view matches by no column of it")
            case Some((column, key)) =>
              // A null key matches no row of the spine.
              bounds(spark, changed, Seq(key)) match {
                case scala.util.Left(reason) => return scala.util.Left(reason)
                case scala.util.Right(Some((Some((lo, hi)), _))) =>
                  Seq(range(column, Some(lo -> true), Some(hi -> true)))
                case scala.util.Right(_) => Nil
              }
          }
      }
      scala.util.Right(pieces)
    }
  }

  /** The region a refresh of a view with `shape` from the instant `from` to `to` (microseconds) must rewrite, or why it
    * must recompute the whole view. With `quickLoad`, recomputing it takes less than reading the changes of an input
    * that could leave no region, only to learn that they cancel.
    */
  def region(
      spark: SparkSession,
      shape: Shape,
      from: Long,
      to: Long,
      input: ClockedCdf.Inputs,
      quickLoad: Boolean
  ): Either[String, Region] = region(spark, shape, from, to, Some(input), quickLoad)

  /** Output-only bounds for a caller that has proved all source rows unchanged. */
  def clockOnlyRegion(spark: SparkSession, shape: Shape, from: Long, to: Long): Either[String, Region] =
    region(spark, shape, from, to, None)

  private def region(
      spark: SparkSession,
      shape: Shape,
      from: Long,
      to: Long,
      input: Option[ClockedCdf.Inputs],
      quickLoad: Boolean = false
  ): Either[String, Region] = {
    val sourceChanges = input.toSeq.flatMap(_.batches)
    if (shape.prefixWindow && sourceChanges.nonEmpty)
      return scala.util.Left("a cumulative prefix input changed")
    val zone       = spark.sessionState.conf.sessionLocalTimeZone
    val stored     = mutable.ArrayBuffer.empty[Piece]
    val recomputed = mutable.ArrayBuffer.empty[Piece]
    var moved      = 0
    val sites      = shape.sites.iterator
    while (sites.hasNext) {
      val site     = sites.next()
      val dataType = site.value.dataType
      (valueAt(spark, site.value, zone, from), valueAt(spark, site.value, zone, to)) match {
        case (Some(v0), Some(v1)) if Try(same(v0, v1, dataType)).getOrElse(false) => ()
        case (Some(v0), Some(v1)) =>
          moved += 1
          if (!site.spine) return scala.util.Left(s"a clock value moved in a ${site.place} off the row-local spine")
          (site.compared, site.slice, site.below) match {
            case (Some((op, row)), _, _) =>
              val (left, entered) = Try(flips(op, row, Literal(v0, dataType), Literal(v1, dataType))) match {
                case scala.util.Success(pieces) => pieces
                case scala.util.Failure(_) =>
                  return scala.util.Left(s"a clock value moved in a ${site.place} out of order")
              }
              if (site.fact) {
                stored ++= left
                recomputed ++= entered
              } else {
                stored ++= left ++ entered
                recomputed ++= left ++ entered
              }
            // The keys between the two values, or the two keys an equality picks.
            case (None, Some((op, slice)), _) =>
              if (v0 == null || v1 == null)
                return scala.util.Left(s"a clock value compared with a slice in a ${site.place} is null")
              val (a, b) = (Literal(v0, dataType), Literal(v1, dataType))
              val spans  = if (op == Eq) Seq(a -> a, b -> b) else Seq(lower(a, b) -> upper(a, b))
              spans.foreach { case (lo, hi) =>
                val piece = slicePiece(spark, slice, lo, hi).getOrElse {
                  return scala.util.Left(s"the columns a slice reaches cannot be evaluated in a ${site.place}")
                }
                stored += piece
                recomputed += piece
              }
            case (None, None, Some(probe)) =>
              val pinned = input.getOrElse(return scala.util.Left("the clock region needs an input probe"))
              probed(spark, pinned, probe, v0, v1, dataType, zone, from, to) match {
                case scala.util.Left(reason) => return scala.util.Left(s"$reason in a ${site.place}")
                case scala.util.Right(pieces) =>
                  stored ++= pieces
                  recomputed ++= pieces
              }
            case _ =>
              return scala.util.Left(s"a clock value moved in a ${site.place} where it decides no column of the view")
          }
        case _ => return scala.util.Left(s"a clock value in a ${site.place} cannot be evaluated")
      }
    }
    val changed = sourceChanges.map(_.baseTable).distinct
    val names   = changed.toSet
    if (shape.pairs.exists { case (left, right) => (left & names).nonEmpty && (right & names).nonEmpty })
      return scala.util.Left("two changed inputs are joined to each other")
    val preferred = shape.sites.flatMap(_.compared).collect { case (_, a: Attribute) => a.exprId }
    val batches   = sourceChanges.iterator
    while (batches.hasNext) {
      val active    = input.getOrElse(return scala.util.Left("source changes have no pinned input"))
      val batch     = batches.next()
      val name      = batch.baseTable
      val reads     = shape.reads.filter(_.input == name)
      def unbounded = reads.isEmpty || (reads.exists(!_.spine) && lookupsOf(shape, name).isEmpty)
      if (quickLoad && !active.keptRows(name) && unbounded)
        return scala.util.Left(s"$name may have changed and is read off the row-local spine")
      if (reads.isEmpty || reads.exists(!_.spine)) {
        val nonempty = changeRows(active, batch) match {
          case scala.util.Left(reason) => return scala.util.Left(reason)
          case scala.util.Right(rows)  => rows.exists(!_.isEmpty)
        }
        if (nonempty) {
          if (reads.isEmpty) return scala.util.Left(offSpine(name))
          lookupChanges(spark, shape, active, name, from, to) match {
            case scala.util.Left(reason) => return scala.util.Left(reason)
            case scala.util.Right(pieces) =>
              stored ++= pieces
              recomputed ++= pieces
          }
        }
      } else {
        val local = reads.filter(_.sliced.isEmpty)
        val anchors = (preferred ++ shape.output.map(_.exprId)).distinct.flatMap { id =>
          shape.output.find(_.exprId == id).filter { column =>
            orderable(column.dataType) && local.forall { read =>
              read.columns.get(id).exists(e => e.references.nonEmpty && !MaintainedReads.clocked(e))
            }
          }
        }
        if (local.nonEmpty && anchors.isEmpty)
          return scala.util.Left(s"no column of the view takes its value from $name")
        changeRows(active, batch) match {
          case scala.util.Left(reason) => return scala.util.Left(reason)
          case scala.util.Right(None)  => ()
          case scala.util.Right(Some(rows)) =>
            reads.flatMap(_.sliced).distinct.foreach { sliced =>
              changedSlices(spark, shape, active, sliced, name, rows, from, to) match {
                case scala.util.Left(reason) => return scala.util.Left(reason)
                case scala.util.Right(pieces) =>
                  stored ++= pieces
                  recomputed ++= pieces
              }
            }
            if (local.nonEmpty) {
              val anchor = anchors.head
              bounds(spark, rows, local.map(_.columns(anchor.exprId))) match {
                case scala.util.Left(reason) => return scala.util.Left(reason)
                case scala.util.Right(None)  => ()
                case scala.util.Right(Some((span, nulls))) =>
                  val piece = span match {
                    case Some((lo, hi)) => range(anchor, Some(lo -> true), Some(hi -> true), nulls)
                    case None           => Piece(IsNull(anchor), Some(s"v.${quote(anchor.name)} IS NULL"))
                  }
                  stored += piece
                  recomputed += piece
              }
            }
        }
      }
    }
    scala.util.Right(
      Region(
        shape.output,
        stored.toVector,
        // Prefix rows need all preceding rows, even when only a suffix of the output is published.
        recomputed.toVector.map(piece => if (shape.prefixWindow) piece.copy(slices = Nil) else piece),
        s"moved_values=$moved;changed_inputs=${changed.size};stored_ranges=${stored.size};" +
          s"recomputed_ranges=${recomputed.size};prefix_window=${shape.prefixWindow}"
      )
    )
  }

  /** A comparison of the column `e` shifts or truncates that `e >= bound` (`lower`) or `e <= bound` implies, such as
    * `t >= TIMESTAMP '...'` from `TO_DATE(t + INTERVAL 60 HOURS) >= DATE '...'`, so Delta can skip files by it.
    */
  private def implied(e: Expression, lower: Boolean, bound: Any, zone: String): Option[Expression] =
    if (bound == null) None
    else
      (e match {
        case r: RuntimeReplaceable => r.replacement
        case other                 => other
      }) match {
        case a: AttributeReference =>
          val value = Literal(bound, a.dataType)
          Some(if (lower) GreaterThanOrEqual(a, value) else LessThanOrEqual(a, value))
        case c: Cast if c.dataType == c.child.dataType => implied(c.child, lower, bound, zone)
        // A day holds the instants from its first through the next day's first.
        case c: Cast if c.dataType == DateType && c.child.dataType == TimestampType =>
          val day = bound.asInstanceOf[Int] + (if (lower) 0 else 1)
          val at  = DateTimeUtils.daysToMicros(day, DateTimeUtils.getZoneId(c.timeZoneId.getOrElse(zone)))
          implied(c.child, lower, at, zone)
        case t: BinaryExpression
            if TimestampPlusInterval(
              t.getClass.getSimpleName
            ) && t.right.foldable && t.left.dataType == TimestampType =>
          Try(t.right.eval()).toOption
            .collect {
              case i: CalendarInterval if i.months == 0 && i.days == 0 => i.microseconds
              case micros: java.lang.Long                              => micros.longValue
            }
            .flatMap(micros => implied(t.left, lower, bound.asInstanceOf[Long] - micros, zone))
        case _ => None
      }

  private val TimestampPlusInterval = Set("TimeAdd", "TimestampAddInterval")

  /** `rows`, the recompute, with each generator of a key that every one of `pieces` bounds fed only the rows that
    * generate a key in those bounds, so the recompute reads and expands no other, and what it fed each such generator.
    * Without such a key, `rows` itself.
    */
  private def generating(spark: SparkSession, rows: DataFrame, pieces: Seq[Piece]): (DataFrame, Option[String]) = {
    val zone = spark.sessionState.conf.sessionLocalTimeZone
    val plan = rows.queryExecution.analyzed
    // A projection that renames a column, as CTE inlining does, keeps its values: a key is any of its names.
    val renamed = plan
      .collect { case p: Project =>
        p.projectList.collect { case al @ Alias(a: Attribute, _) => al.exprId -> a.exprId }
      }
      .flatten
      .groupBy(_._1)
      .map { case (id, pairs) => id -> pairs.map(_._2) }
    def names(id: ExprId, seen: Set[ExprId]): Set[ExprId] =
      if (seen(id)) seen else renamed.getOrElse(id, Nil).foldLeft(seen + id)((all, next) => names(next, all))
    // Each piece's range of every name of each key it bounds.
    val spans = pieces.map(_.slices.flatMap { case (id, lo, hi) => names(id, Set.empty).map(_ -> (lo -> hi)) }.toMap)
    val keys  = spans.map(_.keySet).reduceOption(_ intersect _).getOrElse(Set.empty)
    val fed   = mutable.ArrayBuffer.empty[String]
    val pushed = plan.transformUp {
      case g: Generate if !g.outer && g.generatorOutput.size == 1 && keys(g.generatorOutput.head.exprId) =>
        val key      = g.generatorOutput.head
        val (lo, hi) = (spans.map(_(key.exprId)._1).reduce(lower), spans.map(_(key.exprId)._2).reduce(upper))
        g.generator match {
          // A sequence's values lie between its ends, whichever comes first.
          case Explode(s: Sequence) if s.start.dataType == lo.dataType && s.stop.dataType == lo.dataType =>
            val exact = And(
              Or(GreaterThanOrEqual(s.start, lo), GreaterThanOrEqual(s.stop, lo)),
              Or(LessThanOrEqual(s.start, hi), LessThanOrEqual(s.stop, hi))
            )
            val skips = Seq(
              for {
                a <- implied(s.start, lower = true, lo.value, zone)
                b <- implied(s.stop, lower = true, lo.value, zone)
              } yield Or(a, b),
              for {
                a <- implied(s.start, lower = false, hi.value, zone)
                b <- implied(s.stop, lower = false, hi.value, zone)
              } yield Or(a, b)
            ).flatten
            fed += s"key=${key.name};from=${lo.sql};to=${hi.sql};skipping_bounds=${skips.size}"
            g.copy(child = Filter((exact +: skips).reduce(And), g.child))
          case _ => g
        }
    }
    if (pushed eq plan) rows                          -> None
    else StreamingDatasetAccess.ofRows(spark, pushed) -> Some(fed.mkString(";"))
  }

  def regionRows(spark: SparkSession, rows: DataFrame, region: Region, stored: Boolean): DataFrame =
    restrict(spark, rows, region.output, if (stored) region.stored else region.recomputed, byName = stored)

  /** `rows` restricted to `pieces`, conditions over `output`, whose columns `rows` holds by position, or by name with
    * `byName`.
    */
  private def restrict(
      spark: SparkSession,
      rows: DataFrame,
      output: Seq[Attribute],
      pieces: Seq[Piece],
      byName: Boolean
  ): DataFrame = {
    val plan = rows.queryExecution.analyzed
    val columns: Map[ExprId, Attribute] =
      if (byName) output.map(o => o.exprId -> plan.output.find(_.name.equalsIgnoreCase(o.name)).get).toMap
      else output.zip(plan.output).map { case (o, a) => o.exprId -> a }.toMap
    require(
      plan.output.size >= output.size && output.forall(o => columns(o.exprId).dataType == o.dataType),
      "The view's columns changed"
    )
    val condition = pieces.map(_.condition).reduceOption(Or).getOrElse(Literal.FalseLiteral)
    StreamingDatasetAccess.ofRows(
      spark,
      Filter(condition.transform { case a: Attribute if columns.contains(a.exprId) => columns(a.exprId) }, plan)
    )
  }

  /** Of `changed`, a diff of all of a view's rows by [[RecomputeDiff.changes]], those `region` holds, as the rows
    * [[RecomputeDiff.write]] removes and appends for them (#597).
    */
  def counts(spark: SparkSession, changed: DataFrame, region: Region): (Long, Long) = {
    val pieces = region.stored ++ region.recomputed
    RecomputeDiff.counts(restrict(spark, changed, region.output, pieces, byName = true))
  }

  /** Replaces the rows of `meta`'s table in `region` with those of `rows`, the view's query at the refresh's instant
    * over its cut, whose columns are the region's by position. False, writing nothing, when the stored rows cannot be
    * compared exactly.
    */
  def write(
      spark: SparkSession,
      meta: MvMetadata,
      rows: DataFrame,
      region: Region,
      profile: RefreshProfile
  ): Boolean = {
    val output = region.output
    val head   = DeltaTableVersion.requireLatest(spark, meta.location)
    require(head == meta.lastVersion, "Clock-window target changed after its rows were proven")
    val prior = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = head))
    val named = prior.schema.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
    if (
      !RecomputeDiff.supports(prior.schema) || prior.schema.size != output.size ||
      rows.queryExecution.analyzed.output.size != output.size ||
      !output.forall(o => named.contains(o.name.toLowerCase(java.util.Locale.ROOT)))
    ) false
    else {
      val stored                 = restrict(spark, prior, output, region.stored, byName = true)
      val (generated, generator) = generating(spark, rows, region.recomputed)
      val recomputed             = restrict(spark, generated, output, region.recomputed, byName = false)
      profile.appendStep("clock_window_region", region.detail, 0L)
      generator.foreach(detail => profile.appendStep("clock_window_region_generator", detail, 0L))
      SharedCtes.withShared(SharedSubplans.rows(recomputed, profile)) { shared =>
        val start = System.nanoTime()
        WindowRankOne.withStagedChanges(RecomputeDiff.changes(shared, stored, prior.schema)) { changed =>
          if (profile.isActive) {
            val count = changed.count()
            profile.appendStep("clock_window_diff", s"changed_rows=$count", (System.nanoTime() - start) / 1000000L)
          }
          val (removed, appended) = profile.timeStep("clock_window_merge")(
            RecomputeDiff.write(spark, meta.location, changed, prior.schema, targetScope = region.scope)
          )
          profile.appendStep("clock_window_merged", s"removed_rows=$removed;appended_rows=$appended", 0L)
        }
        true
      }
    }
  }
}
