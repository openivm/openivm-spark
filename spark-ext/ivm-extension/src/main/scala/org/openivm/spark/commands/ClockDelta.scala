package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Max, Min}
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.functions.{col, count, max, min, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval
import org.openivm.spark.common.{
  CdfChangeBatch,
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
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
  * that only matches the spine's rows reaches no row when that side holds the same rows before and after it. When
  * the view's columns take that side's values alone and it holds one row a key, a row the change reaches is its stored
  * row with those values read again, so its recompute reads no other input. A clock value that moves anywhere else,
  * an input change it cannot bound, or two changed inputs joined to each other leave the refresh to recompute the
  * whole view.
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
    * `relook`, when the side only extends the spine's rows, is how a refresh reads its columns again.
    */
  private[commands] final case class Lookup(
      plan: LogicalPlan,
      inputs: Set[String],
      keys: Seq[(Attribute, Expression)],
      relook: Option[Relook] = None,
      hidden: Option[Hidden] = None
  )

  /** A side of a LEFT JOIN, `join`, that a refresh could read again but for `keys`, the expressions over the spine's
    * rows the join matches it by that no output column holds: carried to the output as hidden columns, they let it.
    */
  private[commands] final case class Hidden(join: Join, keys: Seq[Expression])

  /** How a side of a LEFT JOIN of the spine that only extends the spine's rows reaches the output: the join matches it
    * by `keys`, each an output column and the expression over the side's rows that the join equates with it, and by
    * `filters`, conditions over the side's rows alone. Each of `derived` is an output column and its value, an
    * expression over the side's columns alone, and no other output column, filter or join condition above the join
    * reads them. While the side holds at most one row a key, a stored row is thus its spine row with `derived` read
    * from the side's row of its keys, so after a change to the side it is the same spine row with them read again.
    */
  private[commands] final case class Relook(
      keys: Seq[(Attribute, Expression)],
      filters: Seq[Expression],
      derived: Seq[(Attribute, Expression)]
  )

  /** The stored rows, `piece`, of the keys a change to `lookup` reaches, whose columns a refresh reads again from the
    * lookup's rows at its instant, `rows`, which spell `lookup.plan`'s output in order.
    */
  private[commands] final case class Relooked(piece: Piece, lookup: Lookup, relook: Relook, rows: DataFrame)

  /** Where a view's clock values and input rows reach its output. `pairs` holds the inputs on each side of each inner
    * join of the spine, and `lookups` each other side of a join of the spine. `hidden` names the output columns a
    * view keeps only for its refresh, the last of them set on every row its refresh writes.
    */
  final case class Shape(
      output: Seq[Attribute],
      sites: Seq[Site],
      reads: Seq[Read],
      pairs: Seq[(Set[String], Set[String])],
      lookups: Seq[Lookup] = Nil,
      sourceOf: LogicalPlan => Option[String] = _ => None,
      hidden: Seq[String] = Nil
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
    * view's columns. The stored rows of `relooked` it compares with themselves, each lookup's columns read again.
    */
  final case class Region(
      output: Seq[Attribute],
      stored: Seq[Piece],
      recomputed: Seq[Piece],
      detail: String,
      relooked: Seq[Relooked] = Nil
  ) {

    /** A condition on the target's rows that holds for every stored row in the region, so a MERGE that deletes only
      * those rows can skip the target's other files.
      */
    def scope: Option[String] = {
      val pieces = stored ++ relooked.map(_.piece)
      if (pieces.isEmpty || pieces.exists(_.sql.isEmpty)) None
      else Some(pieces.map(piece => s"(${piece.sql.get})").mkString(" OR "))
    }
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
      val sites   = mutable.ArrayBuffer.empty[Site]
      val reads   = mutable.ArrayBuffer.empty[Read]
      val pairs   = mutable.ArrayBuffer.empty[(Set[String], Set[String])]
      val lookups = mutable.ArrayBuffer.empty[Lookup]
      val outputs = plan.output.map(_.exprId).toSet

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

      def plain(e: Expression): Boolean =
        e.deterministic && !MaintainedReads.clocked(e) && !SubqueryExpression.hasSubquery(e)

      // Each output column that reads the side `lookup` of the join `j`, with its value over that side's columns alone,
      // when only projections, filters and joins that keep the rows they extend lie above `j`, and none of them reads
      // that side. None when an output column reads it with other columns.
      def extension(j: Join, lookup: LogicalPlan): Option[Seq[(Attribute, Expression)]] = {
        def path(node: LogicalPlan): Option[List[LogicalPlan]] =
          if (node eq j) Some(List(node))
          else node.children.iterator.map(path).collectFirst { case Some(nodes) => node :: nodes }
        path(plan).flatMap { nodes =>
          // The current node's columns that read the side: each one's value over its columns, or None with others.
          var reads: Map[ExprId, Option[Expression]] = lookup.output.map(a => a.exprId -> Some(a: Expression)).toMap
          def touches(e: Expression): Boolean        = e.references.exists(a => reads.contains(a.exprId))
          val kept = nodes.reverse.sliding(2).forall {
            case Seq(child, parent) =>
              parent match {
                case p: Project =>
                  reads = p.projectList.flatMap { item =>
                    val e = item match {
                      case a: Alias => a.child
                      case other    => other
                    }
                    if (!touches(e)) None
                    else if (plain(e) && e.references.forall(a => reads.get(a.exprId).exists(_.nonEmpty)))
                      Some(item.exprId -> Some(e.transform {
                        case a: Attribute if reads.contains(a.exprId) => reads(a.exprId).get
                      }))
                    else Some(item.exprId -> None)
                  }.toMap
                  true
                case f: Filter => !touches(f.condition)
                case _: SubqueryAlias | _: View |
                    _: ResolvedHint | _: Sort | _: RepartitionOperation | _: RebalancePartitions =>
                  true
                case o: Join if o.condition.forall(c => !touches(c)) =>
                  o.joinType match {
                    case Inner | Cross                                      => true
                    case LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => o.left eq child
                    case RightOuter                                         => o.right eq child
                    case _                                                  => false
                  }
                case _ => false
              }
            case _ => true
          }
          val derived = plan.output.flatMap(o => reads.get(o.exprId).map(o -> _))
          if (!kept || derived.exists(_._2.isEmpty)) None else Some(derived.map { case (o, e) => o -> e.get })
        }
      }

      // How a refresh reads again the side `lookup` of the outer join `j`, which only extends rows of `side`: when the
      // join matches it by equalities with values the output holds and by conditions over its rows alone (Relook), or
      // else the values it would need the output to hold as hidden columns (Hidden).
      def relookOf(
          j: Join,
          side: AttributeSet,
          lookup: LogicalPlan,
          lineage: Lineage
      ): (Option[Relook], Option[Hidden]) = {
        val own       = lookup.outputSet
        val conjuncts = j.condition.toSeq.flatMap(c => splitConjunctivePredicates(c))
        def across(a: Expression, b: Expression): Boolean =
          a.references.nonEmpty && a.references.subsetOf(side) && b.references.nonEmpty && b.references.subsetOf(own)
        val equal = conjuncts.flatMap {
          case EqualTo(a, b) if across(a, b) => Seq(a -> b)
          case EqualTo(b, a) if across(a, b) => Seq(a -> b)
          case _                             => Nil
        }
        val filters = conjuncts.filter(_.references.subsetOf(own))
        if (
          equal.isEmpty || equal.size + filters.size != conjuncts.size || !conjuncts.forall(plain) ||
          !equal.forall(e => orderable(e._1.dataType))
        ) (None, None)
        else
          extension(j, lookup) match {
            case None => (None, None)
            case Some(derived) =>
              val held = equal.map { case (a, b) =>
                output(a, lineage.up, lineage.ups, side).collect { case column: Attribute => column } -> b
              }
              if (held.forall(_._1.nonEmpty)) (Some(Relook(held.map(h => h._1.get -> h._2), filters, derived)), None)
              else (None, Some(Hidden(j, equal.zip(held).collect { case ((a, _), (None, _)) => a })))
          }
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
                  val (relook, hidden) = j.joinType match {
                    case LeftOuter | RightOuter => relookOf(j, side, dropped, lineage)
                    case _                      => (None, None)
                  }
                  lookups += Lookup(dropped, inputs(dropped), keys, relook, hidden)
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
              val side = g.child.outputSet
              visit(g.child, spine, fact, lineage.within(side), over(down, side), under)
            // A window partitioned by a column that output columns hold rising functions of keeps the rows of each value
            // apart, so the rows a change or a clock value of its child singles out reach only the output rows of their
            // own values of it.
            case w: Window if spine && under.isEmpty && w.windowExpressions.forall(e => !MaintainedReads.clocked(e)) =>
              w.partitionSpec
                .collect { case a: Attribute if w.child.outputSet.contains(a) => a }
                .flatMap(sliceOf(_, lineage)) match {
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
      Shape(plan.output, sites.toVector, reads.toVector, pairs.toVector, lookups.toVector, sourceOf)
    }.toEither.left.map(failure => s"the plan could not be analyzed (${failure.getClass.getSimpleName})")

  /** `value` at `micros` in `zone`, as Catalyst holds it. */
  private def valueAt(spark: SparkSession, value: Expression, zone: String, micros: Long): Option[Any] = {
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
  private def changeRows(input: ClockedCdf.Inputs, batch: CdfChangeBatch): Either[String, Option[DataFrame]] = {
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

  /** The output rows that the changes of the input `name` can reach when only sides of joins of the spine that match
    * the spine's rows read it: none when each such side holds the same rows after the changes as before them, and else
    * the rows whose join key holds a value a changed row of that side gives it. Those of a side that only extends the
    * spine's rows, one row a key, are relooked: their stored rows read that side's columns again (Relook).
    */
  private def lookupChanges(
      spark: SparkSession,
      shape: Shape,
      input: ClockedCdf.Inputs,
      name: String,
      from: Long,
      to: Long
  ): Either[String, (Seq[Piece], Seq[Relooked])] = {
    def count(p: LogicalPlan): Int = shape.sourceOf(p) match {
      case Some(read) => if (read == name) 1 else 0
      case None =>
        p.children.map(count).sum + p.expressions.flatMap(_.collect { case s: SubqueryExpression => count(s.plan) }).sum
    }
    val holding = shape.lookups.filter(_.inputs.contains(name))
    if (holding.isEmpty || holding.map(l => count(l.plan)).sum != shape.reads.count(_.input == name))
      scala.util.Left(s"$name changed and is read off the row-local spine")
    else if (holding.exists(_.inputs.exists(read => input.policies.get(read).exists(_.skip))))
      scala.util.Left(s"$name changed and a lookup that reads it reads a skipping input")
    else {
      val pieces   = mutable.ArrayBuffer.empty[Piece]
      val relooked = mutable.ArrayBuffer.empty[Relooked]
      holding.foreach { lookup =>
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
        if (!changed.isEmpty) {
          val again = for {
            relook <- lookup.relook if FeatureGate.clockWindowRelookupEnabled(spark)
            piece  <- relookKeys(spark, lookup, relook, now, prior, changed)
          } yield piece.map(Relooked(_, lookup, relook, now))
          again match {
            case Some(rows) => relooked ++= rows
            case None =>
              lookup.keys.headOption match {
                case None =>
                  return scala.util.Left(s"$name changed rows of a lookup the view matches by no column of it")
                case Some((column, key)) =>
                  // A null key matches no row of the spine.
                  bounds(spark, changed, Seq(key)) match {
                    case scala.util.Left(reason) => return scala.util.Left(reason)
                    case scala.util.Right(Some((Some((lo, hi)), _))) =>
                      pieces += range(column, Some(lo -> true), Some(hi -> true))
                    case scala.util.Right(_) => ()
                  }
              }
          }
        }
      }
      scala.util.Right(pieces.toVector -> relooked.toVector)
    }
  }

  private val RelookKeys = 1000

  /** The stored rows of the keys a change to `lookup` reaches, `changed` holding its rows that differ between `prior`
    * and `now`: by those keys while they are few, else by their range. Some empty piece when no changed row holds a key,
    * which matches no row. None when the lookup holds two rows of a key at either instant, so its rows don't extend
    * spine rows one to one, or when its rows cannot be read.
    */
  private def relookKeys(
      spark: SparkSession,
      lookup: Lookup,
      relook: Relook,
      now: DataFrame,
      prior: DataFrame,
      changed: DataFrame
  ): Option[Option[Piece]] =
    Try {
      // The keys of the rows of `rows`, which spell the lookup's output in order, that the join can match.
      def keys(rows: DataFrame): DataFrame = {
        val plan = rows.queryExecution.analyzed
        require(plan.output.size == lookup.plan.output.size, "The lookup's columns changed")
        val of = lookup.plan.output.map(_.exprId).zip(plan.output).toMap
        val values = relook.keys.map { case (_, key) =>
          key.transform { case a: Attribute if of.contains(a.exprId) => of(a.exprId) }
        }
        val admits = values.map(IsNotNull) ++ relook.filters.map(_.transform {
          case a: Attribute if of.contains(a.exprId) => of(a.exprId)
        })
        StreamingDatasetAccess.ofRows(
          spark,
          Project(values.zipWithIndex.map { case (v, i) => Alias(v, s"k$i")() }, Filter(admits.reduce(And), plan))
        )
      }
      def unique(rows: DataFrame): Boolean = {
        val k = keys(rows)
        k.groupBy(k.columns.toSeq.map(c => col(quote(c))): _*).count().where(col("count") > 1).limit(1).isEmpty
      }
      if (!unique(now) || !unique(prior)) None
      else {
        val columns  = relook.keys.map(_._1)
        val distinct = keys(changed).distinct()
        val tuples   = distinct.limit(RelookKeys + 1).collect()
        if (tuples.isEmpty) Some(None)
        else if (tuples.length <= RelookKeys)
          Some(
            Some(
              keyPiece(
                columns,
                tuples.toSeq.map { row =>
                  columns.indices.map(i => Literal.create(row.get(i), columns(i).dataType))
                }
              )
            )
          )
        else
          Some(Some(all(columns.indices.map { i =>
            val span     = distinct.agg(min(col(s"k$i")), max(col(s"k$i"))).head()
            val dataType = columns(i).dataType
            range(
              columns(i),
              Some(Literal.create(span.get(0), dataType) -> true),
              Some(Literal.create(span.get(1), dataType) -> true)
            )
          })))
      }
    }.toOption.flatten

  /** The rows whose `columns` hold one of `tuples`. */
  private def keyPiece(columns: Seq[Attribute], tuples: Seq[Seq[Literal]]): Piece = {
    val condition = columns match {
      case Seq(column) => In(column, tuples.map(_.head))
      case _ =>
        tuples.map(t => columns.zip(t).map { case (c, v) => EqualTo(c, v): Expression }.reduce(And)).reduce(Or)
    }
    val literals = tuples.map(_.map(sqlLiteral))
    val sql =
      if (literals.exists(_.exists(_.isEmpty))) None
      else
        Some(columns match {
          case Seq(column) => s"v.${quote(column.name)} IN (${literals.map(_.head.get).mkString(", ")})"
          case _ =>
            literals
              .map(t =>
                columns.zip(t).map { case (c, v) => s"v.${quote(c.name)} = ${v.get}" }.mkString("(", " AND ", ")")
              )
              .mkString(" OR ")
        })
    Piece(condition, sql)
  }

  /** The names of the hidden columns that carry lookup keys, and of the column every row a refresh writes sets. */
  val HiddenKeyPrefix = "openivm_lookup_key_"
  val HiddenMarker    = "openivm_lookup_keyed"

  /** `plan`, which `shape` analyzes, with each key of its hidden lookups carried from its join to the output after the
    * output's own columns, and then a column every row sets, with their names and types. None when no lookup needs one
    * or a key cannot be carried.
    */
  def carried(plan: LogicalPlan, shape: Shape): Option[(LogicalPlan, Seq[(String, DataType)])] = {
    val hidden = shape.lookups.flatMap(_.hidden)
    if (hidden.isEmpty) None
    else
      Try {
        val taken = plan.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
        require(!taken.exists(n => n.startsWith(HiddenKeyPrefix) || n == HiddenMarker), "A hidden name is taken")
        val named = hidden.foldLeft(Vector.empty[(Join, Seq[(Expression, String)])]) { (all, h) =>
          val first = all.map(_._2.size).sum
          all :+ (h.join -> h.keys.zipWithIndex.map { case (key, i) => key -> s"$HiddenKeyPrefix${first + i}" })
        }
        def holds(node: LogicalPlan): Boolean = node.exists(n => named.exists(_._1 eq n))
        // `node` passing on the keys carried below it, each defined just above its join.
        def rebuild(node: LogicalPlan): (LogicalPlan, Seq[Attribute]) =
          if (!holds(node)) node -> Nil
          else {
            val children = node.children.map(rebuild)
            val below    = children.flatMap(_._2)
            val renewed  = if (below.isEmpty) node else node.withNewChildren(children.map(_._1))
            named.find(_._1 eq node) match {
              case Some((_, keys)) =>
                val aliases = keys.map { case (key, name) => Alias(key, name)() }
                Project(renewed.output ++ aliases, renewed) -> (below ++ aliases.map(_.toAttribute))
              case None =>
                renewed match {
                  case p: Project => p.copy(projectList = p.projectList ++ below) -> below
                  case other =>
                    require(below.forall(other.outputSet.contains), s"${other.nodeName} drops a hidden key")
                    other -> below
                }
            }
          }
        val (rebuilt, keys) = rebuild(plan)
        require(keys.size == named.map(_._2.size).sum, "A hidden key was not carried")
        // Null in no row the view's own plan writes, so a row another writer leaves without it shows.
        val marker = Alias(If(Literal.TrueLiteral, Literal.TrueLiteral, Literal(null, BooleanType)), HiddenMarker)()
        Project(plan.output ++ keys :+ marker, rebuilt)         ->
          (keys.map(k => k.name -> k.dataType) :+ (HiddenMarker -> BooleanType))
      }.toOption
  }

  /** Whether every row `meta`'s table holds sets `marker`, as every row the view's own plan writes does. */
  private def marked(spark: SparkSession, meta: MvMetadata, marker: String): Boolean =
    Try {
      val head = DeltaTableVersion.requireLatest(spark, meta.location)
      StatementClockProjection
        .previousRows(spark, meta.copy(lastVersion = head))
        .where(col(quote(marker)).isNull)
        .limit(1)
        .isEmpty
    }.getOrElse(false)

  /** The region a refresh of a view with `shape` from the instant `from` to `to` (microseconds) must rewrite, or why it
    * must recompute the whole view.
    */
  def region(
      spark: SparkSession,
      shape: Shape,
      from: Long,
      to: Long,
      input: ClockedCdf.Inputs
  ): Either[String, Region] = {
    if (shape.hidden.nonEmpty && !marked(spark, input.meta, shape.hidden.last))
      return scala.util.Left("a stored row lacks the hidden lookup keys")
    val zone       = spark.sessionState.conf.sessionLocalTimeZone
    val stored     = mutable.ArrayBuffer.empty[Piece]
    val recomputed = mutable.ArrayBuffer.empty[Piece]
    val relooked   = mutable.ArrayBuffer.empty[Relooked]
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
              probed(spark, input, probe, v0, v1, dataType, zone, from, to) match {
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
    val changed = input.batches.map(_.baseTable).distinct
    val names   = changed.toSet
    if (shape.pairs.exists { case (left, right) => (left & names).nonEmpty && (right & names).nonEmpty })
      return scala.util.Left("two changed inputs are joined to each other")
    val preferred = shape.sites.flatMap(_.compared).collect { case (_, a: Attribute) => a.exprId }
    val batches   = input.batches.iterator
    while (batches.hasNext) {
      val batch = batches.next()
      val name  = batch.baseTable
      val reads = shape.reads.filter(_.input == name)
      if (reads.isEmpty) return scala.util.Left(s"$name changed and is read off the row-local spine")
      else if (reads.exists(!_.spine))
        lookupChanges(spark, shape, input, name, from, to) match {
          case scala.util.Left(reason) => return scala.util.Left(reason)
          case scala.util.Right((pieces, again)) =>
            stored ++= pieces
            recomputed ++= pieces
            relooked ++= again
        }
      else {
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
        changeRows(input, batch) match {
          case scala.util.Left(reason) => return scala.util.Left(reason)
          case scala.util.Right(None)  => ()
          case scala.util.Right(Some(rows)) =>
            reads.flatMap(_.sliced).distinct.foreach { sliced =>
              changedSlices(spark, shape, input, sliced, name, rows, from, to) match {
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
    // A relooked row keeps its place in the other pieces only while none of them bounds a column a lookup gives it.
    val relookColumns = relooked.flatMap(_.relook.derived.map(_._1.exprId)).toSet
    if ((stored ++ recomputed).exists(_.condition.references.exists(a => relookColumns(a.exprId))))
      return scala.util.Left("a region bounds a column a changed lookup gives the view")
    scala.util.Right(
      Region(
        shape.output,
        stored.toVector,
        recomputed.toVector,
        s"moved_values=$moved;changed_inputs=${changed.size};stored_ranges=${stored.size};" +
          s"recomputed_ranges=${recomputed.size};relooked_lookups=${relooked.size}",
        relooked.toVector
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

  /** The rows of `stored`, the region's stored rows, that its relooked pieces hold and none of its other pieces does, in
    * `output`'s order, with the columns each changed lookup gives the view read again from its rows at the refresh's
    * instant. The recompute gives the rows of the other pieces, whose spine rows a change or the clock can move.
    */
  private def relookedRows(
      spark: SparkSession,
      stored: DataFrame,
      output: Seq[Attribute],
      region: Region
  ): DataFrame = {
    val plan = stored.queryExecution.analyzed
    val held: Map[ExprId, Attribute] =
      output.map(o => o.exprId -> plan.output.find(_.name.equalsIgnoreCase(o.name)).get).toMap
    val inside = region.relooked.map(_.piece.condition).reduce(Or)
    // A row no other piece decides, null included, is relooked.
    val condition = (region.stored ++ region.recomputed).map(_.condition).reduceOption(Or) match {
      case Some(other) => And(inside, Not(Coalesce(Seq(other, Literal.FalseLiteral))))
      case None        => inside
    }
    val start: (LogicalPlan, Map[ExprId, Expression]) =
      Filter(condition.transform { case a: Attribute if held.contains(a.exprId) => held(a.exprId) }, plan) ->
        output.map(o => o.exprId -> (held(o.exprId): Expression)).toMap
    val (relooked, columns) = region.relooked.foldLeft(start) { case ((current, at), again) =>
      val rows = again.rows.queryExecution.analyzed
      require(rows.output.size == again.lookup.plan.output.size, "The lookup's columns changed")
      val of                              = again.lookup.plan.output.map(_.exprId).zip(rows.output).toMap
      def over(e: Expression): Expression = e.transform { case a: Attribute if of.contains(a.exprId) => of(a.exprId) }
      val matched = (again.relook.keys.map { case (column, key) => EqualTo(at(column.exprId), over(key)) } ++
        again.relook.filters.map(over)).reduce(And)
      val joined = Join(current, rows, LeftOuter, Some(matched), JoinHint.NONE)
      // The lookup's columns as the join gives them, null where no row matches.
      val extended = joined.output.drop(current.output.size).map(a => a.exprId -> a).toMap
      val derived = again.relook.derived.map { case (column, value) =>
        column.exprId -> value.transform { case a: Attribute if of.contains(a.exprId) => extended(of(a.exprId).exprId) }
      }.toMap
      val projected = Project(output.map(o => Alias(derived.getOrElse(o.exprId, at(o.exprId)), o.name)()), joined)
      projected -> output.zip(projected.output).map { case (o, a) => o.exprId -> (a: Expression) }.toMap
    }
    StreamingDatasetAccess.ofRows(
      spark,
      Project(output.map(o => Alias(columns(o.exprId), held(o.exprId).name)()), relooked)
    )
  }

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
    val pieces = region.stored ++ region.recomputed ++ region.relooked.map(_.piece)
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
    val prior  = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = head))
    val named  = prior.schema.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
    if (
      !RecomputeDiff.supports(prior.schema) || prior.schema.size != output.size ||
      rows.queryExecution.analyzed.output.size != output.size ||
      !output.forall(o => named.contains(o.name.toLowerCase(java.util.Locale.ROOT)))
    ) false
    else {
      val stored = restrict(spark, prior, output, region.stored ++ region.relooked.map(_.piece), byName = true)
      // A relooked row is a stored row, so one read of the view serves both sides of the comparison.
      if (region.relooked.nonEmpty) stored.persist()
      try {
        val (generated, generator) = generating(spark, rows, region.recomputed)
        val fromInputs             = restrict(spark, generated, output, region.recomputed, byName = false)
        val recomputed =
          if (region.relooked.isEmpty) fromInputs else fromInputs.union(relookedRows(spark, stored, output, region))
        profile.appendStep("clock_window_region", region.detail, 0L)
        generator.foreach(detail => profile.appendStep("clock_window_region_generator", detail, 0L))
        if (region.relooked.nonEmpty)
          profile.appendStep("clock_window_region_relookup", s"lookups=${region.relooked.size}", 0L)
        val changed = RecomputeDiff.changes(recomputed, stored, prior.schema).persist()
        try {
          if (profile.isActive) {
            val start = System.nanoTime()
            val count = changed.count()
            profile.appendStep("clock_window_diff", s"changed_rows=$count", (System.nanoTime() - start) / 1000000L)
          }
          val (removed, appended) = profile.timeStep("clock_window_merge")(
            RecomputeDiff.write(spark, meta.location, changed, prior.schema, targetScope = region.scope)
          )
          profile.appendStep("clock_window_merged", s"removed_rows=$removed;appended_rows=$appended", 0L)
        } finally changed.unpersist()
        true
      } finally if (region.relooked.nonEmpty) stored.unpersist()
    }
  }
}
