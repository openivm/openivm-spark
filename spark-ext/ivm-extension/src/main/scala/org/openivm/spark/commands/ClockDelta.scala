package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.functions.{col, count, max, min, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.openivm.spark.common.{CdfChangeBatch, DeltaSourceChanges, DeltaTableVersion, MvMetadata, MvProjectionSource}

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
  * rising ceiling admits are read from the recompute alone, which reads them through its windows. A clock value that
  * moves anywhere else, an input change it cannot bound, or two changed inputs joined to each other leave the refresh to
  * recompute the whole view.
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
    * when every output row satisfies that comparison.
    */
  private[commands] final case class Site(
      value: Expression,
      place: String,
      spine: Boolean,
      compared: Option[(Op, Expression)],
      fact: Boolean
  )

  /** A read of `input`. On the spine, `columns` holds each output column, by ID, that takes its value from the read's
    * row, as an expression over the read's columns.
    */
  private[commands] final case class Read(input: String, spine: Boolean, columns: Map[ExprId, Expression])

  /** Where a view's clock values and input rows reach its output. `pairs` holds the inputs on each side of each inner
    * join of the spine.
    */
  final case class Shape(
      output: Seq[Attribute],
      sites: Seq[Site],
      reads: Seq[Read],
      pairs: Seq[(Set[String], Set[String])]
  )

  /** A condition over the view's output columns. `sql` renders it over the MERGE target `v` when it is a range of a
    * column with exact literal bounds.
    */
  private[commands] final case class Piece(condition: Expression, sql: Option[String])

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
      val sites   = mutable.ArrayBuffer.empty[Site]
      val reads   = mutable.ArrayBuffer.empty[Read]
      val pairs   = mutable.ArrayBuffer.empty[(Set[String], Set[String])]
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

      def compared(
          c: Expression,
          value: Expression,
          up: Map[ExprId, Attribute],
          ups: Seq[(Expression, Attribute)],
          side: AttributeSet
      ): Option[(Op, Expression)] = {
        def row(r: Expression, op: Op) = output(r, up, ups, side).map(op -> _)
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

      // The clock values of `e`, an expression of a node at `place` over `side` that decides no row by itself, such as
      // a projected column: a comparison in it decides only the value it computes.
      def walkValues(e: Expression, place: String, spine: Boolean, lineage: Lineage, side: AttributeSet): Unit = {
        e.foreach {
          case s: SubqueryExpression => visit(s.plan, spine = false, fact = false, Lineage.Empty, Map.empty)
          case _                     => ()
        }
        def walk(x: Expression, parent: Option[Expression]): Unit =
          if (isValue(x)) {
            val decides = if (spine) parent.flatMap(compared(_, x, lineage.up, lineage.ups, side)) else None
            sites += Site(x, place, spine, decides, fact = false)
          } else x.children.foreach(walk(_, Some(x)))
        walk(inlineCommon(bind(e)), None)
      }

      // Filter conditions and join conditions: each conjunct a top-level comparison of its own.
      def scanConjuncts(
          condition: Expression,
          place: String,
          spine: Boolean,
          fact: Boolean,
          lineage: Lineage,
          side: AttributeSet
      ): Unit = {
        condition.foreach {
          case s: SubqueryExpression => visit(s.plan, spine = false, fact = false, Lineage.Empty, Map.empty)
          case _                     => ()
        }
        conjuncts(bind(condition)).foreach { conjunct =>
          if (isValue(conjunct)) sites += Site(conjunct, place, spine, None, fact = false)
          else
            conjunct.children.foreach { child =>
              def walk(x: Expression, parent: Expression, parentTop: Boolean): Unit =
                if (isValue(x)) {
                  val decides = if (spine) compared(parent, x, lineage.up, lineage.ups, side) else None
                  sites += Site(x, place, spine, decides, fact && parentTop && decides.nonEmpty)
                } else x.children.foreach(walk(_, x, parentTop = false))
              walk(child, conjunct, parentTop = true)
            }
        }
      }

      def over(map: Map[ExprId, Expression], side: AttributeSet): Map[ExprId, Expression] =
        map.filter { case (_, e) => e.references.subsetOf(side) }

      // `lineage` holds what of `node`'s output reaches the view's output unchanged. `down` maps each output column to
      // an expression over `node`'s output, when the column takes its value from it.
      def visit(
          node: LogicalPlan,
          spine: Boolean,
          fact: Boolean,
          lineage: Lineage,
          down: Map[ExprId, Expression]
      ): Unit = sourceOf(node) match {
        case Some(input) =>
          reads += Read(input, spine, if (spine) over(down, node.outputSet) else Map.empty)
        case None =>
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
                case item => walkValues(item, "SELECT", spine, childLineage, p.child.outputSet)
              }
              val childDown = down.flatMap { case (column, e) => substituted(e).map(column -> _) }
              visit(p.child, spine, fact, childLineage, childDown)
            case f: Filter =>
              scanConjuncts(f.condition, "WHERE", spine, fact, lineage, f.child.outputSet)
              visit(f.child, spine, fact, lineage, down)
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
                  }
                )
              }
            case j: Join =>
              val (left, right) = (j.left.outputSet, j.right.outputSet)
              def preserve(kept: LogicalPlan, side: AttributeSet, dropped: LogicalPlan): Unit = {
                j.condition.foreach(c => scanConjuncts(c, "JOIN", spine, fact = false, lineage, side))
                visit(kept, spine, fact, lineage.within(side), over(down, side))
                visit(dropped, spine = false, fact = false, Lineage.Empty, Map.empty)
              }
              j.joinType match {
                case Inner | Cross =>
                  j.condition.foreach(c => scanConjuncts(c, "JOIN", spine, fact, lineage, left ++ right))
                  if (spine) pairs += inputs(j.left) -> inputs(j.right)
                  visit(j.left, spine, fact, lineage.within(left), over(down, left))
                  visit(j.right, spine, fact, lineage.within(right), over(down, right))
                case LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => preserve(j.left, left, j.right)
                case RightOuter                                         => preserve(j.right, right, j.left)
                case _ =>
                  j.condition.foreach { c =>
                    scanConjuncts(c, "JOIN", spine = false, fact = false, Lineage.Empty, left ++ right)
                  }
                  j.children.foreach(visit(_, spine = false, fact = false, Lineage.Empty, Map.empty))
              }
            case g: Generate =>
              walkValues(g.generator, "generator", spine = false, Lineage.Empty, AttributeSet.empty)
              val side = g.child.outputSet
              visit(g.child, spine, fact, lineage.within(side), over(down, side))
            case _: SubqueryAlias | _: View | _: ResolvedHint | _: Sort | _: RepartitionOperation |
                _: RebalancePartitions =>
              node.expressions.foreach(walkValues(_, node.nodeName, spine = false, Lineage.Empty, AttributeSet.empty))
              visit(node.children.head, spine, fact, lineage, down)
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
      Shape(plan.output, sites.toVector, reads.toVector, pairs.toVector)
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
          site.compared match {
            case None =>
              return scala.util.Left(s"a clock value moved in a ${site.place} where it decides no column of the view")
            case Some((op, row)) =>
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
      if (reads.isEmpty || reads.exists(!_.spine))
        return scala.util.Left(s"$name changed and is read off the row-local spine")
      val anchors = (preferred ++ shape.output.map(_.exprId)).distinct.flatMap { id =>
        shape.output.find(_.exprId == id).filter { column =>
          orderable(column.dataType) && reads.forall { read =>
            read.columns.get(id).exists(e => e.references.nonEmpty && !MaintainedReads.clocked(e))
          }
        }
      }
      val anchor = anchors.headOption match {
        case Some(column) => column
        case None         => return scala.util.Left(s"no column of the view takes its value from $name")
      }
      changeRows(input, batch) match {
        case scala.util.Left(reason) => return scala.util.Left(reason)
        case scala.util.Right(None)  => ()
        case scala.util.Right(Some(rows)) =>
          bounds(spark, rows, reads.map(_.columns(anchor.exprId))) match {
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
    scala.util.Right(
      Region(
        shape.output,
        stored.toVector,
        recomputed.toVector,
        s"moved_values=$moved;changed_inputs=${changed.size};stored_ranges=${stored.size};" +
          s"recomputed_ranges=${recomputed.size}"
      )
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
      val stored     = restrict(spark, prior, output, region.stored, byName = true)
      val recomputed = restrict(spark, rows, output, region.recomputed, byName = false)
      profile.appendStep("clock_window_region", region.detail, 0L)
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
    }
  }
}
