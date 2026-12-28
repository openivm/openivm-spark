package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{
  Abs,
  Add,
  Alias,
  Attribute,
  AttributeReference,
  CaseWhen,
  Cast,
  Coalesce,
  EqualTo,
  Exists,
  ExprId,
  Expression,
  GreaterThan,
  GreaterThanOrEqual,
  If,
  LessThan,
  LessThanOrEqual,
  Not,
  OuterReference,
  RuntimeReplaceable,
  ScalarSubquery,
  SubqueryExpression,
  WindowExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Distinct,
  Except,
  Filter,
  Generate,
  GlobalLimit,
  Intersect,
  Join,
  LateralJoin,
  LogicalPlan,
  Offset,
  Project,
  Tail,
  Union,
  Window,
  WithCTE
}
import org.apache.spark.sql.types.{
  ArrayType,
  BooleanType,
  DataType,
  DoubleType,
  FloatType,
  MapType,
  NumericType,
  StructType
}

import java.util.Locale
import scala.collection.mutable
import scala.util.Try

/** Finds the values a view's rows hold that an operator kept among FLOAT or DOUBLE values that compare equal, where a
  * later expression tells those values apart (#570). Spark compares 0.0 and -0.0, and any two NaNs, as equal: MAX keeps
  * whichever of them it reads first, a rank-one window or a LIMIT keeps either of two rows that differ only there, and
  * ROW_NUMBER numbers such rows either way. Such a value can feed anything that gives equal values equal results (see
  * [[UniqueKeys.agreement]]), but `CAST(w AS STRING)` of it shows which one was kept, so the same input can produce
  * different rows. A GROUP BY that aggregates puts out one zero and one NaN for its keys, so they keep no such choice.
  */
private[commands] object ChosenValues {
  import UniqueKeys.{agreement, exact, orderable, sameValue}

  def findings(plan: LogicalPlan, keys: UniqueKeys): Seq[Finding] = new Walk(plan, keys).run()

  /** The operator that kept a value among equal ones: its finding's code, what it does, and the change in its own query
    * that keeps an expression of the value from depending on which one it kept, given that expression over the rows the
    * operator reads. `ordered` are the values its ordering sorts rows by: the rows it kept one of hold the same value of
    * each one whose type is exact. `rows` gives each kept column it computed as an expression over those rows. Unless
    * `sameRow`, as for a window function that reads another row than the one it computes a value for, `rows` and
    * `ordered` describe that other row only. `through` is the window call that reads one of the rows the operator kept
    * from another row: its window's number, and the first of that window's calls that is the same expression up to
    * each constant's bits. Only such a call reads the same row, so it keeps that copy of the choice apart from those
    * that read the current row or another one.
    */
  private final case class Choice(
      code: String,
      kept: String,
      fix: Option[Expression] => Option[String] = _ => None,
      ordered: Seq[Expression] = Nil,
      rows: Map[ExprId, Expression] = Map.empty,
      sameRow: Boolean = true,
      through: Option[(Int, Int)] = None
  )

  // Aggregates and window functions whose result is one of the values their first input takes in the rows they read:
  // of values that compare equal, the one they keep depends on the order the rows come in.
  private val Pickers = Set(
    "AnyValue",
    "CollectList",
    "CollectSet",
    "First",
    "Lag",
    "Last",
    "Lead",
    "Max",
    "MaxBy",
    "Median",
    "Min",
    "MinBy",
    "Mode",
    "NthValue",
    "Percentile",
    "PercentileCont",
    "PercentileDisc"
  )

  // Window functions that give the rows of a partition their places in its order, which peers share.
  private val Ranks = Set("CumeDist", "DenseRank", "NTile", "PercentRank", "Rank", "RowNumber")

  // Aggregates whose result is the same for inputs that compare equal: counts, and sums, averages and spreads, which
  // Spark starts from 0.0, so no zero they reach is -0.0.
  private val Computed = Set(
    "Average",
    "BoolAnd",
    "BoolOr",
    "Corr",
    "Count",
    "CountIf",
    "CovPopulation",
    "CovSample",
    "Kurtosis",
    "Skewness",
    "StddevPop",
    "StddevSamp",
    "Sum",
    "TryAverage",
    "TrySum",
    "VariancePop",
    "VarianceSamp"
  )

  // Types whose values can compare equal without being the same value through a FLOAT or DOUBLE.
  private def floating(dataType: DataType): Boolean = dataType match {
    case FloatType | DoubleType => true
    case ArrayType(element, _)  => floating(element)
    case MapType(key, value, _) => floating(key) || floating(value)
    case struct: StructType     => struct.fields.exists(field => floating(field.dataType))
    case _                      => false
  }

  private def scalarFloating(dataType: DataType): Boolean = dataType == DoubleType || dataType == FloatType

  // A constant other than -0.0, whose sum with 0.0 and with -0.0 is the same value.
  private def evenSum(e: Expression): Boolean =
    e.foldable && scalarFloating(e.dataType) && Try(e.eval()).toOption.exists {
      case d: Double => java.lang.Double.doubleToRawLongBits(d) != java.lang.Double.doubleToRawLongBits(-0.0d)
      case f: Float  => java.lang.Float.floatToRawIntBits(f) != java.lang.Float.floatToRawIntBits(-0.0f)
      case _         => true
    }

  /** `pinned`, with `x + c` the same value for each FLOAT or DOUBLE `x` it fixes and each constant `c` but -0.0: the sum
    * is the same for 0.0 and -0.0, as 0.0 + 0.0 and -0.0 + 0.0 are, and no expression shows a NaN's payload.
    */
  private def normalizing(pinned: PartialFunction[Expression, Boolean]): PartialFunction[Expression, Boolean] = {
    lazy val all: PartialFunction[Expression, Boolean] = pinned.orElse[Expression, Boolean] {
      case add: Add if Seq(add.left -> add.right, add.right -> add.left).exists { case (value, constant) =>
            evenSum(constant) && scalarFloating(value.dataType) && agreement(value, all).isDefined
          } =>
        true
    }
    all
  }

  // The function an aggregate or window call applies.
  private def function(call: Expression): Expression = call match {
    case aggregate: AggregateExpression => aggregate.aggregateFunction
    case other                          => other
  }

  // LAG's or LEAD's default: a value of the current row, which it returns where no row is that far away.
  private def offsetDefault(applied: Expression): Option[Expression] =
    if (Set("Lag", "Lead")(applied.getClass.getSimpleName)) applied.children.lift(2) else None

  private def nested(e: Expression): Boolean = e.find {
    case _: AggregateExpression | _: WindowExpression => true
    case _                                            => false
  }.isDefined

  // The operators that kept each column's value: all of them, as a value computed from several columns keeps the choices
  // of every operator that kept one of those.
  private type Kept = Map[ExprId, Seq[Choice]]

  private def merge(a: Kept, b: Kept): Kept =
    b.foldLeft(a) { case (all, (id, made)) =>
      if (made.isEmpty) all else all.updated(id, (all.getOrElse(id, Nil) ++ made).distinct)
    }

  /** `made`, with the copies of one operator's choice as one. Projections give each copy the columns they compute from
    * the rows it kept, and an expression can read several copies. A column two copies compute differently is left out.
    */
  private def same(made: Seq[Choice]): Seq[Choice] =
    made.map(_.copy(rows = Map.empty[ExprId, Expression])).distinct.map { operator =>
      val rows = made
        .filter(_.copy(rows = Map.empty[ExprId, Expression]) == operator)
        .flatMap(_.rows)
        .groupBy(_._1)
        .collect { case (id, each) if each.map(_._2).distinct.size == 1 => id -> each.head._2 }
      operator.copy(rows = rows)
    }

  private final class Walk(root: LogicalPlan, keys: UniqueKeys) {
    private val found = mutable.LinkedHashSet.empty[Finding]
    private val seen  = new java.util.IdentityHashMap[LogicalPlan, Kept]()
    // What each projection computes each of its columns as, and the choices each CTE's columns hold, by position.
    private val lineage = mutable.HashMap.empty[ExprId, Expression]
    private val ctes    = mutable.HashMap.empty[Long, Seq[Seq[Choice]]]
    // Columns whose zeros all have one sign, by whether it's -0.0: a SUM's, which starts from 0.0, the keys of a GROUP BY
    // that aggregates, and a UNION ALL's where every branch agrees.
    private val signs = mutable.HashMap.empty[ExprId, Boolean]

    /** The columns the view's rows depend on: its output, what each operator reads to compute what it's asked for, and
      * every column of a DISTINCT, INTERSECT or EXCEPT, which keeps a row by all of them.
      */
    private val liveQueries = new java.util.IdentityHashMap[LogicalPlan, Unit]()
    // The choices of the columns a correlated subquery can read from the plans it sits in, innermost first.
    private var outers: List[Kept] = Nil
    // How many windows the walk has seen, which numbers each one.
    private var windows = 0
    private def outer(id: ExprId): Seq[Choice] =
      outers.collectFirst { case scope if scope.contains(id) => scope(id) }.getOrElse(Nil)
    private lazy val needed: Set[ExprId] = {
      val all    = mutable.HashSet.empty[ExprId]
      val demand = mutable.HashMap.empty[Long, mutable.Set[Int]]
      def visit(node: LogicalPlan, wanted: Set[ExprId]): Unit = {
        all ++= wanted
        // A subquery counts only where an expression the rows depend on reads it. EXISTS reads only whether a row comes
        // back, not what it holds.
        def subqueries(live: Seq[Expression]): Unit =
          live.flatMap(_.collect { case subquery: SubqueryExpression => subquery }).foreach { subquery =>
            liveQueries.put(subquery.plan, ())
            visit(
              subquery.plan,
              subquery match {
                case _: Exists => Set.empty[ExprId]
                case _         => subquery.plan.output.map(_.exprId).toSet
              }
            )
          }
        node match {
          case union: Union =>
            val positions = union.output.indices.filter(i => wanted(union.output(i).exprId))
            union.children.foreach(child => visit(child, positions.map(i => child.output(i).exprId).toSet))
          case cte: WithCTE =>
            visit(cte.plan, wanted)
            cte.cteDefs.reverse.foreach { definition =>
              val positions = demand.getOrElse(definition.id, mutable.Set.empty[Int])
              visit(definition, positions.map(i => definition.output(i).exprId).toSet)
            }
          case reference: CTERelationRef =>
            demand.getOrElseUpdate(reference.cteId, mutable.Set.empty[Int]) ++=
              reference.output.indices.filter(i => wanted(reference.output(i).exprId))
          case _: Distinct | _: Intersect | _: Except =>
            subqueries(node.expressions)
            node.children.foreach(child => visit(child, child.output.map(_.exprId).toSet))
          case _ =>
            val reads: Seq[Expression] = node match {
              case project: Project => project.projectList.filter(column => wanted(column.exprId))
              case aggregate: Aggregate =>
                aggregate.groupingExpressions ++ aggregate.aggregateExpressions.filter(column => wanted(column.exprId))
              case window: Window =>
                val used = window.windowExpressions.filter(column => wanted(column.exprId))
                if (used.isEmpty) Nil else used ++ window.partitionSpec ++ window.orderSpec
              case other => other.expressions
            }
            subqueries(reads)
            val uses = wanted ++ reads.flatMap(_.references.map(_.exprId))
            node.children.foreach(child => visit(child, child.output.map(_.exprId).filter(uses).toSet))
        }
      }
      visit(root, root.output.map(_.exprId).toSet)
      all.toSet
    }

    // Whether the view's rows depend on a subquery's `plan`; the demand above records each one they do.
    private def live(plan: LogicalPlan): Boolean = needed.nonEmpty && liveQueries.containsKey(plan)
    def run(): Seq[Finding] = {
      chosen(root)
      found.toSeq
    }

    // The columns of `plan` whose value an operator kept among values that compare equal, with the operators that did.
    private def chosen(plan: LogicalPlan): Kept =
      Option(seen.get(plan)).getOrElse {
        val input = plan.children.map(chosen).foldLeft(Map.empty: Kept)(merge)
        // A correlated subquery reads the values of the rows the plan reads, kept ones included.
        outers = input :: outers
        try
          plan.expressions.foreach(_.foreach {
            case subquery: SubqueryExpression if live(subquery.plan) =>
              chosen(subquery.plan)
            case _ => ()
          })
        finally outers = outers.tail
        val result = visit(plan, input)
        seen.put(plan, result)
        result
      }

    private def visit(plan: LogicalPlan, input: Kept): Kept = plan match {
      case project: Project => projected(project.projectList, input, project.child)
      case filter: Filter =>
        kept(filter.condition, input, filter.child)
        input -- nonZero(filter.condition)
      case join: Join =>
        join.condition.foreach(kept(_, input, join))
        input
      case lateral: LateralJoin =>
        val joined =
          merge(input, chosen(lateral.right.plan).filter { case (id, _) => lateral.output.exists(_.exprId == id) })
        lateral.condition.foreach(kept(_, joined, lateral))
        joined
      case window: Window       => windowed(window, input)
      case aggregate: Aggregate => aggregated(aggregate, input)
      case limit: GlobalLimit   => limited(s"LIMIT ${limit.limitExpr.sql}", limit, input)
      case offset: Offset       => limited(s"OFFSET ${offset.offsetExpr.sql}", offset, input)
      case tail: Tail           => limited(s"tail(${tail.limitExpr.sql})", tail, input)
      case union: Union         => unioned(union)
      case definition: CTERelationDef =>
        ctes(definition.id) = definition.output.map(a => input.getOrElse(a.exprId, Nil))
        input
      case reference: CTERelationRef =>
        reference.output
          .zip(ctes.getOrElse(reference.cteId, Nil))
          .collect {
            case (a, made) if made.nonEmpty => a.exprId -> made.map(_.copy(ordered = Nil, rows = Map.empty)).distinct
          }
          .toMap
      case generate: Generate =>
        val made = generate.generator.children.flatMap(kept(_, input, generate.child)).distinct
        merge(input, generate.generatorOutput.filter(a => floating(a.dataType)).map(_.exprId -> made).toMap)
      // A DISTINCT puts out one zero only when Spark keeps it, which it doesn't over an input that is already distinct.
      case other => input.filter { case (id, _) => other.output.exists(_.exprId == id) }
    }

    // A projection's columns that keep a value an operator kept. A column nothing reads can't change the view's rows.
    private def projected(columns: Seq[Expression], input: Kept, scope: LogicalPlan): Kept =
      columns.flatMap {
        case a: Attribute => input.get(a.exprId).map(a.exprId -> _)
        case alias: Alias =>
          lineage(alias.exprId) = alias.child
          if (!needed(alias.exprId)) None
          else {
            // Each operator whose choice the column keeps learns what it computes the column as.
            val made = kept(alias.child, input, scope).map { choice =>
              val row =
                if (choice.sameRow || alias.child.references.forall(a => choice.rows.contains(a.exprId)))
                  perRow(alias.child, choice)
                else None
              choice.copy(rows = choice.rows ++ row.map(alias.exprId -> _))
            }
            if (made.isEmpty) None else Some(alias.exprId -> made)
          }
        case _ => None
      }.toMap

    // Each column of a UNION ALL keeps the choices of its branches. Where only the first branch has any, they stay its
    // own. Otherwise, only what every such branch sorted by is fixed, read at the union's columns. Those take the ids of
    // the first branch's, so above the union they read as themselves, not as what that branch computes them as.
    private def unioned(union: Union): Kept = {
      // The first branch's columns that rename another column, which a sole first branch reads them as.
      val renames = union.children.head.output.flatMap { column =>
        lineage.get(column.exprId).collect { case a: Attribute => column.exprId -> (a: Expression) }
      }.toMap
      // Each branch's columns, and the columns its projections rename into them, as the union's.
      val at = union.children.map { child =>
        child.output
          .zip(union.output)
          .flatMap { case (column, out) =>
            (column.exprId -> out) +: lineage.get(column.exprId).collect { case a: Attribute => a.exprId -> out }.toSeq
          }
          .toMap
      }
      val agreedSigns = union.output.indices.map(i => agreed(union.children.map(_.output(i))))
      union.output.foreach(a => lineage.remove(a.exprId))
      union.output.zip(agreedSigns).foreach {
        case (a, Some(sign)) => signs(a.exprId) = sign
        case (a, None)       => signs.remove(a.exprId)
      }
      union.output.indices.flatMap { i =>
        val made = union.children.zipWithIndex.flatMap { case (child, branch) =>
          chosen(child).getOrElse(child.output(i).exprId, Nil).map(branch -> _)
        }
        if (made.isEmpty) None
        else if (made.forall(_._1 == 0))
          Some(union.output(i).exprId -> made.map { case (_, only) =>
            if (only.sameRow) only.copy(rows = renames ++ only.rows) else only
          })
        else {
          val sorts = made.map { case (branch, choice) =>
            choice.ordered
              .filter(_.references.forall(a => at(branch).contains(a.exprId)))
              .map(_.transform { case a: Attribute if at(branch).contains(a.exprId) => at(branch)(a.exprId) })
          }
          val common = sorts.head.filter(sort => sorts.tail.forall(_.exists(other => sameValue(other, sort))))
          // No one branch's ORDER BY fixes the rows of another.
          val merged = made
            .map(_._2)
            .minBy(_.ordered.size)
            .copy(
              fix = (_: Option[Expression]) => None,
              ordered = common,
              rows = Map.empty,
              sameRow = made.forall(_._2.sameRow)
            )
          Some(union.output(i).exprId -> Seq(merged))
        }
      }.toMap
    }

    /** The operators whose choices `e` keeps: those that kept a value `e` reads through expressions that give equal
      * values equal results, such as arithmetic. An expression that tells equal values apart is reported.
      */
    private def kept(e: Expression, input: Kept, scope: LogicalPlan): Seq[Choice] = {
      val made = if (e.deterministic) choices(e, input) else Nil
      if (made.isEmpty) Nil
      else
        agreement(e, pins(input)) match {
          case None =>
            // The finding names an operator whose ordering doesn't fix `e`. Sorting its rows by `e` too fixes `e` only
            // where every other operator already does, and not where `e` also reads the row a window computes its
            // value for.
            val open   = made.filterNot(covers(e, _))
            val choice = open.headOption.getOrElse(made.head)
            val row =
              if (open.size <= 1 && (choice.sameRow || e.references.forall(a => choice.rows.contains(a.exprId))))
                perRow(e, choice)
              else None
            report(e, choice, scope, row, value => leaf(value) && choices(value, input).nonEmpty)
            Nil
          case Some(false) => made
          case Some(true)  => Nil
        }
    }

    /** The columns `condition` keeps no zero of: compared with a constant on the side of zero it excludes, or as unequal
      * to zero. A kept value of such a column is the only one that compares equal to it, up to a NaN's payload.
      */
    private def nonZero(condition: Expression): Set[ExprId] = {
      def constant(e: Expression): Option[Double] =
        if (!e.foldable) None
        else Try(e.eval()).toOption.collect { case n: java.lang.Number => n.doubleValue() }
      def plain(e: Expression): Expression = e.transformDown {
        case replaced: RuntimeReplaceable if Try(replaced.replacement).isSuccess => plain(replaced.replacement)
      }
      UniqueKeys
        .conjuncts(SparkExpressionCompat.inlineCommon(plain(condition)))
        .flatMap {
          case GreaterThan(a: Attribute, c)        => constant(c).filter(_ >= 0).map(_ => a.exprId)
          case GreaterThanOrEqual(a: Attribute, c) => constant(c).filter(_ > 0).map(_ => a.exprId)
          case LessThan(a: Attribute, c)           => constant(c).filter(_ <= 0).map(_ => a.exprId)
          case LessThanOrEqual(a: Attribute, c)    => constant(c).filter(_ < 0).map(_ => a.exprId)
          case GreaterThan(c, a: Attribute)        => constant(c).filter(_ <= 0).map(_ => a.exprId)
          case GreaterThanOrEqual(c, a: Attribute) => constant(c).filter(_ < 0).map(_ => a.exprId)
          case LessThan(c, a: Attribute)           => constant(c).filter(_ >= 0).map(_ => a.exprId)
          case LessThanOrEqual(c, a: Attribute)    => constant(c).filter(_ > 0).map(_ => a.exprId)
          case EqualTo(a: Attribute, c)            => constant(c).filter(_ != 0).map(_ => a.exprId)
          case EqualTo(c, a: Attribute)            => constant(c).filter(_ != 0).map(_ => a.exprId)
          case Not(EqualTo(a: Attribute, c))       => constant(c).filter(_ == 0).map(_ => a.exprId)
          case Not(EqualTo(c, a: Attribute))       => constant(c).filter(_ == 0).map(_ => a.exprId)
          case _                                   => None
        }
        .toSet
    }

    // A column, an outer one or a scalar subquery: what can hold a kept value itself.
    private def leaf(e: Expression): Boolean =
      e.isInstanceOf[Attribute] || e.isInstanceOf[OuterReference] || e.isInstanceOf[ScalarSubquery]

    // The operators that kept the values `e` reads, directly or as a scalar subquery's result.
    private def choices(e: Expression, input: Kept): Seq[Choice] =
      same(e.collect {
        case a: Attribute              => input.getOrElse(a.exprId, Nil)
        case subquery: ScalarSubquery  => scalar(subquery)
        case reference: OuterReference => outer(reference.e.exprId)
      }.flatten)

    private def scalar(subquery: ScalarSubquery): Seq[Choice] =
      subquery.plan.output.headOption.toSeq.flatMap(a => chosen(subquery.plan).getOrElse(a.exprId, Nil))

    // A kept value only compares equal to the one another order of rows keeps, and so does a value its operator sorted
    // the rows it kept one of by, unless its type is exact. Any other value is the same in every order.
    private def pins(input: Kept): PartialFunction[Expression, Boolean] = normalizing {
      case a: Attribute                                          => input.getOrElse(a.exprId, Nil).isEmpty
      case reference: OuterReference                             => outer(reference.e.exprId).isEmpty
      case subquery: ScalarSubquery if scalar(subquery).nonEmpty => false
      case e if ordered(e, input)                                => exact(e.dataType)
    }

    // Whether every operator that kept a value `e` reads sorted the rows it kept one of by `e` itself.
    private def ordered(e: Expression, input: Kept): Boolean = {
      val made = choices(e, input)
      made.nonEmpty && made.forall(covers(e, _))
    }

    // Whether `choice`'s operator sorted the rows it kept one of by `e`, each column read as what the projections compute
    // it as. A value read from another row is fixed only as a function of that row's values.
    private def covers(e: Expression, choice: Choice): Boolean =
      (choice.sameRow || e.references.forall(a => choice.rows.contains(a.exprId))) &&
        perRow(e, choice).exists { each =>
          val written = expanded(each)
          choice.ordered.exists(sort => sameValue(expanded(sort), written))
        }

    // `e` with each column read as what the projections compute it as, an outer one as itself.
    private def expanded(e: Expression): Expression =
      e.transformUp {
        case reference: OuterReference                  => expanded(reference.e)
        case a: Attribute if lineage.contains(a.exprId) => expanded(lineage(a.exprId))
      }

    // `e` over the rows `choice`'s operator reads: each column it kept replaced by what it computed it as.
    private def perRow(e: Expression, choice: Choice): Option[Expression] =
      Some(e.transformDown { case a: Attribute if choice.rows.contains(a.exprId) => choice.rows(a.exprId) })
        .filterNot(nested)

    // Whether the values `e` gives different rows are the same value whenever they compare equal: a constant, or a value
    // whose zeros all have one sign.
    private def settled(e: Expression): Boolean = e.foldable || zeroSign(e).isDefined

    /** The sign every zero `e` gives has, where only one is possible: false for 0.0, true for -0.0. A FLOAT or DOUBLE
      * constant has one, and so do an exact number cast to FLOAT or DOUBLE, an absolute value, a sum with a constant but
      * -0.0, a SUM and the keys of a GROUP BY that aggregates, none of which is -0.0. Any other value can be either:
      * 0 / 5 is 0.0 and 0 / -5 is -0.0, and an AVG can round to -0.0.
      */
    private def zeroSign(e: Expression): Option[Boolean] = {
      // Each column once: projections can reach the same columns through many others.
      val known = mutable.HashMap.empty[ExprId, Option[Boolean]]
      def agreeing(values: Seq[Expression]): Option[Boolean] = values.map(sign).distinct match {
        case Seq(Some(one)) => Some(one)
        case _              => None
      }
      def sign(x: Expression): Option[Boolean] = x match {
        case a: Attribute =>
          if (!floating(a.dataType)) Some(false)
          else
            known.get(a.exprId) match {
              case Some(found) => found
              case None =>
                val found = signs.get(a.exprId).orElse(lineage.get(a.exprId).flatMap(sign))
                known(a.exprId) = found
                found
            }
        case _ if !floating(x.dataType) => Some(false)
        case _ if x.foldable && scalarFloating(x.dataType) =>
          Try(x.eval()).toOption.map {
            case d: Double => java.lang.Double.doubleToRawLongBits(d) == java.lang.Double.doubleToRawLongBits(-0.0d)
            case f: Float  => java.lang.Float.floatToRawIntBits(f) == java.lang.Float.floatToRawIntBits(-0.0f)
            case _         => false
          }
        case add: Add if Seq(add.left, add.right).exists(evenSum) => Some(false)
        case _: Abs                                               => Some(false)
        case cast: Cast =>
          cast.child.dataType match {
            case BooleanType          => Some(false)
            case numeric: NumericType => if (floating(numeric)) None else Some(false)
            case _                    => None
          }
        case If(_, whenTrue, whenFalse)    => agreeing(Seq(whenTrue, whenFalse))
        case CaseWhen(branches, otherwise) => agreeing(branches.map(_._2) ++ otherwise)
        case Coalesce(values)              => agreeing(values)
        case _                             => None
      }
      sign(e)
    }

    // The one sign of zero all of `values` have, if they agree on one.
    private def agreed(values: Seq[Expression]): Option[Boolean] =
      values.map(zeroSign).distinct match {
        case Seq(Some(sign)) => Some(sign)
        case _               => None
      }

    /** Reports `e`, which tells apart values `choice` kept: the values `isKept` matches. Where each is a FLOAT or DOUBLE
      * column or aggregate, the fix adds 0.0 to it first.
      */
    private def report(
        e: Expression,
        choice: Choice,
        scope: LogicalPlan,
        row: Option[Expression],
        isKept: Expression => Boolean
    ): Unit = {
      val text = new TieOrder.Text(scope)
      // Spark names a window call written inside an expression `_weN`, which no query can name: show the call.
      val calls = scope match {
        case window: Window =>
          window.windowExpressions.collect {
            case alias: Alias if alias.name.matches("_we\\d+") => alias.exprId -> alias.child
          }.toMap
        case _ => Map.empty[ExprId, Expression]
      }
      // Columns are named as the query can write them, qualified only where two of the scope's columns share a name.
      val shared = scope.output
        .groupBy(_.name.toLowerCase(Locale.ROOT))
        .collect { case (name, columns) if columns.map(_.exprId).distinct.size > 1 => name }
        .toSet
      // An outer column is named with its relation too, as a correlated subquery writes it.
      def show(x: Expression): String = {
        val outerColumns = x.collect { case reference: OuterReference => reference.e.exprId }.toSet
        val called = x.transformUp {
          case reference: OuterReference                => reference.e
          case a: Attribute if calls.contains(a.exprId) => calls(a.exprId)
        }
        def qualified(a: Attribute): Boolean = outerColumns(a.exprId) || shared(a.name.toLowerCase(Locale.ROOT))
        if (!called.references.exists(qualified)) text(called)
        else
          called.transformUp { case a: AttributeReference =>
            a.withQualifier(if (qualified(a)) a.qualifier.takeRight(1) else Seq.empty)
          }.sql
      }
      val values = mutable.LinkedHashMap.empty[String, Expression]
      val marked = e.transformDown {
        case value if isKept(value) =>
          val mark = s"openivm_kept_${values.size}_"
          values(mark) = value
          AttributeReference(mark, value.dataType)()
      }
      val other = choice.fix(row)
      // A FLOAT or DOUBLE column, an outer one or an aggregate, which the fix can add 0.0 to as the query writes it.
      def named(v: Expression): Boolean =
        scalarFloating(v.dataType) &&
          (v.isInstanceOf[Attribute] || v.isInstanceOf[OuterReference] || v.isInstanceOf[AggregateExpression])
      val fix =
        if (values.isEmpty || !values.values.forall(named))
          other.getOrElse(
            "Read the value only through expressions that give equal values equal results, as a cast to DECIMAL does."
          )
        else {
          val normalized = values.foldLeft(show(marked)) { case (sql, (mark, value)) =>
            sql.replace(mark, s"(${show(value)} + 0.0)")
          }
          s"Add 0.0 to the value first, which turns -0.0 into 0.0: $normalized." +
            other.fold("")(alternative => s" Or ${alternative.head.toLower}${alternative.tail}")
        }
      found += Finding(
        choice.code,
        s"${choice.kept}. ${show(e)} tells them apart, so the same input can produce different rows. $fix"
      )
    }

    /** How a value that an aggregate or window function computes from rows agrees between two orders of those rows: it
      * is the same (true), one kept among values that compare equal (false), or can differ (None).
      */
    private def computed(call: Expression, input: Kept): Option[Boolean] = {
      val applied = function(call)
      val name    = applied.getClass.getSimpleName
      val inputs  = applied.children.map(agreement(_, pins(input)))
      if (inputs.contains(None)) None
      // A COLLECT_SET of structs or arrays keeps them by their bytes, so how many it keeps depends on which zeros were
      // kept. Scalars, and the values of a DISTINCT aggregate, compare as Spark compares them.
      else if (
        inputs.contains(Some(false)) && name == "CollectSet" &&
        applied.children.headOption.exists(a => !scalarFloating(a.dataType))
      ) None
      else if (Ranks(name) || Computed(name)) Some(true)
      else if (Pickers(name)) Some(applied.children.headOption.forall(settled) && !inputs.contains(Some(false)))
      else if (!inputs.contains(Some(false))) Some(true)
      else None
    }

    // A call `computed` can't place, over inputs it reads only through expressions that keep equality: reported.
    private def unplaced(call: Expression, input: Kept, scope: LogicalPlan): Unit =
      if (computed(call, input).isEmpty && function(call).children.forall(agreement(_, pins(input)).isDefined))
        choices(call, input).headOption.foreach { choice =>
          report(call, choice, scope, None, value => leaf(value) && choices(value, input).nonEmpty)
        }

    // The fix that sorts the rows by the expression too, where it can be written there and sorted.
    private def sortedBy(
        order: Seq[String],
        scope: Set[ExprId],
        text: TieOrder.Text
    ): Option[Expression] => Option[String] = {
      case Some(each) if order.nonEmpty && each.references.forall(a => scope(a.exprId)) && orderable(each.dataType) =>
        Some(s"Append ${text(each)} to its ORDER BY: ORDER BY ${(order :+ text(each)).mkString(", ")}.")
      case _ => None
    }

    private def windowed(window: Window, input: Kept): Kept = {
      windows += 1
      val node     = windows
      val text     = new TieOrder.Text(window.child)
      val ordering = window.partitionSpec ++ window.orderSpec.map(_.child)
      // A window nothing reads can't change the view's rows.
      val used = window.windowExpressions.filter(column => needed(column.exprId))
      if (used.nonEmpty) ordering.foreach(kept(_, input, window.child))
      val calls = used.flatMap(_.collect { case call: WindowExpression => call })
      calls.foreach { call =>
        // LAG's or LEAD's default is checked below, as a value of the row the window can put first.
        (call.windowFunction match {
          case aggregate: AggregateExpression => aggregate.aggregateFunction.children ++ aggregate.filter
          case applied =>
            applied.children.zipWithIndex.collect {
              case (child, i) if !(i == 2 && offsetDefault(applied).isDefined) => child
            }
        }).foreach(kept(_, input, window.child))
        unplaced(call.windowFunction, input, window.child)
      }
      lazy val ties = keys.tiedValues(window.child, ordering)
      val scope     = (window.child.output ++ UniqueKeys.fromColumns(window.child)).map(_.exprId).toSet
      val sortBy    = sortedBy(window.orderSpec.map(text.order), scope, text)
      // Which of the rows that tie on the ordering gets which number, or which one a rank-one filter keeps, depends on
      // the order Spark reads them in, and so does each value those rows hold that only compares equal.
      val sensitive = calls.filter(TieOrder.tieSensitive)
      val tied: Kept =
        if (sensitive.isEmpty) Map.empty
        else {
          val rows =
            if (ordering.isEmpty) "the rows of a partition"
            else s"the rows that tie on (${ordering.map(text(_)).mkString(", ")})"
          val choice = Choice(
            TieOrder.WindowCode,
            s"${TieOrder.described(window, sensitive, text)} orders $rows either way, and those rows can hold values " +
              "that only compare equal, such as 0.0 and -0.0",
            sortBy,
            ties._2
          )
          // A column whose zeros all have one sign holds the same value in every row that ties on it.
          window.child.output.collect {
            case a if floating(a.dataType) && ties._1.get(a.exprId).contains(false) && !settled(a) =>
              a.exprId -> Seq(choice)
          }.toMap
        }
      // A window value read from one of its rows, or kept among equal ones as MAX keeps it, is kept too: as a function
      // of that row's values, it's fixed where the ordering sorts by it, and it keeps the choices of the operators below
      // that kept that row's value. LAG's or LEAD's default is a value of the current row instead, the row the window
      // can put first in its partition either way, so it keeps the choices of that value, this window's among them.
      val current = merge(input, tied)
      // Calls that are the same expression up to each constant's bits read the same rows of this window: each is known
      // by the first of them. Spark's canonical form regroups floating-point sums, and its equality can take -0.0 for
      // 0.0, either of which a frame's bounds can hold.
      val direct = used.collect { case Alias(call: WindowExpression, _) => call }
      def written(call: WindowExpression): (Int, Int) =
        node -> direct.indexWhere(other => (other eq call) || sameValue(other, call))
      val picked: Kept = used.flatMap {
        case alias @ Alias(call: WindowExpression, _) =>
          val applied = function(call.windowFunction)
          val inputs  = applied.children
          // `made`, each reading the window's value as `value` over the rows it kept: the current one, or another one.
          def reading(value: Expression, made: Seq[Choice], sameRow: Boolean): Seq[Choice] = made.map { choice =>
            val row =
              if (choice.sameRow || value.references.forall(a => choice.rows.contains(a.exprId)))
                perRow(value, choice)
              else None
            if (sameRow) choice.copy(rows = choice.rows ++ row.map(alias.exprId -> _))
            else choice.copy(rows = row.map(alias.exprId -> _).toMap, sameRow = false, through = Some(written(call)))
          }
          val default = offsetDefault(applied).toSeq.flatMap { value =>
            reading(value, kept(value, current, window.child), sameRow = true)
          }
          // Each call reads its rows through its own function and frame.
          val other =
            if (!computed(call.windowFunction, input).contains(false)) Nil
            else
              Choice(
                TieOrder.WindowCode,
                s"${TieOrder.described(window, Seq(call), text)} keeps one of the values that compare equal, such as " +
                  "0.0 or -0.0, by the order of its rows",
                if (call.windowFunction.isInstanceOf[AggregateExpression]) (_: Option[Expression]) => None else sortBy,
                ties._2,
                inputs.headOption.map(alias.exprId -> _).toMap,
                sameRow = false,
                through = Some(written(call))
              ) +: inputs.headOption.toSeq.flatMap(value => reading(value, choices(value, input), sameRow = false))
          if (other.isEmpty && default.isEmpty) None else Some(alias.exprId -> (other ++ default).distinct)
        case _ => None
      }.toMap
      merge(current, picked)
    }

    private def aggregated(aggregate: Aggregate, input: Kept): Kept = {
      aggregate.groupingExpressions.foreach(kept(_, input, aggregate.child))
      val used  = aggregate.aggregateExpressions.filter(column => needed(column.exprId))
      val calls = used.flatMap(_.collect { case call: AggregateExpression => call }).distinct
      // Spark drops a GROUP BY that aggregates nothing the view reads over an input already distinct on its keys, and
      // keeps their values.
      if (calls.isEmpty) return projected(aggregate.aggregateExpressions, input, aggregate.child)
      calls.foreach { call =>
        (call.aggregateFunction.children ++ call.filter).foreach(kept(_, input, aggregate.child))
        unplaced(call, input, aggregate.child)
      }
      val text = new TieOrder.Text(aggregate.child)
      val group =
        if (aggregate.groupingExpressions.isEmpty) "in this aggregate"
        else s"in GROUP BY ${aggregate.groupingExpressions.map(text(_)).mkString(", ")}"
      val made = calls.collect {
        case call if computed(call, input).contains(false) =>
          val written = TieOrder.brief(text(call), s"${call.aggregateFunction.prettyName}(...)")
          call -> Choice(
            TieOrder.AggregateCode,
            s"$written $group keeps one of the values that compare equal, such as 0.0 or -0.0, by the order it reads " +
              "them in"
          )
      }.toMap
      def keptBy(e: Expression): Seq[Choice] = e match {
        case call: AggregateExpression => made.get(call).toSeq
        case subquery: ScalarSubquery  => scalar(subquery)
        case _                         => Nil
      }
      def key(e: Expression): Boolean = aggregate.groupingExpressions.exists(_.semanticEquals(e))
      // A group's key is the same value in every order: Spark puts out FLOAT and DOUBLE keys normalized.
      val out = normalizing {
        case value if keptBy(value).nonEmpty            => false
        case _: AggregateExpression | _: ScalarSubquery => true
        case value if key(value)                        => true
        case _: Attribute                               => true
      }
      used.flatMap { named =>
        val value = named match {
          case alias: Alias => alias.child
          case other        => other
        }
        value match {
          case call: AggregateExpression if Set("Sum", "TrySum")(function(call).getClass.getSimpleName) =>
            signs(named.exprId) = false
          case grouped if key(grouped) => signs(named.exprId) = false
          case _                       => ()
        }
        val from = value.collect { case part if keptBy(part).nonEmpty => keptBy(part) }.flatten.distinct
        if (from.isEmpty) None
        else
          agreement(value, out) match {
            case None =>
              report(value, from.head, aggregate.child, None, keptBy(_).nonEmpty)
              None
            case Some(false) => Some(named.toAttribute.exprId -> from)
            case Some(true)  => None
          }
      }.toMap
    }

    // A LIMIT, OFFSET or tail over a sort keeps any of the rows that tie at its cutoff.
    private def limited(operator: String, limit: LogicalPlan, input: Kept): Kept =
      UniqueKeys.sortBelow(limit.children.head).fold(input) { sort =>
        // A sort key the query projects away above the sort still decides which rows the cutoff keeps.
        val below = chosen(sort.child)
        sort.order.foreach(o => kept(o.child, below, sort.child))
        val text             = new TieOrder.Text(sort.child)
        val (values, sorted) = keys.tiedValues(sort.child, sort.order.map(_.child))
        val tied =
          sort.child.output.filter(a => floating(a.dataType) && values.get(a.exprId).contains(false) && !settled(a))
        if (tied.isEmpty) input
        else {
          val choice = Choice(
            TieOrder.LimitCode,
            s"$operator keeps any of the rows that tie on (${sort.order.map(o => text(o.child)).mkString(", ")}) at " +
              "its cutoff, and those rows can hold values that only compare equal, such as 0.0 and -0.0",
            sortedBy(sort.order.map(text.order), sort.child.output.map(_.exprId).toSet, text),
            sorted
          )
          // The cutoff's choice, carried up through the projections and filters between the sort and the limit, which
          // compute their columns from the rows the cutoff keeps.
          def through(plan: LogicalPlan): Kept = plan match {
            case found if found eq sort => merge(below, tied.map(_.exprId -> Seq(choice)).toMap)
            case project: Project       => projected(project.projectList, through(project.child), project.child)
            // A filter picks the rows the cutoff then keeps one of, before it does.
            case filter: Filter => through(filter.child) -- nonZero(filter.condition)
            case other if other.children.size == 1 =>
              through(other.children.head).filter { case (id, _) => other.output.exists(_.exprId == id) }
            case _ => Map.empty
          }
          merge(input, through(limit.children.head))
        }
      }
  }
}
