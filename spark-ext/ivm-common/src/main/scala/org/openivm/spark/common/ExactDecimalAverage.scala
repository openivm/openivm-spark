package org.openivm.spark.common

import java.util.{IdentityHashMap, Locale}

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  UnresolvedAlias,
  UnresolvedAttribute,
  UnresolvedFunction,
  UnresolvedHaving,
  UnresolvedSubqueryColumnAliases
}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeReference,
  CaseWhen,
  Cast,
  Coalesce,
  Divide,
  ExprId,
  Expression,
  ExpressionInfo,
  GreaterThan,
  Literal
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParserInterface}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Assignment,
  Distinct,
  Filter,
  GlobalLimit,
  InsertIntoStatement,
  LocalLimit,
  LogicalPlan,
  Project,
  Sort,
  Union,
  UnresolvedWith
}
import org.apache.spark.sql.types.{
  ByteType,
  DecimalType,
  DoubleType,
  IntegerType,
  LongType,
  NullType,
  ShortType,
  StringType,
  StructType
}

import scala.collection.mutable
import scala.util.Try

/** Exact maintenance of `AVG` over a DECIMAL argument (#343).
  *
  * OpenIVM keeps an average's running sum and count in hidden `openivm_sum_<column>` and `openivm_count_<column>`
  * columns, and derives the average from them in DOUBLE. Spark's `AVG(decimal)` divides the exact sum by the count
  * in DECIMAL instead, so the two differ once the average needs about 17 significant digits. [[build]] evaluates
  * the average from a sum and a count exactly as Spark's own `AVG` does, with its result type and rounding, and
  * [[rewrite]] replaces each DOUBLE derivation in a compiled statement with it. A further `AVG` of the same argument
  * shares the first one's hidden sum and count, and a compiled statement can compute a derivation once and rename it
  * into several columns, as a common table expression's columns do: each such column is derived exactly too (#496).
  *
  * A view created with this rewrite stores the average in Spark's result type: [[storedColumns]] and
  * [[storedSharedColumns]] recognise its columns from the backing table's schema, so every later refresh keeps them
  * exact. A view created before it stores the average as DOUBLE and keeps that representation, and its DOUBLE
  * derivation, until it is rebuilt.
  */
object ExactDecimalAverage {

  /** The function that evaluates an exact average: `openivm_decimal_average(sum, count, 'DECIMAL(p,s)')`, where the
    * third argument is the type of the averaged argument.
    */
  val FunctionName = "openivm_decimal_average"

  /** Lineage tag of a refresh statement this rewrite changed. */
  val RewriteRule = "exact-decimal-average@1"

  /** Registration for [[org.apache.spark.sql.SparkSessionExtensions.injectFunction]]. */
  val Function: (FunctionIdentifier, ExpressionInfo, Seq[Expression] => Expression) =
    (FunctionIdentifier(FunctionName), new ExpressionInfo(getClass.getName.stripSuffix("$"), FunctionName), build)

  private val DoubleWord = "(?i)\\bDOUBLE\\b".r

  /** Spark's `AVG` over a value of type `argument`. Only its result type, sum type and evaluation are used. */
  private def average(argument: DecimalType): Average = Average(Literal(null, argument))

  /** The type of Spark's `AVG` over a DECIMAL `argument`. */
  def resultType(argument: DecimalType): DecimalType =
    average(argument).dataType.asInstanceOf[DecimalType]

  private def invalid(message: String): AnalysisException =
    new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> s"$FunctionName: $message"))

  /** Spark's `AVG` of a DECIMAL argument, evaluated from its sum and the count of its non-null values. A count of
    * zero, or none, gives NULL; a quotient that overflows the result type gives NULL, or an error under ANSI mode,
    * as Spark's `AVG` does.
    */
  def build(arguments: Seq[Expression]): Expression = arguments match {
    case Seq(sum, count, argument) if argument.foldable && argument.dataType.isInstanceOf[StringType] =>
      val avg = Option(argument.eval()).flatMap(t => Try(CatalystSqlParser.parseDataType(t.toString)).toOption) match {
        case Some(t: DecimalType) => average(t)
        case _                    => throw invalid("the third argument must name the averaged DECIMAL type")
      }
      if (sum.resolved && !(sum.dataType.isInstanceOf[DecimalType] || sum.dataType == NullType))
        throw invalid(s"the sum must be a DECIMAL, not ${sum.dataType.sql}")
      if (count.resolved && !Seq(ByteType, ShortType, IntegerType, LongType, NullType).contains(count.dataType))
        throw invalid(s"the count must be an integer, not ${count.dataType.sql}")
      val (sumBuffer, countBuffer) = avg.aggBufferAttributes match {
        case Seq(s, c) => (s, c)
        case other     => throw new IllegalStateException(s"Unexpected AVG state $other")
      }
      avg.evaluateExpression.transform {
        case a: AttributeReference if a.exprId == sumBuffer.exprId => Cast(sum, sumBuffer.dataType)
        case a: AttributeReference if a.exprId == countBuffer.exprId =>
          Coalesce(Seq(Cast(count, LongType), Literal(0L)))
      }
    case _ =>
      throw invalid("expects a sum, a count and the averaged DECIMAL type")
  }

  /** The averaged argument type of each column of `schema` that stores an exact DECIMAL average, by lowercase
    * name: a DECIMAL column in the result type of Spark's `AVG` over some DECIMAL argument, beside its DECIMAL
    * `openivm_sum_` and BIGINT `openivm_count_`. Only the result and sum types of that `AVG` decide the average.
    * Below a result scale of 38 both follow from the result type, so the argument type returned evaluates it exactly
    * whatever precision and scale the stored sum keeps: a sum of the argument's values casts to `AVG`'s sum type
    * without rounding. Every argument scale from 34 to 38 gives the result scale 38, so there the argument's scale is
    * the stored sum's: `SUM` keeps its argument's scale, and no refresh changes the sum's type.
    */
  def storedColumns(schema: StructType): Map[String, DecimalType] = {
    val types = schema.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    schema.fields.flatMap { field =>
      val name = field.name.toLowerCase(Locale.ROOT)
      (field.dataType, types.get(s"openivm_sum_$name"), types.get(s"openivm_count_$name")) match {
        case (result: DecimalType, Some(sum: DecimalType), Some(LongType)) =>
          Try {
            val precision =
              if (result.precision < DecimalType.MAX_PRECISION) result.precision - 4 else DecimalType.MAX_PRECISION
            DecimalType(precision, if (result.scale < DecimalType.MAX_SCALE) result.scale - 4 else sum.scale)
          }.toOption
            .filter(argument => argument.precision > 0 && average(argument).dataType == result)
            .map(name -> _)
        case _ => None
      }
    }.toMap
  }

  /** The argument type of each other column of `schema` that can store a further exact `AVG` of an argument
    * [[storedColumns]] finds, sharing that average's hidden sum and count (#496): a column of the type the view stores
    * such an average in, when every such average has the same argument. A refresh derives it exactly only where a
    * statement derives it from that hidden sum and count, or restores it as DOUBLE; a view that stores it as DOUBLE
    * keeps its DOUBLE derivation.
    */
  def storedSharedColumns(schema: StructType): Map[String, DecimalType] = {
    val own   = storedColumns(schema)
    val types = schema.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    val arguments = own.toSeq.groupBy { case (column, _) => types(column) }.map { case (stored, averages) =>
      stored -> averages.map(_._2).distinct
    }
    schema.fields.flatMap { field =>
      val name = field.name.toLowerCase(Locale.ROOT)
      if (own.contains(name) || name.startsWith("openivm_")) None
      else arguments.get(field.dataType).collect { case Seq(argument) => name -> argument }
    }.toMap
  }

  /** The averages an initial load of a view stored as `schema` derives exactly: [[storedColumns]] and
    * [[storedSharedColumns]].
    */
  def storedAverages(schema: StructType): Map[String, DecimalType] =
    storedColumns(schema) ++ storedSharedColumns(schema)

  /** The argument type of each output column of an analyzed definition that is exactly `AVG` of a DECIMAL value,
    * without DISTINCT or FILTER, by lowercase name.
    */
  def definitionColumns(plan: LogicalPlan): Map[String, DecimalType] = {
    val inlined = Try(InlineCTE(alwaysInline = true)(plan)).getOrElse(plan)
    val values  = mutable.HashMap.empty[ExprId, Expression]
    inlined.foreach(_.expressions.foreach(_.foreach {
      case alias: Alias => values.getOrElseUpdate(alias.exprId, alias.child)
      case _            =>
    }))
    def argument(id: ExprId, depth: Int): Option[DecimalType] =
      if (depth > 64) None
      else
        values.get(id).flatMap {
          case attribute: Attribute => argument(attribute.exprId, depth + 1)
          case aggregate: AggregateExpression if !aggregate.isDistinct && aggregate.filter.isEmpty =>
            aggregate.aggregateFunction match {
              case avg: Average =>
                avg.child.dataType match {
                  case t: DecimalType => Some(t)
                  case _              => None
                }
              case _ => None
            }
          case _ => None
        }
    inlined.output.flatMap(a => argument(a.exprId, 0).map(a.name.toLowerCase(Locale.ROOT) -> _)).toMap
  }

  private def decimalAverage(e: Expression): Boolean = e match {
    case aggregate: AggregateExpression =>
      aggregate.aggregateFunction match {
        case avg: Average => avg.child.dataType.isInstanceOf[DecimalType]
        case _            => false
      }
    case _ => false
  }

  /** Whether an analyzed definition aggregates a value over an `AVG` of a DECIMAL value without being one, such as
    * `ROUND(AVG(x), 2)`: a build before #497 applied such a function to its DOUBLE derivation of the average.
    */
  def wrapsAverage(plan: LogicalPlan): Boolean = plan.exists {
    case aggregate: Aggregate =>
      aggregate.aggregateExpressions.exists {
        case alias: Alias => !decimalAverage(alias.child) && alias.child.exists(decimalAverage)
        case _            => false
      }
    case _ => false
  }

  /** A DOUBLE derivation of an average: `node` derives it from `sum` and `count`. */
  private final case class Mean(node: Expression, sum: Expression, count: Expression)

  private def doubleOf(e: Expression): Option[Expression] = e match {
    case cast: Cast if cast.dataType == DoubleType => Some(cast.child)
    case _                                         => None
  }

  private def isZero(e: Expression): Boolean = e match {
    case Literal(value: Number, _) => value.longValue() == 0L
    case cast: Cast                => isZero(cast.child)
    case _                         => false
  }

  private def isNull(e: Expression): Boolean = e match {
    case Literal(null, _) => true
    case cast: Cast       => isNull(cast.child)
    case _                => false
  }

  /** OpenIVM's two DOUBLE derivations of an average:
    * `CASE WHEN (count) > (0) THEN (CAST(sum AS DOUBLE) / CAST(count AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END` and
    * `CAST(sum AS DOUBLE) / NULLIF(count, 0)`.
    */
  private def mean(e: Expression): Option[Mean] = e match {
    case c: CaseWhen if c.branches.size == 1 && c.elseValue.exists(isNull) =>
      c.branches.head match {
        case (GreaterThan(count, zero), divide: Divide) if isZero(zero) =>
          (doubleOf(divide.left), doubleOf(divide.right)) match {
            case (Some(sum), Some(divisor)) if divisor == count => Some(Mean(c, sum, count))
            case _                                              => None
          }
        case _ => None
      }
    case divide: Divide =>
      (doubleOf(divide.left), divide.right) match {
        case (Some(sum), f: UnresolvedFunction)
            if f.nameParts.map(_.toLowerCase(Locale.ROOT)) == Seq("nullif") && !f.isDistinct && f.filter.isEmpty &&
              f.arguments.size == 2 && isZero(f.arguments(1)) =>
          Some(Mean(divide, sum, f.arguments.head))
        case _ => None
      }
    case _ => None
  }

  /** Every plan node of a parsed statement, including common table expressions and subqueries. */
  private def nodes(root: LogicalPlan): Seq[LogicalPlan] = {
    val seen = new IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val all  = mutable.ArrayBuffer.empty[LogicalPlan]
    def visit(plan: LogicalPlan): Unit =
      if (seen.put(plan, java.lang.Boolean.TRUE) == null) {
        all += plan
        plan.children.foreach(visit)
        plan.innerChildren.foreach {
          case inner: LogicalPlan => visit(inner)
          case _                  =>
        }
        plan.subqueries.foreach(visit)
      }
    visit(root)
    all.toSeq
  }

  /** The SELECT lists whose items a column list names by position. */
  private def selectLists(plan: LogicalPlan): Seq[Seq[Expression]] = plan match {
    case p: Project          => Seq(p.projectList)
    case a: Aggregate        => Seq(a.aggregateExpressions)
    case u: Union            => u.children.flatMap(selectLists)
    case d: Distinct         => selectLists(d.child)
    case s: Sort             => selectLists(s.child)
    case l: GlobalLimit      => selectLists(l.child)
    case l: LocalLimit       => selectLists(l.child)
    case f: Filter           => selectLists(f.child)
    case h: UnresolvedHaving => selectLists(h.child)
    case w: UnresolvedWith   => selectLists(w.child)
    case _                   => Nil
  }

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)

  /** The columns each value of a parsed statement produces, by identity: an aliased expression, an item of a SELECT
    * list under a column list, and the value an UPDATE, a MERGE or a column-listed INSERT writes into a column.
    */
  private def producedColumns(plans: Seq[LogicalPlan]): IdentityHashMap[Expression, mutable.Set[String]] = {
    val produced = new IdentityHashMap[Expression, mutable.Set[String]]()
    def record(value: Expression, column: String): Unit = {
      val columns = Option(produced.get(value)).getOrElse {
        val created = mutable.Set.empty[String]
        produced.put(value, created)
        created
      }
      columns += lower(column)
    }
    def positional(columns: Seq[String], query: LogicalPlan): Unit =
      selectLists(query)
        .filter(_.size == columns.size)
        .foreach(_.zip(columns).foreach {
          case (alias: Alias, column)           => record(alias.child, column)
          case (alias: UnresolvedAlias, column) => record(alias.child, column)
          case (item, column)                   => record(item, column)
        })
    plans.foreach { plan =>
      plan match {
        case aliases: UnresolvedSubqueryColumnAliases => positional(aliases.outputColumnNames, aliases.child)
        case insert: InsertIntoStatement if insert.userSpecifiedCols.nonEmpty =>
          positional(insert.userSpecifiedCols, insert.query)
        case _ =>
      }
      plan.expressions.foreach(_.foreach {
        case alias: Alias => record(alias.child, alias.name)
        case assignment: Assignment =>
          assignment.key match {
            case key: UnresolvedAttribute => record(assignment.value, key.nameParts.last)
            case _                        =>
          }
        case _ =>
      })
    }
    produced
  }

  /** The column names `e` reads with `prefix`, without the prefix. */
  private def hidden(e: Expression, prefix: String): Set[String] =
    e.collect { case a: UnresolvedAttribute => lower(a.nameParts.last) }
      .filter(_.startsWith(prefix))
      .map(_.stripPrefix(prefix))
      .toSet

  private def hiddenSumOrCount(e: Expression): Set[String] =
    hidden(e, "openivm_sum_") ++ hidden(e, "openivm_count_")

  /** The derivations of the exact averages in a parsed statement, and its remaining DOUBLE derivations of them.
    *
    * `own` maps each average whose own hidden sum and count the view keeps to its argument type, and `shared` each other
    * column that can hold a further `AVG` of one of those arguments (#496). A value reaches each column a plain
    * reference renames it into, as `a AS b`, `a` at `b`'s position under a column list, or `b = a`: a derivation the
    * native compiler computes once and renames derives each exact average it reaches.
    */
  private final class Scan(
      plans: Seq[LogicalPlan],
      produced: IdentityHashMap[Expression, mutable.Set[String]],
      own: Map[String, DecimalType],
      shared: Map[String, DecimalType]
  ) {
    private val values = plans.flatMap(_.expressions.flatMap(_.collect { case e => e }))

    private def producedBy(e: Expression): Set[String] = Option(produced.get(e)).map(_.toSet).getOrElse(Set.empty)

    private val renames: Map[String, Set[String]] = {
      val edges = mutable.HashMap.empty[String, Set[String]]
      produced.forEach { (value, columns) =>
        value match {
          case a: UnresolvedAttribute =>
            val name = lower(a.nameParts.last)
            edges.update(name, edges.getOrElse(name, Set.empty[String]) ++ columns)
          case _ =>
        }
      }
      edges.toMap
    }

    /** `names` and each column they are renamed into, at any depth. */
    private def reach(names: Set[String]): Set[String] = {
      var reached  = names
      var frontier = names
      while (frontier.nonEmpty) {
        frontier = frontier.flatMap(renames.getOrElse(_, Set.empty[String])) -- reached
        reached ++= frontier
      }
      reached
    }

    /** The columns a value is written into, directly or renamed. */
    private def written(e: Expression): Set[String] = reach(producedBy(e))

    private val producers: Map[String, Seq[Expression]] = {
      val byColumn = mutable.HashMap.empty[String, Seq[Expression]]
      produced.forEach((value, columns) =>
        columns.foreach(c => byColumn.update(c, byColumn.getOrElse(c, Nil) :+ value))
      )
      byColumn.toMap
    }

    /** Whether `value` is the hidden column `<prefix><column>`: it reads only that one, it has the text the statement
      * produces that column from, or it is renamed into it.
      */
    private def holds(value: Expression, prefix: String, column: String): Boolean =
      hidden(value, prefix) == Set(column) || producers.getOrElse(s"$prefix$column", Nil).contains(value) ||
        (value match {
          case a: UnresolvedAttribute => reach(Set(lower(a.nameParts.last))).contains(s"$prefix$column")
          case _                      => false
        })

    /** The arguments a derivation averages: those of the averages of `exact` it reaches, and of each own average whose
      * hidden sum and count it divides.
      */
    private def arguments(m: Mean, exact: Map[String, DecimalType]): Set[DecimalType] =
      written(m.node).flatMap(exact.get) ++ own.collect {
        case (column, argument) if holds(m.sum, "openivm_sum_", column) && holds(m.count, "openivm_count_", column) =>
          argument
      }

    private val found = values.flatMap(mean)

    private def restores(column: String): Boolean = values.exists {
      case cast: Cast if cast.dataType == DoubleType =>
        cast.child match {
          case a: UnresolvedAttribute => lower(a.nameParts.last) == column && producedBy(cast).contains(column)
          case _                      => false
        }
      case _ => false
    }

    /** The averages this statement keeps exact: each own one, and each shared column it derives from an own one's
      * hidden sum and count, or restores as DOUBLE.
      */
    val exact: Map[String, DecimalType] = own ++ shared.filter { case (column, argument) =>
      found.exists(m => written(m.node).contains(column) && arguments(m, own) == Set(argument)) || restores(column)
    }

    /** Each derivation of an exact average, with the argument it averages. One written into no column is part of a
      * larger value, and averages the column whose hidden sum or count it reads.
      */
    val means: Seq[(Mean, DecimalType)] = found.flatMap { m =>
      val into = written(m.node)
      val averaged =
        if (into.nonEmpty) { if (into.exists(exact.contains)) arguments(m, exact) else Set.empty[DecimalType] }
        else {
          val read = (hiddenSumOrCount(m.sum) ++ hiddenSumOrCount(m.count)).filter(own.contains)
          if (read.size == 1) Set(own(read.head)) else Set.empty[DecimalType]
        }
      if (averaged.size == 1) Some(m -> averaged.head) else None
    }

    /** The parts of each derivation written only into other columns, such as an AVG a view created before keeps in
      * DOUBLE.
      */
    private val others = {
      val parts = new IdentityHashMap[Expression, java.lang.Boolean]()
      found
        .filter { m =>
          val into = written(m.node)
          into.nonEmpty && !into.exists(exact.contains)
        }
        .foreach(_.node.foreach(part => parts.put(part, java.lang.Boolean.TRUE)))
      parts
    }

    /** A stage that restores an exact average as DOUBLE: `CAST(<column> AS DOUBLE) AS <column>`. */
    val stages: Seq[(Cast, String)] = values.flatMap {
      case cast: Cast if cast.dataType == DoubleType =>
        cast.child match {
          case a: UnresolvedAttribute
              if exact.contains(lower(a.nameParts.last)) && producedBy(cast).contains(lower(a.nameParts.last)) =>
            Some(cast -> lower(a.nameParts.last))
          case _ => None
        }
      case _ => None
    }

    /** The exact averages the statement still derives in DOUBLE: by a derivation it reaches, by a DOUBLE cast of a
      * hidden sum or count, or by any other DOUBLE value it writes into one.
      */
    def residual: Set[String] =
      found.flatMap { m =>
        val into = written(m.node)
        if (into.nonEmpty) into.filter(exact.contains)
        else (hiddenSumOrCount(m.sum) ++ hiddenSumOrCount(m.count)).filter(own.contains)
      }.toSet ++ stages.map(_._2) ++
        values.flatMap {
          case cast: Cast if cast.dataType == DoubleType && !others.containsKey(cast) =>
            hiddenSumOrCount(cast.child).filter(own.contains) ++
              (if (isNull(cast.child)) Set.empty[String] else producedBy(cast).filter(exact.contains))
          case _ => Set.empty[String]
        }
  }

  /** Rewrites the initial load of a view whose definition averages `columns`, a DECIMAL argument type by lowercase
    * output name. A column whose own hidden sum and count the load stores is rewritten, and so is each other one the
    * load derives from such a column's hidden sum and count, as a further AVG of the same argument shares them (#496).
    * Returns `sql` unchanged when it does not parse or derives none of them.
    */
  def rewriteInitialLoad(parser: ParserInterface, sql: String, columns: Map[String, DecimalType]): String =
    rewriteWith(parser, sql, columns, Map.empty, initialLoad = true)

  /** Replaces each DOUBLE derivation in a refresh statement of an exact average in `columns`, a DECIMAL argument
    * type by lowercase name, with Spark's own `AVG` evaluation, and each stage that restores one as DOUBLE with a
    * cast to its exact type. A derivation is recognised by each column it writes, directly or renamed, or, inside a
    * larger value, by the hidden sum and count it reads. Each column of `shared` the statement derives from the hidden
    * sum and count of one of `columns`, or restores, is an exact average too (#496).
    *
    * The result derives no exact average in DOUBLE: this throws `IllegalStateException` rather than return a
    * statement that would round an exact column. Returns `sql` unchanged when it does not parse or derives none.
    */
  def rewrite(
      parser: ParserInterface,
      sql: String,
      columns: => Map[String, DecimalType],
      shared: => Map[String, DecimalType] = Map.empty
  ): String =
    rewriteWith(parser, sql, columns, shared, initialLoad = false)

  /** An average of an `argument` value as `text` computes it, exactly: Spark's own `AVG` of the sum and count of one of
    * OpenIVM's DOUBLE derivations, and `text` itself when it derives nothing in DOUBLE. None when `text` derives the
    * average in DOUBLE some other way.
    */
  def exactDerivation(parser: ParserInterface, text: String, argument: DecimalType): Option[String] =
    if (DoubleWord.findFirstIn(text).isEmpty) Some(text)
    else
      for {
        derived <- Try(parser.parseExpression(text)).toOption
        m       <- mean(derived)
        sum     <- SparkRefreshRewriter.parsedText(text, m.sum, parser)
        count   <- SparkRefreshRewriter.parsedText(text, m.count, parser)
      } yield s"$FunctionName(($sum), ($count), '${argument.sql}')"

  private def rewriteWith(
      parser: ParserInterface,
      sql: String,
      columns: => Map[String, DecimalType],
      shared: => Map[String, DecimalType],
      initialLoad: Boolean
  ): String = {
    if (DoubleWord.findFirstIn(sql).isEmpty) return sql
    val requested = columns
    if (requested.isEmpty) return sql
    val plan     = Try(parser.parsePlan(sql)).getOrElse(return sql)
    val plans    = nodes(plan)
    val produced = producedColumns(plans)
    val own =
      if (!initialLoad) requested
      else {
        val names = mutable.Set.empty[String]
        produced.values().forEach(named => names ++= named)
        requested.filter { case (column, _) =>
          names.contains(s"openivm_sum_$column") && names.contains(s"openivm_count_$column")
        }
      }
    if (own.isEmpty) return sql
    // A definition's further AVG of an argument shares the hidden sum and count of the first.
    val candidates = ((if (initialLoad) requested else Map.empty[String, DecimalType]) ++ shared) -- own.keys
    val scan       = new Scan(plans, produced, own, candidates)
    val exact      = scan.exact
    def text(e: Expression): Option[String] = SparkRefreshRewriter.parsedText(sql, e, parser)
    def span(e: Expression): Option[(Int, Int)] =
      for {
        start <- e.origin.startIndex
        stop  <- e.origin.stopIndex
        whole <- text(e)
        if stop < sql.length && whole == sql.substring(start, stop + 1)
      } yield (start, stop + 1)
    val edits =
      scan.means.flatMap { case (m, argument) =>
        for {
          (start, end) <- span(m.node)
          sum          <- text(m.sum)
          count        <- text(m.count)
        } yield (start, end, s"$FunctionName($sum, $count, '${argument.sql}')")
      } ++ scan.stages.flatMap { case (cast, column) =>
        for {
          (start, end) <- span(cast)
          value        <- text(cast.child)
        } yield (start, end, s"CAST($value AS ${resultType(exact(column)).sql})")
      }
    // Keep the outermost of nested edits; each replaces its whole span.
    val kept = edits.distinct
      .sortBy { case (start, end, _) => (start, -end) }
      .foldLeft(Vector.empty[(Int, Int, String)]) {
        case (outer, edit) if outer.lastOption.exists(_._2 > edit._1) => outer
        case (outer, edit)                                            => outer :+ edit
      }
    val rewritten = kept.reverse.foldLeft(sql) { case (current, (start, end, value)) =>
      current.substring(0, start) + value + current.substring(end)
    }
    if (!initialLoad) {
      val remaining =
        if (kept.isEmpty) scan.residual
        else
          Try {
            val plans = nodes(parser.parsePlan(rewritten))
            new Scan(plans, producedColumns(plans), exact, Map.empty).residual
          }.getOrElse(exact.keySet)
      if (remaining.nonEmpty)
        throw new IllegalStateException(
          s"Cannot maintain the exact DECIMAL average of ${remaining.toSeq.sorted.mkString(", ")}: a refresh " +
            "statement derives it in DOUBLE"
        )
    }
    rewritten
  }
}
