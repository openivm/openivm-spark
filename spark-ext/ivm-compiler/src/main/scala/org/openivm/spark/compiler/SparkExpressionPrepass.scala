package org.openivm.spark.compiler

import java.math.MathContext
import java.nio.charset.StandardCharsets
import java.time.LocalDate
import java.util.Locale

import scala.collection.mutable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  FunctionRegistry,
  SimpleAnalyzer,
  UnresolvedAlias,
  UnresolvedAttribute,
  UnresolvedExtractValue,
  UnresolvedFunction,
  UnresolvedGenerator,
  UnresolvedInlineTable,
  UnresolvedOrdinal,
  UnresolvedStar,
  UnresolvedSubqueryColumnAliases
}
import org.apache.spark.sql.catalyst.expressions.{
  Abs,
  Add,
  Alias,
  Attribute,
  AttributeReference,
  AttributeSet,
  BinaryComparison,
  CaseWhen,
  Cast,
  Coalesce,
  CreateNamedStruct,
  DateAdd,
  DateSub,
  Descending,
  Divide,
  ElementAt,
  Expression,
  ExprId,
  Explode,
  Generator,
  Inline,
  PosExplode,
  Stack,
  GetArrayItem,
  Greatest,
  ILike,
  If,
  In,
  LambdaFunction,
  Least,
  Like,
  Literal,
  Multiply,
  NamePlaceholder,
  ParseToDate,
  ParseToTimestamp,
  RaiseError,
  RLike,
  RegExpReplace,
  Sequence,
  String2TrimExpression,
  StringTrim,
  SubqueryExpression,
  Subtract,
  TimestampAdd,
  UnaryMinus,
  UnaryPositive,
  UnresolvedWindowExpression,
  WindowExpression,
  WindowSpecDefinition,
  UnresolvedNamedLambdaVariable,
  UserDefinedExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Sum}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.{NaturalJoin, UsingJoin}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationRef,
  Distinct,
  Filter,
  Generate,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  Offset,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  Union,
  UnresolvedWith,
  Window,
  WithCTE,
  WithWindowDefinition
}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedHaving, UnresolvedRelation}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  CalendarIntervalType,
  DateType,
  DayTimeIntervalType,
  Decimal,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  NullType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampType
}
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.openivm.spark.common.ExactDecimalAverage
import org.openivm.spark.compiler.SparkExpressionMarker._

private[spark] object SparkExpressionPrepass {
  val RestoredInitialLoadProperty = "_ivm_spark_expression_initial_load_sql"
  final case class Prepared(
      sql: String,
      markers: SparkExpressionMarker,
      supportsNativeCompile: Boolean = true,
      hasPublicationHaving: Boolean = false
  ) {
    def nativeSql: String =
      if (supportsNativeCompile) sql
      else
        throw new OpenIvmCompileException(
          "Spark expression marker cannot wrap a window or subquery operand",
          null
        )
  }
  private final case class Span(start: Int, end: Int)
  private final case class Edit(span: Span, render: Seq[String] => String)
  private final case class LateralEdit(span: Span, input: Span, render: String => String)

  /** Spark's type for a DECIMAL product or quotient of the definition, or a sum or difference of its aggregates that
    * reads a DECIMAL average, whether it computes over aggregates, and its canonical form, which is the same for
    * every spelling of the same arithmetic.
    */
  private final case class DecimalArithmetic(dataType: DecimalType, overAggregates: Boolean, canonical: Expression)

  /** The definition's DECIMAL products and quotients, the argument type of each `AVG` of a DECIMAL and the type of each
    * other DECIMAL aggregate, by span. `wrapped` holds Spark's type for each value of the view's own output rows that
    * computes over a DECIMAL `AVG` without being one, such as `ROUND(AVG(x), 2)`, and `aggregates` the span of every
    * aggregate call.
    */
  private final case class DecimalAnalysis(
      arithmetic: Map[(Int, Int), DecimalArithmetic],
      averages: Map[(Int, Int), DecimalType],
      aggregates: Map[(Int, Int), DecimalType],
      wrapped: Map[(Int, Int), DataType] = Map.empty,
      calls: Set[(Int, Int)] = Set.empty
  )

  /** A cast Spark's analysis adds, for the operand it converts: written out around the operand, innermost type first,
    * or, for a constant, as the value Spark computes for it, keeping a set operation branch's column `name`.
    */
  private final case class ImplicitCast(
      types: Seq[String],
      value: Option[String],
      name: Option[String] = None,
      projection: Option[String] = None
  ) {
    private def named(text: String): String = name.fold(text)(n => s"$text AS `${n.replace("`", "``")}`")
    def render(operand: String): String = projection match {
      case Some(columns) => s"SELECT $columns FROM ($operand) AS openivm_distinct_arm"
      case None          => named(types.foldLeft(operand)((text, dataType) => s"CAST($text AS $dataType)"))
    }
    def constant: Option[String] = value.map(named)
  }

  /** A written set operation branch's select list, with the columns the branch uses before it outputs them: those it
    * deduplicates or groups by, `grouped`, and those another of its columns reads through a lateral alias, `reused`.
    */
  private final case class UnionBranch(list: Seq[Expression], grouped: Set[Int], reused: Set[Int])

  private val resultTypes: Map[String, ResultType] = Map(
    org.openivm.spark.common.FloatingPointBits.FunctionName -> Long,
    "regexp_replace"                                        -> Text,
    "regexp_extract"                                        -> Text,
    "regexp_like"                                           -> Boolean,
    "sha2"                                                  -> Text,
    "to_json"                                               -> Text,
    "lower"                                                 -> Text,
    "split"                                                 -> TextArray,
    "size"                                                  -> Integer,
    "unix_timestamp"                                        -> Long,
    "unix_micros"                                           -> Long,
    "unix_seconds"                                          -> Long,
    "unix_date"                                             -> Integer,
    "xxhash64"                                              -> Long,
    "substring_index"                                       -> Text,
    "encode"                                                -> Binary,
    "raise_error"                                           -> Text,
    "date_format"                                           -> Text,
    // DuckDB has neither; Spark evaluates each, with any format.
    "to_unix_timestamp" -> Long,
    "from_unixtime"     -> Text
  )

  private val timestampLiteralType = """(?i)TIMESTAMP(?:_LTZ)?\b""".r
  private val offsetTimestampText  = """(?is)(['"])[^'"]*[ T]\d{2}:\d{2}[^'"]*(?:Z|[+-]\d{2}(?::?\d{2})?)\s*\1""".r

  private val constantRegexFunctions = Set("regexp_replace", "trim", "lower", "concat", "coalesce", "nullif")

  private val textArrayLambdas = Set("filter", "transform")

  private val allowedFunctions = resultTypes.keySet ++ Set(
    "initcap",
    "named_struct",
    "map",
    "trim",
    "ltrim",
    "rtrim",
    "substring",
    "substr",
    "rpad",
    "lpad",
    "replace",
    "date_add",
    "date_sub",
    "trunc",
    "make_date",
    "to_date",
    "add_months",
    "least",
    "greatest",
    "trunc",
    "unix_date",
    "year",
    "to_timestamp",
    "concat",
    "concat_ws",
    "coalesce",
    "nullif",
    "upper",
    "element_at",
    "from_json",
    "array",
    "sequence",
    "length"
  ) ++ textArrayLambdas
  private def isTemplateFunction(function: UnresolvedFunction, inLambda: Boolean): Boolean =
    function.nameParts.size == 1 && !function.isDistinct && function.filter.isEmpty && !function.ignoreNulls && {
      val name = function.nameParts.head.toLowerCase(Locale.ROOT)
      allowedFunctions.contains(name) || (inLambda && name == "reverse")
    }

  private val allowedNodes = Set(
    "Literal",
    "UnresolvedExtractValue",
    "Cast",
    "RLike",
    "TimestampAdd",
    "Like",
    "ILike",
    "CaseWhen",
    "If",
    "And",
    "Or",
    "Not",
    "IsNull",
    "IsNotNull",
    "EqualTo",
    "EqualNullSafe",
    "GreaterThan",
    "GreaterThanOrEqual",
    "LessThan",
    "LessThanOrEqual",
    "Add",
    "Subtract",
    "Multiply",
    "Divide",
    "Remainder",
    "UnaryMinus",
    "UnaryPositive",
    "BitwiseAnd",
    "BitwiseOr",
    "BitwiseXor",
    "BitwiseNot",
    "In",
    "InSet",
    // `a || b` parses to Concat. Spark and DuckDB both return NULL when any operand is NULL.
    "Concat"
  )

  /** The marker type of a value of `dataType` that computes over a DECIMAL `AVG` (#497). */
  private def wrappedType(dataType: DataType): Option[ResultType] = dataType match {
    case decimal: DecimalType => Some(DecimalNumber(decimal.precision, decimal.scale))
    case IntegerType          => Some(Integer)
    case LongType             => Some(Long)
    case BooleanType          => Some(Boolean)
    case DoubleType           => Some(Float64)
    case StringType           => Some(Text)
    case _                    => None
  }

  private def outputPlan(plan: LogicalPlan): LogicalPlan = plan match {
    case withCtes: UnresolvedWith => outputPlan(withCtes.child)
    case other                    => other
  }

  /** The CTEs the definition never reads: its output reads none of them, directly or through other CTEs. Spark never
    * evaluates them, and the native compiler's initial load omits them. A relation of a CTE's name counts as reading
    * every CTE of that name, so a shadowed or qualified spelling can keep an unread CTE read, but never the reverse.
    */
  private def unreadCtes(root: LogicalPlan): java.util.Set[LogicalPlan] = {
    def identitySet =
      java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]())
    def subqueries(plan: LogicalPlan): Seq[LogicalPlan] =
      (plan.expressions ++ (plan match {
        case named: WithWindowDefinition => named.windowDefinitions.values.toSeq
        case _                           => Nil
      })).flatMap(_.collect { case subquery: SubqueryExpression => subquery.plan })
    def nested(plan: LogicalPlan): Seq[LogicalPlan] =
      plan.children ++ plan.innerChildren.collect { case child: LogicalPlan => child } ++ subqueries(plan)
    val definitions = mutable.ArrayBuffer.empty[(String, LogicalPlan)]
    var opaque      = false
    val collected   = identitySet
    def collect(plan: LogicalPlan): Unit = if (collected.add(plan)) {
      plan match {
        case withCtes: UnresolvedWith =>
          definitions ++= withCtes.innerChildren.collect { case cte: SubqueryAlias =>
            cte.alias.toLowerCase(Locale.ROOT) -> cte
          }
        // A relation named by an expression can read any CTE.
        case other if other.getClass.getSimpleName == "PlanWithUnresolvedIdentifier" => opaque = true
        case _                                                                       =>
      }
      nested(plan).foreach(collect)
    }
    collect(root)
    val read    = identitySet
    val visited = identitySet
    def visit(plan: LogicalPlan): Unit = if (visited.add(plan)) plan match {
      case withCtes: UnresolvedWith => visit(withCtes.child)
      case relation: UnresolvedRelation =>
        relation.multipartIdentifier.lastOption.map(_.toLowerCase(Locale.ROOT)).foreach { name =>
          definitions.foreach { case (defined, cte) => if (defined == name && read.add(cte)) visit(cte) }
        }
      case _ => nested(plan).foreach(visit)
    }
    visit(root)
    val unread = identitySet
    if (!opaque) definitions.foreach { case (_, cte) => if (!read.contains(cte)) unread.add(cte) }
    unread
  }

  // Partition-local ordering alone cannot change the rows stored by an MV.
  def withoutTopLevelLocalSort(sql: String, parsed: LogicalPlan): String =
    outputPlan(parsed) match {
      case sort: Sort if !sort.global && sort.child.getClass.getSimpleName != "PipeOperator" =>
        val span = for {
          start <- sort.origin.startIndex
          stop  <- sort.origin.stopIndex
          last  <- sort.order.lastOption.flatMap(_.origin.stopIndex)
          if start >= 0 && stop == last && stop > start && stop < sql.length
          if sql.regionMatches(true, start, "SORT", 0, 4)
        } yield Span(start, stop + 1)
        span.fold(sql)(s => sql.substring(0, s.start) + sql.substring(s.end))
      case _ => sql
    }

  def prepare(
      originalSql: String,
      caseSensitive: Boolean,
      stableToken: Option[String] = None,
      analyzedPlan: => Option[LogicalPlan] = None
  ): Prepared = {
    val originalPlan = CatalystSqlParser.parsePlan(originalSql)
    val sql          = withoutTopLevelLocalSort(originalSql, originalPlan)
    val parsed       = if (sql == originalSql) originalPlan else CatalystSqlParser.parsePlan(sql)
    val keywordNames = duckdbKeywordNames(sql, parsed, caseSensitive).toVector.sortBy(_.start)
    // The definition's text from `start` to `end`, each name DuckDB would read as a keyword back-quoted.
    def text(start: Int, end: Int): String = {
      val output = new StringBuilder
      var cursor = start
      keywordNames.filter(name => name.start >= start && name.end <= end).foreach { name =>
        output ++= sql.substring(cursor, name.start)
        output ++= "`" + sql.substring(name.start, name.end) + "`"
        cursor = name.end
      }
      output ++= sql.substring(cursor, end)
      output.toString
    }
    val markers                  = new SparkExpressionMarker(opaque = true, stableToken = stableToken)
    val targets                  = mutable.ArrayBuffer.empty[(Expression, ResultType, Int)]
    val structuralEdits          = mutable.LinkedHashMap.empty[Span, String]
    val generators               = mutable.LinkedHashMap.empty[Span, String]
    val lateralGenerators        = mutable.LinkedHashMap.empty[Span, LateralEdit]
    val seedLiterals             = mutable.Map.empty[Span, String]
    var hasGlobalAggregate       = false
    var unsupportedNativeCompile = false
    lazy val sparkGenerators = {
      val spans   = mutable.Map.empty[(Int, Int), Generator]
      val inputs  = mutable.Map.empty[(Int, Int), Seq[Attribute]]
      val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def collectExpression(expr: Expression): Unit = {
        expr match {
          case subquery: SubqueryExpression => collectPlan(subquery.plan)
          case gen: Generator =>
            for (start <- gen.origin.startIndex; stop <- gen.origin.stopIndex)
              spans.update((start, stop), gen)
          case _ =>
        }
        expr.children.foreach(collectExpression)
      }
      def collectPlan(plan: LogicalPlan): Unit = {
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan match {
            case g: Generate =>
              for (start <- g.generator.origin.startIndex; stop <- g.generator.origin.stopIndex)
                inputs.update((start, stop), g.child.output)
            case a: Aggregate if a.groupingExpressions.isEmpty => hasGlobalAggregate = true
            case _                                             =>
          }
          plan.expressions.foreach(collectExpression)
          plan.children.foreach(collectPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(collectPlan)
        }
      }
      analyzedPlan.foreach(collectPlan)
      (spans.toMap, inputs.toMap)
    }
    lazy val coercedCases: Map[(Int, Int), ResultType] = {
      val cases                = mutable.Map.empty[(Int, Int), ResultType]
      val visitedAnalyzedPlans = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()

      def analyzedExpressions(expr: Expression): Unit = {
        expr match {
          case subquery: SubqueryExpression => analyzedPlans(subquery.plan)
          case branch: CaseWhen =>
            val values = branch.branches.map(_._2) ++ branch.elseValue.toSeq
            val inputs = values.map {
              case cast: Cast => cast.child
              case value      => value
            }
            val inputTypes       = inputs.map(_.dataType).toSet
            val timestampAndText = inputTypes.contains(StringType) && inputTypes.contains(TimestampType)
            val result = branch.dataType match {
              case StringType if timestampAndText    => Some(Text)
              case TimestampType if timestampAndText => Some(Timestamp)
              // RAISE_ERROR has no value type. Let Spark keep the complete CASE and
              // its short-circuit semantics instead of giving the error arm a text seed.
              case DoubleType if inputs.exists(_.isInstanceOf[RaiseError]) => Some(Float64)
              case _                                                       => None
            }
            for {
              start <- branch.origin.startIndex
              stop  <- branch.origin.stopIndex
              kind  <- result
            } {
              val span = (start, stop)
              cases.get(span).foreach { existing =>
                if (existing != kind) throw new IllegalArgumentException("Conflicting analyzed CASE result types")
              }
              cases.update(span, kind)
            }
          case _ =>
        }
        expr.children.foreach(analyzedExpressions)
      }
      def analyzedPlans(plan: LogicalPlan): Unit = {
        if (!visitedAnalyzedPlans.containsKey(plan)) {
          visitedAnalyzedPlans.put(plan, java.lang.Boolean.TRUE)
          plan.expressions.foreach(analyzedExpressions)
          plan.children.foreach(analyzedPlans)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(analyzedPlans)
        }
      }
      analyzedPlan.foreach(analyzedPlans)
      cases.toMap
    }

    lazy val textArrayAccesses: Set[(Int, Int)] = {
      val spans   = mutable.Set.empty[(Int, Int)]
      val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def textArray(expr: Expression): Boolean = expr.dataType match {
        case ArrayType(StringType, _) => true
        case _                        => false
      }
      def visitExpression(expr: Expression): Unit = {
        val matches = expr match {
          case item: GetArrayItem => textArray(item.child)
          case item: ElementAt    => textArray(item.left)
          case subquery: SubqueryExpression =>
            visitPlan(subquery.plan)
            false
          case _ => false
        }
        if (matches)
          for (start <- expr.origin.startIndex; stop <- expr.origin.stopIndex) spans += ((start, stop))
        expr.children.foreach(visitExpression)
      }
      def visitPlan(plan: LogicalPlan): Unit = {
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan.expressions.foreach(visitExpression)
          plan.children.foreach(visitPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visitPlan)
        }
      }
      analyzedPlan.foreach(visitPlan)
      spans.toSet
    }

    // The type Spark gives each datetime parse of the definition, by span.
    lazy val parsedDatetimeTypes: Map[(Int, Int), DataType] = {
      val types   = mutable.Map.empty[(Int, Int), DataType]
      val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def visitExpression(expr: Expression): Unit = {
        expr match {
          case subquery: SubqueryExpression => visitPlan(subquery.plan)
          case parse @ (_: ParseToTimestamp | _: ParseToDate) =>
            for (start <- parse.origin.startIndex; stop <- parse.origin.stopIndex)
              types.update((start, stop), parse.dataType)
          case _ =>
        }
        expr.children.foreach(visitExpression)
      }
      def visitPlan(plan: LogicalPlan): Unit = {
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan.expressions.foreach(visitExpression)
          plan.children.foreach(visitPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visitPlan)
        }
      }
      analyzedPlan.foreach(visitPlan)
      types.toMap
    }

    // DuckDB types a DECIMAL product or quotient by its own rules: it widens an operand to the other's width, which
    // can drop fraction digits Spark keeps, and it divides DECIMALs as DOUBLEs. Each one, over rows or over
    // aggregates, therefore reaches it as a marker of the type Spark gives it, and Spark evaluates it as written. An
    // `AVG` of a DECIMAL inside one stays exact as Spark's average of its native sum and count, not OpenIVM's DOUBLE.
    lazy val decimalAnalysis: DecimalAnalysis = {
      val arithmetic = mutable.Map.empty[(Int, Int), DecimalArithmetic]
      val averages   = mutable.Map.empty[(Int, Int), DecimalType]
      val aggregates = mutable.Map.empty[(Int, Int), DecimalType]
      val visited    = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def span(expr: Expression): Option[(Int, Int)] =
        for (start <- expr.origin.startIndex; stop <- expr.origin.stopIndex) yield (start, stop)
      def opaque(expr: Expression): Boolean = !expr.deterministic || expr.exists {
        case _: WindowExpression | _: SubqueryExpression | _: UserDefinedExpression => true
        case _                                                                      => false
      }
      def averagesDecimal(expr: Expression): Boolean = expr.exists {
        case aggregate: AggregateExpression =>
          aggregate.aggregateFunction match {
            case average: Average => average.child.dataType.isInstanceOf[DecimalType]
            case _                => false
          }
        case _ => false
      }
      // The types of the values of a COALESCE, IF, CASE, GREATEST or LEAST before Spark widens them.
      def conditionalValues(conditional: Expression): Seq[DataType] =
        (conditional match {
          case coalesce: Coalesce => coalesce.children
          case branch: If         => Seq(branch.trueValue, branch.falseValue)
          case branch: CaseWhen   => branch.branches.map(_._2) ++ branch.elseValue.toSeq
          case greatest: Greatest => greatest.children
          case least: Least       => least.children
          case _                  => Nil
        }).map {
          case cast: Cast => cast.child.dataType
          case other      => other.dataType
        }
      // Whether Spark's type for a COALESCE, IF, CASE, GREATEST or LEAST rounds the fraction of one of its DECIMAL
      // values.
      def roundsValue(conditional: Expression, result: DecimalType): Boolean =
        conditionalValues(conditional).exists {
          case decimal: DecimalType => decimal.scale > result.scale
          case _                    => false
        }
      // Whether DECIMAL types need more than 38 digits at one type: the most integer digits beside the largest scale.
      def past38(types: Seq[DataType]): Boolean = {
        val decimals = types.collect { case decimal: DecimalType => decimal }
        decimals.exists(_.scale > 0) &&
        decimals.map(decimal => decimal.precision - decimal.scale).max + decimals.map(_.scale).max > 38
      }
      // The native compiler sums a DECIMAL(p, s) in DECIMAL(38, s), and integers in HUGEINT, which meets a DECIMAL as
      // DECIMAL(38, 0). It adds or subtracts two DECIMALs at a common type of their most integer digits and larger
      // scale with a digit for the carry, of at most 38 digits, and casts each operand to it that has another scale or
      // is stored in fewer bits: 16, 32, 64 or 128 for at most 4, 9, 18 or 38 digits. Spark adds its own carry digit
      // to such a cast operand, so where the common type has 38 digits it computes the result with a fractional digit
      // fewer: over DECIMAL(20,10) and DECIMAL(18,8), SUM(e) - SUM(p) as DECIMAL(38,9) where the query keeps
      // DECIMAL(31,10) (#388). Where the common type has fewer digits, Spark computes the same value with more integer
      // digits than the query's type: MAX(e) - MIN(p) as DECIMAL(22,10) where the query keeps DECIMAL(21,10) (#427).
      val analyzed = analyzedPlan
      // Spark's analysis keeps a CTE as one definition that each reference reads, as a derived table's own plan (#489).
      val cteDefinitions: Map[Long, LogicalPlan] = analyzed.toSeq
        .flatMap(_.collectWithSubqueries { case cte: WithCTE => cte.cteDefs.map(d => d.id -> d.child) })
        .flatten
        .toMap
      val computed = mutable.Map.empty[ExprId, Expression]
      val recorded = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def record(plan: LogicalPlan): Unit =
        if (!recorded.containsKey(plan)) {
          recorded.put(plan, java.lang.Boolean.TRUE)
          plan match {
            case window: Window       => window.windowExpressions.foreach(compute)
            case aggregate: Aggregate => aggregate.aggregateExpressions.foreach(compute)
            case project: Project     => project.projectList.foreach(compute)
            case _                    =>
          }
          plan.expressions.foreach(_.foreach {
            case subquery: SubqueryExpression => record(subquery.plan)
            case _                            =>
          })
          plan.children.foreach(record)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(record)
        }
      def compute(named: Expression): Unit = named match {
        case alias: Alias => computed.update(alias.exprId, alias.child)
        case _            =>
      }
      analyzed.foreach(record)
      def asDecimal(dataType: DataType): Option[DecimalType] = dataType match {
        case decimal: DecimalType => Some(decimal)
        case ByteType             => Some(DecimalType(3, 0))
        case ShortType            => Some(DecimalType(5, 0))
        case IntegerType          => Some(DecimalType(10, 0))
        case LongType             => Some(DecimalType(20, 0))
        case _                    => None
      }
      def common(left: DecimalType, right: DecimalType): DecimalType = {
        val scale = math.max(left.scale, right.scale)
        val width = math.max(left.precision - left.scale, right.precision - right.scale) + scale + 1
        DecimalType(math.min(width, DecimalType.MAX_PRECISION), scale)
      }
      def storage(decimal: DecimalType): Int = Seq(4, 9, 18).count(decimal.precision > _)
      // The type the native compiler gives a value it adds or subtracts.
      val nativeTypes = new java.util.IdentityHashMap[Expression, Option[DecimalType]]()
      val rounded     = new java.util.IdentityHashMap[Expression, java.lang.Boolean]()
      val widened     = new java.util.IdentityHashMap[Expression, java.lang.Boolean]()
      def nativeType(expr: Expression): Option[DecimalType] = Option(nativeTypes.get(expr)).getOrElse {
        val found = nativeTypeOf(expr)
        nativeTypes.put(expr, found)
        found
      }
      def nativeTypeOf(expr: Expression): Option[DecimalType] = expr match {
        case aggregate: AggregateExpression =>
          aggregate.aggregateFunction match {
            case sum: Sum =>
              asDecimal(sum.child.dataType).map(input => DecimalType(DecimalType.MAX_PRECISION, input.scale))
            case _ => asDecimal(expr.dataType)
          }
        case window: WindowExpression      => nativeType(window.windowFunction)
        case attribute: AttributeReference => computed.get(attribute.exprId).fold(asDecimal(expr.dataType))(nativeType)
        // The analyzer casts an integer beside a DECIMAL, which the native compiler reads as written.
        case cast: Cast if cast.dataType.isInstanceOf[DecimalType] && !cast.child.dataType.isInstanceOf[DecimalType] =>
          nativeType(cast.child).orElse(asDecimal(expr.dataType))
        case _: Add | _: Subtract if !past38(expr.children.map(_.dataType)) && !nativelyRounded(expr) =>
          (nativeType(expr.children.head), nativeType(expr.children.last)) match {
            case (Some(left), Some(right)) => Some(common(left, right))
            case _                         => asDecimal(expr.dataType)
          }
        case _ => asDecimal(expr.dataType)
      }
      // Whether Spark computes the native compiler's addition or subtraction at another scale than the query's, or
      // one of its operands, which a marker then covers too.
      def nativelyRounded(expr: Expression): Boolean = Option(rounded.get(expr)).map(_.booleanValue).getOrElse {
        val found = roundsNatively(expr)
        rounded.put(expr, java.lang.Boolean.valueOf(found))
        found
      }
      def roundsNatively(expr: Expression): Boolean = (expr, expr.dataType) match {
        case (_: Add | _: Subtract, own: DecimalType) =>
          Seq(expr.children.head, expr.children.last).exists(operand =>
            (operand.isInstanceOf[Add] || operand.isInstanceOf[Subtract]) && nativelyRounded(operand)
          ) || nativeWritten(expr).exists(_.scale != own.scale)
        case _ => false
      }
      // The type at which Spark computes the native compiler's addition or subtraction as the compiler writes it: each
      // operand as it is, or cast to the common type where it has another scale or storage.
      def nativeWritten(expr: Expression): Option[DecimalType] = {
        val operands = Seq(expr.children.head, expr.children.last)
        operands.map(nativeType) match {
          case Seq(Some(left), Some(right)) =>
            val target = common(left, right)
            val written = operands.zip(Seq(left, right)).map { case (operand, native) =>
              if (native.scale == target.scale && storage(native) == storage(target)) asDecimal(operand.dataType)
              else Some(target)
            }
            if (written.exists(_.isEmpty)) None
            else
              expr.withNewChildren(written.flatten.map(t => Literal.create(null, t))).dataType match {
                case decimal: DecimalType => Some(decimal)
                case _                    => None
              }
          case _ => None
        }
      }
      // Whether Spark computes it at the query's scale but with more integer digits, or one of its operands, which a
      // marker then covers too: a cast operand's common type already holds a carry digit, and Spark adds its own. No
      // value changes, but the view would store the column wider than the query's type (#427).
      def nativelyWidened(expr: Expression): Boolean = Option(widened.get(expr)).map(_.booleanValue).getOrElse {
        val found = (expr, expr.dataType) match {
          case (_: Add | _: Subtract, own: DecimalType) if !nativelyRounded(expr) =>
            Seq(expr.children.head, expr.children.last).exists(operand =>
              (operand.isInstanceOf[Add] || operand.isInstanceOf[Subtract]) && nativelyWidened(operand)
            ) || nativeWritten(expr).exists(_.precision != own.precision)
          case _ => false
        }
        widened.put(expr, java.lang.Boolean.valueOf(found))
        found
      }
      // Whether an expression reads a value an aggregate or window computes above its own rows.
      def readsAggregates(expr: Expression): Boolean = expr.exists {
        case attribute: AttributeReference =>
          computed
            .get(attribute.exprId)
            .exists(e => e.exists(_.isInstanceOf[AggregateExpression]) || readsAggregates(e))
        case _ => false
      }
      var projecting = false
      // A condition or an ordering stores no value, so one the native types only widen keeps the native arithmetic.
      var conditional = false
      def visitExpression(expr: Expression): Unit = {
        expr match {
          case subquery: SubqueryExpression => visitPlan(subquery.plan)
          case aggregate: AggregateExpression =>
            (aggregate.aggregateFunction, span(aggregate).orElse(span(aggregate.aggregateFunction))) match {
              case (average: Average, Some(location)) if average.child.dataType.isInstanceOf[DecimalType] =>
                averages.update(location, average.child.dataType.asInstanceOf[DecimalType])
              case (function, Some(location)) if function.resolved =>
                function.dataType match {
                  case decimal: DecimalType => aggregates.update(location, decimal)
                  case _                    =>
                }
              case _ =>
            }
          case _: Multiply | _: Divide if expr.resolved && !opaque(expr) =>
            (expr.dataType, span(expr)) match {
              case (decimal: DecimalType, Some(location)) =>
                arithmetic.update(
                  location,
                  DecimalArithmetic(decimal, expr.exists(_.isInstanceOf[AggregateExpression]), expr.canonicalized)
                )
              case _ =>
            }
          // Spark 4.1 negates a DECIMAL through Scala 2.13's BigDecimal, whose 34-digit context rounds a wider value
          // (SPARK-45438); Spark 3.5 negates exactly. The native compiler negates exactly: it folds a negated constant
          // and moves a negation compared with a constant onto the constant. So a wide negation or `abs` of a constant
          // reaches it as the value Spark computes, and a wide negation compared with a constant as a marker.
          case _: UnaryMinus | _: Abs if expr.resolved && !opaque(expr) =>
            (expr.dataType, span(expr)) match {
              case (decimal: DecimalType, Some(location)) if decimal.precision > MathContext.DECIMAL128.getPrecision =>
                arithmetic.update(
                  location,
                  DecimalArithmetic(decimal, expr.exists(_.isInstanceOf[AggregateExpression]), expr.canonicalized)
                )
              case _ =>
            }
          // Spark 4 widens a DECIMAL and an integer to keep the integer's digits, rounding a DECIMAL fraction that
          // no longer fits 38 digits (SPARK-45905); Spark 3.5 and the native compiler keep the fraction. So a
          // COALESCE, IF, CASE, GREATEST or LEAST whose type rounds one of its values reaches the compiler as a marker
          // of Spark's type. So does one whose DECIMAL values need more than 38 digits at one type, on either line:
          // Spark 3.5 widens them to their larger scale, while the native compiler keeps their integer digits.
          case _: Coalesce | _: If | _: CaseWhen | _: Greatest | _: Least if expr.resolved && !opaque(expr) =>
            (expr.dataType, span(expr)) match {
              case (decimal: DecimalType, Some(location))
                  if roundsValue(expr, decimal) || past38(conditionalValues(expr)) =>
                arithmetic.update(
                  location,
                  DecimalArithmetic(decimal, expr.exists(_.isInstanceOf[AggregateExpression]), expr.canonicalized)
                )
              case _ =>
            }
          // Spark adds or subtracts DECIMALs whose operands need more than 38 digits at one type at the scale that
          // keeps their integer digits. The native compiler casts both operands to DECIMAL(38) at the larger scale
          // instead, which has no room for an INT's ten digits beside DECIMAL(38,30), so the cast returns NULL with
          // ANSI off. Such an addition or subtraction over rows reaches it as a marker of Spark's type, and so does one
          // the native types make Spark compute at another scale, or with more integer digits where the view stores
          // it: over rows, or in a projection of window SUMs or of a derived table's sums. One over aggregates keeps
          // the derivation below, and a HAVING or ORDER BY over them the native arithmetic.
          case _: Add | _: Subtract
              if expr.resolved && !opaque(expr) && !expr.exists(_.isInstanceOf[AggregateExpression]) =>
            (expr.dataType, span(expr)) match {
              case (decimal: DecimalType, Some(location))
                  if past38(expr.children.map(_.dataType)) ||
                    ((nativelyRounded(expr) || !conditional && nativelyWidened(expr)) &&
                      (projecting || !readsAggregates(expr))) =>
                arithmetic.update(location, DecimalArithmetic(decimal, overAggregates = false, expr.canonicalized))
              case _ =>
            }
          case _ =>
        }
        expr.children.foreach(visitExpression)
      }
      def visitPlan(plan: LogicalPlan): Unit = {
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          val (enclosing, enclosingCondition) = (projecting, conditional)
          projecting = plan.isInstanceOf[Project]
          conditional = plan.isInstanceOf[Filter] || plan.isInstanceOf[Join] || plan.isInstanceOf[Sort]
          plan.expressions.foreach(visitExpression)
          projecting = enclosing
          conditional = enclosingCondition
          plan.children.foreach(visitPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visitPlan)
        }
      }
      analyzed.foreach(visitPlan)
      // Refresh derives a sum or difference of aggregates from the aggregates the native compiler keeps, and Spark
      // evaluates it, rounding each step as the definition does. An AVG of a DECIMAL among them is OpenIVM's DOUBLE
      // derivation from its sum and count, though, and the native compiler can cast an operand to a type at which
      // Spark rounds or widens the result. So such a sum or difference among the view's own output rows reaches the
      // native compiler as a marker of Spark's type, like a product, which restores Spark's average and each sum's
      // type.
      // Under another operator, such as a join, it keeps the native arithmetic. The view applies a HAVING, ORDER BY
      // and LIMIT above them to its stored rows, which hold such a value as computed: Spark evaluates the HAVING over
      // the stored outputs, reading one whose arithmetic the clause repeats by its name, so the clause filters on the
      // value Spark computes (#411).
      def outputAggregate(plan: LogicalPlan, applied: Boolean): Option[(Aggregate, Boolean)] = plan match {
        case aggregate: Aggregate => Some(aggregate -> applied)
        case project: Project     => outputAggregate(project.child, applied)
        case filter: Filter       => outputAggregate(filter.child, applied = true)
        case alias: SubqueryAlias => outputAggregate(alias.child, applied)
        case cte: WithCTE         => outputAggregate(cte.plan, applied)
        case ref: CTERelationRef  => cteDefinitions.get(ref.cteId).flatMap(outputAggregate(_, applied))
        case sort: Sort           => outputAggregate(sort.child, applied = true)
        case limit: GlobalLimit   => outputAggregate(limit.child, applied = true)
        case limit: LocalLimit    => outputAggregate(limit.child, applied = true)
        case _                    => None
      }
      analyzed
        .flatMap(outputAggregate(_, applied = false))
        .foreach { case (output, applied) =>
          output.aggregateExpressions.foreach(_.foreach {
            case expr @ (_: Add | _: Subtract)
                if expr.resolved && !opaque(expr) && ((!applied && averagesDecimal(expr)) ||
                  (expr.exists(_.isInstanceOf[AggregateExpression]) &&
                    (nativelyRounded(expr) || nativelyWidened(expr)))) =>
              (expr.dataType, span(expr)) match {
                case (decimal: DecimalType, Some(location)) =>
                  arithmetic.update(location, DecimalArithmetic(decimal, overAggregates = true, expr.canonicalized))
                case _ =>
              }
            case _ =>
          })
        }
      // Refresh evaluates an aggregate under another operator, such as a join, a union or a window, or in a subquery,
      // in Spark from its rows. So a sum or difference of its aggregates that the native types round or widen, or one
      // of a DECIMAL AVG, reaches the native compiler as a marker of Spark's type too (#489). The aggregate the view
      // outputs keeps the markers above, through any HAVING, whichever its arithmetic takes.
      def rootAggregate(plan: LogicalPlan): Option[Aggregate] = plan match {
        case aggregate: Aggregate => Some(aggregate)
        case project: Project     => rootAggregate(project.child)
        case filter: Filter       => rootAggregate(filter.child)
        case alias: SubqueryAlias => rootAggregate(alias.child)
        case cte: WithCTE         => rootAggregate(cte.plan)
        case ref: CTERelationRef  => cteDefinitions.get(ref.cteId).flatMap(rootAggregate)
        case sort: Sort           => rootAggregate(sort.child)
        case limit: GlobalLimit   => rootAggregate(limit.child)
        case limit: LocalLimit    => rootAggregate(limit.child)
        case _                    => None
      }
      val outputs    = analyzed.flatMap(rootAggregate).toSeq
      val recomputed = mutable.Map.empty[(Int, Int), DecimalArithmetic]
      analyzed.toSeq
        .flatMap(_.collectWithSubqueries { case aggregate: Aggregate => aggregate })
        .filterNot(aggregate => outputs.exists(_ eq aggregate))
        .foreach(_.aggregateExpressions.foreach(_.foreach {
          case expr @ (_: Add | _: Subtract)
              if expr.resolved && !opaque(expr) && expr.exists(_.isInstanceOf[AggregateExpression]) &&
                (averagesDecimal(expr) || nativelyRounded(expr) || nativelyWidened(expr)) =>
            (expr.dataType, span(expr)) match {
              case (decimal: DecimalType, Some(location)) if !arithmetic.contains(location) =>
                recomputed.update(location, DecimalArithmetic(decimal, overAggregates = true, expr.canonicalized))
              case _ =>
            }
          case _ =>
        }))
      arithmetic ++= recomputed
      // Spark reads a HAVING of such an aggregate that repeats one of its outputs as that output, but the native
      // compiler evaluates the clause as written, so the repeat takes the output's marker and filters Spark's value.
      def spelled(location: (Int, Int)): String =
        sql.substring(location._1, location._2 + 1).filterNot(_.isWhitespace).toLowerCase(Locale.ROOT)
      def within(location: (Int, Int), outer: (Int, Int)): Boolean =
        location._1 >= outer._1 && location._2 <= outer._2
      def written(plan: LogicalPlan): Seq[LogicalPlan] =
        plan +: (plan.children ++ plan.innerChildren.collect { case child: LogicalPlan => child } ++
          plan.expressions.flatMap(_.collect { case subquery: SubqueryExpression => subquery.plan })).flatMap(written)
      written(parsed).foreach {
        case having: UnresolvedHaving =>
          val block    = having.child.expressions.flatMap(span)
          val repeated = recomputed.filter { case (location, _) => block.exists(within(location, _)) }
          having.havingCondition.foreach {
            case repeat @ (_: Add | _: Subtract) =>
              span(repeat).filterNot(arithmetic.contains).foreach { location =>
                repeated
                  .collectFirst { case (marked, found) if spelled(marked) == spelled(location) => found }
                  .foreach(found => arithmetic.update(location, found))
              }
            case _ =>
          }
        case _ =>
      }
      // The native compiler applies any other function of a DECIMAL AVG, such as ROUND, CAST, COALESCE or a comparison,
      // to its DOUBLE derivation of the average, which a boundary rounds the other way than Spark's exact average. So
      // each value of the view's own output rows that computes over such an average without being one reaches it as a
      // marker of Spark's type, which evaluates the value over Spark's average of the native sum and count (#497).
      // Where no marker carries the value's type, such as a SMALLINT or a FLOAT, each outermost operand over such an
      // average that one carries does, down to the average itself.
      // The view applies an ORDER BY and LIMIT to its stored rows, so an ordering by output names or positions alone
      // orders the exact values the view stores. An ordering that computes, which the native compiler relates to the
      // outputs it repeats, keeps the native evaluation of every such value, and so does a HAVING.
      val wrapped = mutable.Map.empty[(Int, Int), DataType]
      def carried(value: Expression): Seq[Expression] =
        if (wrappedType(value.dataType).isDefined) Seq(value)
        else value.children.filter(averagesDecimal).flatMap(carried)
      def location(value: Expression): Option[(Int, Int)] = value match {
        case aggregate: AggregateExpression => span(aggregate).orElse(span(aggregate.aggregateFunction))
        case _                              => span(value)
      }
      def parsedPlans(plan: LogicalPlan): Seq[LogicalPlan] =
        plan +: (plan.children ++ plan.innerChildren.collect { case child: LogicalPlan => child } ++
          plan.expressions.flatMap(_.collect { case subquery: SubqueryExpression => subquery.plan }))
          .flatMap(parsedPlans)
      val ordersByName = parsedPlans(parsed).forall {
        case sort: Sort =>
          sort.order.forall(_.child match {
            case _: UnresolvedAttribute  => true
            case Literal(_, IntegerType) => true
            case _                       => false
          })
        case _ => true
      }
      def wrappingAggregate(plan: LogicalPlan): Option[Aggregate] = plan match {
        case aggregate: Aggregate               => Some(aggregate)
        case project: Project                   => wrappingAggregate(project.child)
        case alias: SubqueryAlias               => wrappingAggregate(alias.child)
        case cte: WithCTE                       => wrappingAggregate(cte.plan)
        case ref: CTERelationRef                => cteDefinitions.get(ref.cteId).flatMap(wrappingAggregate)
        case sort: Sort if ordersByName         => wrappingAggregate(sort.child)
        case limit: GlobalLimit if ordersByName => wrappingAggregate(limit.child)
        case limit: LocalLimit if ordersByName  => wrappingAggregate(limit.child)
        case _                                  => None
      }
      analyzed
        .flatMap(wrappingAggregate)
        .foreach { output =>
          output.aggregateExpressions.foreach {
            case alias: Alias =>
              val value = alias.child
              val average = value match {
                case aggregate: AggregateExpression => aggregate.aggregateFunction.isInstanceOf[Average]
                case _                              => false
              }
              val plain = value.collect { case aggregate: AggregateExpression => aggregate }.forall { aggregate =>
                !aggregate.isDistinct && aggregate.filter.isEmpty
              }
              if (!average && plain && value.resolved && !opaque(value) && averagesDecimal(value))
                carried(value).foreach { operand =>
                  location(operand).filterNot(arithmetic.contains).foreach(wrapped.update(_, operand.dataType))
                }
            case _ =>
          }
        }
      val calls = analyzed.toSeq
        .flatMap(_.collectWithSubqueries { case plan => plan.expressions })
        .flatten
        .flatMap(_.collect { case aggregate: AggregateExpression =>
          span(aggregate).orElse(span(aggregate.aggregateFunction))
        })
        .flatten
        .toSet
      DecimalAnalysis(arithmetic.toMap, averages.toMap, aggregates.toMap, wrapped.toMap, calls)
    }

    def sourceSpan(expr: Expression): Option[(Int, Int)] =
      for (start <- expr.origin.startIndex; stop <- expr.origin.stopIndex) yield (start, stop)

    // References to the same CTE can have fresh ExprIds (e.g. a self join). Map each reader's
    // resolved attributes back by ordinal. Unknown operators may observe the entire row.
    lazy val unreadProjections = analyzedPlan
      .collect {
        case root: WithCTE if root.resolved =>
          val demanded = mutable.Map.empty[Long, Set[Int]]
          def visit(plan: LogicalPlan, needed: AttributeSet): Unit = {
            plan.subqueries.foreach(q => visit(q, q.outputSet))
            plan match {
              case ref: CTERelationRef =>
                val used = ref.output.indices.filter(i => needed.contains(ref.output(i)))
                demanded.update(ref.cteId, demanded.getOrElse(ref.cteId, Set.empty[Int]) ++ used)
              case _ if plan.subqueries.nonEmpty => plan.children.foreach(child => visit(child, child.outputSet))
              case _: Project | _: Aggregate =>
                plan.children.foreach(child => visit(child, plan.references))
              case _: SubqueryAlias | _: Filter | _: Join =>
                val used = needed ++ plan.references
                plan.children.foreach(child => visit(child, used))
              case _ => plan.children.foreach(child => visit(child, child.outputSet))
            }
          }
          visit(root, root.outputSet)
          root.cteDefs.flatMap { definition =>
            def projections(plan: LogicalPlan): Seq[Alias] = plan match {
              case a: SubqueryAlias => projections(a.child)
              case p: Project       => p.projectList.collect { case a: Alias => a }
              case _                => Nil
            }
            demanded.get(definition.id).toSeq.flatMap { used =>
              val required = definition.output.zipWithIndex.collect { case (a, i) if used(i) => a.exprId }.toSet
              projections(definition.child)
                .filter(a => !required(a.exprId) && a.origin.sqlText.contains(originalSql))
                .flatMap(sourceSpan)
            }
          }.toSet
      }
      .getOrElse(Set.empty[(Int, Int)])

    def decimalArithmetic(expr: Expression): Option[DecimalArithmetic] =
      sourceSpan(expr).flatMap(decimalAnalysis.arithmetic.get)

    // The template splices every other call it cannot rewrite as a native input of the marker.
    def canTemplateArithmetic(expr: Expression): Boolean = expr match {
      case _: UnresolvedAttribute                                           => true
      case f: UnresolvedFunction if isTemplateFunction(f, inLambda = false) => f.children.forall(canTemplateArithmetic)
      case _: UnresolvedFunction                                            => true
      case _: WindowExpression | _: UnresolvedWindowExpression              => true
      case other if allowedNodes.contains(other.getClass.getSimpleName) => other.children.forall(canTemplateArithmetic)
      case _                                                            => false
    }

    def normalized(name: String): String = if (caseSensitive) name else name.toLowerCase(Locale.ROOT)
    val keyRefs                          = mutable.Set.empty[String]
    val otherRefs                        = mutable.Set.empty[String]
    val aliasCounts                      = mutable.Map.empty[String, Int].withDefaultValue(0)
    val starOwners                       = mutable.ArrayBuffer.empty[Set[String]]
    var hasStar                          = false
    var unsupportedPlan                  = false
    val scannedPlans                     = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()

    val rootOutput = outputPlan(parsed)

    def scanExpression(expr: Expression, allowMaxBy: Boolean = false): Unit = expr match {
      case _: UnresolvedStar => hasStar = true
      case other
          if (other.getClass.getSimpleName.startsWith("Unresolved") &&
            other.getClass.getSimpleName.contains("Star")) || other.getClass.getSimpleName == "UnresolvedRegex" =>
        hasStar = true
      case attr: UnresolvedAttribute =>
        attr.nameParts.foreach(part => otherRefs += normalized(part))
      case alias: Alias =>
        val name = normalized(alias.name)
        aliasCounts.update(name, aliasCounts(name) + 1)
        scanExpression(alias.child, allowMaxBy)
      case function: UnresolvedFunction
          if allowMaxBy && function.nameParts.size == 1 && function.nameParts.head.equalsIgnoreCase("max_by") &&
            function.arguments.size == 2 && !function.isDistinct && function.filter.isEmpty && !function.ignoreNulls =>
        scanExpression(function.arguments.head)
        scanOrdering(function.arguments(1))
      case subquery: SubqueryExpression =>
        unsupportedPlan = true
        scanPlan(subquery.plan)
        subquery.children.foreach(child => scanExpression(child))
      case other => other.children.foreach(child => scanExpression(child, allowMaxBy))
    }

    // Only direct or nested-struct MAX_BY keys are safe; arbitrary expressions may compare structs natively.
    def scanOrdering(expr: Expression): Unit = expr match {
      case attr: UnresolvedAttribute if attr.nameParts.size == 1 =>
        keyRefs += normalized(attr.nameParts.head)
      case struct: CreateNamedStruct =>
        struct.valExprs.foreach {
          case alias: Alias => scanOrdering(alias.child)
          case value        => scanOrdering(value)
        }
      case function: UnresolvedFunction
          if function.nameParts.size == 1 && function.nameParts.head.equalsIgnoreCase("named_struct") &&
            function.arguments.size % 2 == 0 =>
        function.arguments.grouped(2).foreach { pair =>
          scanExpression(pair.head)
          scanOrdering(pair(1))
        }
      case other => scanExpression(other)
    }

    def scanPlan(plan: LogicalPlan): Unit =
      if (!scannedPlans.containsKey(plan)) {
        scannedPlans.put(plan, java.lang.Boolean.TRUE)
        plan match {
          case project: Project =>
            val structAliases = project.projectList.flatMap {
              case alias: Alias
                  if alias.child.isInstanceOf[CreateNamedStruct] ||
                    (alias.child match {
                      case f: UnresolvedFunction =>
                        f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("named_struct")
                      case _ => false
                    }) =>
                Some(normalized(alias.name))
              case _ => None
            }.toSet
            project.projectList.foreach {
              case _: UnresolvedStar if project eq rootOutput => hasStar = true
              case _: UnresolvedStar                          => starOwners += structAliases
              case attr: UnresolvedAttribute if (project ne rootOutput) && attr.nameParts.size == 1 =>
              case alias: Alias if project eq rootOutput =>
                otherRefs += normalized(alias.name)
                scanExpression(alias)
              case expr => scanExpression(expr)
            }
          case join: Join =>
            join.joinType match {
              case _: NaturalJoin | _: UsingJoin => unsupportedPlan = true
              case _                             =>
            }
            join.expressions.foreach(expr => scanExpression(expr))
          case other =>
            if (
              !Set("UnresolvedWith", "SubqueryAlias", "UnresolvedRelation", "Aggregate", "Filter", "OneRowRelation")
                .contains(other.getClass.getSimpleName)
            ) unsupportedPlan = true
            val isAggregate = other.getClass.getSimpleName == "Aggregate"
            other.expressions.foreach(expr => scanExpression(expr, allowMaxBy = isAggregate))
        }
        plan.children.foreach(scanPlan)
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(scanPlan)
      }

    scanPlan(parsed)
    val safeKeyAliases =
      if (hasStar || unsupportedPlan) Set.empty[String]
      else keyRefs.diff(otherRefs).filter(name => aliasCounts(name) == 1 && starOwners.forall(_.contains(name))).toSet

    def canTemplate(expr: Expression): Boolean = {
      def eligible(node: Expression, inLambda: Boolean): Boolean = node match {
        case _: UnresolvedAttribute | _: UnresolvedNamedLambdaVariable => true
        case lambda: LambdaFunction                                    => eligible(lambda.function, inLambda = true)
        case trim: String2TrimExpression                               => trim.children.forall(eligible(_, inLambda))
        case struct: CreateNamedStruct =>
          struct.valExprs.forall {
            case alias: Alias => eligible(alias.child, inLambda)
            case other        => eligible(other, inLambda)
          }
        case f: UnresolvedFunction => isTemplateFunction(f, inLambda) && f.children.forall(eligible(_, inLambda))
        case other =>
          allowedNodes.contains(other.getClass.getSimpleName) && other.children.forall(eligible(_, inLambda))
      }
      eligible(expr, inLambda = false)
    }

    def coercedCaseCandidate(branch: CaseWhen): Boolean = {
      def operand(value: Expression): Boolean = value match {
        case _: UnresolvedAttribute => true
        case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("raise_error") =>
          canTemplate(branch)
        case _ => false
      }
      branch.branches.size == 1 && operand(branch.branches.head._2) && branch.elseValue.exists(operand)
    }

    def textArrayAccess(expr: Expression, array: Expression): Boolean = {
      val knownArray = array match {
        case f: UnresolvedFunction if f.nameParts.size == 1 =>
          val name = f.nameParts.head.toLowerCase(Locale.ROOT)
          name == "split" || (name == "from_json" && f.arguments.lift(1).exists {
            case literal: Literal if literal.dataType == StringType && literal.value != null =>
              literal.value.toString.matches("(?i)array\\s*<\\s*string\\s*>")
            case _ => false
          })
        case _ => false
      }
      knownArray || (for {
        start <- expr.origin.startIndex
        stop  <- expr.origin.stopIndex
      } yield textArrayAccesses.contains((start, stop))).contains(true)
    }

    def isArrayLambda(expr: Expression): Boolean = expr match {
      case f: UnresolvedFunction if f.nameParts.size == 1 =>
        textArrayLambdas.contains(f.nameParts.head.toLowerCase(Locale.ROOT)) &&
        f.arguments.lift(1).exists(_.isInstanceOf[LambdaFunction])
      case _ => false
    }

    def needsSparkPattern(expr: Expression, pattern: Expression, escapeChar: Char): Boolean =
      escapeChar != '\\' || (pattern match {
        case literal: Literal =>
          // An explicit ESCAPE '\\' has the same Catalyst escapeChar as an implicit default.
          val explicitEscape = expr.origin.stopIndex.exists(stop => literal.origin.stopIndex.exists(_ < stop))
          explicitEscape || Option(literal.value).exists(_.toString.contains('\\'))
        case _ => true
      })

    // Keep relational operands in the native query rather than hiding them in a scalar template.
    def hasRelationalOperand(expr: Expression): Boolean = expr.exists {
      case _: WindowExpression | _: UnresolvedWindowExpression | _: SubqueryExpression => true
      case _                                                                           => false
    }

    // The native compiler types DECIMAL arithmetic over a window aggregate by its own rules, dividing in DOUBLE, while
    // Spark keeps a DECIMAL (#398). Such arithmetic takes a marker of Spark's type whose native inputs are the window
    // aggregates themselves, so the native compiler still computes each window and Spark evaluates the arithmetic.
    def windowArithmetic(expr: Expression): Boolean =
      (expr.isInstanceOf[Multiply] || expr.isInstanceOf[Divide] || expr.isInstanceOf[Add] ||
        expr.isInstanceOf[Subtract]) &&
        !expr.exists(_.isInstanceOf[SubqueryExpression]) && expr.exists {
          case _: WindowExpression | _: UnresolvedWindowExpression => true
          case _                                                   => false
        }

    // A datetime parse that reads its format from each row. The native compiler parses with one constant format, so
    // Spark evaluates the call at the type it gives it; a TIMESTAMP_NTZ, which no marker carries, still fails.
    def perRowFormat(expr: Expression): Boolean = expr match {
      case f: UnresolvedFunction =>
        f.nameParts.size == 1 && !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls && f.arguments.size == 2 &&
        Set("to_timestamp", "try_to_timestamp", "to_timestamp_ltz", "to_date").contains(
          f.nameParts.head.toLowerCase(Locale.ROOT)
        ) && !isSparkConstant(f.arguments(1))
      case _ => false
    }

    def parsedDatetime(f: UnresolvedFunction): Option[ResultType] =
      sourceSpan(f).flatMap(parsedDatetimeTypes.get).collect {
        case TimestampType => Timestamp
        case DateType      => DateValue
      }

    // Each value of the view's output rows over a DECIMAL AVG reaches the native compiler as a marker of Spark's type
    // (#497) when Spark can evaluate it over the native aggregates it reads: an aggregate call is an input of the
    // marker, and each other call stays a Spark call.
    def aggregateCall(f: UnresolvedFunction): Boolean = sourceSpan(f).exists(decimalAnalysis.calls.contains)

    // Whether a call reads a DECIMAL AVG outside a window: an arithmetic marker evaluates such a call in Spark, over
    // Spark's average, instead of taking the native compiler's value of the call (#497).
    def overDecimalAverage(expr: Expression): Boolean = expr match {
      case _: WindowExpression | _: UnresolvedWindowExpression                              => false
      case f: UnresolvedFunction if sourceSpan(f).exists(decimalAnalysis.averages.contains) => true
      case other => other.children.exists(overDecimalAverage)
    }

    def canTemplateWrapped(expr: Expression): Boolean = expr match {
      case f: UnresolvedFunction if aggregateCall(f) => true
      case f: UnresolvedFunction => !f.isDistinct && f.filter.isEmpty && f.children.forall(canTemplateWrapped)
      case _: UnresolvedAttribute | _: Literal => true
      case other => allowedNodes.contains(other.getClass.getSimpleName) && other.children.forall(canTemplateWrapped)
    }

    def wrappedAverage(expr: Expression): Option[ResultType] =
      sourceSpan(expr)
        .flatMap(decimalAnalysis.wrapped.get)
        .filter(_ => canTemplateWrapped(expr))
        .flatMap(wrappedType)

    def targetCandidate(expr: Expression): Option[ResultType] = expr match {
      case arithmetic @ (_: Multiply | _: Divide | _: Add | _: Subtract)
          if (!hasRelationalOperand(arithmetic) || windowArithmetic(arithmetic)) &&
            canTemplateArithmetic(arithmetic) =>
        decimalArithmetic(arithmetic).map(found => DecimalNumber(found.dataType.precision, found.dataType.scale))
      case negation
          if (negation.isInstanceOf[UnaryMinus] || isAbsCall(negation)) && decimalArithmetic(negation).isDefined &&
            isSparkConstant(negation) =>
        decimalArithmetic(negation).map(found => DecimalNumber(found.dataType.precision, found.dataType.scale))
      case trim: String2TrimExpression if !trim.exists(_.isInstanceOf[WindowExpression]) => Some(Text)
      case _: RLike                                                                      => Some(Boolean)
      case like: Like if needsSparkPattern(like, like.right, like.escapeChar)            => Some(Boolean)
      case like: ILike if needsSparkPattern(like, like.right, like.escapeChar)           => Some(Boolean)
      case _: TimestampAdd                                                               => Some(Timestamp)
      case item: UnresolvedExtractValue if textArrayAccess(item, item.child)             => Some(Text)
      case f: UnresolvedFunction if f.nameParts.size == 1 =>
        val name = f.nameParts.head.toLowerCase(Locale.ROOT)
        if (name == "element_at") {
          if (f.arguments.headOption.exists(arg => textArrayAccess(f, arg))) Some(Text) else None
        } else if (
          name == "concat_ws" && f.arguments.exists(isArrayLambda) &&
          !f.arguments.exists(_.exists {
            case lambda: LambdaFunction => !canTemplate(lambda)
            case _                      => false
          })
        ) Some(Text)
        else if (name == "trunc" && f.arguments.size == 2) Some(DateValue)
        else if (name == "initcap" && f.arguments.size == 1 && f.arguments.forall(isSparkConstant)) Some(Text)
        else if (Set("date_add", "date_sub").contains(name) && canTemplate(f)) Some(DateValue)
        else if (perRowFormat(f)) parsedDatetime(f)
        else resultTypes.get(name)
      case _ => None
    }

    // A wide negation compared with a constant reaches the native compiler as a marker it cannot move.
    def comparedNegation(operand: Expression, other: Expression): Option[(Expression, ResultType)] = operand match {
      case positive: UnaryPositive => comparedNegation(positive.child, other)
      case negation: UnaryMinus =>
        decimalArithmetic(negation)
          .filter(_ =>
            !hasRelationalOperand(negation) && canTemplateArithmetic(negation) && !isSparkConstant(negation) &&
              isSparkConstant(other)
          )
          .map(found => negation -> DecimalNumber(found.dataType.precision, found.dataType.scale))
      case _ => None
    }

    def conditionalCall(expr: Expression): Boolean = expr match {
      case f: UnresolvedFunction =>
        f.nameParts.size == 1 &&
        Set("coalesce", "ifnull", "if", "greatest", "least").contains(f.nameParts.head.toLowerCase(Locale.ROOT)) &&
        !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls
      case _ => false
    }

    // A COALESCE, IFNULL, IF, CASE, GREATEST or LEAST whose Spark type rounds one of its DECIMAL values.
    def widenedConditional(expr: Expression): Option[ResultType] = expr match {
      case _: CaseWhen | _: If | _: UnresolvedFunction
          if !expr.isInstanceOf[UnresolvedFunction] || conditionalCall(expr) =>
        decimalArithmetic(expr)
          .filter(_ => !hasRelationalOperand(expr) && expr.children.forall(canTemplateArithmetic))
          .map(found => DecimalNumber(found.dataType.precision, found.dataType.scale))
      case _ => None
    }

    var nextScope    = 0
    val visitedPlans = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    // The native compiler may omit an unread CTE or prune individual projections.
    val unreadDefinitions = unreadCtes(parsed)
    val unreadScopes      = mutable.Set.empty[Int]

    def hasOrigin(expr: Expression): Boolean = expr.origin.startIndex.isDefined && expr.origin.stopIndex.isDefined

    def hasCompleteSpan(expr: Expression): Boolean = !expr.exists(node => !hasOrigin(node))

    def canTemplateGeneratorInput(expr: Expression): Boolean =
      canTemplate(expr) && (expr.isInstanceOf[Literal] || hasCompleteSpan(expr))

    def nativeDateBound(expr: Expression): Option[String] = expr match {
      case a: UnresolvedAttribute if hasOrigin(a) =>
        val span = expressionSpan(sql, a)
        Some(text(span.start, span.end))
      case c: Cast if c.dataType == DateType =>
        val cast = if (c.isTryCast) "TRY_CAST" else "CAST"
        nativeDateBound(c.child).map(arg => s"$cast($arg AS DATE)")
      case l: Literal if l.dataType == DateType => Some(l.sql)
      case f: UnresolvedFunction if f.nameParts.size == 1 && !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls =>
        val name = f.nameParts.head.toLowerCase(Locale.ROOT)
        (name, f.arguments.toList) match {
          case ("to_date", arg :: Nil) => nativeDateBound(arg).map(date => s"CAST($date AS DATE)")
          case ("current_date", Nil)   => Some("current_date()")
          case ("date_add" | "date_sub", arg :: (offset: Literal) :: Nil) if offset.dataType == IntegerType =>
            nativeDateBound(arg).map(date => s"$name($date, ${offset.sql})")
          case ("least" | "greatest" | "coalesce", args) if args.nonEmpty =>
            val bounds = args.flatMap(nativeDateBound)
            if (bounds.size == args.size) Some(s"$name(${bounds.mkString(", ")})") else None
          case _ => None
        }
      case _ => None
    }

    def analyzedGenerator(generator: Expression): Option[Generator] =
      for {
        start <- generator.origin.startIndex
        stop  <- generator.origin.stopIndex
        gen   <- sparkGenerators._1.get((start, stop))
      } yield gen

    def dailySeries(generator: Expression): Option[String] = {
      for {
        gen <- analyzedGenerator(generator).collect { case g: Explode => g }
        if (gen.child.dataType match {
          case ArrayType(DateType, _) => true
          case _                      => false
        })
        sequence <- generator.children.toList match {
          case (f: UnresolvedFunction) :: Nil
              if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("sequence") && f.arguments.size == 3 &&
                !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls =>
            Some(f)
          case _ => None
        }
        if hasCompleteSpan(sequence.arguments(2))
        step = expressionSpan(sql, sequence.arguments(2))
        if sql.substring(step.start, step.end).trim.matches("(?i)INTERVAL(?:\\s*'1'|\\s+1)\\s+DAY")
        lo <- nativeDateBound(sequence.arguments.head)
        hi <- nativeDateBound(sequence.arguments(1))
      } yield {
        if (
          !hasGlobalAggregate && generator.isInstanceOf[UnresolvedFunction] &&
          sequence.arguments.take(2).forall(_.isInstanceOf[UnresolvedAttribute])
        ) {
          val bounds = sequence.arguments.take(2).map { arg =>
            val span = expressionSpan(sql, arg)
            val args = mutable.ArrayBuffer.empty[String]
            // Both arguments are attribute leaves; template still validates source spans and case-sensitive names.
            val body = template(sql, arg, span, args, caseSensitive, text, e => e.sql)
            markers.encode(args.toSeq, DateBound)(body)
          }
          s"CAST(UNNEST(GENERATE_SERIES(${bounds.mkString(", ")}, to_days(1))) AS DATE)"
        } else markers.dailyDateSeries(lo, hi)
      }
    }

    def staticSequence(generator: Expression): Option[String] = {
      def selected(expr: Expression): Option[Sequence] = expr match {
        case seq: Sequence => Some(seq)
        case c: CaseWhen if c.branches.forall(_._1.foldable) =>
          c.branches
            .collectFirst { case (condition, value) if condition.eval() == true => value }
            .orElse(c.elseValue)
            .flatMap(selected)
        case _ => None
      }
      def oneDay(step: Expression): Boolean = step.foldable && ((step.dataType, step.eval()) match {
        case (_: DayTimeIntervalType, us: Long) => us == 86400000000L
        case (CalendarIntervalType, interval: CalendarInterval) =>
          interval.months == 0 && interval.days == 1 && interval.microseconds == 0L
        case _ => false
      })
      val candidate = for {
        gen <- analyzedGenerator(generator).collect { case g: Explode => g }
        if generator.children.size == 1 && generator.children.forall(child =>
          canTemplate(child) && !child.exists {
            case f: UnresolvedFunction => f.nameParts.exists(_.equalsIgnoreCase("raise_error"))
            case _                     => false
          }
        )
        if gen.child.foldable
        seq <- selected(gen.child)
        series <- (seq.start.dataType, seq.start.eval(), seq.stop.eval()) match {
          case (DateType, lo: Int, hi: Int) if lo <= hi && seq.stepOpt.exists(oneDay) =>
            Some(
              markers.dailyDateSeries(
                s"DATE '${LocalDate.ofEpochDay(lo.toLong)}'",
                s"DATE '${LocalDate.ofEpochDay(hi.toLong)}'"
              )
            )
          case (IntegerType, lo: Int, hi: Int) if seq.stepOpt.isEmpty =>
            Some(s"CAST(UNNEST(GENERATE_SERIES($lo, $hi, ${if (lo <= hi) 1 else -1})) AS INTEGER)")
          case (LongType, lo: Long, hi: Long) if seq.stepOpt.isEmpty =>
            Some(s"UNNEST(GENERATE_SERIES($lo, $hi, ${if (lo <= hi) 1 else -1}))")
          case _ => None
        }
      } yield series
      candidate.foreach(_ => markers.preserveGeneratorProjection())
      candidate
    }

    def arraySeed(dataType: DataType): Option[String] = dataType match {
      case array: ArrayType => arraySeed(array.elementType).map(seed => s"list_value($seed)")
      case struct: StructType =>
        val fields = struct.fields.map { field =>
          val name = field.name.replace("\\", "\\\\").replace("'", "''")
          arraySeed(field.dataType).map(seed => s"'$name': $seed")
        }
        if (fields.forall(_.isDefined)) Some(fields.flatten.mkString("{", ", ", "}")) else None
      case NullType => Some("CAST(NULL AS INTEGER)")
      case other =>
        try Some(s"CAST(NULL AS ${OpenIvmCompiler.sparkToDuckdbType(other)})")
        catch { case _: NotImplementedError => None }
    }

    def quote(name: String): String = "`" + name.replace("`", "``") + "`"

    def arraySeries(generator: Expression, outer: Boolean = false): Option[(String, Seq[String])] = {
      def emptyAsNullArray(array: String): String = s"IF(SIZE($array) > 0, $array, ARRAY(NULL))"
      def marker(inputs: Seq[Expression], array: ArrayType)(render: Seq[String] => String): Option[String] = {
        val nativeSeed = arraySeed(array)
        if (nativeSeed.isEmpty) unsupportedNativeCompile = true
        nativeSeed.map { seed =>
          val args = mutable.ArrayBuffer.empty[String]
          val bodies = inputs.map {
            case lit: Literal if !hasOrigin(lit) => (_: Seq[String]) => lit.sql
            case input => template(sql, input, expressionSpan(sql, input), args, caseSensitive, text, e => e.sql)
          }
          markers.encode(if (args.isEmpty) Seq("0") else args.toSeq, GeneratorArray(seed)) { emitted =>
            val sparkArray = render(bodies.map(_(emitted)))
            if (outer) emptyAsNullArray(sparkArray) else sparkArray
          }
        }
      }
      def arrayInput(gen: Expression): Option[(Expression, ArrayType)] =
        (generator.children, gen.dataType) match {
          case (Seq(input), array: ArrayType) if canTemplateGeneratorInput(input) => Some(input -> array)
          case _                                                                  => None
        }

      analyzedGenerator(generator)
        .flatMap {
          case gen: Explode =>
            arrayInput(gen.child).flatMap { case (input, array) =>
              val nativeArray = input match {
                case attr: UnresolvedAttribute if !outer =>
                  val span = expressionSpan(sql, attr)
                  Some(text(span.start, span.end))
                case _ => marker(Seq(input), array)(_.head)
              }
              nativeArray.map(_ -> Seq.empty[String])
            }
          case gen: PosExplode =>
            arrayInput(gen.child).flatMap { case (input, array) =>
              val fields = StructType(Seq(StructField("pos", IntegerType), StructField("value", array.elementType)))
              marker(Seq(input), ArrayType(fields)) { args =>
                s"TRANSFORM(${args.head}, (__openivm_value, __openivm_pos) -> " +
                  "NAMED_STRUCT('pos', __openivm_pos, 'value', __openivm_value))"
              }.map(_ -> fields.fieldNames.toSeq)
            }
          case gen: Inline =>
            arrayInput(gen.child).flatMap {
              case (input, array @ ArrayType(fields: StructType, _)) =>
                marker(Seq(input), array)(_.head).map(_ -> fields.fieldNames.toSeq)
              case _ => None
            }
          case gen: Stack =>
            generator.children match {
              case Seq(Literal(rows: Int, IntegerType), inputs @ _*)
                  if rows > 0 && inputs.forall(canTemplateGeneratorInput) =>
                val fields = gen.elementSchema.fields.toSeq
                val arity  = fields.size
                marker(inputs, ArrayType(gen.elementSchema)) { args =>
                  def row(values: Seq[String]): String = fields.zipWithIndex
                    .map { case (field, col) =>
                      val value = values.lift(col).getOrElse(s"CAST(NULL AS ${field.dataType.sql})")
                      s"'${field.name}', $value"
                    }
                    .mkString("NAMED_STRUCT(", ", ", ")")
                  val explicitRows = args.grouped(arity).map(row).toVector
                  val explicit     = explicitRows.mkString("ARRAY(", ", ", ")")
                  val padding      = rows - explicitRows.size
                  if (padding == 0) explicit
                  else s"CONCAT($explicit, ARRAY_REPEAT(${row(Seq.empty)}, $padding))"
                }.map(_ -> fields.map(_.name))
              case _ => None
            }
          case _ => None
        }
        .map { case (input, fields) =>
          markers.preserveGeneratorProjection()
          s"UNNEST($input)" -> fields
        }
    }

    // Keep the generator as a projection; a correlated join is decorrelated through a global window.
    def lateralProjection(plan: Generate, gen: UnresolvedGenerator): Option[LateralEdit] = {
      def inputNames(input: LogicalPlan): Seq[String] = input match {
        case a: SubqueryAlias      => Seq(a.identifier.name)
        case r: UnresolvedRelation => r.multipartIdentifier.takeRight(1)
        case j: Join               => inputNames(j.left) ++ inputNames(j.right)
        case _                     => Seq.empty
      }
      def sourceStart(input: LogicalPlan): Seq[Int] = input match {
        case j: Join => sourceStart(j.left) ++ sourceStart(j.right) ++ j.origin.startIndex.toSeq
        case other   => other.origin.startIndex.toSeq
      }
      val sources   = inputNames(plan.child)
      val names     = plan.generatorOutput.map(_.name)
      val qualifier = plan.qualifier.toSeq
      val aliases   = (sources ++ names ++ qualifier).map(normalized)
      for {
        start <- sourceStart(plan.child).sorted.headOption
        end   <- plan.child.origin.stopIndex
        stop  <- plan.origin.stopIndex if end < stop
        if sources.nonEmpty && names.nonEmpty && aliases.distinct.size == aliases.size
        genStart <- gen.origin.startIndex
        genStop  <- gen.origin.stopIndex
        inputs   <- sparkGenerators._2.get((genStart, genStop))
        inputNames = inputs.map(attr => normalized(attr.name)).toSet
        shadowed   = sources.exists(name => inputNames.contains(normalized(name)))
        if !qualifier.exists(name => inputNames.contains(normalized(name)))
        if !shadowed || (sources.size == 1 && !names.exists(name => inputNames.contains(normalized(name))))
        expansion <-
          if (plan.outer) arraySeries(gen, outer = true)
          else dailySeries(gen).orElse(staticSequence(gen)).map(_ -> Seq.empty[String]).orElse(arraySeries(gen))
        (series, fields) = expansion
        if names.size == (if (fields.isEmpty) 1 else fields.size)
      } yield {
        val usedNames = (inputNames ++ aliases).map(_.toLowerCase(Locale.ROOT))
        val rowBase   = s"__openivm_gen_row_$start"
        val row = quote(
          (Iterator.single(rowBase) ++ Iterator.from(1).map(n => s"${rowBase}_$n")).find(!usedNames(_)).get
        )
        val namespaces =
          if (shadowed) Seq.empty else sources.map(name => s"${quote(name)} AS ${quote(name)}")
        val outputAlias = quote(if (shadowed) sources.head else s"__openivm_gen_output_$start")
        val columns     = names.zip(if (fields.isEmpty) Seq(row) else fields.map(f => s"$row.${quote(f)}"))
        val outputs     = columns.map { case (name, value) => s"$value AS ${quote(name)}" }
        val qualified = qualifier.map { name =>
          val fields = columns.map { case (field, value) => s"${quote(field)} := $value" }
          s"struct_pack(${fields.mkString(", ")}) AS ${quote(name)}"
        }
        LateralEdit(
          Span(start, stop + 1),
          Span(start, end + 1),
          source => {
            val projections = (namespaces :+ s"$series AS $row").mkString(", ")
            val expanded    = s"SELECT *, $projections FROM $source"
            s"(SELECT *, ${(outputs ++ qualified).mkString(", ")} FROM ($expanded) AS ${quote(
                s"__openivm_gen_input_$start"
              )}) AS $outputAlias"
          }
        )
      }
    }

    def topLevelHaving(plan: LogicalPlan): Option[UnresolvedHaving] = plan match {
      case h: UnresolvedHaving => Some(h)
      case w: UnresolvedWith   => topLevelHaving(w.child)
      case s: Sort             => topLevelHaving(s.child)
      case d: Distinct         => topLevelHaving(d.child)
      case l: GlobalLimit      => topLevelHaving(l.child)
      case l: LocalLimit       => topLevelHaving(l.child)
      case o: Offset           => topLevelHaving(o.child)
      case _                   => None
    }
    val publicationHaving      = topLevelHaving(parsed)
    var publicationHavingScope = Option.empty[Int]

    def hasExplicitOffset(literal: Literal): Boolean =
      literal.dataType == TimestampType && literal.value != null && (for {
        start <- literal.origin.startIndex
        end   <- literal.origin.stopIndex
      } yield {
        val kind = timestampLiteralType.pattern.matcher(sql).region(start, end + 1)
        kind.lookingAt() && {
          val text = SparkFunctionShimSql.skipTriviaForward(sql, kind.end(), end + 1)
          offsetTimestampText.pattern.matcher(sql).region(text, end + 1).matches()
        }
      }).contains(true)

    // DuckDB renders non-printable BLOB bytes as the characters \xHH. Let Spark evaluate the original
    // constant cast instead, including when its input is a foldable binary expression (#626).
    def binaryText(expr: Expression): Boolean = expr match {
      case Cast(child, StringType, _, _) => bindSparkConstant(child).exists(_.dataType == BinaryType)
      case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("string") =>
        f.arguments.size == 1 && !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls &&
        bindSparkConstant(f.arguments.head).exists(_.dataType == BinaryType)
      case _ => false
    }

    def expressions(expr: Expression, scope: Int): Unit = expr match {
      case cast if binaryText(cast) =>
        targets += ((cast, Text, scope))
      case literal: Literal if hasExplicitOffset(literal) =>
        targets += ((literal, Timestamp, scope))
      // CAST('…+00:00' AS TIMESTAMP) and TIMESTAMP '…+00:00' denote the same instant.
      // Keep local times and TIMESTAMP_NTZ untouched. An invalid cast stays with Spark.
      case cast @ Cast(text @ Literal(_: UTF8String, StringType), TimestampType, _, _)
          if offsetTimestampText.pattern.matcher(text.sql).matches() =>
        bindSparkConstant(cast).flatMap(bound => scala.util.Try(bound.eval()).toOption) match {
          case Some(micros: Long) =>
            val span   = expressionSpan(sql, cast)
            val origin = cast.origin.copy(startIndex = Some(span.start), stopIndex = Some(span.end - 1))
            val instant = org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin(origin) {
              Literal(micros, TimestampType)
            }
            targets += ((instant, Timestamp, scope))
          case _ => expressions(text, scope)
        }
      case alias: Alias if safeKeyAliases.contains(normalized(alias.name)) && canTemplate(alias.child) =>
        val span = expressionSpan(sql, alias.child)
        SparkFunctionShimSql.namedStructTypeSeed(sql.substring(span.start, span.end)) match {
          case Some(seed) => targets += ((alias.child, Struct(seed), scope))
          case None       => expressions(alias.child, scope)
        }
      case subquery: SubqueryExpression =>
        plans(subquery.plan)
        subquery.children.foreach(child => expressions(child, scope))
      case explode: UnresolvedFunction
          if explode.nameParts.size == 1 && Set("explode", "explode_outer").contains(
            normalized(explode.nameParts.head).toLowerCase(Locale.ROOT)
          ) &&
            explode.arguments.size == 1 && !explode.isDistinct && explode.filter.isEmpty && !explode.ignoreNulls &&
            explode.origin.startIndex.isDefined && explode.origin.stopIndex.isDefined =>
        val outer = explode.nameParts.head.equalsIgnoreCase("explode_outer")
        val expansion =
          if (outer) arraySeries(explode, outer = true).map(_._1)
          else dailySeries(explode).orElse(staticSequence(explode)).orElse(arraySeries(explode).map(_._1))
        expansion match {
          case Some(series) => generators.update(originSpan(sql, explode), series)
          case _            => explode.children.foreach(child => expressions(child, scope))
        }
      case value if wrappedAverage(value).isDefined =>
        targets += ((value, wrappedAverage(value).get, scope))
        value.children.foreach(child => expressions(child, scope))
      case conditional if widenedConditional(conditional).isDefined =>
        targets += ((conditional, widenedConditional(conditional).get, scope))
        conditional.children.foreach(child => expressions(child, scope))
      case branch: CaseWhen
          if coercedCaseCandidate(branch) &&
            branch.origin.startIndex.isDefined && branch.origin.stopIndex.isDefined &&
            coercedCases.contains((branch.origin.startIndex.get, branch.origin.stopIndex.get)) =>
        targets += ((branch, coercedCases((branch.origin.startIndex.get, branch.origin.stopIndex.get)), scope))
      case branch: CaseWhen =>
        var reachable = true
        branch.branches.foreach { case (condition, value) =>
          if (reachable) {
            expressions(condition, scope)
            condition match {
              case literal: Literal if literal.value == false || literal.value == null =>
              case literal: Literal if literal.value == true =>
                expressions(value, scope)
                reachable = false
              case _ => expressions(value, scope)
            }
          }
        }
        if (reachable) branch.elseValue.foreach(child => expressions(child, scope))
      case branch: If =>
        expressions(branch.predicate, scope)
        branch.predicate match {
          case literal: Literal if literal.value == false || literal.value == null =>
            expressions(branch.falseValue, scope)
          case literal: Literal if literal.value == true => expressions(branch.trueValue, scope)
          case _ =>
            expressions(branch.trueValue, scope)
            expressions(branch.falseValue, scope)
        }
      case branch: UnresolvedFunction
          if branch.nameParts.size == 1 && branch.nameParts.head.equalsIgnoreCase("if") &&
            branch.arguments.size == 3 && !branch.isDistinct && branch.filter.isEmpty && !branch.ignoreNulls =>
        expressions(branch.arguments.head, scope)
        branch.arguments.head match {
          case literal: Literal if literal.value == false || literal.value == null =>
            expressions(branch.arguments(2), scope)
          case literal: Literal if literal.value == true => expressions(branch.arguments(1), scope)
          case _ =>
            branch.arguments.tail.foreach(child => expressions(child, scope))
        }
      case comparison: BinaryComparison =>
        comparedNegation(comparison.left, comparison.right)
          .orElse(comparedNegation(comparison.right, comparison.left))
          .foreach { case (negation, result) => targets += ((negation, result, scope)) }
        comparison.children.foreach(child => expressions(child, scope))
      case _: LambdaFunction =>
      case _ =>
        targetCandidate(expr) match {
          case Some(_) if hasRelationalOperand(expr) && !windowArithmetic(expr) =>
            unsupportedNativeCompile = true
          case Some(result) =>
            targets += ((expr, result, scope))
            expr.children.foreach(child => expressions(child, scope))
          case None => expr.children.foreach(child => expressions(child, scope))
        }
    }

    def planOrigin(plan: LogicalPlan): Option[Span] =
      for (start <- plan.origin.startIndex; stop <- plan.origin.stopIndex) yield Span(start, stop + 1)

    lazy val analyzedInputs = {
      val origins = mutable.Map.empty[(String, Span), Vector[LogicalPlan]]
      val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def collect(plan: LogicalPlan): Unit = {
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan match {
            case _: Project | _: Aggregate =>
              planOrigin(plan).foreach { span =>
                val key = (plan.nodeName, span)
                origins.update(key, origins.getOrElse(key, Vector.empty) :+ plan.children.head)
              }
            case _ =>
          }
          plan.children.foreach(collect)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(collect)
        }
      }
      analyzedPlan.foreach(collect)
      origins.toMap
    }

    def analyzedInput(plan: LogicalPlan): Option[LogicalPlan] =
      planOrigin(plan).flatMap(span => analyzedInputs.get((plan.nodeName, span))).collect { case Vector(input) =>
        input
      }

    def quoted(name: String): String = "`" + name.replace("`", "``") + "`"

    def expandStructStar(aggregate: Aggregate): Unit = {
      aggregate.aggregateExpressions
        .collect {
          case alias: Alias           => alias.child
          case alias: UnresolvedAlias => alias.child
        }
        .foreach {
          case f: UnresolvedFunction
              if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("max_by") && f.arguments.size == 2 =>
            val constructor = f.arguments.head
            val isStar = constructor match {
              case struct: CreateNamedStruct =>
                struct.valExprs match {
                  case Seq(star: UnresolvedStar) => star.target.isEmpty
                  case _                         => false
                }
              case struct: UnresolvedFunction
                  if struct.nameParts.size == 1 && struct.nameParts.head.equalsIgnoreCase("struct") =>
                struct.arguments match {
                  case Seq(star: UnresolvedStar) => star.target.isEmpty
                  case _                         => false
                }
              case _ => false
            }
            if (isStar) analyzedInput(aggregate).foreach { input =>
              val names = input.output.map(a => normalized(a.name))
              if (names.nonEmpty && names.distinct.size == names.size)
                structuralEdits.update(
                  originSpan(sql, constructor),
                  s"STRUCT(${input.output.map(a => OpenIvmCompiler.quoteDuckdbIdent(a.name)).mkString(", ")})"
                )
            }
          case _ =>
        }
    }

    lazy val analyzedStructs: Map[(Int, Int), CreateNamedStruct] = {
      val structs = mutable.Map.empty[(Int, Int), CreateNamedStruct]
      val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def collectExpression(expr: Expression): Unit = {
        expr match {
          case subquery: SubqueryExpression => collectPlan(subquery.plan)
          case struct: CreateNamedStruct =>
            for (start <- struct.origin.startIndex; stop <- struct.origin.stopIndex)
              structs.update((start, stop), struct)
          case _ =>
        }
        expr.children.foreach(collectExpression)
      }
      def collectPlan(plan: LogicalPlan): Unit =
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan.expressions.foreach(collectExpression)
          plan.children.foreach(collectPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(collectPlan)
        }
      analyzedPlan.foreach(collectPlan)
      structs.toMap
    }

    // The struct sort keys that only repeat what an earlier part of their window's ordering already fixes (see
    // RedundantSortKeys). Leaving them out keeps the window's order and keeps columns such as an aggregate's result out
    // of it.
    lazy val redundantStructOrders: Set[(Int, Int)] = {
      // A sort key one SELECT repeats is one analyzed copy, so it's left out only if every window using it repeats it.
      val verdicts = mutable.Map.empty[(Int, Int), Boolean]
      val visited  = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      def collectPlan(plan: LogicalPlan): Unit =
        if (!visited.containsKey(plan)) {
          visited.put(plan, java.lang.Boolean.TRUE)
          plan match {
            case window: Window =>
              RedundantSortKeys.structKeys(window).foreach { case (_, struct, repeat) =>
                for (start <- struct.origin.startIndex; stop <- struct.origin.stopIndex)
                  verdicts.update((start, stop), verdicts.getOrElse((start, stop), true) && repeat)
              }
            case _ =>
          }
          plan.expressions.foreach(_.foreach {
            case subquery: SubqueryExpression => collectPlan(subquery.plan)
            case _                            =>
          })
          plan.children.foreach(collectPlan)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(collectPlan)
        }
      analyzedPlan.foreach(collectPlan)
      verdicts.collect { case (span, true) => span }.toSet
    }

    // Spark compares structs field by field, ascending with nulls first. A window sort key such as
    // `struct(*)` is spelled as those fields, so the native compiler, which has no Spark `struct`,
    // receives the same order over plain columns. The analyzer keeps one copy of a sort key that one
    // SELECT repeats, so a repeated key is spelled like the copy it kept.
    def expandWindowStructOrders(exprs: Seq[Expression]): Unit = {
      val keys =
        exprs.flatMap(_.collect { case spec: WindowSpecDefinition => spec.orderSpec }).flatten.flatMap { order =>
          val constructor = order.child match {
            case f: UnresolvedFunction
                if f.nameParts.size == 1 &&
                  Set("struct", "named_struct").contains(f.nameParts.head.toLowerCase(Locale.ROOT)) =>
              Some(f)
            case struct: CreateNamedStruct => Some(struct)
            case _                         => None
          }
          for {
            parsed <- constructor
            start  <- parsed.origin.startIndex
            stop   <- parsed.origin.stopIndex
            _      <- order.origin.startIndex
            _      <- order.origin.stopIndex
          } yield (order, (start, stop), sql.substring(start, stop + 1).replaceAll("\\s+", "").toLowerCase(Locale.ROOT))
        }
      val kept = keys.flatMap { case (_, span, text) => analyzedStructs.get(span).map(text -> _) }.toMap
      keys.foreach { case (order, span, text) =>
        val item  = originSpan(sql, order)
        val comma = sql.lastIndexWhere(c => !Character.isWhitespace(c), item.start - 1)
        if (redundantStructOrders(span) && comma >= 0 && sql.charAt(comma) == ',')
          structuralEdits.update(Span(comma, item.end), "")
        else
          for {
            analyzed <- analyzedStructs.get(span).orElse(kept.get(text))
            flat   = distinctFields(flattenStruct(analyzed))
            fields = flat.collect { case a: Attribute => a }
            if fields.nonEmpty && fields.size == flat.size
            owners = order.child.collect {
              case UnresolvedStar(Some(target)) => normalized(target.last)
              case attr: UnresolvedAttribute if attr.nameParts.size > 1 =>
                normalized(attr.nameParts.init.last)
            }.toSet
            columns <- fieldColumns(fields, owners)
          } {
            val direction = if (order.direction == Descending) "DESC NULLS LAST" else "ASC NULLS FIRST"
            structuralEdits.update(item, columns.map(c => s"$c $direction").mkString(", "))
          }
      }
    }

    // A nested struct compares as its fields in place, and a field repeated after an equal earlier one never changes
    // an order, so `struct(struct(t), *)` orders rows like `struct(t, k, v)` over columns `k, t, v`.
    def flattenStruct(struct: CreateNamedStruct): Seq[Expression] = struct.valExprs.flatMap {
      case nested: CreateNamedStruct => flattenStruct(nested)
      case field                     => Seq(field)
    }

    def distinctFields(fields: Seq[Expression]): Seq[Expression] =
      fields.foldLeft(Vector.empty[Expression])((kept, field) =>
        if (kept.exists(_.semanticEquals(field))) kept else kept :+ field
      )

    // `max_by(x, struct(t, *))` ranks rows by the struct's fields. The native compiler packs a struct of listed values,
    // so a star in a ranking is spelled as the aggregate's input columns, and a nested struct as its fields. A
    // column repeated after an equal earlier field never changes an order, so it's listed once.
    def expandRankingStructs(plan: LogicalPlan): Unit = plan match {
      case aggregate: Aggregate =>
        // The parser builds `STRUCT(...)` as a struct of its values, and `struct` as a function call.
        def structArgs(e: Expression): Option[Seq[Expression]] = e match {
          case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("struct") =>
            Some(f.arguments)
          case struct: CreateNamedStruct => Some(struct.valExprs)
          case _                         => None
        }
        def expandable(args: Seq[Expression]): Boolean =
          args.exists(arg => arg.isInstanceOf[UnresolvedStar] || structArgs(arg).isDefined)
        lazy val input = analyzedInput(aggregate)
        def fields(args: Seq[Expression]): Option[Seq[String]] = {
          val parts = args.map {
            case star: UnresolvedStar =>
              input.flatMap { in =>
                val columns = star.target match {
                  case None         => in.output
                  case Some(target) => in.output.filter(_.qualifier.map(normalized).endsWith(target.map(normalized)))
                }
                if (columns.isEmpty) None else fieldColumns(columns, star.target.map(t => normalized(t.last)).toSet)
              }
            case nested if structArgs(nested).isDefined => fields(structArgs(nested).get)
            case arg => Some(Seq(text(originSpan(sql, arg).start, originSpan(sql, arg).end)))
          }
          if (parts.forall(_.isDefined))
            Some(parts.flatten.flatten.foldLeft(Vector.empty[String]) { (kept, field) =>
              val key = normalized(field.replace("\"", "").replace("`", ""))
              if (kept.exists(k => normalized(k.replace("\"", "").replace("`", "")) == key)) kept else kept :+ field
            })
          else None
        }
        aggregate.aggregateExpressions.foreach(_.foreach {
          case f: UnresolvedFunction
              if f.nameParts.size == 1 && f.arguments.size == 2 &&
                Set("max_by", "min_by").contains(f.nameParts.head.toLowerCase(Locale.ROOT)) =>
            for {
              args   <- structArgs(f.arguments(1)) if expandable(args)
              listed <- scala.util.Try(fields(args)).toOption.flatten if listed.nonEmpty
            } structuralEdits.update(originSpan(sql, f.arguments(1)), listed.mkString("struct(", ", ", ")"))
          case _ =>
        })
      case _ =>
    }

    // A qualified star can share a name with a column outside the struct. Keep its owner even
    // when the name occurs just once in the expanded fields.
    def fieldColumns(fields: Seq[Attribute], owners: Set[String]): Option[Seq[String]] = {
      val shared = fields.groupBy(a => normalized(a.name)).collect { case (name, same) if same.size > 1 => name }.toSet
      val columns = fields.map { a =>
        val column = OpenIvmCompiler.quoteDuckdbIdent(a.name)
        val owner  = a.qualifier.lastOption
        if (shared(normalized(a.name)) || owner.exists(q => owners(normalized(q))))
          owner.map(q => s"${OpenIvmCompiler.quoteDuckdbIdent(q)}.$column")
        else Some(column)
      }
      if (columns.forall(_.isDefined) && columns.flatten.map(normalized).distinct.size == columns.size)
        Some(columns.flatten)
      else None
    }

    def expandStructProjection(project: Project): Unit = {
      project.projectList.foreach {
        case star: UnresolvedStar =>
          star.target.collect { case Seq(name) => name }.foreach { name =>
            analyzedInput(project).foreach { input =>
              val target = normalized(name)
              if (!input.output.exists(_.qualifier.lastOption.exists(part => normalized(part) == target))) {
                input.output.filter(a => normalized(a.name) == target) match {
                  case Seq(field) =>
                    field.dataType match {
                      case schema: StructType if schema.nonEmpty =>
                        val projection = schema.fieldNames
                          .map { name =>
                            val owner = OpenIvmCompiler.quoteDuckdbIdent(field.name)
                            val key   = OpenIvmCompiler.quoteDuckdbIdent(name)
                            s"$owner.$key AS $key"
                          }
                          .mkString(", ")
                        structuralEdits.update(originSpan(sql, star), projection)
                      case _ =>
                    }
                  case _ =>
                }
              }
            }
          }
        case _ =>
      }
    }

    def literalRegexInput(expr: Expression): Boolean = expr match {
      case _: Literal       => true
      case trim: StringTrim => trim.children.forall(literalRegexInput)
      case f: UnresolvedFunction =>
        f.nameParts.size == 1 && constantRegexFunctions.contains(f.nameParts.head.toLowerCase(Locale.ROOT)) &&
        !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls && f.children.forall(literalRegexInput)
      case _ => false
    }

    def foldRegexSeed(expr: Expression): Unit = expr match {
      case Alias(f: UnresolvedFunction, _)
          if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("regexp_replace") =>
        if (literalRegexInput(f)) SparkSession.getActiveSession.foreach { spark =>
          val query = spark.sessionState.executePlan(Project(Seq(Alias(f, "seed")()), OneRowRelation()))
          val verified = query.analyzed match {
            case Project(Seq(Alias(r: RegExpReplace, _)), _) =>
              r.deterministic && !r.exists(_.isInstanceOf[UserDefinedExpression])
            case _ => false
          }
          if (verified) query.optimizedPlan match {
            case Project(Seq(Alias(lit: Literal, _)), _: OneRowRelation)
                if Option(lit.value).forall(!_.toString.contains('\u0000')) =>
              seedLiterals.update(expressionSpan(sql, f), lit.sql)
            case _ =>
          }
        }
      case _ =>
    }

    def plans(plan: LogicalPlan, starInScope: Boolean = false): Unit = {
      def selectsStar(expr: Expression): Boolean = expr match {
        case _: UnresolvedStar => true
        case _                 => false
      }
      val childStar = plan match {
        case project: Project     => project.projectList.exists(selectsStar)
        case aggregate: Aggregate => aggregate.aggregateExpressions.exists(selectsStar)
        case _: SubqueryAlias     => false
        case _                    => starInScope
      }
      if (!visitedPlans.containsKey(plan)) {
        visitedPlans.put(plan, java.lang.Boolean.TRUE)
        val scope = nextScope
        nextScope += 1
        if (markers.unreading) unreadScopes += scope
        if (publicationHaving.exists(_ eq plan)) publicationHavingScope = Some(scope)
        // A WINDOW clause keeps its specs in a map, which `expressions` doesn't list.
        expandWindowStructOrders(plan.expressions ++ (plan match {
          case named: WithWindowDefinition => named.windowDefinitions.values.toSeq
          case _                           => Nil
        }))
        expandRankingStructs(plan)
        plan match {
          case project: Project =>
            expandStructProjection(project)
            if (project.child.isInstanceOf[OneRowRelation]) project.projectList.foreach(foldRegexSeed)
            project.child match {
              case gen: Generate if !gen.outer && gen.generatorOutput.size == 1 =>
                val relation = gen.child match {
                  case a: SubqueryAlias if a.child.isInstanceOf[UnresolvedRelation] => Some(a)
                  case r: UnresolvedRelation                                        => Some(r)
                  case _                                                            => None
                }
                for {
                  g <- Option(gen.generator).collect {
                    case f: UnresolvedGenerator
                        if f.name.funcName.equalsIgnoreCase("explode") &&
                          f.name == FunctionIdentifier(f.name.funcName) =>
                      f
                  }
                  alias <- gen.qualifier
                  name = gen.generatorOutput.head.name
                  if !project.projectList.exists(_.exists {
                    case a: UnresolvedAttribute =>
                      a.nameParts.map(normalized) != Seq(alias, name).map(normalized)
                    case _: UnresolvedStar | _: SubqueryExpression => true
                    case _                                         => false
                  })
                  input  <- relation
                  from   <- input.origin.startIndex
                  end    <- input.origin.stopIndex
                  stop   <- gen.origin.stopIndex
                  series <- dailySeries(g)
                } {
                  val source = text(from, end + 1)
                  generators.update(
                    Span(from, stop + 1),
                    s"(SELECT $series AS ${quoted(name)} FROM $source) AS ${quoted(alias)}"
                  )
                }
              case _ =>
            }
          case aggregate: Aggregate => expandStructStar(aggregate)
          case _                    =>
        }
        val generatorReplaced = plan match {
          case gen: Generate => generators.keysIterator.exists(span => gen.origin.stopIndex.contains(span.end - 1))
          case _             => false
        }
        if (!generatorReplaced) {
          val lateral = plan match {
            case gen: Generate if !starInScope =>
              gen.generator match {
                case function: UnresolvedGenerator
                    if function.name == FunctionIdentifier(function.name.funcName) &&
                      Set("explode", "posexplode", "inline", "stack").contains(
                        function.name.funcName.toLowerCase(Locale.ROOT)
                      ) =>
                  lateralProjection(gen, function)
                case _ => None
              }
            case _ => None
          }
          lateral match {
            case Some(edit) => lateralGenerators.update(edit.span, edit)
            case None       =>
              // Both marker caches use scope. Never share a prunable occurrence with a required one.
              lazy val optionalScope = {
                val id = nextScope
                nextScope += 1
                unreadScopes += id
                id
              }
              plan.expressions.foreach {
                case a: Alias if sourceSpan(a).exists(unreadProjections.contains) =>
                  expressions(a, optionalScope)
                case expr => expressions(expr, scope)
              }
          }
        }
        plan.children.foreach(child => plans(child, childStar))
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach { child =>
          if (unreadDefinitions.contains(child)) markers.unread(plans(child)) else plans(child)
        }
      }
    }

    plans(parsed)
    if (unsupportedNativeCompile) return Prepared(originalSql, markers, supportsNativeCompile = false)
    val uniqueTargets = mutable.LinkedHashMap.empty[Span, (Expression, ResultType, Int)]
    targets.foreach { case (expr, result, scope) =>
      val span = expressionSpan(sql, expr)
      uniqueTargets.get(span) match {
        case Some((previous, previousResult, previousScope))
            if previousScope == scope && previousResult == result && expr.semanticEquals(previous) =>
        case Some(_) => throw new IllegalArgumentException("Conflicting Spark expressions at the same source span")
        case None    => uniqueTargets.put(span, (expr, result, scope))
      }
    }
    val encodedExpressions = mutable.Map.empty[(Int, String, ResultType, Vector[String]), (Expression, String)]
    val arithmeticMarkers  = mutable.Map.empty[(Int, Expression, ResultType), String]
    val orderedTargets     = uniqueTargets.toSeq.sortBy { case (span, _) => (span.start, -span.end) }

    def validateNativeInput(expr: Expression): Unit = {
      expr match {
        case function: UnresolvedFunction =>
          if (function.nameParts.size != 1)
            throw new IllegalArgumentException("Unsupported function inside Spark expression marker")
          val name = FunctionIdentifier(function.nameParts.head)
          if (
            !FunctionRegistry.builtin.functionExists(name) ||
            !FunctionRegistry.builtin.lookupFunction(name, function.arguments).deterministic
          )
            throw new IllegalArgumentException("Unsupported function inside Spark expression marker")
        case _: SubqueryExpression =>
          throw new IllegalArgumentException("Unsupported subquery inside Spark expression marker")
        case _ =>
      }
      expr.children.foreach(validateNativeInput)
    }

    def nativeInput(expr: Expression): String = {
      validateNativeInput(expr)
      renderTargets(expressionSpan(sql, expr), includeRoot = false)
    }

    // The native compiler keeps each aggregate an arithmetic marker takes, but its refresh adds the stored and the
    // changed sums in a wider DECIMAL, which changes the scale Spark gives a quotient of them, and derives an average
    // in DOUBLE. Each DECIMAL aggregate takes the type Spark gives it in the definition, and an average of a DECIMAL
    // is Spark's own, of the sum and count the native compiler keeps for it.
    def exactAggregate(call: UnresolvedFunction): Option[(Seq[String], Seq[String] => String)] =
      sourceSpan(call).flatMap { location =>
        decimalAnalysis.averages
          .get(location)
          .map { argument =>
            (
              Seq(nativeInput(call)),
              (values: Seq[String]) =>
                ExactDecimalAverage
                  .exactDerivation(CatalystSqlParser, values.head, argument)
                  .getOrElse(throw new IllegalStateException("Native compiler derived a DECIMAL average in DOUBLE"))
            )
          }
          .orElse(decimalAnalysis.aggregates.get(location).map { dataType =>
            (Seq(nativeInput(call)), (values: Seq[String]) => s"CAST((${values.head}) AS ${dataType.sql})")
          })
      }

    def encode(span: Span, expr: Expression, result: ResultType, scope: Int): String =
      seedLiterals.getOrElse(
        span,
        if (unreadScopes.contains(scope)) markers.unread(encodeMarker(span, expr, result, scope))
        else encodeMarker(span, expr, result, scope)
      )

    def encodeMarker(span: Span, expr: Expression, result: ResultType, scope: Int): String = {
      def share(spelling: String, inputs: Seq[String], rowLocal: => Boolean)(render: Seq[String] => String): String = {
        val key = (scope, spelling, result, inputs.toVector)
        encodedExpressions.get(key) match {
          case Some((previous, existing)) if expr.semanticEquals(previous) => existing
          case _ =>
            val created = markers.encode(inputs, result, publicationHavingScope.contains(scope), rowLocal)(render)
            encodedExpressions.update(key, expr -> created)
            created
        }
      }

      expr match {
        case _ if result == Text && expr.exists(binaryText) && isSparkConstant(expr) =>
          val cast = sql.substring(span.start, span.end)
          return share(cast, Seq("0"), rowLocal = true)(_ => cast)
        case Literal(micros: Long, TimestampType) if result == Timestamp =>
          // DuckDB serializes its TIMESTAMP without a zone. Keep the Spark-parsed instant
          // so the restored comparison does not interpret it again in the session zone.
          return share(s"timestamp_micros($micros)", Seq(s"CAST($micros AS BIGINT)"), rowLocal = true)(args =>
            s"timestamp_micros(${args.head})"
          )
        case _ =>
      }
      if (result == DateValue) {
        literalDateArithmetic(expr) match {
          case Some(literal) => return literal.sql
          case None          =>
        }
      }
      (result match {
        case decimal: DecimalNumber => foldSparkDecimal(expr, decimal)
        case _                      => foldSparkConstant(expr)
      }) match {
        case Some(literal) => return literal
        case None          =>
      }
      val arguments = mutable.ArrayBuffer.empty[String]
      val wrapped   = wrappedAverage(expr).isDefined
      // An average a wrapped value carries alone is Spark's average of its native sum and count, not the call itself.
      val average = expr match {
        case f: UnresolvedFunction => aggregateCall(f)
        case _                     => false
      }
      val spliced = result match {
        case _: DecimalNumber =>
          template(
            sql,
            expr,
            span,
            arguments,
            caseSensitive,
            text,
            nativeInput,
            nativeAggregate = exactAggregate,
            templateRoot = conditionalCall(expr) || wrapped && !average,
            sparkCall = f => !aggregateCall(f) && (wrapped || overDecimalAverage(f))
          )
        case _ if wrapped =>
          template(
            sql,
            expr,
            span,
            arguments,
            caseSensitive,
            text,
            nativeInput,
            nativeAggregate = exactAggregate,
            templateRoot = true,
            sparkCall = f => !aggregateCall(f)
          )
        case _ =>
          template(sql, expr, span, arguments, caseSensitive, text, nativeInput, templateRoot = perRowFormat(expr))
      }
      // An arithmetic body keeps its own precedence inside the native expression that holds it.
      val body: Seq[String] => String =
        if (result.isInstanceOf[DecimalNumber]) args => s"(${spliced(args)})" else spliced
      val inputs = if (arguments.isEmpty) Seq("0") else arguments.toSeq
      val spelling = expr match {
        case trim: String2TrimExpression => trim.sql
        case _                           => sql.substring(span.start, span.end)
      }
      def rowLocal = (result match {
        case _: DecimalNumber => decimalArithmetic(expr).exists(!_.overAggregates) && !hasRelationalOperand(expr)
        case _                => canTemplate(expr) || perRowFormat(expr) && expr.children.forall(canTemplate)
      }) && !expr.exists {
        case function: UnresolvedFunction =>
          val name = function.nameParts.head.toLowerCase(Locale.ROOT)
          name == "unix_timestamp" || name == "raise_error"
        case _ => false
      }
      decimalArithmetic(expr).filter(_ => result.isInstanceOf[DecimalNumber]) match {
        // A GROUP BY key spelled otherwise than the selected arithmetic, as `X*3` or `t.x * 3` for `x * 3`, must take
        // its marker; Spark's analysis decides that both are the same.
        case Some(found) =>
          arithmeticMarkers.getOrElseUpdate(
            (scope, found.canonical, result),
            markers.encode(inputs, result, publicationHavingScope.contains(scope), rowLocal)(body)
          )
        case None => share(spelling, inputs, rowLocal)(body)
      }
    }

    // Native inputs retain their scalar/aggregate structure; only their Spark-specific descendants are opaque.
    def renderTargets(span: Span, includeRoot: Boolean): String = {
      val output = new StringBuilder
      var cursor = span.start
      orderedTargets.foreach { case (location, (expr, result, scope)) =>
        if (location.start >= cursor && location.end <= span.end && (includeRoot || location != span)) {
          output ++= text(cursor, location.start)
          output ++= encode(location, expr, result, scope)
          cursor = location.end
        }
      }
      output ++= text(cursor, span.end)
      output.toString
    }

    val replacements = mutable.ArrayBuffer.empty[(Span, String)]
    var targetEnd    = 0
    orderedTargets.foreach { case (span, (expr, result, scope)) =>
      if (span.start >= targetEnd) {
        replacements += span -> encode(span, expr, result, scope)
        targetEnd = span.end
      }
    }
    val leafEdits = (replacements ++ structuralEdits ++ generators).toMap
    // Spark converts a string compared, computed or combined with another type, and a value passed where a string is
    // expected, through casts its analysis adds, and widens a DECIMAL compared with, listed with or unioned with an
    // integer or another DECIMAL to one type, rounding a fraction that no longer fits. The native compiler binds the
    // definition by its own rules: it rejects most of these string mixes, converts the others its own way, parsing a
    // constant itself, and widens DECIMALs to its own type. So each such cast reaches it written out at the type Spark
    // gives it, around the edits in its operand, and a constant operand as the value Spark computes for it. A marker
    // keeps its Spark SQL, which Spark casts itself.
    val castEdits: Map[Span, String => String] = {
      def overlaps(left: Span, right: Span): Boolean = left.start < right.end && right.start < left.end
      def inside(span: Span, outer: Span): Boolean   = span.start >= outer.start && span.end <= outer.end
      analyzedPlan
        .flatMap(plan => scala.util.Try(implicitCasts(sql, parsed, plan, caseSensitive)).toOption)
        .getOrElse(Map.empty[Span, ImplicitCast])
        .flatMap { case (span, cast) =>
          val held = leafEdits.keys.filter(overlaps(_, span)).toSeq
          val placed = held.forall(inside(_, span)) &&
            lateralGenerators.values.forall(edit => !overlaps(edit.span, span) || inside(span, edit.input))
          if (!placed) None
          else
            cast.constant
              .filter(_ => held.isEmpty)
              .map(value => span -> ((_: String) => value))
              .orElse(
                if (cast.types.nonEmpty || cast.projection.nonEmpty)
                  Some(span -> ((operand: String) => cast.render(operand)))
                else None
              )
        }
    }
    // Spark sums the values of an AVG in DOUBLE unless they are DECIMAL. The native compiler keeps an integral
    // argument's own type for the average's sum, which wraps past BIGINT's range (#390). So the argument of such an AVG
    // reaches it cast to DOUBLE, as Spark's AVG casts each value it adds.
    val averageCasts: Map[Span, String => String] = {
      def overlaps(left: Span, right: Span): Boolean = left.start < right.end && right.start < left.end
      def inside(span: Span, outer: Span): Boolean   = span.start >= outer.start && span.end <= outer.end
      analyzedPlan
        .flatMap(plan => scala.util.Try(integralAverages(sql, parsed, plan, caseSensitive)).toOption)
        .getOrElse(Set.empty[Span])
        .filter { span =>
          !castEdits.contains(span) &&
          castEdits.keys.forall(edit => !overlaps(edit, span) || inside(edit, span) || inside(span, edit)) &&
          leafEdits.keys.forall(edit => !overlaps(edit, span) || inside(edit, span)) &&
          lateralGenerators.values.forall(edit => !overlaps(edit.span, span) || inside(span, edit.input))
        }
        .map(span => span -> ((operand: String) => s"CAST($operand AS DOUBLE)"))
        .toMap
    }
    val edits = (leafEdits.keySet ++ lateralGenerators.keySet ++ castEdits.keySet ++ averageCasts.keySet).toSeq
      .sortBy(span => (span.start, -span.end))
    // A cast's operand is rendered at the cast's own span, with the edits it holds.
    def renderFragment(fragment: Span, operand: Boolean = false): String = {
      var cursor = fragment.start
      var owner  = Option.empty[Span]
      val output = new StringBuilder
      edits.iterator
        .filter(span => span.start >= fragment.start && span.end <= fragment.end)
        .filterNot(span => operand && span == fragment && !leafEdits.contains(span))
        .foreach { span =>
          if (!owner.exists(held => span.start >= held.start && span.end <= held.end)) {
            if (span.start < cursor) throw new IllegalArgumentException("Overlapping Spark expression spans")
            output ++= text(cursor, span.start)
            castEdits.get(span).orElse(averageCasts.get(span)).filterNot(_ => operand && span == fragment) match {
              case Some(cast) =>
                output ++= cast(renderFragment(span, operand = true))
                owner = Some(span)
              case None =>
                lateralGenerators.get(span) match {
                  case Some(edit) =>
                    output ++= edit.render(renderFragment(edit.input))
                    owner = Some(edit.input)
                  case None =>
                    output ++= leafEdits(span)
                    owner = None
                }
            }
            cursor = span.end
          }
        }
      output ++= text(cursor, fragment.end)
      output.toString
    }
    Prepared(renderFragment(Span(0, sql.length)), markers, hasPublicationHaving = publicationHaving.nonEmpty)
  }

  private def expressionSpan(sql: String, expr: Expression): Span = {
    val origin = originSpan(sql, expr)
    expr match {
      // A window's own origin covers its function and its whole OVER clause, whose frame bounds have none of their own.
      case _: WindowExpression | _: UnresolvedWindowExpression => origin
      case like: RLike =>
        val left = expressionSpan(sql, like.left)
        if (
          left.end > origin.start || sql.substring(left.end, origin.start).trim.nonEmpty ||
          !sql.substring(origin.start, origin.end).trim.toUpperCase(Locale.ROOT).startsWith("RLIKE")
        )
          throw new IllegalArgumentException("Unsupported RLIKE source span")
        Span(left.start, origin.end)
      case _ =>
        val childSpans = expr.children.map(child => expressionSpan(sql, child))
        Span((childSpans.map(_.start) :+ origin.start).min, (childSpans.map(_.end) :+ origin.end).max)
    }
  }

  private def originSpan(sql: String, expr: Expression): Span = {
    val start = expr.origin.startIndex.getOrElse(throw new IllegalArgumentException("Missing expression source span"))
    val end = expr.origin.stopIndex.getOrElse(throw new IllegalArgumentException("Missing expression source span")) + 1
    if (start < 0 || end <= start || end > sql.length)
      throw new IllegalArgumentException("Invalid expression source span")
    Span(start, end)
  }

  private def template(
      sql: String,
      expr: Expression,
      span: Span,
      arguments: mutable.ArrayBuffer[String],
      caseSensitive: Boolean,
      text: (Int, Int) => String,
      nativeInput: Expression => String,
      initialBindings: Set[String] = Set.empty,
      nativeAggregate: UnresolvedFunction => Option[(Seq[String], Seq[String] => String)] = _ => None,
      templateRoot: Boolean = false,
      sparkCall: UnresolvedFunction => Boolean = _ => false
  ): Seq[String] => String = {
    val edits = mutable.ArrayBuffer.empty[Edit]
    def attribute(node: Expression, parts: Seq[String], bound: Set[String]): Unit = {
      val location = originSpan(sql, node)
      val value    = text(location.start, location.end)
      CatalystSqlParser.parseExpression(value) match {
        case parsed: UnresolvedAttribute if parsed.nameParts == parts =>
        case _ => throw new IllegalArgumentException("Invalid Spark attribute source span")
      }
      val existing = arguments.indexOf(value)
      val index =
        if (existing >= 0) existing
        else {
          arguments += value
          arguments.size - 1
        }
      edits += Edit(
        location,
        args => {
          val rewritten = args(index)
          if (
            bound.nonEmpty && CatalystSqlParser.parseExpression(rewritten).exists {
              case attr: UnresolvedAttribute => bound.contains(normalized(attr.nameParts.head))
              case _                         => false
            }
          )
            throw new IllegalStateException("Native Spark expression argument would be captured by a lambda parameter")
          if (caseSensitive) {
            CatalystSqlParser.parseExpression(rewritten) match {
              case parsed: UnresolvedAttribute =>
                val suffixLength = math.min(parsed.nameParts.size, parts.size)
                if (parsed.nameParts.takeRight(suffixLength) != parts.takeRight(suffixLength))
                  throw new IllegalStateException("Native compiler changed a case-sensitive Spark attribute")
              case _ =>
                throw new IllegalStateException("Native compiler changed a case-sensitive Spark attribute expression")
            }
          }
          rewritten
        }
      )
    }

    def normalized(name: String): String = if (caseSensitive) name else name.toLowerCase(Locale.ROOT)

    def visit(node: Expression, bound: Set[String]): Unit = node match {
      case attr: UnresolvedAttribute => attribute(attr, attr.nameParts, bound)
      case variable: UnresolvedNamedLambdaVariable =>
        if (!bound.contains(normalized(variable.nameParts.head))) attribute(variable, variable.nameParts, bound)
      case lambda: LambdaFunction =>
        val parameters = lambda.arguments.map {
          case arg: UnresolvedNamedLambdaVariable => normalized(arg.nameParts.head)
          case _ => throw new IllegalArgumentException("Unsupported Spark lambda parameter")
        }
        visit(lambda.function, bound ++ parameters)
      case trim: String2TrimExpression =>
        trim.children.foreach(child => visit(child, bound))
      case struct: CreateNamedStruct =>
        val location = originSpan(sql, struct)
        val names = struct.nameExprs.zip(struct.valExprs).map { case (name, value) =>
          val fieldName = (name, value) match {
            case (lit: Literal, _) if lit.value != null => lit.value.toString
            case (NamePlaceholder, alias: Alias)        => alias.name
            case _ => throw new IllegalArgumentException("Struct field name is not a literal or explicit alias")
          }
          val hex = fieldName.getBytes(StandardCharsets.UTF_8).map(b => f"${b & 0xff}%02x").mkString
          s"CAST(X'$hex' AS STRING)"
        }
        val values = struct.valExprs.map { value =>
          val inner = value match {
            case alias: Alias => alias.child
            case other        => other
          }
          val valueSpan = expressionSpan(sql, inner)
          template(
            sql,
            inner,
            valueSpan,
            arguments,
            caseSensitive,
            text,
            nativeInput,
            bound,
            nativeAggregate,
            sparkCall = sparkCall
          )
        }
        edits += Edit(
          location,
          args =>
            s"named_struct(${names.zip(values).flatMap { case (name, value) => Seq(name, value(args)) }.mkString(", ")})"
        )
      // Keep a constant format and its date expression in Spark SQL, even when they contain
      // builtins outside the template allowlist. DuckDB cannot fold Spark date patterns.
      case f: UnresolvedFunction
          if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("date_format") &&
            f.arguments.forall(isSparkConstant) =>
      // A marker for a conditional call keeps the call itself, so Spark types it.
      case f: UnresolvedFunction if templateRoot && (f eq expr) =>
        f.children.foreach(child => visit(child, bound))
      case f: UnresolvedFunction if bound.isEmpty && nativeAggregate(f).isDefined =>
        val (inputs, render) = nativeAggregate(f).get
        val indices = inputs.map { value =>
          val existing = arguments.indexOf(value)
          if (existing >= 0) existing
          else {
            arguments += value
            arguments.size - 1
          }
        }
        edits += Edit(expressionSpan(sql, f), args => render(indices.map(args)))
      // A call Spark evaluates inside the marker keeps its Spark SQL, around its own edits.
      case f: UnresolvedFunction if bound.isEmpty && sparkCall(f) =>
        f.children.foreach(child => visit(child, bound))
      case f: UnresolvedFunction =>
        if (!isTemplateFunction(f, bound.nonEmpty)) {
          if (bound.nonEmpty) throw new IllegalArgumentException("Unsupported function inside Spark lambda")
          val location = expressionSpan(sql, f)
          val value    = nativeInput(f)
          val existing = arguments.indexOf(value)
          val index =
            if (existing >= 0) existing
            else {
              arguments += value
              arguments.size - 1
            }
          edits += Edit(location, args => s"(${args(index)})")
        } else f.children.foreach(child => visit(child, bound))
      // A window aggregate reaches the native compiler as written, which computes it, and the marker takes its value.
      case window @ (_: WindowExpression | _: UnresolvedWindowExpression) =>
        if (bound.nonEmpty) throw new IllegalArgumentException("Unsupported window inside Spark lambda")
        val value    = nativeInput(window)
        val existing = arguments.indexOf(value)
        val index =
          if (existing >= 0) existing
          else {
            arguments += value
            arguments.size - 1
          }
        edits += Edit(expressionSpan(sql, window), args => s"(${args(index)})")
      // A negation spliced before a negative argument would start a `--` comment.
      case negation: UnaryMinus =>
        val operand = template(
          sql,
          negation.child,
          expressionSpan(sql, negation.child),
          arguments,
          caseSensitive,
          text,
          nativeInput,
          bound,
          nativeAggregate,
          sparkCall = sparkCall
        )
        edits += Edit(expressionSpan(sql, negation), args => s"(-(${operand(args)}))")
      case other =>
        val name = other.getClass.getSimpleName
        if (!allowedNodes.contains(name))
          throw new IllegalArgumentException(s"Unsupported Spark expression inside marker: $name")
        other.children.foreach(child => visit(child, bound))
    }
    visit(expr, initialBindings)
    val ordered = edits.sortBy(_.span.start)
    var cursor  = span.start
    ordered.foreach { edit =>
      if (edit.span.start < cursor || edit.span.end > span.end)
        throw new IllegalArgumentException("Overlapping or invalid Spark expression argument spans")
      cursor = edit.span.end
    }
    args => {
      val result = new StringBuilder
      var offset = span.start
      ordered.foreach { edit =>
        result ++= sql.substring(offset, edit.span.start)
        result ++= edit.render(args)
        offset = edit.span.end
      }
      result ++= sql.substring(offset, span.end)
      result.toString
    }
  }

  private def literalDateArithmetic(expr: Expression): Option[Literal] = expr match {
    case f: UnresolvedFunction if f.nameParts.size == 1 && !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls =>
      val name = f.nameParts.head.toLowerCase(Locale.ROOT)
      f.arguments match {
        case Seq(date, days @ Literal(_: Int, IntegerType)) if name == "date_add" || name == "date_sub" =>
          val left = date match {
            case lit @ Literal(_: Int, DateType) => Some(lit)
            case Cast(Literal(value: UTF8String, StringType), DateType, _, _) =>
              DateTimeUtils.stringToDate(value).map(Literal(_, DateType))
            case other => literalDateArithmetic(other)
          }
          left.map { start =>
            val arithmetic = if (name == "date_add") DateAdd(start, days) else DateSub(start, days)
            Literal.create(arithmetic.eval(), DateType)
          }
        case _ => None
      }
    case _ => None
  }

  private def isSparkConstant(expr: Expression): Boolean = bindSparkConstant(expr).isDefined

  private def isAbsCall(expr: Expression): Boolean = expr match {
    case f: UnresolvedFunction =>
      f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("abs") && f.arguments.size == 1 && !f.isDistinct &&
      f.filter.isEmpty && !f.ignoreNulls
    case _ => false
  }

  /** A constant marker reaches DuckDB as a constant call, which DuckDB folds at bind time and
    * cannot evaluate. Fold it with Spark's own semantics instead and emit the literal. Only
    * types whose Spark literal syntax DuckDB reads identically are folded.
    */
  private def foldSparkConstant(expr: Expression): Option[String] =
    for {
      bound <- bindSparkConstant(expr)
      value <- scala.util.Try(bound.eval()).toOption if value != null
      sql <- (bound.dataType, value) match {
        case (org.apache.spark.sql.types.StringType, s) =>
          Some("'" + s.toString.replace("\\", "\\\\").replace("'", "''") + "'")
        case (org.apache.spark.sql.types.BooleanType, b: Boolean) => Some(if (b) "TRUE" else "FALSE")
        case (org.apache.spark.sql.types.IntegerType, i: Int)     => Some(s"CAST($i AS INTEGER)")
        case (org.apache.spark.sql.types.LongType, l: Long)       => Some(s"CAST($l AS BIGINT)")
        case (org.apache.spark.sql.types.DateType, d: Int) =>
          Some(s"DATE '${java.time.LocalDate.ofEpochDay(d.toLong)}'")
        case _ => None
      }
    } yield sql

  /** A constant DECIMAL product, quotient or wide negation takes the value Spark computes for it, at the type Spark
    * gives it.
    */
  private def foldSparkDecimal(expr: Expression, decimal: DecimalNumber): Option[String] =
    for {
      bound <- bindSparkConstant(expr)
      value <- scala.util.Try(Option(bound.eval())).toOption
      text <- value match {
        case Some(number: Decimal) => Some(s"'${number.toJavaBigDecimal.toPlainString}'")
        case None                  => Some("NULL")
        case _                     => None
      }
    } yield s"CAST($text AS DECIMAL(${decimal.precision},${decimal.scale}))"

  /** Calls Spark reports as foldable that read the clock or the session. Spark fixes them once per
    * query; folding them here would fix them once per MV definition instead.
    */
  private val QueryTimeFunctions = Set(
    "current_timestamp",
    "current_date",
    "current_time",
    "curdate",
    "now",
    "localtimestamp",
    "current_timezone",
    "unix_timestamp",
    "current_user",
    "user",
    "session_user",
    "current_database",
    "current_schema",
    "current_catalog"
  )

  private def readsQueryTime(expr: Expression): Boolean = expr.exists {
    case function: UnresolvedFunction =>
      QueryTimeFunctions.contains(function.nameParts.last.toLowerCase(Locale.ROOT))
    case resolved =>
      val name = resolved.getClass.getSimpleName
      name.startsWith("Current") || name == "Now" || name == "LocalTimestamp"
  }

  private def bindSparkConstant(expr: Expression): Option[Expression] = {
    if (
      readsQueryTime(expr) || expr.exists {
        case _: UnresolvedAttribute | _: SubqueryExpression => true
        case _                                              => false
      }
    ) return None
    // Resolve builtins with Spark's analyzer so implicit casts apply (e.g. `chr(39)` takes BIGINT).
    val plan = Project(Seq(Alias(expr, "openivm_constant")()), OneRowRelation())
    scala.util
      .Try(SimpleAnalyzer.execute(plan))
      .toOption
      .collect { case Project(Seq(alias: Alias), _) => alias.child }
      .filter(b => b.resolved && b.deterministic && b.foldable && !readsQueryTime(b))
  }

  /** The names a cast can be written with: `CAST`, `TRY_CAST` and `::` parse to a cast, the others call one. */
  private val castFunctions =
    Set("boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "decimal", "date", "timestamp", "string")

  /** A type a string converts to or from, spelled as the native compiler and Spark both read it. */
  private def castTypeSql(dataType: DataType): Option[String] = dataType match {
    case StringType           => Some("STRING")
    case BooleanType          => Some("BOOLEAN")
    case ByteType             => Some("TINYINT")
    case ShortType            => Some("SMALLINT")
    case IntegerType          => Some("INTEGER")
    case LongType             => Some("BIGINT")
    case FloatType            => Some("FLOAT")
    case DoubleType           => Some("DOUBLE")
    case decimal: DecimalType => Some(s"DECIMAL(${decimal.precision},${decimal.scale})")
    case DateType             => Some("DATE")
    case TimestampType        => Some("TIMESTAMP")
    case _                    => None
  }

  /** A constant of `dataType` as the native compiler and Spark both read it, without the native compiler parsing a
    * string. A timestamp stays a cast: Spark reads it in the session's time zone.
    */
  private def castValueSql(value: Any, dataType: DataType): Option[String] = (value, dataType) match {
    // Text that isn't valid UTF-8 would reach both compilers as U+FFFD, so such a constant keeps its cast (#562).
    case (text: UTF8String, StringType) if validUtf8(text) =>
      Some("'" + text.toString.replace("\\", "\\\\").replace("'", "''") + "'")
    case (flag: Boolean, BooleanType) => Some(if (flag) "TRUE" else "FALSE")
    case (number: Byte, ByteType)     => Some(s"CAST($number AS TINYINT)")
    case (number: Short, ShortType)   => Some(s"CAST($number AS SMALLINT)")
    case (number: Int, IntegerType)   => Some(s"CAST($number AS INTEGER)")
    case (number: Long, LongType)     => Some(s"CAST($number AS BIGINT)")
    case (number: Float, FloatType) if !number.isNaN && !number.isInfinite =>
      Some(s"CAST('$number' AS FLOAT)")
    case (number: Double, DoubleType) if !number.isNaN && !number.isInfinite =>
      Some(s"CAST('$number' AS DOUBLE)")
    case (number: Decimal, decimal: DecimalType) =>
      Some(s"CAST('${number.toJavaBigDecimal.toPlainString}' AS DECIMAL(${decimal.precision},${decimal.scale}))")
    case (days: Int, DateType) =>
      Some(LocalDate.ofEpochDay(days.toLong)).filter(date => date.getYear >= 1 && date.getYear <= 9999).map { date =>
        s"DATE '$date'"
      }
    case _ => None
  }

  private def validUtf8(text: UTF8String): Boolean =
    try {
      java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(text.getBytes))
      true
    } catch { case _: java.nio.charset.CharacterCodingException => false }

  /** The written argument of each aggregate AVG, without DISTINCT, whose argument Spark resolves to an integral type.
    * A DISTINCT average keeps its values as written, since two integers can cast to one DOUBLE. Spark resolves an
    * average in HAVING or ORDER BY that equals one its aggregate computes to that one, so such an average has no place
    * of its own in the analyzed plan: it follows the averages of the same argument when all of them sum integers.
    */
  private def integralAverages(
      sql: String,
      parsed: LogicalPlan,
      analyzed: LogicalPlan,
      caseSensitive: Boolean
  ): Set[Span] = {
    // A view's definition is not the text being compiled.
    def location(expr: Expression): Option[(Int, Int)] =
      if (expr.origin.objectType.exists(_.nonEmpty)) None
      else for (start <- expr.origin.startIndex; stop <- expr.origin.stopIndex) yield (start, stop)
    def plans(root: LogicalPlan): Seq[LogicalPlan] = {
      val seen  = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
      val found = mutable.ArrayBuffer.empty[LogicalPlan]
      def visit(plan: LogicalPlan): Unit =
        if (!seen.containsKey(plan)) {
          seen.put(plan, java.lang.Boolean.TRUE)
          found += plan
          plan.expressions.foreach(_.foreach {
            case subquery: SubqueryExpression => visit(subquery.plan)
            case _                            =>
          })
          plan.children.foreach(visit)
          plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visit)
        }
      visit(root)
      found.toSeq
    }
    def integral(average: Average): Boolean = average.child.dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _                                             => false
    }
    // Each average Spark resolved, by its place, and whether it is an aggregate's AVG of integral values.
    val averaged: Map[(Int, Int), Boolean] = plans(analyzed)
      .flatMap { plan =>
        plan.expressions.flatMap(_.collect {
          case expr: AggregateExpression if expr.aggregateFunction.isInstanceOf[Average] =>
            val average = expr.aggregateFunction.asInstanceOf[Average]
            location(expr)
              .orElse(location(average))
              .map(_ -> (plan.isInstanceOf[Aggregate] && !expr.isDistinct && integral(average)))
        }.flatten)
      }
      .groupBy(_._1)
      .map { case (at, places) => at -> places.forall(_._2) }
    def argument(function: UnresolvedFunction): Expression =
      if (caseSensitive) function.arguments.head
      else
        function.arguments.head.transformUp { case name: UnresolvedAttribute =>
          UnresolvedAttribute(name.nameParts.map(_.toLowerCase(Locale.ROOT)))
        }
    val functions = plans(parsed).flatMap(_.expressions.flatMap(_.collect {
      case function: UnresolvedFunction
          if function.arguments.size == 1 &&
            Set("avg", "mean").contains(function.nameParts.last.toLowerCase(Locale.ROOT)) =>
        function
    }))
    val (placed, unplaced) = functions.partition(function => location(function).exists(averaged.contains))
    val integralArguments = placed
      .groupBy(argument)
      .collect {
        case (written, same) if same.forall(function => location(function).exists(averaged)) => written
      }
      .toSet
    (placed.filter(function => location(function).exists(averaged)) ++
      unplaced.filter(function => !function.isDistinct && integralArguments.contains(argument(function))))
      .flatMap(function => scala.util.Try(expressionSpan(sql, function.arguments.head)).toOption)
      .toSet
  }

  /** The casts Spark's analysis adds to or from a string in `sql`, and the DECIMAL widening it adds where its type
    * rounds or can't hold an operand, by the span of the operand each converts.
    *
    * The analyzer gives a cast it adds the source span of the expression it adds it to, and a column it resolves the
    * span of wherever it first resolved that column, so a cast is found by its place in that expression: the written
    * operand there that is the same column, or has the converted operand's own span. Spark 4 shares an operand some
    * expressions repeat, such as BETWEEN's, as a common expression, which is found as the expression it shares. A
    * cast that no single written operand matches is left out. A set operation's widening is found by the branch's
    * place in its written set operation and the column's in the branch's select list. Spark casts what a branch
    * outputs, so a column the branch deduplicates or groups by keeps its written type where the cast would join
    * distinct values, as does a column another of the branch's columns reads through a lateral alias.
    */
  private def implicitCasts(
      sql: String,
      parsed: LogicalPlan,
      analyzed: LogicalPlan,
      caseSensitive: Boolean
  ): Map[Span, ImplicitCast] = {
    def location(expr: Expression): Option[(Int, Int)] =
      for (start <- expr.origin.startIndex; stop <- expr.origin.stopIndex) yield (start, stop)
    def same(left: String, right: String): Boolean = if (caseSensitive) left == right else left.equalsIgnoreCase(right)

    val written      = mutable.Map.empty[(Int, Int), mutable.ArrayBuffer[Expression]]
    val writtenPlans = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val unions       = mutable.Map.empty[(Int, Int), Union]
    def indexExpression(expr: Expression): Unit = {
      location(expr).foreach(at => written.getOrElseUpdate(at, mutable.ArrayBuffer.empty) += expr)
      expr match {
        case subquery: SubqueryExpression => indexPlan(subquery.plan)
        case _                            =>
      }
      expr.children.foreach(indexExpression)
    }
    def indexPlan(plan: LogicalPlan): Unit =
      if (!writtenPlans.containsKey(plan)) {
        writtenPlans.put(plan, java.lang.Boolean.TRUE)
        plan match {
          case union: Union =>
            for (start <- union.origin.startIndex; stop <- union.origin.stopIndex) unions.update((start, stop), union)
          case _ =>
        }
        plan.expressions.foreach(indexExpression)
        plan.children.foreach(indexPlan)
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(indexPlan)
      }
    indexPlan(parsed)

    def explicit(cast: Cast): Boolean = location(cast).exists(at =>
      written
        .get(at)
        .exists(_.exists {
          case _: Cast => true
          case function: UnresolvedFunction =>
            function.nameParts.size == 1 && castFunctions.contains(function.nameParts.head.toLowerCase(Locale.ROOT))
          case _ => false
        })
    )
    def implicitChain(expr: Expression): List[Cast] = expr match {
      case cast: Cast if cast.resolved && !explicit(cast) => cast :: implicitChain(cast.child)
      case _                                              => Nil
    }
    def converts(cast: Cast): Boolean = {
      val from = cast.child.dataType
      castTypeSql(from).isDefined && castTypeSql(cast.dataType).isDefined &&
      (from == StringType) != (cast.dataType == StringType)
    }
    // Spark compares, lists or unions a DECIMAL with an integer or another DECIMAL at one type, which can round a
    // fraction (Spark 4 keeps the integer digits) or hold fewer integer digits than an operand needs (Spark 3.5 keeps
    // the fraction). The native compiler widens them its own way. A constant narrows only where Spark's cast changes
    // its value, as a literal with more fraction digits than the column it meets.
    val integralDigits: Map[DataType, Int] = Map(ByteType -> 3, ShortType -> 5, IntegerType -> 10, LongType -> 19)
    def widensDecimal(cast: Cast): Boolean =
      cast.dataType.isInstanceOf[DecimalType] &&
        (cast.child.dataType.isInstanceOf[DecimalType] || integralDigits.contains(cast.child.dataType))
    def number(value: Any): Option[java.math.BigDecimal] = value match {
      case decimal: Decimal           => Some(decimal.toJavaBigDecimal)
      case integral: java.lang.Number => Some(new java.math.BigDecimal(integral.toString))
      case _                          => None
    }
    def changesConstant(cast: Cast): Boolean =
      !cast.child.deterministic || readsQueryTime(cast.child) || scala.util
        .Try((Option(cast.child.eval()), Option(cast.eval())))
        .toOption
        .forall {
          case (Some(before), Some(after)) =>
            !number(before).zip(number(after)).exists { case (b, a) => b.compareTo(a) == 0 }
          case (before, after) => before.isDefined != after.isDefined
        }
    def narrows(cast: Cast): Boolean = ((cast.child.dataType, cast.dataType) match {
      case (from: DecimalType, to: DecimalType) =>
        to.scale < from.scale || to.precision - to.scale < from.precision - from.scale
      case (from, to: DecimalType) => integralDigits.get(from).exists(_ > to.precision - to.scale)
      case _                       => false
    }) && (!cast.child.foldable || changesConstant(cast))

    val shared = mutable.Map.empty[Any, Expression]
    def operand(expr: Expression): Expression =
      if (expr.getClass.getSimpleName == "CommonExpressionRef") shared.getOrElse(expr.productElement(0), expr) else expr
    def matches(writtenOperand: Expression, converted: Expression): Boolean = (writtenOperand, converted) match {
      case (name: UnresolvedAttribute, attribute: AttributeReference) =>
        val qualifier = name.nameParts.init
        same(name.nameParts.last, attribute.name) && qualifier.size <= attribute.qualifier.size &&
        qualifier.zip(attribute.qualifier.takeRight(qualifier.size)).forall { case (l, r) => same(l, r) }
      case (_, _: AttributeReference) => false
      case _ => location(converted).isDefined && location(writtenOperand) == location(converted)
    }

    val casts     = mutable.Map.empty[Span, ImplicitCast]
    val conflicts = mutable.Set.empty[Span]
    def record(parent: Expression, index: Int, chain: List[Cast]): Unit = {
      // A view's definition is not the text being compiled.
      if (parent.origin.objectType.exists(_.nonEmpty)) return
      val converted = operand(chain.last.child)
      val candidates =
        location(parent).toSeq.flatMap(at => written.getOrElse(at, mutable.ArrayBuffer.empty[Expression]))
      val positional = candidates.flatMap(_.children.lift(index)).filter(matches(_, converted))
      val found =
        if (positional.nonEmpty) positional else candidates.flatMap(_.children).filter(matches(_, converted))
      found.map(expressionSpan(sql, _)).distinct match {
        case Seq(span) if !conflicts(span) =>
          val outer = chain.head
          // A constant Spark's type nulls keeps its cast, which Spark evaluates to that NULL: DuckDB folds a typed NULL
          // comparison into an empty plan, which the native compiler can't maintain.
          val value =
            if (outer.foldable && outer.deterministic && !readsQueryTime(outer))
              scala.util.Try(outer.eval()).toOption.filter(_ != null).flatMap(castValueSql(_, outer.dataType))
            else None
          val types = chain.reverse.map(cast => castTypeSql(cast.dataType))
          val cast  = ImplicitCast(if (types.forall(_.isDefined)) types.flatten else Nil, value)
          casts.get(span) match {
            case Some(existing) if existing != cast =>
              casts.remove(span)
              conflicts += span
            case _ if cast.types.nonEmpty || cast.value.nonEmpty => casts.update(span, cast)
            case _                                               =>
          }
        case _ =>
      }
    }

    val analyzedPlans = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val widenedUnions = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    def visitExpression(expr: Expression): Unit = implicitChain(expr) match {
      case Nil =>
        expr match {
          case subquery: SubqueryExpression => visitPlan(subquery.plan)
          case _                            =>
        }
        if (expr.getClass.getSimpleName == "With")
          expr.children.drop(1).filter(_.getClass.getSimpleName == "CommonExpressionDef").foreach { definition =>
            shared.update(definition.productElement(1), definition.children.head)
          }
        val chains = expr.children.map(implicitChain)
        val widened = (expr match {
          case _: BinaryComparison | _: In => true
          case _                           => false
        }) && chains.exists(_.exists(narrows))
        expr.children.zip(chains).zipWithIndex.foreach { case ((child, chain), index) =>
          if (chain.exists(converts) || widened && chain.exists(widensDecimal))
            scala.util.Try(record(expr, index, chain)).getOrElse(())
          visitExpression(chain.lastOption.fold(child)(_.child))
        }
      case chain => visitExpression(chain.last.child)
    }

    // A branch's select list, with the columns its GROUP BY names by position, by alias or with ALL, and those another
    // of its columns reads through a lateral alias.
    def unionBranch(list: Seq[Expression], grouping: Seq[Expression]): UnionBranch = {
      val groupingSets = Set("Cube", "Rollup", "GroupingSets")
      def names(expr: Expression): Seq[String] =
        expr.collect { case name: UnresolvedAttribute if name.nameParts.size == 1 => name.nameParts.head }
      def positions(expr: Expression): Seq[Int] = expr match {
        // Spark 3.5 parses a GROUP BY position as an INT constant, Spark 4 as an ordinal.
        case Literal(position: Int, IntegerType)                        => Seq(position)
        case ordinal: UnresolvedOrdinal                                 => Seq(ordinal.ordinal)
        case sets if groupingSets.contains(sets.getClass.getSimpleName) => sets.children.flatMap(positions)
        case _                                                          => Nil
      }
      val aliases = list.map {
        case alias: Alias => Some(alias.name)
        case _            => None
      }
      def reads(expr: Expression, k: Int): Boolean = aliases(k).exists(alias => names(expr).exists(same(_, alias)))
      val all = grouping.exists {
        case name: UnresolvedAttribute => name.nameParts.size == 1 && name.nameParts.head.equalsIgnoreCase("ALL")
        case _                         => false
      }
      val grouped = grouping.flatMap(positions).toSet
      UnionBranch(
        list,
        list.indices.filter(k => all || grouped(k + 1) || grouping.exists(reads(_, k))).toSet,
        list.indices.filter(k => list.indices.exists(j => j != k && reads(list(j), k))).toSet
      )
    }
    // The written branches of a set operation, through nested ones. A DISTINCT deduplicates every column below it.
    def branches(plan: LogicalPlan): Option[Seq[UnionBranch]] = plan match {
      case union: Union =>
        val lists = union.children.map(branches)
        if (lists.forall(_.isDefined)) Some(lists.flatMap(_.get)) else None
      case project: Project     => Some(Seq(unionBranch(project.projectList, Nil)))
      case aggregate: Aggregate => Some(Seq(unionBranch(aggregate.aggregateExpressions, aggregate.groupingExpressions)))
      case distinct: Distinct =>
        branches(distinct.child).map(_.map(branch => branch.copy(grouped = branch.list.indices.toSet)))
      case _ => None
    }
    // A name generated for an unnamed expression need not agree across Spark and the compiler.
    def addressable(branch: LogicalPlan, output: Seq[Attribute]): Boolean =
      output.map(_.name.toLowerCase(Locale.ROOT)).distinct.size == output.size &&
        branches(branch).flatMap(_.headOption).exists { first =>
          first.list.size == output.size && first.list.zip(output).forall {
            case (a: Alias, col)               => a.name == col.name
            case (a: UnresolvedAttribute, col) => a.nameParts.last == col.name
            case _                             => false
          }
        }
    // Each written branch of `analyzed`, with the casts Spark adds to each of its columns there and above, `after`.
    def unionColumns(
        analyzed: Union,
        written: Union,
        after: Seq[List[Cast]]
    ): Option[Seq[(UnionBranch, Seq[List[Cast]])]] =
      if (analyzed.children.size != written.children.size) None
      else {
        widenedUnions.put(analyzed, java.lang.Boolean.TRUE)
        val columns = analyzed.children.zip(written.children).map { case (child, branch) =>
          val (input, own) = child match {
            case Project(list, input) if list.size == input.output.size =>
              val own = list.zip(input.output).map {
                case (attribute: Attribute, column) if attribute.exprId == column.exprId => Some(Nil)
                case (Alias(cast: Cast, _), column) =>
                  val chain = implicitChain(cast)
                  chain.lastOption.map(_.child).collect {
                    case attribute: Attribute if attribute.exprId == column.exprId => chain.reverse
                  }
                case _ => None
              }
              if (own.forall(_.isDefined) && own.exists(_.exists(_.nonEmpty))) (input, own.flatten) else (child, Nil)
            case _ => (child, Nil)
          }
          // A UNION DISTINCT nested under UNION ALL deduplicates before Spark widens its result.
          // Preserve peer multiplicity and let both the changed keys and the replacement use the
          // final decimal scale. Pushing this cast into either inner arm would merge distinct rows.
          (input, branch) match {
            case (Distinct(_: Union), Distinct(_: Union))
                if own.exists(_.exists(narrows)) && own.flatten.forall(widensDecimal) &&
                  addressable(branch, input.output) =>
              for (
                start <- branch.origin.startIndex; end <- branch.origin.stopIndex if start >= 0 && end < sql.length
              ) {
                val select = input.output.zip(own).map { case (field, chain) =>
                  val name = s"`${field.name.replace("`", "``")}`"
                  if (chain.isEmpty) name
                  else chain.foldLeft(name)((c, cast) => s"CAST($c AS ${cast.dataType.sql})") + s" AS $name"
                }
                casts.update(Span(start, end + 1), ImplicitCast(Nil, None, projection = Some(select.mkString(", "))))
              }
            case _ =>
          }
          val chains = input.output.indices.map(k => own.lift(k).getOrElse(Nil) ++ after.lift(k).getOrElse(Nil))
          (input, branch) match {
            case (inner: Union, nested: Union) => unionColumns(inner, nested, chains)
            case _                             => branches(branch).map(_.map(_ -> chains))
          }
        }
        if (columns.forall(_.isDefined)) Some(columns.flatMap(_.get)) else None
      }
    // A cast that keeps distinct values distinct, so a DISTINCT or GROUP BY compares the values it casts alike.
    def lossless(cast: Cast): Boolean =
      cast.child.foldable || ((cast.child.dataType, cast.dataType) match {
        case (from: DecimalType, to: DecimalType) =>
          to.scale >= from.scale && to.precision - to.scale >= from.precision - from.scale
        case (from, to: DecimalType) => integralDigits.get(from).exists(_ <= to.precision - to.scale)
        case (from, to) => integralDigits.get(from).exists(digits => integralDigits.get(to).exists(digits <= _))
      })
    def widenUnion(analyzed: Union): Unit =
      for {
        start   <- analyzed.origin.startIndex
        stop    <- analyzed.origin.stopIndex
        written <- unions.get((start, stop))
        columns <- unionColumns(analyzed, written, Nil)
        width = analyzed.output.size
        if columns.forall { case (branch, chains) => branch.list.size == width && chains.size == width }
        k <- 0 until width
        if columns.exists(_._2(k).exists(narrows))
        // Spark casts what a branch outputs. Written in the branch's select list, a cast that joins distinct values
        // joins them for a DISTINCT or GROUP BY there too, and any cast changes what a lateral alias reads. Such a
        // column is left as written, for the native compiler to widen.
        if columns.forall { case (branch, chains) =>
          (!branch.grouped(k) || chains(k).forall(lossless)) && (!branch.reused(k) || chains(k).isEmpty)
        }
        targets = columns.zipWithIndex.map { case ((branch, chains), index) =>
          (branch.list(k) match {
            case alias: Alias              => Some(alias.child -> None)
            case name: UnresolvedAttribute => Some(name -> Some(name.nameParts.last))
            // A later branch's column takes the first branch's name.
            case unnamed: UnresolvedAlias if index > 0 => Some(unnamed.child -> None)
            case _                                     => None
          }) -> chains(k)
        }
        if targets.forall(_._1.isDefined)
        ((operand, name), chain) <- targets.map { case (target, chain) => target.get -> chain }
        if chain.nonEmpty
      } {
        val types = chain.map(cast => castTypeSql(cast.dataType))
        if (types.forall(_.isDefined)) {
          val span = expressionSpan(sql, operand)
          if (!casts.contains(span) && !conflicts(span)) casts.update(span, ImplicitCast(types.flatten, None, name))
        }
      }

    def visitPlan(plan: LogicalPlan): Unit =
      if (!analyzedPlans.containsKey(plan)) {
        analyzedPlans.put(plan, java.lang.Boolean.TRUE)
        plan match {
          case union: Union if !widenedUnions.containsKey(union) => scala.util.Try(widenUnion(union)).getOrElse(())
          case _                                                 =>
        }
        plan.expressions.foreach(visitExpression)
        plan.children.foreach(visitPlan)
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visitPlan)
      }
    visitPlan(analyzed)
    casts.toMap
  }

  /** The names the definition spells bare that DuckDB's parser reads as keywords where Spark reads names: the first
    * part of a column or star, a relation's name, alias and column list, a CTE's name and column list, and a column
    * alias without AS, such as `do`, `recursive` or `year`. Each reaches the native compiler back-quoted and stays
    * quoted there, where the bridge registers a source named with such a word quoted too. DuckDB takes any keyword after
    * a dot or AS, which keep their spelling, as do function names.
    */
  private def duckdbKeywordNames(sql: String, parsed: LogicalPlan, caseSensitive: Boolean): Set[Span] = {
    val names                            = mutable.Set.empty[Span]
    val visited                          = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val defined                          = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    def normalized(name: String): String = if (caseSensitive) name else name.toLowerCase(Locale.ROOT)
    def nameChar(at: Int): Boolean       = Character.isLetterOrDigit(sql.charAt(at)) || sql.charAt(at) == '_'
    def wordEnd(start: Int): Int = {
      var end = start
      while (end < sql.length && nameChar(end)) end += 1
      end
    }
    def wordStart(end: Int): Int = {
      var start = end
      while (start > 0 && nameChar(start - 1)) start -= 1
      start
    }
    def relation(word: String): Boolean = OpenIvmCompiler.DuckdbUnquotableKeywords(word)
    def cte(word: String): Boolean      = relation(word) || OpenIvmCompiler.DuckdbCteKeywords(word)
    def label(word: String): Boolean    = relation(word) || OpenIvmCompiler.DuckdbLabelKeywords(word)
    def record(start: Int, end: Int, keyword: String => Boolean): Unit =
      if (start < end && keyword(sql.substring(start, end).toLowerCase(Locale.ROOT))) names += Span(start, end)

    // A name whose first part `first` starts at `start`, as `do` in `do.owner` or `do.*`.
    def leading(start: Option[Int], first: String): Unit =
      start.filter(_ < sql.length).foreach { at =>
        val end = wordEnd(at)
        if (sql.substring(at, end) == first) record(at, end, relation)
      }

    // The column list that opens at `open`, as `(k, do)`, when it lists `expected`.
    def columnList(open: Int, expected: Seq[String]): Unit = {
      val listed = mutable.ArrayBuffer.empty[(Int, Int, String)]
      var at     = open + 1
      var closed = false
      while (at < sql.length && !closed) {
        val c = sql.charAt(at)
        if (c == ')') closed = true
        else if (c == '`') {
          val start = at
          at += 1
          while (at < sql.length && !(sql.charAt(at) == '`' && (at + 1 >= sql.length || sql.charAt(at + 1) != '`')))
            at += (if (sql.charAt(at) == '`') 2 else 1)
          at += 1
          listed += ((start, start, sql.substring(start + 1, at - 1).replace("``", "`")))
        } else if (nameChar(at)) {
          val end = wordEnd(at)
          listed += ((at, end, sql.substring(at, end)))
          at = end
        } else if (c == ',' || Character.isWhitespace(c)) at += 1
        else at = sql.length
      }
      if (closed && listed.map(_._3) == expected) listed.foreach { case (start, end, _) =>
        record(start, end, relation)
      }
    }

    def listedColumns(plan: LogicalPlan): Option[Seq[String]] = plan match {
      case aliases: UnresolvedSubqueryColumnAliases => Some(aliases.outputColumnNames)
      case table: UnresolvedInlineTable             => Some(table.names)
      case _                                        => None
    }

    // A relation's alias ends its text, before any column list: `t AS do`, `(SELECT ...) do(k, v)`.
    def relationAlias(alias: SubqueryAlias): Unit =
      alias.origin.stopIndex.filter(_ < sql.length).foreach { stop =>
        val list =
          if (sql.charAt(stop) != ')') None
          else
            listedColumns(alias.child).flatMap { expected =>
              (stop - 1 to 0 by -1)
                .find(at => "()`'\"".indexOf(sql.charAt(at)) >= 0)
                .filter(sql.charAt(_) == '(')
                .map(_ -> expected)
            }
        if (sql.charAt(stop) != ')' || list.isDefined) {
          var end = list.fold(stop + 1)(_._1)
          while (end > 0 && Character.isWhitespace(sql.charAt(end - 1))) end -= 1
          val start = wordStart(end)
          if (sql.substring(start, end) == alias.alias) {
            record(start, end, relation)
            list.foreach { case (open, expected) => columnList(open, expected) }
          }
        }
      }

    // A CTE's definition starts with its name and any column list: `do(k, v) AS (...)`.
    def cteDefinition(name: String, definition: SubqueryAlias): Unit =
      definition.origin.startIndex.filter(_ < sql.length).foreach { start =>
        val end = wordEnd(start)
        if (sql.substring(start, end) == name) {
          record(start, end, cte)
          listedColumns(definition.child).foreach { expected =>
            var open = end
            while (open < sql.length && Character.isWhitespace(sql.charAt(open))) open += 1
            if (open < sql.length && sql.charAt(open) == '(') columnList(open, expected)
          }
        }
      }

    // A column alias ends its expression's text.
    def columnAlias(named: Alias): Unit =
      for (stop <- named.origin.stopIndex if stop < sql.length; child <- named.child.origin.stopIndex) {
        val end    = stop + 1
        val start  = wordStart(end)
        var before = start
        while (before > 0 && Character.isWhitespace(sql.charAt(before - 1))) before -= 1
        val afterAs = before >= 2 && sql.substring(before - 2, before).equalsIgnoreCase("as") &&
          (before == 2 || !nameChar(before - 3))
        if (start > child && !afterAs && sql.substring(start, end) == named.name) record(start, end, label)
      }

    def visitExpression(expr: Expression, bound: Set[String]): Unit = expr match {
      case lambda: LambdaFunction =>
        val parameters = lambda.arguments.collect { case v: UnresolvedNamedLambdaVariable =>
          normalized(v.nameParts.head)
        }
        visitExpression(lambda.function, bound ++ parameters)
      case subquery: SubqueryExpression =>
        visitPlan(subquery.plan)
        subquery.children.foreach(visitExpression(_, bound))
      case other =>
        other match {
          // `GROUP BY ALL` parses as a column `ALL`.
          case attr: UnresolvedAttribute
              if !(attr.nameParts.size == 1 && attr.nameParts.head.equalsIgnoreCase("all")) =>
            leading(attr.origin.startIndex, attr.nameParts.head)
          case star: UnresolvedStar => star.target.flatMap(_.headOption).foreach(leading(star.origin.startIndex, _))
          case variable: UnresolvedNamedLambdaVariable if !bound(normalized(variable.nameParts.head)) =>
            leading(variable.origin.startIndex, variable.nameParts.head)
          case named: Alias => columnAlias(named)
          case _            =>
        }
        other.children.foreach(visitExpression(_, bound))
    }

    def visitPlan(plan: LogicalPlan): Unit =
      if (!visited.containsKey(plan)) {
        visited.put(plan, java.lang.Boolean.TRUE)
        plan match {
          case scope: UnresolvedWith =>
            // Spark 4.1 adds a recursion limit to each CTE.
            scope.cteRelations.foreach { relation =>
              defined.put(relation._2, java.lang.Boolean.TRUE)
              cteDefinition(relation._1, relation._2)
            }
          case alias: SubqueryAlias if !defined.containsKey(alias) => relationAlias(alias)
          // A table or a CTE the definition reads by one bare name, as `do` in `FROM do`.
          case table: UnresolvedRelation if table.multipartIdentifier.size == 1 =>
            leading(table.origin.startIndex, table.multipartIdentifier.head)
          case named: WithWindowDefinition => named.windowDefinitions.values.foreach(visitExpression(_, Set.empty))
          case _                           =>
        }
        plan.expressions.foreach(visitExpression(_, Set.empty))
        plan.children.foreach(visitPlan)
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(visitPlan)
      }
    visitPlan(parsed)
    names.toSet
  }
}
