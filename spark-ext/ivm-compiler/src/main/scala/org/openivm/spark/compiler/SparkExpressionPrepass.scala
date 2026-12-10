package org.openivm.spark.compiler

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
  UnresolvedStar
}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CaseWhen,
  Cast,
  CreateNamedStruct,
  DateAdd,
  DateSub,
  ElementAt,
  Expression,
  Explode,
  TimeWindow,
  Generator,
  Inline,
  PosExplode,
  Stack,
  GetArrayItem,
  ILike,
  If,
  LambdaFunction,
  Like,
  Literal,
  NamePlaceholder,
  RLike,
  RegExpReplace,
  Sequence,
  String2TrimExpression,
  StringTrim,
  SubqueryExpression,
  TimestampAdd,
  UnresolvedWindowExpression,
  WindowExpression,
  UnresolvedNamedLambdaVariable,
  UserDefinedExpression
}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.{NaturalJoin, UsingJoin}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Generate,
  Join,
  LogicalPlan,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  UnresolvedWith
}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedHaving, UnresolvedRelation}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{
  ArrayType,
  DataType,
  CalendarIntervalType,
  DateType,
  DecimalType,
  DayTimeIntervalType,
  IntegerType,
  LongType,
  NullType,
  StringType,
  StructField,
  StructType,
  TimestampType
}
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.openivm.spark.compiler.SparkExpressionMarker._

private[spark] object SparkExpressionPrepass {
  val RestoredInitialLoadProperty = "_ivm_spark_expression_initial_load_sql"
  final case class Prepared(sql: String, markers: SparkExpressionMarker, supportsNativeCompile: Boolean = true) {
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

  private val resultTypes: Map[String, ResultType] = Map(
    "regexp_replace"  -> Text,
    "regexp_extract"  -> Text,
    "regexp_like"     -> Boolean,
    "sha2"            -> Text,
    "to_json"         -> Text,
    "lower"           -> Text,
    "split"           -> TextArray,
    "size"            -> Integer,
    "unix_timestamp"  -> Long,
    "unix_micros"     -> Long,
    "unix_seconds"    -> Long,
    "unix_date"       -> Integer,
    "xxhash64"        -> Long,
    "substring_index" -> Text,
    "encode"          -> Binary,
    "raise_error"     -> Text,
    "date_format"     -> Text
  )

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

  private def outputPlan(plan: LogicalPlan): LogicalPlan = plan match {
    case withCtes: UnresolvedWith => outputPlan(withCtes.child)
    case other                    => other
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
    val originalPlan             = CatalystSqlParser.parsePlan(originalSql)
    val sql                      = withoutTopLevelLocalSort(originalSql, originalPlan)
    val parsed                   = if (sql == originalSql) originalPlan else CatalystSqlParser.parsePlan(sql)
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
            val inputTypes = values.map {
              case cast: Cast => cast.child.dataType
              case value      => value.dataType
            }.toSet
            val result = branch.dataType match {
              case StringType    => Some(Text)
              case TimestampType => Some(Timestamp)
              case _             => None
            }
            for {
              start <- branch.origin.startIndex
              stop  <- branch.origin.stopIndex
              kind  <- result
              if inputTypes.contains(StringType) && inputTypes.contains(TimestampType)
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

    def targetCandidate(expr: Expression): Option[ResultType] = expr match {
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
        else resultTypes.get(name)
      case _ => None
    }

    var nextScope    = 0
    val visitedPlans = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()

    def hasOrigin(expr: Expression): Boolean = expr.origin.startIndex.isDefined && expr.origin.stopIndex.isDefined

    def hasCompleteSpan(expr: Expression): Boolean = !expr.exists(node => !hasOrigin(node))

    def canTemplateGeneratorInput(expr: Expression): Boolean =
      canTemplate(expr) && (expr.isInstanceOf[Literal] || hasCompleteSpan(expr))

    def nativeDateBound(expr: Expression): Option[String] = expr match {
      case a: UnresolvedAttribute if hasOrigin(a) =>
        val span = expressionSpan(sql, a)
        Some(sql.substring(span.start, span.end))
      case c: Cast if c.dataType == DateType =>
        nativeDateBound(c.child).map(arg => s"CAST($arg AS DATE)")
      case f: UnresolvedFunction
          if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("to_date") && f.arguments.size == 1 &&
            !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls =>
        nativeDateBound(f.arguments.head).map(arg => s"CAST($arg AS DATE)")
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
            val body = template(sql, arg, span, args, caseSensitive, e => e.sql)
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

    def stringFieldTransformSeed(f: UnresolvedFunction): Option[String] = f.arguments match {
      case Seq(_: UnresolvedAttribute, lambda: LambdaFunction) if canTemplate(f) && hasCompleteSpan(f) =>
        (lambda.arguments, lambda.function) match {
          case (Seq(variable: UnresolvedNamedLambdaVariable), struct: UnresolvedFunction)
              if struct.nameParts.size == 1 && struct.nameParts.head.equalsIgnoreCase("named_struct") =>
            struct.arguments match {
              case Seq(Literal(name, StringType), cast: Cast)
                  if name != null && name.toString.nonEmpty && cast.dataType == StringType =>
                cast.child match {
                  case field: UnresolvedNamedLambdaVariable
                      if field.nameParts.size == 2 && normalized(field.nameParts.head) == normalized(
                        variable.nameParts.head
                      ) =>
                    arraySeed(ArrayType(StructType(Seq(StructField(name.toString, StringType)))))
                  case _ => None
                }
              case _ => None
            }
          case _ => None
        }
      case _ => None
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
            case input => template(sql, input, expressionSpan(sql, input), args, caseSensitive, e => e.sql)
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
                  Some(sql.substring(span.start, span.end))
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
      case _                   => None
    }
    val publicationHaving      = topLevelHaving(parsed)
    var publicationHavingScope = Option.empty[Int]

    val dailyWindowType = StructType(Seq(StructField("start", TimestampType), StructField("end", TimestampType)))
    lazy val timestampWindowScopes = {
      val scopes = mutable.Set.empty[Span]
      def collect(plan: LogicalPlan): Unit = {
        plan match {
          case project: Project =>
            if (
              project.projectList.exists {
                case a: Alias => a.metadata.contains(TimeWindow.marker) && a.dataType == dailyWindowType
                case _        => false
              }
            ) {
              for (start <- project.origin.startIndex; stop <- project.origin.stopIndex)
                scopes += Span(start, stop + 1)
            }
          case _ =>
        }
        plan.expressions.foreach(_.foreach {
          case subquery: SubqueryExpression => collect(subquery.plan)
          case _                            =>
        })
        plan.children.foreach(collect)
      }
      analyzedPlan.foreach(collect)
      scopes.toSet
    }

    def dailyWindowEdits(plan: LogicalPlan): Unit = {
      val input = plan match {
        case a: Aggregate => Some(a.child)
        case p: Project   => Some(p.child)
        case _            => None
      }
      def relation(p: LogicalPlan): Boolean = p match {
        case _: UnresolvedRelation => true
        case a: SubqueryAlias      => a.child.isInstanceOf[UnresolvedRelation]
        case _                     => false
      }
      def timeColumn(call: UnresolvedFunction): Option[UnresolvedAttribute] = call.arguments match {
        case Seq(attr: UnresolvedAttribute, Literal(duration, StringType))
            if duration != null && duration.toString.equalsIgnoreCase("1 day") &&
              !call.isDistinct && call.filter.isEmpty && !call.ignoreNulls =>
          Some(attr)
        case _ => None
      }
      input.foreach { child =>
        val calls = plan.expressions.flatMap(_.collect {
          case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("window") => f
        })
        val directCalls = plan.expressions.map {
          case a: Alias => a.child
          case expr     => expr
        }
        if (calls.nonEmpty && calls.forall(call => directCalls.exists(_ eq call))) {
          val columns = calls.map(timeColumn)
          val site = for {
            start <- plan.origin.startIndex
            stop  <- plan.origin.stopIndex if timestampWindowScopes(Span(start, stop + 1))
            attr  <- columns.head
            if columns.forall(_.exists(_.nameParts.map(normalized) == attr.nameParts.map(normalized)))
            edit <- child match {
              case f: Filter if relation(f.child) =>
                val condition = expressionSpan(sql, f.condition)
                Some((condition.start, Some(condition.end)))
              case p if relation(p) => p.origin.stopIndex.map(end => (end + 1, None))
              case _                => None
            }
          } yield (attr, edit)
          site.foreach { case (attr, (start, end)) =>
            val column = attr.nameParts.map(quoted).mkString(".")
            val seed   = """struct_pack("start" := CAST(NULL AS TIMESTAMP), "end" := CAST(NULL AS TIMESTAMP))"""
            val bucket = markers.encode(Seq(column), Struct(seed), rowLocal = true) { case Seq(ts) =>
              val micros = s"unix_micros($ts)"
              val day    = "86400000000L"
              val lower  = s"($micros - pmod($micros, $day))"
              val fields = s"named_struct('start', timestamp_micros($lower), 'end', timestamp_micros($lower + $day))"
              s"CASE WHEN $ts IS NOT NULL THEN CAST($fields AS STRUCT<start: TIMESTAMP_LTZ, end: TIMESTAMP_LTZ>) END"
            }
            calls.foreach(f => structuralEdits.update(expressionSpan(sql, f), bucket))
            // Spark filters at the window's input, not at the source or enclosing query.
            val notNull = s"$column IS NOT NULL"
            end match {
              case Some(stop) =>
                structuralEdits.update(Span(start, start), s"$notNull AND (")
                structuralEdits.update(Span(stop, stop), ")")
              case None => structuralEdits.update(Span(start, start), s" WHERE $notNull ")
            }
          }
        }
      }
    }

    def expressions(expr: Expression, scope: Int): Unit = expr match {
      case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("transform") =>
        stringFieldTransformSeed(f).foreach(seed => targets += ((f, GeneratorArray(seed), scope)))
        f.children.foreach(child => expressions(child, scope))
      case c: Cast if c.dataType.isInstanceOf[ArrayType] && c.child == Literal(null, NullType) =>
        arraySeed(c.dataType).foreach(seed => targets += ((c, GeneratorArray(seed), scope)))
      case f: UnresolvedFunction
          if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("max_by") &&
            f.arguments.size == 2 && !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls =>
        computedRankSeed(f.arguments(1)).foreach(seed => targets += ((f.arguments(1), Struct(seed), scope)))
        f.children.foreach(child => expressions(child, scope))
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
      case branch: CaseWhen
          if branch.branches.size == 1 && branch.branches.head._2.isInstanceOf[UnresolvedAttribute] &&
            branch.elseValue.exists(_.isInstanceOf[UnresolvedAttribute]) &&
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
      case _: LambdaFunction =>
      case _ =>
        targetCandidate(expr) match {
          case Some(_) if hasRelationalOperand(expr) =>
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

    def computedRankSeed(expr: Expression): Option[String] = {
      def castType(c: Cast): Option[DataType] =
        c.dataType match {
          case StringType | TimestampType | _: DecimalType
              if c.child.isInstanceOf[UnresolvedAttribute] || isSparkConstant(c.child) =>
            Some(c.dataType)
          case _ => None
        }

      def rankType(e: Expression): Option[DataType] = e match {
        case c: Cast => castType(c)
        case f: UnresolvedFunction
            if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("coalesce") &&
              f.arguments.size == 2 && isTemplateFunction(f, inLambda = false) =>
          (f.arguments.head, f.arguments.last) match {
            case (c: Cast, d: Cast) => castType(c).filter(t => castType(d).contains(t) && isSparkConstant(d))
            case (c: Cast, Literal(_, StringType)) => castType(c).filter(_ == StringType)
            case _                                 => None
          }
        case _ => None
      }

      expr match {
        case f: UnresolvedFunction
            if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("named_struct") &&
              f.arguments.nonEmpty && f.arguments.size % 2 == 0 && canTemplate(f) && hasCompleteSpan(f) =>
          val fields = f.arguments
            .grouped(2)
            .map {
              case Seq(Literal(name, StringType), value) if name != null && name.toString.nonEmpty =>
                rankType(value).map(name.toString -> _)
              case _ => None
            }
            .toVector
          val typed = fields.flatten
          if (typed.size == fields.size && typed.map(_._1.toLowerCase(Locale.ROOT)).distinct.size == typed.size) {
            val ddl = typed.map { case (name, dataType) =>
              s"${OpenIvmCompiler.quoteDuckdbIdent(name)} := CAST(NULL AS ${OpenIvmCompiler.sparkToDuckdbType(dataType)})"
            }
            Some(s"struct_pack(${ddl.mkString(", ")})")
          } else None
        case _ => None
      }
    }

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
        if (publicationHaving.exists(_ eq plan)) publicationHavingScope = Some(scope)
        dailyWindowEdits(plan)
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
                  val source = sql.substring(from, end + 1)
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
        val lateral = plan match {
          case gen: Generate if !starInScope =>
            gen.generator match {
              case function: UnresolvedGenerator
                  if function.name == FunctionIdentifier(function.name.funcName) &&
                    Set("explode", "posexplode", "inline", "stack").contains(
                      function.name.funcName.toLowerCase(Locale.ROOT)
                    ) &&
                    !generators.keysIterator.exists(span => gen.origin.stopIndex.contains(span.end - 1)) =>
                lateralProjection(gen, function)
              case _ => None
            }
          case _ => None
        }
        lateral match {
          case Some(edit) => lateralGenerators.update(edit.span, edit)
          case None       => plan.expressions.foreach(expr => expressions(expr, scope))
        }
        plan.children.foreach(child => plans(child, childStar))
        plan.innerChildren.collect { case child: LogicalPlan => child }.foreach(child => plans(child))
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

    def encode(span: Span, expr: Expression, result: ResultType, scope: Int): String =
      seedLiterals.getOrElse(span, encodeMarker(span, expr, result, scope))

    def encodeMarker(span: Span, expr: Expression, result: ResultType, scope: Int): String = {
      if (result == DateValue) {
        literalDateArithmetic(expr) match {
          case Some(literal) => return literal.sql
          case None          =>
        }
      }
      foldSparkConstant(expr) match {
        case Some(literal) => return literal
        case None          =>
      }
      val arguments = mutable.ArrayBuffer.empty[String]
      val body      = template(sql, expr, span, arguments, caseSensitive, nativeInput)
      val inputs    = if (arguments.isEmpty) Seq("0") else arguments.toSeq
      val spelling = expr match {
        case trim: String2TrimExpression => trim.sql
        case _                           => sql.substring(span.start, span.end)
      }
      val key = (scope, spelling, result, inputs.toVector)
      encodedExpressions.get(key) match {
        case Some((previous, existing)) if expr.semanticEquals(previous) => existing
        case _ =>
          val rowLocal = canTemplate(expr) && !expr.exists {
            case function: UnresolvedFunction =>
              val name = function.nameParts.head.toLowerCase(Locale.ROOT)
              name == "unix_timestamp" || name == "raise_error"
            case _ => false
          }
          val created = markers.encode(
            inputs,
            result,
            publicationHaving = publicationHavingScope.contains(scope),
            rowLocal = rowLocal
          )(args => body(args))
          encodedExpressions.update(key, expr -> created)
          created
      }
    }

    // Native inputs retain their scalar/aggregate structure; only their Spark-specific descendants are opaque.
    def renderTargets(span: Span, includeRoot: Boolean): String = {
      val output = new StringBuilder
      var cursor = span.start
      orderedTargets.foreach { case (location, (expr, result, scope)) =>
        if (location.start >= cursor && location.end <= span.end && (includeRoot || location != span)) {
          output ++= sql.substring(cursor, location.start)
          output ++= encode(location, expr, result, scope)
          cursor = location.end
        }
      }
      output ++= sql.substring(cursor, span.end)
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
    val edits = (leafEdits.keySet ++ lateralGenerators.keySet).toSeq
      .sortBy(span => (span.start, if (span.start == span.end) Int.MinValue else -span.end))
    def renderFragment(fragment: Span): String = {
      var cursor = fragment.start
      var owner  = Option.empty[LateralEdit]
      val output = new StringBuilder
      edits.iterator.filter(span => span.start >= fragment.start && span.end <= fragment.end).foreach { span =>
        if (!owner.exists(edit => span.start >= edit.input.start && span.end <= edit.input.end)) {
          if (span.start < cursor) throw new IllegalArgumentException("Overlapping Spark expression spans")
          output ++= sql.substring(cursor, span.start)
          owner = lateralGenerators.get(span)
          output ++= owner.map(edit => edit.render(renderFragment(edit.input))).getOrElse(leafEdits(span))
          cursor = span.end
        }
      }
      output ++= sql.substring(cursor, fragment.end)
      output.toString
    }
    Prepared(renderFragment(Span(0, sql.length)), markers)
  }

  private def expressionSpan(sql: String, expr: Expression): Span = {
    val origin = originSpan(sql, expr)
    expr match {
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
      nativeInput: Expression => String,
      initialBindings: Set[String] = Set.empty
  ): Seq[String] => String = {
    val edits = mutable.ArrayBuffer.empty[Edit]
    def attribute(node: Expression, parts: Seq[String], bound: Set[String]): Unit = {
      val location = originSpan(sql, node)
      val value    = sql.substring(location.start, location.end)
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
          template(sql, inner, valueSpan, arguments, caseSensitive, nativeInput, bound)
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
}
