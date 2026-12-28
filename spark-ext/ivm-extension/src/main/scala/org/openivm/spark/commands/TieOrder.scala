package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeReference,
  AttributeSet,
  CaseWhen,
  Cast,
  CreateNamedStruct,
  Descending,
  EqualNullSafe,
  EqualTo,
  Explode,
  ExprId,
  Expression,
  ExpressionSet,
  If,
  IntegerLiteral,
  LessThan,
  LessThanOrEqual,
  Literal,
  NamedExpression,
  PosExplode,
  RangeFrame,
  RowFrame,
  RowNumber,
  Sequence,
  SortOrder,
  SpecifiedWindowFrame,
  UnboundedFollowing,
  UnboundedPreceding,
  WindowExpression,
  WindowFunction
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, First, MaxBy, MinBy}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PushDownPredicates}
import org.apache.spark.sql.catalyst.plans.{FullOuter, InnerLike, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Distinct,
  Filter,
  Generate,
  GlobalLimit,
  Join,
  LeafNode,
  LocalLimit,
  LocalRelation,
  LogicalPlan,
  Offset,
  Project,
  Sort,
  SubqueryAlias,
  Tail,
  Union,
  View,
  Window,
  WithCTE
}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{
  ArrayType,
  BooleanType,
  ByteType,
  CalendarIntervalType,
  DataType,
  DateType,
  DayTimeIntervalType,
  IntegerType,
  LongType,
  MapType,
  ShortType,
  StringType,
  StructType,
  TimestampNTZType,
  TimestampType,
  YearMonthIntervalType
}
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.openivm.spark.common.{MvCatalog, MvMetadata, MvProjectionSource}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** A reason a definition is not deterministic or not incrementally maintainable, with the change that fixes it.
  * `clock` marks a reason that names a clock call, so the same call is not reported twice.
  */
private[spark] final case class Finding(code: String, message: String, clock: Boolean = false)

/** Finds the windows, aggregates and limits whose result depends on how Spark orders rows that their own
  * ordering doesn't separate. Such a query can return different rows for the same input, so a recompute
  * need not reproduce the rows a view committed.
  *
  * An ordering is total when it covers every column of its input, or a unique key of that input: `GROUP BY`
  * and `DISTINCT` outputs, `rn = 1` over a `ROW_NUMBER` partition, or a key of an upstream materialized view
  * derived from its definition the same way.
  */
private[commands] object TieOrder {
  val WindowCode    = "NONDETERMINISTIC_WINDOW_ORDER"
  val AggregateCode = "NONDETERMINISTIC_AGGREGATE_ORDER"
  val LimitCode     = "NONDETERMINISTIC_LIMIT_ORDER"

  /** Whether ties can make a recompute of the view return other rows, as CREATE found: refresh evidence reports it. */
  val DependentKey = "_ivm_tie_dependent"

  private val OrderDependentAggregates =
    Set("First", "Last", "AnyValue", "CollectList", "CollectSet", "MaxBy", "MinBy", "ApproximatePercentile")
  private val Collections      = Set("CollectList", "CollectSet")
  private val TieFreeFunctions = Set("Rank", "DenseRank", "PercentRank", "CumeDist")
  private val OrderInsensitive = Set("ArraySort", "SortArray", "Size", "ArrayMax", "ArrayMin")

  def findings(spark: SparkSession, plan: LogicalPlan, memo: UniqueKeys.Memo = new UniqueKeys.Memo): Seq[Finding] = {
    val keys = new UniqueKeys(spark, memo)
    // An inlined CTE repeats once per reference: check each distinct operator once.
    val checked                           = mutable.HashSet.empty[LogicalPlan]
    def first(node: LogicalPlan): Boolean = checked.add(Try(node.canonicalized).getOrElse(node))
    val inlined                           = inline(plan)
    keys.registerCtes(inlined)
    // Beside a partitioned window, a STRICT refresh renumbers rows over all rows only by plain columns.
    val plainOnly = WindowPartitionKeys.partitioned(inlined)
    inlined
      .collectWithSubqueries {
        case window: Window if first(window)          => windowFinding(window, keys, plainOnly).toSeq
        case aggregate: Aggregate if first(aggregate) => aggregateFindings(aggregate, keys)
        case limit: GlobalLimit if first(limit) =>
          limitFinding(s"LIMIT ${limit.limitExpr.sql}", limit.child, keys).toSeq
        case offset: Offset if first(offset) =>
          limitFinding(s"OFFSET ${offset.offsetExpr.sql}", offset.child, keys).toSeq
        case tail: Tail if first(tail) => limitFinding(s"tail(${tail.limitExpr.sql})", tail.child, keys).toSeq
      }
      .flatten
      .distinct
  }

  /** The unique keys of `plan`'s output, by column name. */
  def outputKeys(
      spark: SparkSession,
      plan: LogicalPlan,
      memo: UniqueKeys.Memo = new UniqueKeys.Memo
  ): Seq[Seq[String]] = {
    val inlined = inline(plan)
    val output  = inlined.output
    val keys    = new UniqueKeys(spark, memo)
    keys.registerCtes(inlined)
    keys.keysOf(inlined).toSeq.flatMap { key =>
      val columns = key.toSeq.flatMap {
        case a: Attribute => output.find(_.exprId == a.exprId).map(_.name)
        case _            => None
      }
      if (columns.size == key.size) Some(columns) else None
    }
  }

  // Inlining copies a CTE into each reference, so CTEs built from reused CTEs grow exponentially. Past this many
  // operators, the CTEs stay references: each definition's keys are proven once and marked on its references.
  private val MaxInlinedOperators = 20000

  private val inlineLimit = new ThreadLocal[Integer] {
    override def initialValue(): Integer = MaxInlinedOperators
  }

  /** Runs `body` with CTEs kept as references past `limit` operators, so specs can cover that path on small queries. */
  private[commands] def withInlineLimit[T](limit: Int)(body: => T): T = {
    inlineLimit.set(limit)
    try body
    finally inlineLimit.remove()
  }

  private[commands] def inline(plan: LogicalPlan): LogicalPlan =
    Try(InlineCTE(alwaysInline = true)(plan)).toOption.filter(within(_, inlineLimit.get())).getOrElse(plan)

  private def within(plan: LogicalPlan, limit: Int): Boolean = {
    var left = limit
    def visit(node: LogicalPlan): Boolean = {
      left -= 1
      left >= 0 && node.children.forall(visit) && node.subqueries.forall(visit)
    }
    visit(plan)
  }

  private def name(e: Expression): String = e.getClass.getSimpleName

  private def tieSensitive(window: WindowExpression): Boolean = window.windowFunction match {
    case f if TieFreeFunctions(name(f)) => false
    case aggregate: AggregateExpression =>
      OrderDependentAggregates(name(aggregate.aggregateFunction)) || partialRows(window)
    case _: WindowFunction => true
    case _                 => partialRows(window)
  }

  private def partialRows(window: WindowExpression): Boolean = window.windowSpec.frameSpecification match {
    case SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing) => false
    case SpecifiedWindowFrame(RowFrame, _, _)                                   => true
    case _                                                                      => false
  }

  private def windowFinding(window: Window, keys: UniqueKeys, plainOnly: Boolean): Option[Finding] = {
    val functions = window.windowExpressions.flatMap(_.collect { case w: WindowExpression if tieSensitive(w) => w })
    if (functions.isEmpty) return None
    val text     = new Text(window.child)
    val ordering = window.partitionSpec ++ window.orderSpec.map(_.child)
    val star     = UniqueKeys.starInScope(window.child) && !(plainOnly && window.partitionSpec.isEmpty)
    keys.gap(window.child, ordering, star).map { gap =>
      val calls = functions.map(f => text(f.windowFunction)).distinct.mkString(", ")
      val spec = Seq(
        if (window.partitionSpec.isEmpty) None
        else Some("PARTITION BY " + window.partitionSpec.map(text(_)).mkString(", ")),
        if (window.orderSpec.isEmpty) None else Some("ORDER BY " + window.orderSpec.map(text.order).mkString(", ")),
        functions
          .filter(_.windowFunction.isInstanceOf[AggregateExpression])
          .map(_.windowSpec.frameSpecification)
          .collectFirst { case frame @ SpecifiedWindowFrame(RowFrame, _, _) =>
            frame.sql
          }
      ).flatten.mkString(" ")
      val tie =
        if (ordering.isEmpty) "can read a partition's rows in any order"
        else s"orders rows that tie on (${ordering.map(text(_)).mkString(", ")}) either way"
      val problem  = s"$calls OVER ($spec) $tie, so the same input can produce different rows."
      val siblings = UniqueKeys.windowColumns(window.child)
      // Spark names a window call written inside an expression `_weN`, which no query can name: show the call.
      val internal = UniqueKeys.windowCalls(window.child).map { case (name, call) => name -> text(call) }
      val fix = gap.terms match {
        case Some(terms) if window.orderSpec.isEmpty =>
          s"Order it: ORDER BY ${terms.mkString(", ")} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING."
        case Some(terms) if terms.exists(internal.contains) =>
          s"${terms.flatMap(internal.get).mkString(", ")} is another window of this SELECT, which its ORDER BY " +
            "can't name. Compute it as a column in a subquery, then append that column to this window's ORDER BY " +
            "in the outer query."
        case Some(terms) if terms.exists(siblings) =>
          val named = terms.filter(siblings).mkString(", ")
          s"$named comes from another window of this SELECT, which its ORDER BY can't name. Compute $named in a " +
            s"subquery, then order this window by ${(window.orderSpec.map(text.order) ++ terms).mkString(", ")} " +
            "in the outer query."
        case Some(terms) =>
          keys.declarable(window.child, ordering, star, gap.columns) match {
            case Some(views) =>
              val declarations = views.map { case (id, key) =>
                s"${MvColumnContract.declaration(key)} on ${TableIdentifier(id.table, id.database).quotedString}"
              }
              s"Rows tie only where a view this query joins matches a row more than once, and " +
                s"${terms.mkString(", ")} reach the output only through an expression. Declare the key each of " +
                "those views is joined on in its TBLPROPERTIES, which its CREATE and every refresh check: " +
                s"${declarations.mkString("; ")}."
            case None =>
              s"Append ${terms.mkString(", ")} to its ORDER BY: " +
                s"ORDER BY ${(window.orderSpec.map(text.order) ++ terms).mkString(", ")}."
          }
        case None => gap.unorderableAdvice("this window", "struct(*)")
      }
      Finding(WindowCode, s"$problem $fix")
    }
  }

  private def orderDependent(e: Expression): Seq[AggregateExpression] = e match {
    case aggregate: AggregateExpression =>
      if (OrderDependentAggregates(name(aggregate.aggregateFunction))) Seq(aggregate) else Nil
    case wrapper if OrderInsensitive(name(wrapper)) =>
      wrapper.children match {
        case collected +: rest if collection(collected) => rest.flatMap(orderDependent)
        case children                                   => children.flatMap(orderDependent)
      }
    case other => other.children.flatMap(orderDependent)
  }

  // Collected values, also once deduplicated: which values they hold doesn't depend on the order rows arrive in.
  private def collection(e: Expression): Boolean = e match {
    case collected: AggregateExpression                => Collections(name(collected.aggregateFunction))
    case distinct if name(distinct) == "ArrayDistinct" => distinct.children.headOption.exists(collection)
    case _                                             => false
  }

  private def fields(e: Expression): Seq[Expression] = e match {
    case struct: CreateNamedStruct => struct.valExprs.flatMap(fields)
    case other                     => Seq(other)
  }

  /** The one value a ranking can take besides NULL: the only branch of a CASE or IF that isn't NULL. */
  private def guarded(ranking: Expression): Expression = {
    def isNull(e: Expression): Boolean = e match {
      case Literal(null, _) => true
      case cast: Cast       => isNull(cast.child)
      case _                => false
    }
    ranking match {
      case CaseWhen(Seq((_, value)), otherwise) if otherwise.forall(isNull) => guarded(value)
      case If(_, value, otherwise) if isNull(otherwise)                     => guarded(value)
      case If(_, otherwise, value) if isNull(otherwise)                     => guarded(value)
      case other                                                            => other
    }
  }

  /** Whether a window column holds the same value for rows with the same partition values (`Some(false)`), or the
    * same partition and order values (`Some(true)`): aggregates over a whole partition or a RANGE frame, and ranks.
    * A row number, an offset or a ROWS frame depends on where a row sorts among ties, even among identical rows.
    */
  private[commands] def keyedBy(window: WindowExpression): Option[Boolean] = window.windowFunction match {
    case f if TieFreeFunctions(name(f)) => Some(true)
    case aggregate: AggregateExpression if !OrderDependentAggregates(name(aggregate.aggregateFunction)) =>
      window.windowSpec.frameSpecification match {
        case SpecifiedWindowFrame(_, UnboundedPreceding, UnboundedFollowing) => Some(false)
        case SpecifiedWindowFrame(RangeFrame, _, _)                          => Some(true)
        case _                                                               => None
      }
    case _ => None
  }

  private def aggregateFindings(aggregate: Aggregate, keys: UniqueKeys): Seq[Finding] = {
    val text = new Text(aggregate.child)
    val group =
      if (aggregate.groupingExpressions.isEmpty) "in this aggregate"
      else s"in GROUP BY ${aggregate.groupingExpressions.map(text(_)).mkString(", ")}"
    val calls = mutable.LinkedHashMap.empty[AggregateExpression, String]
    aggregate.aggregateExpressions.foreach(named => orderDependent(named).foreach(calls.getOrElseUpdate(_, named.name)))
    calls.toSeq.flatMap { case (call, column) =>
      val ranking = call.aggregateFunction match {
        case MaxBy(_, ordering) => Some(ordering)
        case MinBy(_, ordering) => Some(ordering)
        case _                  => None
      }
      val value = call.aggregateFunction.children.head
      // max_by and min_by skip rows whose ranking is NULL, so a CASE or IF that is NULL outside one branch ranks
      // rows by that branch alone.
      val ranks = ranking.map(guarded)
      // A ranking that holds the value itself, as max_by(a + b, struct(t, a + b)) does, ties only rows with that value.
      def ranked(e: Expression): Boolean = ranks.exists(r => fields(r).exists(_.semanticEquals(e))) || (e match {
        case struct: CreateNamedStruct => struct.valExprs.forall(ranked)
        case _                         => false
      })
      val reads = Some(value.references)
      (if (ranked(value)) None
       else keys.gap(aggregate.child, aggregate.groupingExpressions ++ ranks, star = true, reads)).map { gap =>
        val fn      = call.aggregateFunction.prettyName
        val written = brief(text(call), s"$fn(...) AS ${UniqueKeys.ident(column)}")
        val message = (call.aggregateFunction, ranking) match {
          case (_, Some(ordering)) =>
            val rank = text(ordering)
            // Structs compare field by field, so the tiebreak extends a struct ranking's fields rather than nesting it.
            val parts = fields(ordering).map(text(_))
            val tiebreak = gap.terms.map {
              case Seq("struct(*)") => s"struct(${(parts :+ "*").mkString(", ")})"
              case terms            => s"struct(${(parts ++ terms).mkString(", ")})"
            }
            val fix = tiebreak.fold(gap.unorderableAdvice("the aggregate", "struct(*)")) { struct =>
              // A struct is never NULL: keep out the rows that the NULL ranking skips now.
              if (ordering.nullable) {
                val kept = (call.filter.map(text(_)).toSeq :+ s"$rank IS NOT NULL").mkString(" AND ")
                s"Rank by $struct instead of $rank, and add FILTER (WHERE $kept) to keep skipping the rows " +
                  "whose ranking is NULL."
              } else s"Rank by $struct instead of $rank."
            }
            s"$written $group picks any of the rows that tie on $rank. $fix"
          case (collected, None) if Collections(name(collected)) =>
            s"$written $group lists values in the order Spark reads rows. Sort them: " +
              brief(s"sort_array(${text(call)})", s"wrap $fn(...) in sort_array(...)") + "."
          case (approx, None) if name(approx) == "ApproximatePercentile" =>
            val exact = brief(
              s"percentile(${text(approx.children.head)}, ${text(approx.children(1))})",
              "percentile(...)"
            )
            s"$written $group estimates from rows in the order Spark reads them, so a recompute can return " +
              s"another value. Use $exact for the exact value, or compute it in the query that reads the view."
          case (picker, None) =>
            val value = brief(text(picker.children.head), "...")
            s"$written $group returns any one row's value. Use max($value) or min($value), " +
              s"or max_by($value, struct(*)) to keep one row's value."
        }
        Finding(AggregateCode, message)
      }
    }
  }

  /** `sql`, or `short` when `sql` is too long to read in a one-line reason. */
  private def brief(sql: String, short: String): String = if (sql.length <= 80) sql else short

  private def limitFinding(operator: String, child: LogicalPlan, keys: UniqueKeys): Option[Finding] =
    UniqueKeys.sortBelow(child) match {
      case Some(sort) =>
        val text  = new Text(sort.child)
        val order = sort.order.map(text.order)
        keys.gap(sort.child, sort.order.map(_.child), star = false).map { gap =>
          val fix = gap.terms match {
            case Some(terms) =>
              s"Append ${terms.mkString(", ")} to its ORDER BY: ORDER BY ${(order ++ terms).mkString(", ")}."
            case None => gap.unorderableAdvice("the limit", "its columns")
          }
          Finding(
            LimitCode,
            s"$operator keeps any of the rows that tie on (${sort.order.map(o => text(o.child)).mkString(", ")}) " +
              s"at its cutoff, so the same input can produce different rows. $fix"
          )
        }
      case None =>
        keys.gap(child, Nil, star = false).map { gap =>
          val fix = gap.terms match {
            case Some(terms) => s"Order it: ORDER BY ${terms.mkString(", ")}."
            case None        => gap.unorderableAdvice("the limit", "its columns")
          }
          Finding(LimitCode, s"$operator without ORDER BY keeps any of its input rows. $fix")
        }
    }

  /** Renders expressions as the query spelled them: columns by name and extracted window inputs by their source. */
  private final class Text(input: LogicalPlan) {
    private val aliases = UniqueKeys.aliases(input)

    def apply(e: Expression): String = {
      val source = e.transformUp { case a: Attribute if aliases.contains(a.exprId) => aliases(a.exprId) }
      render(source.transformUp { case a: AttributeReference => a.withQualifier(Seq.empty) })
    }

    // Columns by name, and a struct of columns named after them as `struct(a, b)`, the way queries write it.
    private def render(e: Expression): String = e match {
      case a: Attribute => UniqueKeys.ident(a.name)
      case struct: CreateNamedStruct if struct.nameExprs.zip(struct.valExprs).forall {
            case (Literal(name, _), a: Attribute) => String.valueOf(name) == a.name
            case _                                => false
          } =>
        s"struct(${struct.valExprs.map(render).mkString(", ")})"
      case other => other.sql
    }

    def order(o: SortOrder): String =
      apply(o.child) + (if (o.direction == Descending) " DESC" else "") +
        (if (o.nullOrdering != o.direction.defaultNullOrdering) " " + o.nullOrdering.sql else "")
  }
}

/** What an ordering leaves tied: the shortest terms that make it total, with the columns they name, or the columns no
  * ORDER BY can sort.
  */
private[commands] final case class OrderGap(
    terms: Option[Seq[String]],
    unorderable: Seq[Attribute],
    columns: Seq[Attribute] = Nil
) {
  def unorderableAdvice(scope: String, tiebreak: String): String = {
    val columns = unorderable.map(a => s"${UniqueKeys.ident(a.name)} ${a.dataType.sql}").mkString(", ")
    s"Its input has columns ORDER BY can't sort ($columns), so no ORDER BY over all of them is total. " +
      s"Select only the columns the view needs before $scope, then add $tiebreak, or order by a unique key."
  }
}

/** Unique keys of a plan's output that the engine can prove from the plan itself. */
private[commands] final class UniqueKeys(
    spark: SparkSession,
    memo: UniqueKeys.Memo = new UniqueKeys.Memo,
    assumed: Map[TableIdentifier, Seq[Seq[String]]] = Map.empty
) {
  import UniqueKeys._

  private val markedPlans = new java.util.IdentityHashMap[LogicalPlan, LogicalPlan]()

  // Each CTE definition's keys as positions of its output, which mark every reference that stays a reference (#371).
  private val cteKeys    = mutable.HashMap.empty[Long, Seq[Seq[Int]]]
  private val registered = mutable.ArrayBuffer.empty[LogicalPlan]

  /** Proves the keys of each CTE definition in `plan` once, nested definitions first, so the references a definition
    * too large to inline keeps carry them.
    */
  def registerCtes(plan: LogicalPlan): Unit = {
    registered += plan
    plan.collectWithSubqueries { case cte: WithCTE => cte }.foreach(_.cteDefs.foreach(define))
  }

  /** These keys, with each view in `keys` also unique on the columns listed for it. */
  def assuming(keys: Map[TableIdentifier, Seq[Seq[String]]]): UniqueKeys = {
    val more = new UniqueKeys(spark, memo, assumed ++ keys)
    registered.toList.foreach(more.registerCtes)
    more
  }

  private def define(definition: CTERelationDef): Unit =
    if (!cteKeys.contains(definition.id)) {
      registerCtes(definition.child)
      cteKeys(definition.id) = positions(definition.child, keysOf(definition.child))
    }

  // Each key of `plan` that is all columns, as positions in its output.
  private def positions(plan: LogicalPlan, keys: Set[ExpressionSet]): Seq[Seq[Int]] =
    keys.toSeq.flatMap { key =>
      val indices = key.toSeq.map {
        case a: Attribute => plan.output.indexWhere(_.exprId == a.exprId)
        case _            => -1
      }
      if (indices.nonEmpty && indices.forall(_ >= 0)) Some(indices.distinct.sorted) else None
    }.distinct

  /** What `ordering` leaves tied in `input`'s rows, or None when it orders them totally. `star` says
    * whether `struct(*)` names `input`'s columns where the ordering is written. `reads` limits the
    * columns whose ties matter to those a result reads, such as an aggregate's value.
    */
  def gap(
      input: LogicalPlan,
      ordering: Seq[Expression],
      star: Boolean,
      reads: Option[AttributeSet] = None
  ): Option[OrderGap] = {
    val plain   = Try(marked(input)).getOrElse(input)
    val derived = aliases(input)
    def expand(e: Expression): Seq[Expression] = e match {
      case a: Attribute if derived.contains(a.exprId) => a +: expand(derived(a.exprId))
      case struct: CreateNamedStruct                  => struct.valExprs.flatMap(expand)
      case other                                      => Seq(other)
    }
    val expanded = ordering.flatMap(expand)
    val covered  = ExpressionSet(expanded)
    val ids      = expanded.collect { case a: Attribute => a.exprId }.toSet
    val known    = Try(determined(plain, ids)).getOrElse(ids)
    def satisfied(a: Attribute): Boolean =
      known(a.exprId) ||
        derived.get(a.exprId).exists(e => e.deterministic && e.references.forall(r => known(r.exprId)))
    val open = input.output.filter(a => reads.forall(_.contains(a))).filterNot(satisfied)
    if (open.isEmpty) return None
    def uncovered(key: ExpressionSet): Option[Seq[Attribute]] = {
      val left = key.toSeq.filterNot {
        case e if covered.contains(e) => true
        case a: Attribute             => satisfied(a)
        case _                        => false
      }
      if (left.forall(_.isInstanceOf[Attribute])) Some(left.collect { case a: Attribute => a }) else None
    }
    val keyTerms = Try(plain.distinctKeys).getOrElse(Set.empty[ExpressionSet]).toSeq.flatMap(uncovered)
    if (keyTerms.exists(_.isEmpty)) return None
    val missing = distinctIds(open.flatMap { a =>
      derived.get(a.exprId).fold(Seq(a))(_.references.toSeq.filterNot(r => known(r.exprId)))
    })
    val unorderable = missing.filterNot(a => orderable(a.dataType))
    // `struct(*)` takes every column of the FROM clause, so Spark sorts by it only when all of them sort, and it
    // closes the gap only when the tied columns are FROM columns rather than, say, another window's result.
    val from = fromColumns(input)
    val starValid = star && distinctNames(from) && from.forall(a => orderable(a.dataType)) &&
      missing.forall(m => from.exists(_.exprId == m.exprId))
    val names = new Names(input.output ++ missing)
    val candidates =
      keyTerms.map(key => key.map(names(_)) -> key) ++
        (if (unorderable.isEmpty && starValid) Seq(Seq("struct(*)") -> Nil) else Nil) ++
        (if (unorderable.isEmpty) Seq(missing.map(names(_)) -> missing) else Nil)
    val chosen = candidates.filter(_._1.nonEmpty).sortBy(_._1.mkString(", ").length).headOption
    Some(OrderGap(chosen.map(_._1), unorderable, chosen.fold(Seq.empty[Attribute])(_._2)))
  }

  /** The materialized views `columns` are joined from in `input`, each by its published name with the columns it's
    * joined on, when none of `columns` reaches `input` as written and those views being unique on those columns would
    * make `ordering` total.
    */
  def declarable(
      input: LogicalPlan,
      ordering: Seq[Expression],
      star: Boolean,
      columns: Seq[Attribute]
  ): Option[Seq[(TableIdentifier, Seq[String])]] =
    if (columns.isEmpty || columns.exists(input.outputSet.contains)) None
    else {
      val views = joinedViews(input).filter { case (_, _, _, output) => columns.exists(output.contains) }
      if (views.isEmpty || !columns.forall(column => views.exists(_._4.contains(column)))) None
      else {
        val keys = views.groupBy(_._1).map { case (read, found) => read -> found.map(_._3).distinct }
        Try(assuming(keys).gap(input, ordering, star)).toOption.collect { case None =>
          views.map { case (_, name, key, _) => name -> key }.distinct
        }
      }
    }

  // Each materialized view a join of `input` reads as one side: the name the plan reads it by and the name it was
  // published under, the columns of it the join's equalities compare, and that side's output. A side an outer join
  // keeps whole isn't listed.
  private def joinedViews(input: LogicalPlan): Seq[(TableIdentifier, TableIdentifier, Seq[String], AttributeSet)] =
    input.collect { case join: Join => join }.flatMap { join =>
      val (leftColumns, rightColumns) = joinColumns(join)
      val sides = join.joinType match {
        case _: InnerLike => Seq(join.left -> leftColumns, join.right -> rightColumns)
        case LeftOuter    => Seq(join.right -> rightColumns)
        case RightOuter   => Seq(join.left -> leftColumns)
        case _            => Nil
      }
      sides.flatMap { case (side, compared) =>
        val key = side.output.filter(a => compared(a.exprId)).map(_.name)
        relationName(side)
          .filter(_ => key.nonEmpty)
          .flatMap(read =>
            publishedView(read).map { meta =>
              // A view published by a bare name is in the database its reader names.
              val name = if (meta.name.database.isEmpty) meta.name.copy(database = read.database) else meta.name
              (read, name, key, side.outputSet)
            }
          )
      }
    }

  private def relationName(side: LogicalPlan): Option[TableIdentifier] = side match {
    case alias: SubqueryAlias           => relationName(alias.child)
    case read: View if !read.isTempView => Some(read.desc.identifier)
    case relation: LogicalRelation      => relation.catalogTable.map(_.identifier)
    case _                              => None
  }

  // The view a reader names `identifier`, read without taking its state, once per check. Published views are listed
  // once per check.
  private def publishedView(identifier: TableIdentifier): Option[MvMetadata] =
    memo.views.getOrElseUpdate(
      identifier, {
        def views = memo.published.getOrElse {
          val listed = memo.read(MvCatalog.listReadOnly(spark)).getOrElse(Nil)
          memo.published = Some(listed)
          listed
        }
        memo.read(MvCatalog.lookupPublishedRelation(spark, identifier, views)).flatten
      }
    )

  def keysOf(plan: LogicalPlan): Set[ExpressionSet] = Try(marked(plan).distinctKeys).getOrElse(Set.empty)

  /** The columns of `plan` whose value in a row `known` fixes: known columns, deterministic functions of fixed
    * columns, and every column of a subtree once one of its unique keys is fixed. Equal join columns fix each
    * other only across an inner join, where neither side is null-extended.
    */
  private def determined(plan: LogicalPlan, known: Set[ExprId]): Set[ExprId] = {
    val output = plan.output.map(_.exprId).toSet
    val start  = known.intersect(output)
    val below: Set[ExprId] = plan match {
      case project: Project =>
        // `known` can name the projection's own input, such as the columns of an extracted `struct(*)` sort key.
        val through = passThrough(project)
        val input   = project.child.output.map(_.exprId).toSet
        val fixed   = determined(project.child, start.flatMap(through.get) ++ known.intersect(input))
        project.projectList.collect {
          case a: Attribute if fixed(a.exprId) => a.exprId
          case alias: Alias if alias.child.deterministic && alias.child.references.forall(r => fixed(r.exprId)) =>
            alias.exprId
        }.toSet
      // A filter or a window passes its input's values on, so a column below it that `known` names stays known there,
      // such as an input of the `struct(*)` that the windows of one SELECT share in their projection (#508).
      case filter: Filter => determined(filter.child, known)
      case window: Window =>
        // A window column is fixed once the values its function is keyed by are (see TieOrder.keyedBy).
        val fixed                             = determined(window.child, known)
        def all(es: Seq[Expression]): Boolean = es.forall(_.references.forall(r => fixed(r.exprId)))
        val partition                         = all(window.partitionSpec)
        val ordered                           = partition && all(window.orderSpec.map(_.child))
        fixed ++ window.windowExpressions.collect {
          case alias @ Alias(w: WindowExpression, _)
              if TieOrder.keyedBy(w).exists(needsOrder => if (needsOrder) ordered else partition) =>
            alias.exprId
        }
      case join: Join => joined(join, start)
      // A key marker only states a key of its input, so it fixes what its input fixes.
      case marker: Aggregate if marker.getTagValue(UniqueKeys.Marker).isDefined => determined(marker.child, known)
      case _                                                                    => Set.empty
    }
    val fixed = start ++ below
    if (plan.distinctKeys.exists(_.forall(_.references.forall(r => fixed(r.exprId))))) output else fixed
  }

  private def joined(join: Join, known: Set[ExprId]): Set[ExprId] = {
    val leftIds  = join.left.outputSet
    val rightIds = join.right.outputSet
    // Each attribute equality the join requires, left column first, and whether it rejects NULLs.
    val equalities = join.condition.toSeq
      .flatMap(conjuncts)
      .flatMap {
        case EqualTo(a: Attribute, b: Attribute)       => Seq((a, b, true))
        case EqualNullSafe(a: Attribute, b: Attribute) => Seq((a, b, false))
        case _                                         => Nil
      }
      .flatMap { case (a, b, rejectsNull) =>
        if (leftIds.contains(a) && rightIds.contains(b)) Seq((a.exprId, b.exprId, rejectsNull))
        else if (leftIds.contains(b) && rightIds.contains(a)) Seq((b.exprId, a.exprId, rejectsNull))
        else Nil
      }
    val pairs = equalities.map { case (l, r, _) => l -> r }
    // An outer join's row that null-extends a side holds NULL in all of that side's columns, so it can agree with a
    // joined row whose known columns there are NULL while their other columns differ. That side's columns fix each
    // other only through a known column no joined row holds NULL in: a column of an equality that rejects NULLs. A full
    // join also keeps the rows of each side that match nothing, whose join columns can be NULL.
    def extended(side: LogicalPlan, nonNull: Set[ExprId]): Set[ExprId] =
      if (known.exists(nonNull)) determined(side, known)
      else known.intersect(side.outputSet.map(_.exprId).toSet)
    join.joinType match {
      case _: InnerLike =>
        var left    = determined(join.left, known)
        var right   = determined(join.right, known)
        var changed = true
        while (changed) {
          val nextRight = determined(join.right, right ++ pairs.collect { case (l, r) if left(l) => r })
          val nextLeft  = determined(join.left, left ++ pairs.collect { case (l, r) if nextRight(r) => l })
          changed = nextRight != right || nextLeft != left
          right = nextRight
          left = nextLeft
        }
        left ++ right
      case LeftOuter =>
        determined(join.left, known) ++ extended(join.right, equalities.collect { case (_, r, true) => r }.toSet)
      case RightOuter =>
        extended(join.left, equalities.collect { case (l, _, true) => l }.toSet) ++ determined(join.right, known)
      case LeftSemi | LeftAnti => determined(join.left, known)
      case _                   => known.intersect((leftIds ++ rightIds).map(_.exprId).toSet)
    }
  }

  private def marked(plan: LogicalPlan): LogicalPlan =
    Option(markedPlans.get(plan)).getOrElse {
      val result = mark(plan)
      markedPlans.put(plan, result)
      result
    }

  private def mark(plan: LogicalPlan): LogicalPlan = {
    val stripped = plan.transformUp {
      case alias: SubqueryAlias => alias.child
      case view: View           =>
        // Replacing a Spark view can change a key or a join's row bound without changing any tracked MV row.
        if (!MvProjectionSource.isProjection(view)) memo.recordable = false
        if (view.isTempView) view.child
        else upstream(view.desc.identifier, view.output).fold(view.child)(withKeys(view.child, _))
      case relation: LogicalRelation =>
        relation.catalogTable
          .flatMap(table =>
            upstream(table.identifier, relation.output)
              .orElse(stub(table.properties, relation.output))
          )
          .fold[LogicalPlan](relation)(withKeys(relation, _))
      case relation: DataSourceV2Relation =>
        relation.identifier
          .flatMap(id => upstream(TableIdentifier(id.name(), id.namespace().lastOption), relation.output))
          .orElse(stub(relation.table.properties().asScala.toMap, relation.output))
          .fold[LogicalPlan](relation)(withKeys(relation, _))
      case ref: CTERelationRef  => keyed(ref, cteKeys.getOrElse(ref.cteId, Nil).map(_.map(ref.output)))
      case local: LocalRelation => keyed(local, localKeys(local))
    }
    // A `rn = 1` written above a join keeps one row per partition of its own side once pushed to it.
    Try(PushDownPredicates(stripped)).getOrElse(stripped).transformUp {
      case filter: Filter => rankOne(filter).fold[LogicalPlan](filter)(key => withKeys(filter, Seq(key)))
      case join: Join if Try(join.distinctKeys).toOption.exists(_.isEmpty) => keyed(join, joinKeys(join))
      case union: Union                                                    => keyed(union, unionKeys(union))
      case generate: Generate                                              => keyed(generate, generatorKeys(generate))
      // DISTINCT only drops rows, so its input's keys hold, and so do fewer of its columns that fix the others.
      case distinct: Distinct =>
        val column: Expression => Option[Attribute] = {
          case a: Attribute => Some(a)
          case _            => None
        }
        keyed(distinct, attributeKeys(distinct.child) ++ reduced(distinct.child, distinct.output, column).toSeq)
      case aggregate: Aggregate if aggregate.getTagValue(Marker).isEmpty =>
        def output(grouping: Expression): Option[Attribute] = aggregate.aggregateExpressions.collectFirst {
          case a: Attribute if a.semanticEquals(grouping)                => a
          case alias @ Alias(child, _) if child.semanticEquals(grouping) => alias.toAttribute
        }
        keyed(aggregate, reduced(aggregate.child, aggregate.groupingExpressions, output).toSeq)
    }
  }

  private def keyed(plan: LogicalPlan, keys: Seq[Seq[Attribute]]): LogicalPlan =
    if (keys.isEmpty) plan else withKeys(plan, keys)

  // Every key of `plan` that is all columns.
  private def attributeKeys(plan: LogicalPlan): Seq[Seq[Attribute]] =
    Try(plan.distinctKeys)
      .getOrElse(Set.empty[ExpressionSet])
      .toSeq
      .collect {
        case key if key.nonEmpty && key.forall(_.isInstanceOf[Attribute]) =>
          key.toSeq.collect { case a: Attribute => a }
      }

  // The shortest keys of `plan` that are all columns.
  private def attributeKeys(plan: LogicalPlan, limit: Int): Seq[Seq[Attribute]] =
    attributeKeys(plan).sortBy(_.size).take(limit)

  private def single(plan: LogicalPlan): Boolean = bound(plan).exists(_ <= 1)

  // Spark 3.5's UNION ALL and join read a child's bound twice, to test it and to use it, so over a chain of them with
  // bounded inputs maxRows takes time exponential in the chain's length. Each node's own rule reads its children's
  // bounds here once, from stand-ins that carry them.
  private def bound(plan: LogicalPlan): Option[Long] =
    if (memo.bounds.containsKey(plan)) memo.bounds.get(plan)
    else {
      val rows =
        if (plan.children.isEmpty) Try(plan.maxRows).toOption.flatten
        else
          Try(
            plan.withNewChildren(plan.children.map(child => Bounded(child.output, bound(child)))).maxRows
          ).toOption.flatten
      memo.bounds.put(plan, rows)
      rows
    }

  /** Keys of a join that Spark's own propagation misses. A join row pairs one row of each side, so a key of each side
    * identifies it together, unless a full join null-extends both. A side that has at most one row, or is unique on
    * the columns the join's equalities compare, matches each row of the other side at most once, so on an inner join,
    * or the outer join that keeps that other side, the other side's keys hold. A side an outer join null-extends keeps
    * its keys only when the side it joins has at most one row, so that at most one row is null-extended.
    */
  private def joinKeys(join: Join): Seq[Seq[Attribute]] = join.joinType match {
    case _: InnerLike | LeftOuter | RightOuter =>
      val (leftColumns, rightColumns) = joinColumns(join)
      def unique(side: LogicalPlan, columns: Set[ExprId]): Boolean =
        single(side) || (columns.nonEmpty && {
          val fixed = Try(determined(side, columns)).getOrElse(columns)
          Try(side.distinctKeys)
            .getOrElse(Set.empty[ExpressionSet])
            .exists(key => key.nonEmpty && key.forall(_.references.forall(r => fixed(r.exprId))))
        })
      val left = join.joinType match {
        case LeftOuter | _: InnerLike => unique(join.right, rightColumns)
        case _                        => single(join.right)
      }
      val right = join.joinType match {
        case RightOuter | _: InnerLike => unique(join.left, leftColumns)
        case _                         => single(join.left)
      }
      // A key of each side, of any that are shortest, which a window's order may name only one of.
      val both = for {
        l <- attributeKeys(join.left, MaxPairedKeys)
        r <- attributeKeys(join.right, MaxPairedKeys)
      } yield l ++ r
      (if (left) attributeKeys(join.left) else Nil) ++ (if (right) attributeKeys(join.right) else Nil) ++ both
    case _ => Nil
  }

  // The columns of each side that the join's equalities compare with the other side.
  private def joinColumns(join: Join): (Set[ExprId], Set[ExprId]) = {
    def within(e: Expression, side: LogicalPlan): Boolean =
      e.references.nonEmpty && e.references.subsetOf(side.outputSet)
    val sides = join.condition.toSeq
      .flatMap(conjuncts)
      .flatMap {
        case EqualTo(x, y)       => Seq(x -> y)
        case EqualNullSafe(x, y) => Seq(x -> y)
        case _                   => Nil
      }
      .flatMap { case (x, y) =>
        if (within(x, join.left) && within(y, join.right)) Seq(x -> y)
        else if (within(y, join.left) && within(x, join.right)) Seq(y -> x)
        else Nil
      }
    (
      sides.collect { case (a: Attribute, _) => a.exprId }.toSet,
      sides.collect { case (_, b: Attribute) => b.exprId }.toSet
    )
  }

  /** A smaller key of a GROUP BY's or DISTINCT's rows than all of its `grouping` expressions: expressions the others
    * fix in `input`, as a join to a side unique on its key fixes that side's columns, are left out. `output` names
    * each grouping expression's column.
    */
  private def reduced(
      input: LogicalPlan,
      grouping: Seq[Expression],
      output: Expression => Option[Attribute]
  ): Option[Seq[Attribute]] = {
    val distinct = grouping.foldLeft(Seq.empty[Expression]) { (kept, e) =>
      if (kept.exists(_.semanticEquals(e))) kept else kept :+ e
    }
    if (distinct.size < 2 || distinct.exists(!_.deterministic)) return None
    // An expression is only known by its value, so its inputs fix nothing else.
    def fixes(subset: Seq[Expression]): Boolean = {
      val known = subset.collect { case a: Attribute => a.exprId }.toSet
      val fixed = Try(determined(input, known)).getOrElse(known)
      distinct.forall { e =>
        subset.exists(_.semanticEquals(e)) || (e match {
          case a: Attribute => fixed(a.exprId)
          case other        => other.references.forall(r => fixed(r.exprId))
        })
      }
    }
    // Leave out the expressions the rows don't output first, then the later ones.
    val order = distinct.indices.sortBy(i => (output(distinct(i)).isDefined, -i))
    val kept = order.foldLeft(distinct) { (kept, i) =>
      val rest = kept.filterNot(_ eq distinct(i))
      if (rest.nonEmpty && rest.size < kept.size && fixes(rest)) rest else kept
    }
    if (kept.size == distinct.size) None
    else {
      val columns = kept.map(output)
      if (columns.forall(_.isDefined)) Some(columns.flatten) else None
    }
  }

  /** Keys of a UNION ALL whose branches are each unique on the key and pairwise disjoint on it: in some key column,
    * one branch holds only values the other can't, such as an Unknown member's constant that the other branch's
    * filter excludes, or two different constants. A branch with at most one row is unique on any columns. A column
    * where every pair of branches is disjoint can complete a key.
    */
  private def unionKeys(union: Union): Seq[Seq[Attribute]] = {
    val branches = union.children
    val width    = union.output.size
    if (union.byName || union.allowMissingCol || branches.size < 2 || branches.exists(_.output.size != width))
      return Nil
    val keys = branches.map { branch =>
      if (single(branch)) Seq(Seq.empty[Int])
      else positions(branch, Try(branch.distinctKeys).getOrElse(Set.empty[ExpressionSet]))
    }
    if (keys.exists(_.isEmpty)) return Nil
    val constants   = mutable.HashMap.empty[(Int, Int), Option[Seq[Any]]]
    val constraints = mutable.HashMap.empty[Int, Seq[Expression]]
    def valuesAt(i: Int, p: Int): Option[Seq[Any]] =
      constants.getOrElseUpdate((i, p), values(branches(i), branches(i).output(p).exprId, 0))
    def excludes(i: Int, p: Int, value: Any): Boolean = {
      val column = branches(i).output(p)
      constraints
        .getOrElseUpdate(i, held(branches(i)))
        .exists(c => c.references.size == 1 && c.references.contains(column) && rejects(c, column, value))
    }
    def apart(i: Int, j: Int, p: Int): Boolean =
      comparable(union.output(p).dataType) && branches(i).output(p).dataType == union.output(p).dataType &&
        branches(j).output(p).dataType == union.output(p).dataType && ((valuesAt(i, p), valuesAt(j, p)) match {
          case (Some(xs), Some(ys)) => xs.forall(x => !ys.contains(x))
          case (Some(xs), None)     => xs.forall(excludes(j, p, _))
          case (None, Some(ys))     => ys.forall(excludes(i, p, _))
          case _                    => false
        })
    val pairs = for (i <- branches.indices; j <- branches.indices if i < j) yield (i, j)
    val candidates = keys.foldLeft(Seq(Set.empty[Int])) { (sets, options) =>
      (for (set <- sets; key <- options) yield set ++ key).distinct.take(MaxUnionKeys)
    }
    candidates
      .flatMap { key =>
        val open = pairs.filterNot { case (i, j) => key.exists(apart(i, j, _)) }
        if (open.isEmpty) Some(key)
        else (0 until width).filterNot(key).find(p => open.forall { case (i, j) => apart(i, j, p) }).map(key + _)
      }
      .filter(_.nonEmpty)
      .distinct
      .map(_.toSeq.sorted.map(union.output))
  }

  // The predicates every row of `plan` satisfies, as Spark derives them, without the key markers, which keep only
  // those on the columns they group by.
  private def held(plan: LogicalPlan): Seq[Expression] =
    Try(
      plan
        .transformUp {
          case marker: Aggregate if marker.getTagValue(Marker).isDefined => marker.child
        }
        .constraints
        .toSeq
    )
      .getOrElse(Nil)
      .filter(c => c.deterministic && !c.exists(MvDeterminism.isTimeDependent))

  // Whether no row whose `column` holds `value` satisfies `condition`.
  private def rejects(condition: Expression, column: Attribute, value: Any): Boolean = {
    val bound = condition.transform {
      case a: Attribute if a.exprId == column.exprId => Literal(value, column.dataType)
    }
    bound.references.isEmpty && Try(bound.eval()).toOption.exists(result => result == null || result == false)
  }

  /** The only values column `id` of `plan` can hold, when the plan writes them as constants, such as an Unknown
    * member's, or reads them from a VALUES list.
    */
  private def values(plan: LogicalPlan, id: ExprId, depth: Int): Option[Seq[Any]] =
    if (depth > MaxValueDepth) None
    else
      plan match {
        case project: Project =>
          project.projectList.find(_.exprId == id).flatMap {
            case a: Attribute               => values(project.child, a.exprId, depth + 1)
            case Alias(a: Attribute, _)     => values(project.child, a.exprId, depth + 1)
            case Alias(e, _) if constant(e) => Try(copied(e.eval())).toOption.map(Seq(_))
            case _                          => None
          }
        case local: LocalRelation =>
          local.output.indexWhere(_.exprId == id) match {
            case -1 => None
            case i  => Some(local.data.map(row => copied(row.get(i, local.output(i).dataType))).distinct)
          }
        case union: Union if !union.byName && !union.allowMissingCol =>
          union.output.indexWhere(_.exprId == id) match {
            case -1 => None
            case i =>
              val each = union.children.map(c => c.output.lift(i).flatMap(a => values(c, a.exprId, depth + 1)))
              if (each.forall(_.isDefined)) Some(each.flatten.flatten.distinct) else None
          }
        case join: Join =>
          def nulls(vs: Seq[Any]) = (vs :+ null).distinct
          if (join.left.outputSet.exists(_.exprId == id))
            values(join.left, id, depth + 1).map { vs =>
              if (join.joinType == RightOuter || join.joinType == FullOuter) nulls(vs) else vs
            }
          else if (join.right.outputSet.exists(_.exprId == id))
            values(join.right, id, depth + 1).map { vs =>
              if (join.joinType == LeftOuter || join.joinType == FullOuter) nulls(vs) else vs
            }
          else None
        case aggregate: Aggregate if aggregate.getTagValue(Marker).isDefined => values(aggregate.child, id, depth + 1)
        case aggregate: Aggregate =>
          def grouped(a: Attribute) = aggregate.groupingExpressions.exists(_.semanticEquals(a))
          aggregate.aggregateExpressions.find(_.exprId == id).flatMap {
            case a: Attribute if grouped(a)           => values(aggregate.child, a.exprId, depth + 1)
            case Alias(a: Attribute, _) if grouped(a) => values(aggregate.child, a.exprId, depth + 1)
            case Alias(e, _) if constant(e)           => Try(copied(e.eval())).toOption.map(Seq(_))
            case _                                    => None
          }
        case _: Filter | _: Sort | _: SubqueryAlias | _: Distinct | _: GlobalLimit | _: LocalLimit | _: Window |
            _: Generate =>
          val child = plan.children.head
          if (child.outputSet.exists(_.exprId == id)) values(child, id, depth + 1) else None
        case _ => None
      }

  private def constant(e: Expression): Boolean =
    e.foldable && e.deterministic && !e.exists(MvDeterminism.isTimeDependent)

  // The smallest sets of columns on which a VALUES list repeats no row. The list is all of its rows, so a key of them
  // holds. Sets of up to three columns are tried, and all columns; of a wide list, only single columns and all of them.
  private def localKeys(local: LocalRelation): Seq[Seq[Attribute]] = {
    val columns = local.output.zipWithIndex.filter { case (a, _) => comparable(a.dataType) }
    if (local.data.size < 2 || columns.isEmpty) Nil
    else {
      val rows                  = local.data.map(row => columns.map { case (a, i) => copied(row.get(i, a.dataType)) })
      def unique(set: Seq[Int]) = rows.map(row => set.map(row)).distinct.size == rows.size
      val small                 = if (columns.size <= MaxLocalKeyColumns) 1 to math.min(3, columns.size) else Seq(1)
      val widths                = (small :+ columns.size).distinct
      widths
        .foldLeft(Seq.empty[Seq[Int]]) { (found, width) =>
          found ++ columns.indices
            .combinations(width)
            .filter(set => !found.exists(_.forall(set.contains)) && unique(set))
        }
        .map(_.map(i => columns(i)._1))
    }
  }

  /** A generator over at most one row is unique on what keeps its rows apart: POSEXPLODE's position, and the element
    * of a SEQUENCE whose step moves in one unit, or of a constant array without repeats.
    */
  private def generatorKeys(generate: Generate): Seq[Seq[Attribute]] =
    if (!single(generate.child)) Nil
    else {
      val output = generate.generatorOutput
      generate.generator match {
        case PosExplode(elements) =>
          output.take(1).map(Seq(_)) ++ (if (distinctElements(elements)) output.slice(1, 2).map(Seq(_)) else Nil)
        case Explode(elements) if distinctElements(elements) => output.take(1).map(Seq(_))
        case _                                               => Nil
      }
    }

  private def distinctElements(elements: Expression): Boolean = elements match {
    case sequence: Sequence => sequence.stepOpt.forall(oneUnit)
    case array if constant(array) =>
      array.dataType match {
        case ArrayType(element, _) if comparable(element) =>
          Try(array.eval()).toOption.exists {
            case data: ArrayData =>
              val items = (0 until data.numElements()).map(i => copied(data.get(i, element)))
              items.distinct.size == items.size
            case _ => false
          }
        case _ => false
      }
    case _ => false
  }

  // A step that adds whole units of one field, so `start + i * step` never repeats: every integer step, the ANSI
  // intervals, and a constant interval of only months, days or microseconds. A month and days apart can cancel.
  private def oneUnit(step: Expression): Boolean = step.dataType match {
    case ByteType | ShortType | IntegerType | LongType     => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case CalendarIntervalType =>
      constant(step) && Try(step.eval()).toOption.exists {
        case interval: CalendarInterval =>
          Seq(interval.months != 0, interval.days != 0, interval.microseconds != 0L).count(identity) <= 1
        case _ => false
      }
    case _ => false
  }

  // Each upstream view's keys are derived once per check, the same whichever reader asks, however many views above it
  // read it. Another application may maintain an upstream view, so this reads what it published without claiming its
  // state.
  private def upstream(identifier: TableIdentifier, output: Seq[Attribute]): Option[Seq[Seq[Attribute]]] = {
    val keys = derived(identifier)
    (keys.toSeq.flatten ++ assumed.getOrElse(identifier, Nil)) match {
      case Nil => keys.map(resolve(_, output)).filter(_.nonEmpty)
      case all => Some(resolve(all, output)).filter(_.nonEmpty)
    }
  }

  // The keys of the view a reader names `identifier`, derived after those of each view its definition reads, so a
  // chain of views of any depth takes one derivation per view and none waits inside another. A view met again before
  // its own reads are derived, as in a cycle, has no keys there.
  private def derived(identifier: TableIdentifier): Option[Seq[Seq[String]]] = {
    var pending = List(identifier -> false)
    while (pending.nonEmpty) {
      val (next, ready) = pending.head
      pending = pending.tail
      if (!memo.upstream.contains(next)) {
        if (ready) memo.upstream(next) = derive(next)
        else if (memo.visiting.add(next))
          pending = reads(next).filterNot(memo.upstream.contains).map(_ -> false).toList ++ ((next -> true) :: pending)
      }
    }
    memo.upstream.getOrElse(identifier, None)
  }

  // A view's keys: those its definition proves, and the one it declares, which its CREATE and each refresh check.
  private def derive(identifier: TableIdentifier): Option[Seq[Seq[String]]] =
    publishedView(identifier).flatMap { meta =>
      memo.identities.update(meta.name, rowIdentity(meta))
      val proven = memo.proofs.remove(identifier).orElse {
        val plan = definition(meta)
        if (plan.isEmpty) memo.recordable = false
        plan.flatMap(p => memo.read(TieOrder.outputKeys(spark, p, memo)))
      }
      val declared = MvColumnContract.verifiedKey(meta.properties).toSeq
      if (proven.isEmpty && declared.isEmpty) None else Some(proven.getOrElse(Nil) ++ declared)
    }

  // The relations the definition of the view a reader names `identifier` reads, by the names its plan gives them.
  private def reads(identifier: TableIdentifier): Seq[TableIdentifier] =
    publishedView(identifier)
      .flatMap { meta =>
        UniqueKeys.recorded(spark, meta, memo) match {
          case Some(keys) =>
            memo.proofs.update(identifier, keys)
            None
          case None => definition(meta)
        }
      }
      .toSeq
      .flatMap(_.collectWithSubqueries {
        case view: View if !view.isTempView                               => view.desc.identifier
        case relation: LogicalRelation if relation.catalogTable.isDefined => relation.catalogTable.get.identifier
        case relation: DataSourceV2Relation if relation.identifier.isDefined =>
          TableIdentifier(relation.identifier.get.name(), relation.identifier.get.namespace().lastOption)
      })
      .distinct

  // A view's definition, analyzed in this session. A bare name in it resolves in this session's current database, which
  // needn't be the one the view was created in. So a definition proves nothing about the view when it reads a relation
  // the view didn't record, or when a bare name in it is the name of two relations the view recorded, which this
  // session can resolve to either.
  private def definition(meta: MvMetadata): Option[LogicalPlan] =
    memo.analyzed
      .getOrElseUpdate(meta.querySql, Try(spark.sql(meta.querySql).queryExecution.analyzed).toOption)
      .filter { plan =>
        val recorded = meta.sourceTables.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
        recorded.isEmpty || !sharedBareName(meta) && Try(MvCommandHelper.collectSourceSchemas(plan)._1).toOption.exists(
          _.forall(source => recorded(source.toLowerCase(java.util.Locale.ROOT)))
        )
      }

  private def sharedBareName(meta: MvMetadata): Boolean = {
    val parser              = spark.sessionState.sqlParser
    def lower(name: String) = name.toLowerCase(java.util.Locale.ROOT)
    val shared = meta.sourceTables
      .flatMap(source => Try(parser.parseMultipartIdentifier(source).takeRight(2).map(lower)).toOption)
      .distinct
      .groupBy(_.last)
      .collect { case (name, relations) if relations.size > 1 => name }
      .toSet
    shared.nonEmpty && Try(CTESubstitution(parser.parsePlan(meta.querySql))).toOption.forall(
      _.collectWithSubqueries {
        case relation: UnresolvedRelation if relation.multipartIdentifier.size == 1 =>
          lower(relation.multipartIdentifier.head)
      }.exists(shared)
    )
  }

  private def stub(properties: Map[String, String], output: Seq[Attribute]): Option[Seq[Seq[Attribute]]] =
    DryRunMvRegistry
      .keys(properties)
      .map { keys =>
        // A stand-in is no view yet: nothing says when the definition EXPLAIN read for it changes.
        memo.recordable = false
        resolve(keys, output)
      }
      .filter(_.nonEmpty)

  private def resolve(keys: Seq[Seq[String]], output: Seq[Attribute]): Seq[Seq[Attribute]] = {
    val resolver = spark.sessionState.conf.resolver
    keys.flatMap { key =>
      val columns = key.flatMap(column => output.find(a => resolver(a.name, column)))
      if (columns.size == key.size) Some(columns) else None
    }
  }
}

private[commands] object UniqueKeys {
  // Combinations of branch keys a UNION ALL is checked for, and how deep a column's constants are traced.
  private val MaxUnionKeys  = 16
  private val MaxValueDepth = 64
  // A VALUES list this wide is searched for keys of one column or all of them only.
  private val MaxLocalKeyColumns = 16
  // The keys of each side a join pairs into its own.
  private val MaxPairedKeys = 4

  /** Tags the aggregate that only marks a proven key of its input (see `withKeys`). */
  val Marker: TreeNodeTag[Unit] = TreeNodeTag[Unit]("openivm.uniqueKeys.marker")

  /** What one check reads once and reuses: each upstream view's keys and the views whose keys are being derived, the
    * view each reader's name finds, each definition analyzed, the published views, and how many rows each plan node
    * can have. One CREATE or EXPLAIN shares one memo between its checks. `declared` is the unique key the view being
    * checked declares (see [[MvColumnContract.UniqueKeyProperty]]), by output name, which its CREATE and every refresh
    * verify.
    */
  final class Memo(val declared: Seq[String] = Nil) {
    val upstream                           = mutable.HashMap.empty[TableIdentifier, Option[Seq[Seq[String]]]]
    val visiting                           = mutable.HashSet.empty[TableIdentifier]
    val views                              = mutable.HashMap.empty[TableIdentifier, Option[MvMetadata]]
    val analyzed                           = mutable.HashMap.empty[String, Option[LogicalPlan]]
    var published: Option[Seq[MvMetadata]] = None
    val bounds                             = new java.util.IdentityHashMap[LogicalPlan, Option[Long]]()

    def read[A](body: => A): Option[A] = {
      val result = Try(body).toOption
      if (result.isEmpty) recordable = false
      result
    }

    val proofs = mutable.HashMap.empty[TableIdentifier, Seq[Seq[String]]]

    // Every view the checks read keys of, by the name its row is stored under, with the identity of that row; and
    // whether those rows are all the keys were proved from, so that CREATE can record them (see `recordedProperties`).
    val identities     = mutable.HashMap.empty[TableIdentifier, String]
    var recordable     = true
    private val stored = mutable.HashMap.empty[TableIdentifier, Option[String]]

    /** The identity of the row stored under `name` now. */
    def identityOf(spark: SparkSession, name: TableIdentifier): Option[String] =
      stored.getOrElseUpdate(name, Try(MvCatalog.lookupStoredPublished(spark, name)).toOption.flatten.map(rowIdentity))
  }

  /** Row property: the unique keys CREATE proved for the view's output, by output name, with the views they were
    * proved from. A view that reads this one takes the keys from here instead of proving them from its definition and
    * from the definitions of the views that one reads, level by level, for every statement.
    */
  val RecordedKey = "_ivm_output_unique_keys"

  // Version 1 could depend on an untracked Spark view. Re-derive those keys from the definition.
  private val RecordedVersion  = 2
  private val MaxRecordedBytes = 65536
  private val json             = new com.fasterxml.jackson.databind.ObjectMapper()

  private def digest(text: String): String =
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .take(16)
      .map("%02x".format(_))
      .mkString

  // What the keys of a view's rows follow from, beside the views it reads: the CREATE that built it, with its
  // definition and the source columns it last saw, and the key it declares, which can be declared later.
  private def rowIdentity(meta: MvMetadata): String =
    digest(
      Seq(
        meta.properties.getOrElse(MvMetadata.CreateRefreshIdKey, ""),
        meta.querySql,
        meta.sourceSchemaFingerprint,
        meta.properties.getOrElse(MvColumnContract.VerifiedUniqueKey, "")
      ).mkString("\n")
    )

  /** The property that records the keys `plan`, the analyzed definition of the view `meta` is about to register,
    * proves for its output, when `memo` knows every view they were proved from. A view's definition changes only by
    * a new CREATE, which gives its row another identity, so the record holds for as long as each of those rows, and
    * the view's own, keeps the identity it had.
    */
  def recordedProperties(spark: SparkSession, meta: MvMetadata, plan: LogicalPlan, memo: Memo): Map[String, String] =
    Try(TieOrder.outputKeys(spark, plan, memo = memo)).toOption
      .filter(_ => memo.recordable)
      .fold(Map.empty[String, String]) { keys =>
        val root = json.createObjectNode()
        root.put("v", RecordedVersion)
        root.put("of", rowIdentity(meta))
        val recorded = root.putArray("keys")
        keys.map(_.sorted).distinct.sortBy(_.mkString("\n")).foreach { key =>
          val columns = recorded.addArray()
          key.foreach(columns.add)
        }
        val from = root.putArray("from")
        memo.identities.toSeq.sortBy(_._1.unquotedString).foreach { case (name, id) =>
          from.addArray().add(name.database.getOrElse("")).add(name.table).add(id)
        }
        val encoded = json.writeValueAsString(root)
        if (encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MaxRecordedBytes) Map.empty
        else Map(RecordedKey -> encoded)
      }

  /** The keys `meta`'s CREATE recorded, while the view and every view they were proved from are the ones the record
    * names. None for a view created before the record, whose keys are proved from its definition.
    */
  private def recorded(spark: SparkSession, meta: MvMetadata, memo: Memo): Option[Seq[Seq[String]]] =
    meta.properties.get(RecordedKey).flatMap { encoded =>
      Try {
        val root = json.readTree(encoded)
        require(root.get("v").asInt() == RecordedVersion && root.get("of").asText() == rowIdentity(meta))
        val from = root.get("from").elements().asScala.toSeq.map { entry =>
          TableIdentifier(entry.get(1).asText(), Some(entry.get(0).asText()).filter(_.nonEmpty)) -> entry
            .get(2)
            .asText()
        }
        require(from.forall { case (name, id) => memo.identityOf(spark, name).contains(id) })
        val keys = root.get("keys").elements().asScala.toSeq.map(_.elements().asScala.toSeq.map(_.asText()))
        memo.identities ++= from
        keys
      }.toOption
    }

  // Stands in for a subtree as only its row bound, so a node's own maxRows rule reads it without the subtree's.
  private final case class Bounded(output: Seq[Attribute], override val maxRows: Option[Long]) extends LeafNode

  /** Types whose values are equal only when their bytes are, so a constant's value is the only equal one. */
  def comparable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case DateType | TimestampType | TimestampNTZType                 => true
    case StringType                                                  => true
    case _                                                           => false
  }

  // A value that stays valid after the row it was read from is reused.
  private def copied(value: Any): Any = value match {
    case text: UTF8String => text.copy()
    case other            => other
  }

  /** Values the window's input computes from other columns, such as an extracted `struct(*)` sort key. Windows of
    * one SELECT stack on the projection that computes the sort keys of all of them.
    */
  def aliases(plan: LogicalPlan): Map[ExprId, Expression] = plan match {
    case project: Project => project.projectList.collect { case a: Alias => a.exprId -> a.child }.toMap
    case window: Window   => aliases(window.child)
    case _                => Map.empty
  }

  /** Output columns a projection copies from its input, mapped to the input column. */
  def passThrough(project: Project): Map[ExprId, ExprId] =
    project.projectList.collect {
      case a: Attribute                   => a.exprId     -> a.exprId
      case alias @ Alias(a: Attribute, _) => alias.exprId -> a.exprId
    }.toMap

  def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  /** Whether `struct(*)` at this position names this plan's columns: not inside the SELECT of a GROUP BY. */
  def starInScope(plan: LogicalPlan): Boolean = plan match {
    case project: Project => starInScope(project.child)
    case filter: Filter   => starInScope(filter.child)
    case window: Window   => starInScope(window.child)
    case _: Aggregate     => false
    case _                => true
  }

  /** The columns of the FROM clause whose SELECT computes `input`, which `struct(*)` takes. */
  def fromColumns(input: LogicalPlan): Seq[Attribute] = input match {
    case window: Window   => fromColumns(window.child)
    case project: Project => project.child.output
    case other            => other.output
  }

  /** The columns that the other windows of the SELECT computing `input` produce, by name. */
  def windowColumns(input: LogicalPlan): Set[String] = input match {
    case window: Window   => window.windowExpressions.map(e => ident(e.name)).toSet ++ windowColumns(window.child)
    case project: Project => windowColumns(project.child)
    case _                => Set.empty
  }

  /** The window calls in `input` that Spark named itself (`_we0`), by that name, the nearest one for a repeated name. */
  def windowCalls(input: LogicalPlan): Map[String, Expression] =
    input
      .collect { case window: Window => window }
      .reverse
      .flatMap(_.windowExpressions.collect {
        case alias: Alias if alias.name.matches("_we\\d+") => ident(alias.name) -> alias.child
      })
      .toMap

  def sortBelow(plan: LogicalPlan): Option[Sort] = plan match {
    case sort: Sort if sort.global => Some(sort)
    case project: Project          => sortBelow(project.child)
    case filter: Filter            => sortBelow(filter.child)
    case alias: SubqueryAlias      => sortBelow(alias.child)
    case limit: LocalLimit         => sortBelow(limit.child)
    case limit: GlobalLimit        => sortBelow(limit.child)
    case offset: Offset            => sortBelow(offset.child)
    case _                         => None
  }

  // Words a hint can't use as a bare column name: Spark's reserved words and the ones that shape a window or sort.
  private val Reserved = Set(
    "ALL",
    "AND",
    "ANTI",
    "ANY",
    "AS",
    "ASC",
    "AUTHORIZATION",
    "BETWEEN",
    "BOTH",
    "BY",
    "CASE",
    "CAST",
    "CHECK",
    "COLLATE",
    "COLUMN",
    "CONSTRAINT",
    "CREATE",
    "CROSS",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "DESC",
    "DISTINCT",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "FALSE",
    "FETCH",
    "FILTER",
    "FIRST",
    "FOLLOWING",
    "FOR",
    "FOREIGN",
    "FROM",
    "FULL",
    "GRANT",
    "GROUP",
    "HAVING",
    "IN",
    "INNER",
    "INTERSECT",
    "INTERVAL",
    "INTO",
    "IS",
    "JOIN",
    "LAST",
    "LATERAL",
    "LEADING",
    "LEFT",
    "LIMIT",
    "MINUS",
    "NATURAL",
    "NOT",
    "NULL",
    "NULLS",
    "OFFSET",
    "ON",
    "ONLY",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "OVERLAPS",
    "PARTITION",
    "PRECEDING",
    "PRIMARY",
    "RANGE",
    "REFERENCES",
    "RIGHT",
    "ROW",
    "ROWS",
    "SELECT",
    "SEMI",
    "SESSION_USER",
    "SETMINUS",
    "SOME",
    "TABLE",
    "THEN",
    "TIME",
    "TO",
    "TRAILING",
    "TRUE",
    "UNBOUNDED",
    "UNION",
    "UNIQUE",
    "UNKNOWN",
    "USER",
    "USING",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH"
  )

  def ident(name: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*") && !Reserved(name.toUpperCase(java.util.Locale.ROOT))) name
    else "`" + name.replace("`", "``") + "`"

  def orderable(dataType: DataType): Boolean = dataType match {
    case _: MapType              => false
    case _: CalendarIntervalType => false
    case array: ArrayType        => orderable(array.elementType)
    case struct: StructType      => struct.fields.forall(f => orderable(f.dataType))
    case other                   => other.typeName != "variant"
  }

  private def distinctNames(output: Seq[Attribute]): Boolean =
    output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == output.size

  private def distinctIds(attributes: Seq[Attribute]): Seq[Attribute] = {
    val seen = mutable.LinkedHashMap.empty[ExprId, Attribute]
    attributes.foreach(a => seen.getOrElseUpdate(a.exprId, a))
    seen.values.toSeq
  }

  /** Marks each key as unique by grouping on it, so Spark's distinct-key propagation carries it upward. */
  private def withKeys(plan: LogicalPlan, keys: Seq[Seq[Attribute]]): LogicalPlan =
    keys.foldLeft(plan) { (child, key) =>
      val ids = key.map(_.exprId).toSet
      val output: Seq[NamedExpression] = child.output.map {
        case a if ids(a.exprId) => a
        case a => Alias(First(a, ignoreNulls = false).toAggregateExpression(), a.name)(a.exprId, a.qualifier)
      }
      val marker = Aggregate(key, output, child)
      marker.setTagValue(Marker, ())
      marker
    }

  /** `rn = 1` over `ROW_NUMBER() OVER (PARTITION BY p ...)` keeps one row per `p`. */
  private def rankOne(filter: Filter): Option[Seq[Attribute]] = {
    val first = conjuncts(filter.condition).collect {
      case EqualTo(a: Attribute, IntegerLiteral(1))         => a.exprId
      case EqualTo(IntegerLiteral(1), a: Attribute)         => a.exprId
      case LessThanOrEqual(a: Attribute, IntegerLiteral(1)) => a.exprId
      case LessThan(a: Attribute, IntegerLiteral(2))        => a.exprId
    }.toSet
    def window(plan: LogicalPlan): Option[Window] = plan match {
      case project: Project if project.projectList.forall(_.isInstanceOf[Attribute]) => window(project.child)
      case w: Window                                                                 => Some(w)
      case _                                                                         => None
    }
    if (first.isEmpty) None
    else
      window(filter.child).flatMap { w =>
        val numbered = w.windowExpressions.exists {
          case alias @ Alias(WindowExpression(_: RowNumber, _), _) => first(alias.exprId)
          case _                                                   => false
        }
        val key = w.partitionSpec.collect { case a: Attribute => a }
        if (numbered && key.size == w.partitionSpec.size && key.forall(k => filter.outputSet.contains(k))) Some(key)
        else None
      }
  }

  /** Column names in a hint, qualified only where two input columns share a name. */
  private final class Names(columns: Seq[Attribute]) {
    private val counts = columns.groupBy(_.name.toLowerCase(java.util.Locale.ROOT)).map { case (k, v) =>
      k -> v.map(_.exprId).distinct.size
    }
    def apply(a: Attribute): String =
      if (counts.getOrElse(a.name.toLowerCase(java.util.Locale.ROOT), 1) > 1 && a.qualifier.nonEmpty)
        s"${ident(a.qualifier.last)}.${ident(a.name)}"
      else ident(a.name)
  }
}
