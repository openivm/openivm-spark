package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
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
  ExprId,
  Expression,
  ExpressionSet,
  If,
  IntegerLiteral,
  LessThan,
  LessThanOrEqual,
  Literal,
  NamedExpression,
  RangeFrame,
  RowFrame,
  RowNumber,
  SortOrder,
  SpecifiedWindowFrame,
  UnboundedFollowing,
  UnboundedPreceding,
  WindowExpression,
  WindowFunction
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, First, MaxBy, MinBy}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PushDownPredicates}
import org.apache.spark.sql.catalyst.plans.{InnerLike, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  Offset,
  Project,
  Sort,
  SubqueryAlias,
  Tail,
  View,
  Window
}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, CalendarIntervalType, DataType, MapType, StructType}
import org.openivm.spark.common.MvCatalog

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
    val keys = new UniqueKeys(spark, 0, memo)
    // An inlined CTE repeats once per reference: check each distinct operator once.
    val checked                           = mutable.HashSet.empty[LogicalPlan]
    def first(node: LogicalPlan): Boolean = checked.add(Try(node.canonicalized).getOrElse(node))
    val inlined                           = inline(plan)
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
      depth: Int = 0,
      memo: UniqueKeys.Memo = new UniqueKeys.Memo
  ): Seq[Seq[String]] = {
    val inlined = inline(plan)
    val output  = inlined.output
    new UniqueKeys(spark, depth, memo).keysOf(inlined).toSeq.flatMap { key =>
      val columns = key.toSeq.flatMap {
        case a: Attribute => output.find(_.exprId == a.exprId).map(_.name)
        case _            => None
      }
      if (columns.size == key.size) Some(columns) else None
    }
  }

  // Inlining copies a CTE into each reference, so CTEs built from reused CTEs grow exponentially. Past this many
  // operators, the CTEs stay references: each is checked once, and a reference has no keys the check relies on.
  private val MaxInlinedOperators = 20000

  private[commands] def inline(plan: LogicalPlan): LogicalPlan =
    Try(InlineCTE(alwaysInline = true)(plan)).toOption.filter(within(_, MaxInlinedOperators)).getOrElse(plan)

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
          s"Append ${terms.mkString(", ")} to its ORDER BY: " +
            s"ORDER BY ${(window.orderSpec.map(text.order) ++ terms).mkString(", ")}."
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

/** What an ordering leaves tied: the shortest terms that make it total, or the columns no ORDER BY can sort. */
private[commands] final case class OrderGap(terms: Option[Seq[String]], unorderable: Seq[Attribute]) {
  def unorderableAdvice(scope: String, tiebreak: String): String = {
    val columns = unorderable.map(a => s"${UniqueKeys.ident(a.name)} ${a.dataType.sql}").mkString(", ")
    s"Its input has columns ORDER BY can't sort ($columns), so no ORDER BY over all of them is total. " +
      s"Select only the columns the view needs before $scope, then add $tiebreak, or order by a unique key."
  }
}

/** Unique keys of a plan's output that the engine can prove from the plan itself. */
private[commands] final class UniqueKeys(
    spark: SparkSession,
    depth: Int = 0,
    memo: UniqueKeys.Memo = new UniqueKeys.Memo
) {
  import UniqueKeys._

  private val markedPlans = new java.util.IdentityHashMap[LogicalPlan, LogicalPlan]()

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
      keyTerms.map(_.map(names(_))) ++
        (if (unorderable.isEmpty && starValid) Seq(Seq("struct(*)")) else Nil) ++
        (if (unorderable.isEmpty) Seq(missing.map(names(_))) else Nil)
    Some(OrderGap(candidates.filter(_.nonEmpty).sortBy(_.mkString(", ").length).headOption, unorderable))
  }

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
      case filter: Filter => determined(filter.child, start)
      case window: Window =>
        // A window column is fixed once the values its function is keyed by are (see TieOrder.keyedBy).
        val fixed                             = determined(window.child, start)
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
      case marker: Aggregate if marker.getTagValue(UniqueKeys.Marker).isDefined => determined(marker.child, start)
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
      case alias: SubqueryAlias          => alias.child
      case view: View if view.isTempView => view.child
      case view: View => upstream(view.desc.identifier, view.output).fold(view.child)(withKeys(view.child, _))
      case relation: LogicalRelation =>
        relation.catalogTable
          .flatMap(table =>
            upstream(table.identifier, relation.output)
              .orElse(
                stub(
                  memo.properties.getOrElseUpdate(table.identifier, DryRunMvRegistry.properties(spark, table)),
                  relation.output
                )
              )
          )
          .fold[LogicalPlan](relation)(withKeys(relation, _))
      case relation: DataSourceV2Relation =>
        relation.identifier
          .flatMap(id => upstream(TableIdentifier(id.name(), id.namespace().lastOption), relation.output))
          .orElse(stub(relation.table.properties().asScala.toMap, relation.output))
          .fold[LogicalPlan](relation)(withKeys(relation, _))
    }
    // A `rn = 1` written above a join keeps one row per partition of its own side once pushed to it. A join row
    // pairs one row of each side, so a key of each side identifies it together, unless a full join null-extends both.
    Try(PushDownPredicates(stripped)).getOrElse(stripped).transformUp {
      case filter: Filter => rankOne(filter).fold[LogicalPlan](filter)(key => withKeys(filter, Seq(key)))
      case join @ Join(left, right, _: InnerLike | LeftOuter | RightOuter, _, _)
          if Try(join.distinctKeys).toOption.exists(_.isEmpty) =>
        (attributeKey(left), attributeKey(right)) match {
          case (Some(l), Some(r)) => withKeys(join, Seq(l ++ r))
          case _                  => join
        }
    }
  }

  // The shortest key of `plan` that is all columns.
  private def attributeKey(plan: LogicalPlan): Option[Seq[Attribute]] =
    Try(plan.distinctKeys)
      .getOrElse(Set.empty[ExpressionSet])
      .toSeq
      .collect {
        case key if key.nonEmpty && key.forall(_.isInstanceOf[Attribute]) =>
          key.toSeq.collect { case a: Attribute => a }
      }
      .sortBy(_.size)
      .headOption

  // Each upstream view's keys are read once per check, however often its definition and the views above it read it.
  // A view first met deeper has fewer levels left to prove its keys, so it is read again when met shallower.
  private def upstream(identifier: TableIdentifier, output: Seq[Attribute]): Option[Seq[Seq[Attribute]]] =
    if (depth >= MaxDepth) None
    else {
      val keys = memo.upstream.get(identifier) match {
        case Some((seen, keys)) if seen <= depth => keys
        case _ =>
          val keys = Try(MvCatalog.lookupReadOnly(spark, identifier)).toOption.flatten.flatMap { meta =>
            Try(TieOrder.outputKeys(spark, spark.sql(meta.querySql).queryExecution.analyzed, depth + 1, memo)).toOption
          }
          memo.upstream.update(identifier, depth -> keys)
          keys
      }
      keys.map(resolve(_, output)).filter(_.nonEmpty)
    }

  private def stub(properties: Map[String, String], output: Seq[Attribute]): Option[Seq[Seq[Attribute]]] =
    DryRunMvRegistry.keys(properties).map(resolve(_, output)).filter(_.nonEmpty)

  private def resolve(keys: Seq[Seq[String]], output: Seq[Attribute]): Seq[Seq[Attribute]] = {
    val resolver = spark.sessionState.conf.resolver
    keys.flatMap { key =>
      val columns = key.flatMap(column => output.find(a => resolver(a.name, column)))
      if (columns.size == key.size) Some(columns) else None
    }
  }
}

private[commands] object UniqueKeys {
  private val MaxDepth = 4

  /** Tags the aggregate that only marks a proven key of its input (see `withKeys`). */
  val Marker: TreeNodeTag[Unit] = TreeNodeTag[Unit]("openivm.uniqueKeys.marker")

  /** What one check reads once and reuses: each upstream view's keys by name, with the depth they were read at, and
    * table properties. One CREATE or EXPLAIN shares one memo between its checks.
    */
  final class Memo {
    val upstream   = mutable.HashMap.empty[TableIdentifier, (Int, Option[Seq[Seq[String]]])]
    val properties = mutable.HashMap.empty[TableIdentifier, Map[String, String]]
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
