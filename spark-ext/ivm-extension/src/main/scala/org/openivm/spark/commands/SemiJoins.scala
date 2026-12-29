package org.openivm.spark.commands

import java.util.Locale

import scala.util.Try

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  Cast,
  EqualNullSafe,
  EqualTo,
  Exists,
  Expression,
  InSubquery,
  IsNotNull,
  IsNull,
  ListQuery,
  Not,
  OuterReference,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  WithCTE
}
import org.apache.spark.sql.catalyst.trees.TreeNode
import org.apache.spark.sql.types.{
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  ShortType,
  TimestampType
}
import org.openivm.spark.common.{ChangeFeedMode, ChangePropagationFactory, StatementSnapshots}

/** `IN`, `EXISTS`, `NOT EXISTS`, `NOT IN`, `LEFT SEMI JOIN` and `LEFT ANTI JOIN` written as joins the compiler
  * maintains. Each one filters one table of its query, so that table is replaced by itself joined to the distinct keys
  * of the subquery: an inner join keeps the rows with a match, and a left join that keeps the rows without one is the
  * anti-join. NOT IN also drops every row once the subquery returns a NULL, and a row whose value is NULL once the
  * subquery returns any row, which it reads from a one-row count of the subquery's rows and values. Distinct keys never
  * multiply a row, and the filtered table keeps its name and columns, so `*` and `struct(*)` read the same columns as
  * before.
  */
private[spark] object SemiJoins extends PredicateHelper {

  private sealed trait Kind
  private case object Semi  extends Kind
  private case object Anti  extends Kind
  private case object NotIn extends Kind

  /** What a term of a correlated subquery's WHERE, or of a semi-join's ON, contributes to the join. */
  private sealed trait Role
  private case object Local     extends Role
  private case object OuterOnly extends Role

  /** An equality between the two sides. A NULL-safe one compares two nullable sides. */
  private final case class KeyRole(outerFirst: Boolean, nullSafe: Boolean) extends Role

  /** A WHERE term `[NOT] IN (...)` or `[NOT] EXISTS (...)`, keyed by where its subquery starts, a `LEFT SEMI JOIN` or
    * `LEFT ANTI JOIN`, keyed by where the join starts, or a term that combines one with other conditions.
    */
  private sealed trait Occurrence { def position: Int }
  private final case class Term(
      position: Int,
      kind: Kind,
      filter: Filter,
      index: Int,
      sub: LogicalPlan,
      values: Seq[Expression],
      coercion: Option[Project] = None,
      cast: Option[DataType] = None
  ) extends Occurrence
  private final case class Joined(position: Int, kind: Kind, join: Join) extends Occurrence
  private final case class Combined(position: Int, term: Expression)     extends Occurrence

  /** How one analyzed semi- or anti-join filters its query. `roles` is `None` for an uncorrelated subquery. */
  private final case class Shape(
      kind: Kind,
      roles: Option[Seq[Role]],
      target: Option[Int],
      valueNullable: Boolean,
      rowNullable: Boolean,
      inTypes: Seq[DataType],
      valueReads: Seq[Boolean] = Nil
  )

  /** A comparison of the outer query with the subquery. `reads` says whether the outer side reads a column. */
  private final case class Key(outer: String, inner: String, nullSafe: Boolean, reads: Boolean = true)

  /** One semi- or anti-join as text: its keys, its predicates on either side and the rows its subquery reads. */
  private final case class Membership(
      kind: Kind,
      keys: Seq[Key],
      outerOnly: Seq[String],
      from: String,
      local: Seq[String],
      value: Option[Key],
      valueNullable: Boolean,
      rowNullable: Boolean,
      inTypes: Seq[DataType]
  )

  private final case class Edit(start: Int, end: Int, text: String)
  private final case class Target(start: Int, end: Int, text: String, alias: String, column: String)

  /** One semi- or anti-join located in the text: the table it filters (none without FROM), the text that removes it
    * from where it was written, and, without FROM, where the FROM clause goes.
    */
  private final case class Placed(
      order: Int,
      alias: String,
      target: Option[Target],
      where: Int,
      membership: Membership,
      removed: Edit
  )

  private val MaxPasses = 8

  /** The definition with every semi- and anti-join it can write exactly as a join, or `None` when there is none. */
  def rewrite(spark: SparkSession, sql: String): Option[String] = {
    val allowMultipleAntiJoins = ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf
    val markerRewrite          = outerNullMarkerRewrite(spark, sql)
    if (markerRewrite.isDefined && "(?i)IS\\s+NULL".r.findAllIn(sql).length > 1) return markerRewrite
    var current = sql
    var passes  = 0
    var next    = markerRewrite.orElse(pass(spark, current, allowMultipleAntiJoins))
    while (next.isDefined) {
      current = next.get
      passes += 1
      next =
        if (passes < MaxPasses)
          outerNullMarkerRewrite(spark, current).orElse(pass(spark, current, allowMultipleAntiJoins))
        else None
    }
    if (current == sql) None else Some(current)
  }

  /** A proven NULL-tested deduplicated LEFT JOIN is an anti-join when nothing else reads its right side. */
  private def outerNullMarkerRewrite(spark: SparkSession, sql: String): Option[String] =
    if (!sql.toUpperCase(Locale.ROOT).contains("IS NULL")) None
    else
      Try {
        val mode     = ChangePropagationFactory.forSession(spark).mode
        val analyzed = StatementSnapshots.analyzed(spark, sql)
        analyzed match {
          case Project(projectList, Filter(condition, joined)) =>
            val terms   = splitConjunctivePredicates(condition)
            val joins   = nodes(joined).collect { case j: Join => j }.distinct
            val markers = terms.zipWithIndex.collect { case (IsNull(marker: Attribute), index) => index -> marker }
            if (mode != ChangeFeedMode.Cdf) None
            else {
              val rewrites = markers.flatMap { case (index, marker) =>
                val matching = joins.filter { join =>
                  val output = join.right.output.find(_.exprId == marker.exprId)
                  val testedByEquality = join.condition.toSeq.flatMap(splitConjunctivePredicates).exists {
                    case EqualTo(left, right) => left.semanticEquals(marker) || right.semanticEquals(marker)
                    case _                    => false
                  }
                  join.joinType == LeftOuter && output.isDefined && deduplicated(join.right) &&
                  output.exists(a => !a.nullable || testedByEquality) &&
                  projectList.flatMap(_.references).forall(a => !join.right.outputSet.contains(a)) &&
                  joins.filterNot(_ == join).forall { other =>
                    !other.condition.toSeq.flatMap(_.references).exists(join.right.outputSet.contains)
                  }
                }
                if (matching.size == 1) Some(index -> matching.head) else None
              }
              val rewrittenTerms = rewrites.map(_._1).toSet
              val rewrittenJoins = rewrites.map(_._2).distinct
              val remaining      = terms.zipWithIndex.filterNot { case (_, index) => rewrittenTerms.contains(index) }
              if (
                markers.size != terms.size || rewrittenTerms.size != markers.size || rewrittenJoins.isEmpty ||
                rewrittenJoins.size != joins.count(_.joinType == LeftOuter) ||
                remaining.exists { case (term, _) =>
                  rewrittenJoins.exists(join => join.right.outputSet.intersect(term.references).nonEmpty)
                }
              ) None
              else
                for {
                  joinEdits <- traverse(rewrittenJoins) { join =>
                    for {
                      joinStart <- join.origin.startIndex
                      joinEnd   <- join.origin.stopIndex.map(_ + 1)
                      joinText = sql.substring(joinStart, joinEnd)
                      antiText = """(?is)^LEFT\s+JOIN\b""".r.replaceFirstIn(joinText, "LEFT ANTI JOIN")
                      if antiText != joinText
                    } yield Edit(joinStart, joinEnd, antiText)
                  }
                  (conditionStart, conditionEnd) <- expressionSpan(condition)
                  whereStart                     <- whereKeyword(sql, conditionStart)
                  remainingText <- traverse(remaining.map(_._1)) { term =>
                    expressionSpan(term).map { case (start, end) => sql.substring(start, end) }
                  }
                  whereText =
                    if (remainingText.isEmpty) "" else s"WHERE ${remainingText.map(t => s"($t)").mkString(" AND ")}"
                  rewritten <- applied(sql, joinEdits :+ Edit(whereStart, conditionEnd, whereText))
                  after       = StatementSnapshots.analyzed(spark, rewritten)
                  beforeJoins = joins.count(_.joinType == LeftOuter)
                  beforeAnti  = joins.count(_.joinType == LeftAnti)
                  afterJoins  = nodes(after).collect { case j: Join => j }.distinct
                  if after.output.map(a => a.name -> a.dataType) == analyzed.output.map(a => a.name -> a.dataType)
                  if afterJoins.count(_.joinType == LeftOuter) == beforeJoins - rewrittenJoins.size
                  if afterJoins.count(_.joinType == LeftAnti) == beforeAnti + rewrittenJoins.size
                } yield rewritten
            }
          case _ => None
        }
      }.toOption.flatten

  /** Why the semi- and anti-joins of `analyzed` that no join can replace stay as written. */
  def findings(analyzed: LogicalPlan, allowMultipleAntiJoins: Boolean = false): Seq[Finding] =
    analyzed.collectFirst { case p if p.origin.sqlText.isDefined => p.origin.sqlText.get } match {
      case Some(sql) =>
        val found   = occurrences(analyzed, sql)
        val shapes  = found.map(o => shape(o, sql))
        val refused = shapes.flatMap(_.left.toOption).distinct
        val anti    = shapes.count(_.exists(_.kind != Semi)) + antiJoins(analyzed)
        val cast = found.collectFirst {
          case t: Term if t.cast.isDefined =>
            refusal(describeTerm(t, sql), s"compares its values as ${t.cast.get.sql} through an implicit cast", CastFix)
        }
        if (refused.nonEmpty || shapes.isEmpty) refused
        else if (anti > 1 && !allowMultipleAntiJoins) Seq(refusal("The query", AntiJoinsWhy, AntiJoinsFix))
        else cast.toSeq ++ nullTestedOuterColumn(analyzed).map(Incrementalization.outerJoinNullTest)
      case None => Nil
    }

  /** The outer joins of `plan` whose padded side a filter tests for NULL: the compiler maintains one of them, not
    * several, in a query whose rows it maintains one by one.
    */
  private[commands] def antiJoins(plan: LogicalPlan): Int = {
    val inlined = inlineCtes(plan)
    val tested  = nullTested(inlined)
    inlined.collect {
      case j @ Join(_, right, LeftOuter, _, _) if right.outputSet.intersect(tested).nonEmpty => j
      case j @ Join(left, _, RightOuter, _, _) if left.outputSet.intersect(tested).nonEmpty  => j
    }.size
  }

  /** Whether every NULL-tested outer side is an independent, deduplicated lookup whose tested key is compared. */
  private[commands] def provenMultipleAntiJoins(plan: LogicalPlan): Boolean = {
    val inlined = inlineCtes(plan)
    val tested  = nullTested(inlined)
    val joins = inlined.collect {
      case j @ Join(_, right, LeftOuter, _, _) if right.outputSet.intersect(tested).nonEmpty => j
    }
    val project = inlined match {
      case Project(expressions, _) => Some(expressions.flatMap(_.references))
      case _                       => None
    }
    joins.size > 1 && tested.size == joins.size && project.exists { output =>
      joins.forall { join =>
        val markers = join.right.output.filter(tested.contains)
        deduplicated(join.right) && markers.size == 1 &&
        markers.forall { marker =>
          !output.exists(join.right.outputSet.contains) &&
          join.condition.toSeq.flatMap(splitConjunctivePredicates).exists {
            case EqualTo(left, right) => left.semanticEquals(marker) || right.semanticEquals(marker)
            case _                    => false
          } &&
          joins.filterNot(_ == join).forall { other =>
            !other.condition.toSeq.flatMap(_.references).exists(join.right.outputSet.contains)
          }
        }
      }
    }
  }

  /** A NULL test of a column that a left join's deduplicated or grouped right side outputs but the join doesn't
    * compare, which the compiler maintains wrongly: the column and the side's name.
    */
  private[commands] def nullTestedOuterColumn(plan: LogicalPlan): Option[(String, String)] = {
    val inlined = inlineCtes(plan)
    val joins   = inlined.collect { case j @ Join(_, right, LeftOuter, _, _) if deduplicated(right) => j }
    nullTested(inlined).toSeq.flatMap { a =>
      joins.find(j => j.right.outputSet.contains(a) && !compared(j, a)).map(j => a.name -> name(j.right))
    }.headOption
  }

  private def nullTested(plan: LogicalPlan): AttributeSet =
    AttributeSet(plan.collect { case f: Filter =>
      splitConjunctivePredicates(f.condition).collect { case IsNull(a: Attribute) => a }
    }.flatten)

  private def deduplicated(plan: LogicalPlan): Boolean = plan match {
    case _: Aggregate | _: Distinct => true
    case p: Project                 => deduplicated(p.child)
    case s: SubqueryAlias           => deduplicated(s.child)
    case _                          => false
  }

  private def compared(join: Join, a: Attribute): Boolean =
    join.condition.toSeq.flatMap(splitConjunctivePredicates).exists {
      case EqualTo(l, r)       => l.semanticEquals(a) || r.semanticEquals(a)
      case EqualNullSafe(l, r) => l.semanticEquals(a) || r.semanticEquals(a)
      case _                   => false
    }

  private def inlineCtes(plan: LogicalPlan): LogicalPlan = Try(InlineCTE(alwaysInline = true)(plan)).getOrElse(plan)

  /** Whether the query's rows are deduplicated or grouped above every join, which the compiler recomputes by group. */
  private[commands] def grouped(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate => a.groupingExpressions.nonEmpty
    case _: Distinct  => true
    case w: WithCTE   => grouped(w.plan)
    case p @ (_: Project | _: SubqueryAlias | _: Sort | _: Filter | _: GlobalLimit | _: LocalLimit) =>
      grouped(p.children.head)
    case _ => false
  }

  // Each text is analyzed once per statement: an analysis resolves every Delta input again, which lists its log, and
  // CREATE and EXPLAIN analyze the definition and the rewrite they choose themselves.
  private def pass(spark: SparkSession, sql: String, allowMultipleAntiJoins: Boolean): Option[String] =
    Try {
      val parser   = spark.sessionState.sqlParser
      val parsed   = parser.parsePlan(sql)
      val analyzed = StatementSnapshots.analyzed(spark, sql)
      val written  = occurrences(parsed, sql).map(o => o.position -> o).toMap
      val prefix   = freshPrefix(sql)
      val placed = occurrences(analyzed, sql).zipWithIndex.flatMap { case (occurrence, n) =>
        for {
          shape   <- shape(occurrence, sql).toOption
          written <- written.get(occurrence.position)
          placed  <- texts(parser, sql, occurrence, written, shape, n, s"${prefix}_${n + 1}")
        } yield placed
      }
      val groups = placed
        .groupBy(p => p.target.fold((p.where, p.where))(t => (t.start, t.end)))
        .values
        .toSeq
        .map(_.sortBy(_.order))
        .sortBy(g => g.head.target.fold(Int.MaxValue)(t => t.end - t.start))
      val deduplicated = grouped(analyzed)
      val accepted = groups.foldLeft(Seq.empty[(Seq[Placed], Seq[Edit])]) { (kept, group) =>
        val edits = groupEdits(group, prefix, deduplicated)
        if (edits.exists(e => kept.exists(_._2.exists(overlaps(e, _))))) kept else kept :+ (group -> edits)
      }
      val output = analyzed.output.map(a => a.name -> a.dataType)
      def verified(chosen: Seq[(Seq[Placed], Seq[Edit])]): Option[String] =
        applied(sql, chosen.flatMap(_._2)).filter { text =>
          Try {
            val after = StatementSnapshots.analyzed(spark, text)
            after.output.map(a => a.name -> a.dataType) == output && exactKeys(after, chosen.flatMap(_._1)) &&
            (allowMultipleAntiJoins || antiJoins(after) <= 1 || grouped(after))
          }.getOrElse(false)
        }
      // A view that reads the clock is left to the clock-window planner.
      if (accepted.isEmpty || ClockWindow.clocked(analyzed)) None
      else verified(accepted).orElse(accepted.iterator.map(g => verified(Seq(g))).collectFirst { case Some(t) => t })
    }.toOption.flatten

  private def groupEdits(group: Seq[Placed], prefix: String, grouped: Boolean): Seq[Edit] = {
    val anchor                            = group.head.target.map(t => s"${t.alias}.${t.column}")
    val rendered                          = group.map(p => p -> render(p.alias, p.membership, anchor, grouped))
    val joins                             = rendered.flatMap(_._2._1).mkString(" ")
    def conjunction(filters: Seq[String]) = filters.map(f => s"($f)").mkString(" AND ")
    group.head.target match {
      case Some(t) =>
        val filters = rendered.flatMap(_._2._2)
        val where   = if (filters.isEmpty) "" else s" WHERE ${conjunction(filters)}"
        Edit(t.start, t.end, s"(SELECT ${t.alias}.* FROM ${t.text} $joins$where) ${t.alias}") +: group.map(_.removed)
      case None =>
        val base = s"${prefix}_0"
        Edit(group.head.where, group.head.where, s"FROM (SELECT 1 AS ${base}_k0) $base $joins ") +:
          rendered.map { case (p, (_, filters)) =>
            p.removed.copy(text = if (filters.isEmpty) "TRUE" else conjunction(filters))
          }
    }
  }

  // ----- Occurrences ---------------------------------------------------------------------------------------------

  private def nodes(plan: LogicalPlan): Seq[LogicalPlan] =
    plan +: (plan.children ++ plan.innerChildren.collect { case p: LogicalPlan => p }).flatMap(nodes)

  /** Where a subquery's text starts: the first character any of its operators was parsed from. */
  private def start(plan: LogicalPlan, sql: String): Option[Int] = {
    val starts = plan.collect {
      case p if p.origin.sqlText.forall(_ == sql) && p.origin.startIndex.isDefined => p.origin.startIndex.get
    }
    if (starts.isEmpty) None else Some(starts.min)
  }

  private def membershipOf(e: Expression): Boolean =
    e.exists {
      case _: Exists | _: ListQuery => true
      case _                        => false
    }

  /** The subquery an IN reads, and the projection the analyzer adds, at the IN's own position, to cast its values to
    * the type the IN compares them as.
    */
  private def compared(in: InSubquery): (LogicalPlan, Option[Project]) = in.query.plan match {
    case p: Project if p.origin.startIndex.isDefined && p.origin.startIndex == in.origin.startIndex =>
      (p.child, Some(p))
    case plan => (plan, None)
  }

  private def inTerm(in: InSubquery, kind: Kind, f: Filter, index: Int, sql: String): Option[Term] = {
    val (sub, coercion) = compared(in)
    // The analyzer casts a value to the type the IN compares as at the IN's own position.
    val cast = in.values.collectFirst {
      case c: Cast if c.origin.startIndex.isDefined && c.origin.startIndex == in.origin.startIndex => c.dataType
    }
    start(sub, sql).map(Term(_, kind, f, index, sub, in.values, coercion, cast))
  }

  private def occurrences(plan: LogicalPlan, sql: String): Seq[Occurrence] =
    nodes(plan).flatMap {
      case f: Filter =>
        splitConjunctivePredicates(f.condition).zipWithIndex.flatMap { case (term, index) =>
          term match {
            case e: Exists                    => start(e.plan, sql).map(Term(_, Semi, f, index, e.plan, Nil))
            case Not(e: Exists)               => start(e.plan, sql).map(Term(_, Anti, f, index, e.plan, Nil))
            case in: InSubquery               => inTerm(in, Semi, f, index, sql)
            case Not(in: InSubquery)          => inTerm(in, NotIn, f, index, sql)
            case other if membershipOf(other) => other.origin.startIndex.map(Combined(_, other))
            case _                            => None
          }
        }
      case j: Join if j.joinType == LeftSemi || j.joinType == LeftAnti =>
        j.origin.startIndex.map(Joined(_, if (j.joinType == LeftSemi) Semi else Anti, j)).toSeq
      case _ => Nil
    }

  // ----- Shapes of the analyzed definition -----------------------------------------------------------------------

  private def leaves(plan: LogicalPlan): Seq[LogicalPlan] = plan match {
    case j: Join => leaves(j.left) ++ leaves(j.right)
    case other   => Seq(other)
  }

  /** Whether each leaf's rows reach the output without an outer join padding them with NULLs. */
  private def preserved(plan: LogicalPlan): Seq[Boolean] = plan match {
    case j: Join =>
      val (left, right) = j.joinType match {
        case Inner | Cross                   => (true, true)
        case LeftOuter | LeftSemi | LeftAnti => (true, false)
        case RightOuter                      => (false, true)
        case _                               => (false, false)
      }
      preserved(j.left).map(_ && left) ++ preserved(j.right).map(_ && right)
    case _ => Seq(true)
  }

  private def outerReferences(e: Expression): Seq[Attribute] = e.collect { case o: OuterReference => o.e.toAttribute }

  private def outerReferences(plan: LogicalPlan): Seq[Attribute] =
    plan.collect { case p => p.expressions.flatMap(outerReferences) }.flatten

  private def shape(occurrence: Occurrence, sql: String): Either[Finding, Shape] = occurrence match {
    case Combined(_, term) => Left(refusal(describe(term, sql), CombinedWhy, CombinedFix))
    case t: Term           => termShape(t, sql)
    case j: Joined         => joinShape(j, sql)
  }

  private def termShape(t: Term, sql: String): Either[Finding, Shape] = {
    val what = describeTerm(t, sql)
    val from = t.filter.child
    if (from.isInstanceOf[Aggregate]) return Left(refusal(what, HavingWhy, HavingFix))
    val merged = t.coercion.toSeq.flatMap(p => p.projectList.zip(p.child.output)).collectFirst {
      case (Alias(c: Cast, _), a) if c.child.semanticEquals(a) && !injective(a.dataType, c.dataType) => (a, c.dataType)
    }
    merged.foreach { case (a, to) =>
      return Left(
        refusal(
          what,
          s"compares the subquery's ${a.dataType.sql} values as ${to.sql}, which can make two of them equal",
          s"Cast the subquery's column to ${to.sql} inside it"
        )
      )
    }
    val block   = AttributeSet(leaves(from).flatMap(_.output))
    val direct  = AttributeSet(outerReferences(t.sub))
    val deep    = t.sub.collectWithSubqueries { case p => p.expressions.flatMap(outerReferences) }.flatten
    val crossed = deep.exists(a => block.contains(a) && !direct.contains(a))
    if (t.values.exists(membershipOf) || crossed) return Left(refusal(what, ShapeWhy, ShapeFix))
    val owned    = AttributeSet(t.values.flatMap(_.references)) ++ direct
    val reads    = t.values.map(_.references.nonEmpty)
    val siblings = splitConjunctivePredicates(t.filter.condition)
    val target: Either[Finding, Option[Int]] = from match {
      case OneRowRelation() if owned.isEmpty => Right(None)
      case _                                 => owningLeaf(from, owned, what)
    }
    for {
      target <- target
      roles  <- correlation(t, what, sql)
      shape <- t.kind match {
        case NotIn if t.values.size > 1 =>
          if (t.values.forall(provenValue(_, siblings)) && t.sub.output.forall(provenRow(t.sub, _)))
            Right(
              Shape(Anti, roles, target, valueNullable = false, rowNullable = false, t.values.map(_.dataType), reads)
            )
          else Left(refusal(what, NullableWhy, NullableFix))
        case NotIn
            if roles.isDefined && !(provenValue(t.values.head, siblings) && provenRow(t.sub, t.sub.output.head)) =>
          Left(refusal(what, CorrelatedNullableWhy, NullableFix))
        case NotIn =>
          Right(
            Shape(
              NotIn,
              roles,
              target,
              !provenValue(t.values.head, siblings),
              !provenRow(t.sub, t.sub.output.head),
              t.values.map(_.dataType),
              reads
            )
          )
        case kind =>
          Right(Shape(kind, roles, target, valueNullable = false, rowNullable = false, t.values.map(_.dataType), reads))
      }
      joined <- leftJoinable(what)(shape)
    } yield joined
  }

  /** A left join tests a key it compares with `=` for NULL, since the compiler misses changes to its right side when
    * the test reads another column. It may compare several columns: the refresh repairs the rows a change to the
    * subquery's keys moves (#392).
    */
  private def leftJoinable(what: String)(shape: Shape): Either[Finding, Shape] = {
    val keys = shape.roles.toSeq.flatten.collect { case k: KeyRole => k }
    if (shape.kind != Semi && keys.exists(_.nullSafe)) Left(refusal(what, NullSafeWhy, NullSafeFix))
    else Right(shape)
  }

  /** The roles of a correlated subquery's WHERE terms; `None` for a subquery that reads nothing outside itself. */
  private def correlation(t: Term, what: String, sql: String): Either[Finding, Option[Seq[Role]]] =
    if (outerReferences(t.sub).isEmpty) Right(None)
    else
      t.sub match {
        case Project(list, Filter(condition, inner))
            if list.forall(l => outerReferences(l).isEmpty) && outerReferences(inner).isEmpty =>
          val roles = splitConjunctivePredicates(condition).map(subqueryRole)
          roles.collectFirst { case Left(predicate) => predicate } match {
            case Some(predicate) => Left(refusal(what, nonEquality(predicate, sql), NonEqualityFix))
            case None            => Right(Some(roles.collect { case Right(role) => role }))
          }
        case _ => Left(refusal(what, ShapeWhy, ShapeFix))
      }

  private def joinShape(j: Joined, sql: String): Either[Finding, Shape] = {
    val what      = describe(j.join, sql)
    val left      = j.join.left.outputSet
    val right     = j.join.right.outputSet
    val conjuncts = j.join.condition.toSeq.flatMap(splitConjunctivePredicates)
    if (conjuncts.exists(membershipOf)) return Left(refusal(what, ShapeWhy, ShapeFix))
    val roles = conjuncts.map { c =>
      if (c.references.subsetOf(right)) Right(Local)
      else if (c.references.subsetOf(left)) Right(OuterOnly)
      else
        c match {
          case EqualTo(a, b)       => joinKey(a, b, left, right, nullSafe = false).toRight(c)
          case EqualNullSafe(a, b) => joinKey(a, b, left, right, nullSafe = true).toRight(c)
          case _                   => Left(c)
        }
    }
    roles.collectFirst { case Left(predicate) => predicate } match {
      case Some(predicate) => Left(refusal(what, nonEquality(predicate, sql), NonEqualityFix))
      case None =>
        val resolved = roles.collect { case Right(role) => role }
        val owned = AttributeSet(conjuncts.zip(resolved).flatMap {
          case (c, OuterOnly)              => c.references.toSeq
          case (c, KeyRole(outerFirst, _)) => (if (outerFirst) c.children.head else c.children(1)).references.toSeq
          case _                           => Nil
        })
        owningLeaf(j.join.left, owned, what)
          .map(target => Shape(j.kind, Some(resolved), target, valueNullable = false, rowNullable = false, Nil))
          .flatMap(leftJoinable(what))
    }
  }

  private def joinKey(
      a: Expression,
      b: Expression,
      left: AttributeSet,
      right: AttributeSet,
      nullSafe: Boolean
  ): Option[KeyRole] = {
    def side(e: Expression, of: AttributeSet) = e.references.nonEmpty && e.references.subsetOf(of)
    if (side(a, left) && side(b, right)) Some(keyRole(outerFirst = true, nullSafe, a, b))
    else if (side(b, left) && side(a, right)) Some(keyRole(outerFirst = false, nullSafe, a, b))
    else None
  }

  /** A NULL-safe equality with a side that is never NULL is an equality. */
  private def keyRole(outerFirst: Boolean, nullSafe: Boolean, a: Expression, b: Expression): KeyRole =
    KeyRole(outerFirst, nullSafe && a.nullable && b.nullable)

  /** A correlated subquery's WHERE term's role, or the term itself when it correlates other than by an equality. */
  private def subqueryRole(c: Expression): Either[Expression, Role] = {
    def outerOnly(e: Expression) = outerReferences(e).nonEmpty && e.references.isEmpty
    def localOnly(e: Expression) = outerReferences(e).isEmpty && e.references.nonEmpty
    if (outerReferences(c).isEmpty) Right(Local)
    else
      c match {
        case EqualTo(a, b) if outerOnly(a) && localOnly(b) => Right(KeyRole(outerFirst = true, nullSafe = false))
        case EqualTo(a, b) if localOnly(a) && outerOnly(b) => Right(KeyRole(outerFirst = false, nullSafe = false))
        case EqualNullSafe(a, b) if outerOnly(a) && localOnly(b) =>
          Right(keyRole(outerFirst = true, nullSafe = true, a, b))
        case EqualNullSafe(a, b) if localOnly(a) && outerOnly(b) =>
          Right(keyRole(outerFirst = false, nullSafe = true, a, b))
        case _ if c.references.isEmpty => Right(OuterOnly)
        case _                         => Left(c)
      }
  }

  /** The FROM item holding every column in `owned`, when outer joins never pad its rows with NULLs. */
  private def owningLeaf(from: LogicalPlan, owned: AttributeSet, what: String): Either[Finding, Option[Int]] = {
    val all   = leaves(from)
    val kept  = preserved(from)
    val owner = if (owned.isEmpty) kept.indexWhere(identity) else all.indexWhere(l => owned.subsetOf(l.outputSet))
    if (owner >= 0 && !kept(owner)) Left(refusal(what, s"filters ${name(all(owner))}, $PaddedWhy", PaddedFix))
    else if (owner >= 0 && all(owner).isInstanceOf[SubqueryAlias]) Right(Some(owner))
    else if (owner >= 0) Left(refusal(what, PlacementWhy, PlacementFix))
    else if (owned.subsetOf(AttributeSet(all.flatMap(_.output)))) {
      val tables = all.filter(_.outputSet.intersect(owned).nonEmpty).map(name)
      Left(refusal(what, s"compares columns of ${tables.mkString(", ")}, $SeveralWhy", SeveralFix))
    } else Left(refusal(what, OuterQueryWhy, OuterQueryFix))
  }

  private def name(plan: LogicalPlan): String = plan match {
    case alias: SubqueryAlias => alias.alias
    case other                => other.nodeName
  }

  private def provenValue(value: Expression, siblings: Seq[Expression]): Boolean =
    !value.nullable || siblings.exists {
      case IsNotNull(e) => e.semanticEquals(value)
      case _            => false
    }

  /** Whether `attribute` of `plan` is never NULL: not nullable, or filtered by IS NOT NULL before it is output. */
  private def provenRow(plan: LogicalPlan, attribute: Attribute): Boolean =
    !attribute.nullable || (plan match {
      case Project(list, child) =>
        list.find(_.exprId == attribute.exprId) match {
          case Some(a: Attribute)           => provenRow(child, a)
          case Some(Alias(a: Attribute, _)) => provenRow(child, a)
          case Some(Alias(c: Cast, _)) if c.child.isInstanceOf[Attribute] =>
            provenRow(child, c.child.asInstanceOf[Attribute])
          case _ => false
        }
      case Filter(condition, child) =>
        splitConjunctivePredicates(condition).exists {
          case IsNotNull(e) => e.semanticEquals(attribute)
          case _            => false
        } || provenRow(child, attribute)
      case alias: SubqueryAlias => provenRow(alias.child, attribute)
      case _                    => false
    })

  // ----- Text of the definition ----------------------------------------------------------------------------------

  private def texts(
      parser: ParserInterface,
      sql: String,
      analyzed: Occurrence,
      written: Occurrence,
      shape: Shape,
      order: Int,
      alias: String
  ): Option[Placed] = (analyzed, written) match {
    case (a: Term, w: Term) if a.kind == w.kind     => termTexts(parser, sql, a, w, shape, order, alias)
    case (a: Joined, w: Joined) if a.kind == w.kind => joinTexts(parser, sql, a, w, shape, order, alias)
    case _                                          => None
  }

  private def termTexts(
      parser: ParserInterface,
      sql: String,
      a: Term,
      w: Term,
      shape: Shape,
      order: Int,
      alias: String
  ): Option[Placed] = {
    val terms = splitConjunctivePredicates(w.filter.condition)
    if (w.index >= terms.size || terms.size != splitConjunctivePredicates(a.filter.condition).size) return None
    val term = terms(w.index)
    for {
      (termStart, termEnd) <- termSpan(sql, term, w)
      if sameExpression(parser, sql.substring(termStart, termEnd), term)
      (subStart, subEnd) <- parenthesized(sql, w.position)
      subText = sql.substring(subStart, subEnd).trim
      if sameQuery(parser, subText, w.sub)
      target <- placeTarget(parser, sql, a.filter.child, w.filter.child, shape.target)
      where  <- if (shape.target.isEmpty) whereKeyword(sql, termStart) else Some(-1)
      values <- traverse(w.values)(v => exprText(parser, sql, v))
      membership <- shape.roles match {
        case None =>
          val rows    = s"${alias}_rows"
          val columns = values.indices.map(i => s"${alias}_c$i")
          val from    = if (values.isEmpty) s"($subText) $rows" else s"($subText) $rows(${columns.mkString(", ")})"
          Some(membership(shape, values.zip(columns.map(c => s"$rows.$c")), Nil, Nil, from, Nil))
        case Some(roles) =>
          w.sub match {
            case Project(list, Filter(condition, inner)) =>
              val conjuncts = splitConjunctivePredicates(condition)
              if (conjuncts.size != roles.size || (values.nonEmpty && list.size != values.size)) None
              else
                for {
                  (_, _, fromText) <- relationText(parser, sql, inner)
                  items            <- traverse(list.take(values.size))(item => exprText(parser, sql, unaliased(item)))
                  parts            <- traverse(conjuncts.zip(roles))(roleText(parser, sql))
                } yield membership(
                  shape,
                  values.zip(items),
                  parts.collect { case Left(key) => key },
                  parts.collect { case Right((OuterOnly, text)) => text },
                  fromText,
                  parts.collect { case Right((Local, text)) => text }
                )
            case _ => None
          }
      }
    } yield Placed(order, alias, target, where, membership, Edit(termStart, termEnd, "TRUE"))
  }

  private def joinTexts(
      parser: ParserInterface,
      sql: String,
      a: Joined,
      w: Joined,
      shape: Shape,
      order: Int,
      alias: String
  ): Option[Placed] = {
    val conjuncts = w.join.condition.toSeq.flatMap(splitConjunctivePredicates)
    val roles     = shape.roles.getOrElse(Nil)
    if (conjuncts.size != roles.size) return None
    for {
      joinStart <- w.join.origin.startIndex
      joinEnd   <- w.join.origin.stopIndex.map(_ + 1)
      if sql.substring(joinStart, joinEnd).matches("(?is)(LEFT\\s+)?(SEMI|ANTI)\\s+JOIN\\b.*") &&
        conjuncts.forall(c => expressionSpan(c).forall(_._2 <= joinEnd))
      (_, _, right) <- relationText(parser, sql, w.join.right)
      target        <- placeTarget(parser, sql, a.join.left, w.join.left, shape.target)
      parts         <- traverse(conjuncts.zip(roles))(roleText(parser, sql))
    } yield Placed(
      order,
      alias,
      target,
      -1,
      membership(
        shape,
        Nil,
        parts.collect { case Left(key) => key },
        parts.collect { case Right((OuterOnly, text)) => text },
        right,
        parts.collect { case Right((Local, text)) => text }
      ),
      Edit(joinStart, joinEnd, "")
    )
  }

  private def membership(
      shape: Shape,
      values: Seq[(String, String)],
      keys: Seq[Key],
      outerOnly: Seq[String],
      from: String,
      local: Seq[String]
  ): Membership = {
    val compared = values.zipWithIndex.map { case ((outer, inner), i) =>
      Key(outer, inner, nullSafe = false, reads = shape.valueReads.lift(i).getOrElse(true))
    }
    shape.kind match {
      case NotIn =>
        Membership(
          NotIn,
          keys,
          outerOnly,
          from,
          local,
          compared.headOption,
          shape.valueNullable,
          shape.rowNullable,
          shape.inTypes
        )
      case kind =>
        Membership(
          kind,
          compared ++ keys,
          outerOnly,
          from,
          local,
          None,
          valueNullable = false,
          rowNullable = false,
          shape.inTypes
        )
    }
  }

  private def roleText(parser: ParserInterface, sql: String)(
      pair: (Expression, Role)
  ): Option[Either[Key, (Role, String)]] =
    pair match {
      case (c, KeyRole(outerFirst, nullSafe)) if c.children.size == 2 =>
        for {
          first  <- exprText(parser, sql, c.children.head)
          second <- exprText(parser, sql, c.children(1))
        } yield Left(if (outerFirst) Key(first, second, nullSafe) else Key(second, first, nullSafe))
      case (_, _: KeyRole) => None
      case (c, role)       => exprText(parser, sql, c).map(text => Right(role -> text))
    }

  private def unaliased(e: Expression): Expression = e match {
    case a: Alias           => a.child
    case u: UnresolvedAlias => u.child
    case other              => other
  }

  /** The FROM item a membership filters, matched by position across the analyzed and the parsed FROM clause. */
  private def placeTarget(
      parser: ParserInterface,
      sql: String,
      analyzedFrom: LogicalPlan,
      writtenFrom: LogicalPlan,
      target: Option[Int]
  ): Option[Option[Target]] = target match {
    case None => Some(None)
    case Some(index) =>
      val analyzedLeaves = leaves(analyzedFrom)
      val writtenLeaves  = leaves(writtenFrom)
      if (analyzedLeaves.size != writtenLeaves.size || index >= writtenLeaves.size) None
      else {
        val leaf = writtenLeaves(index)
        val alias = leaf match {
          case s: SubqueryAlias      => Some(s.alias)
          case r: UnresolvedRelation => r.multipartIdentifier.lastOption
          case _                     => None
        }
        for {
          name <- alias
          if analyzedLeaves(index).origin.startIndex == leaf.origin.startIndex
          column             <- analyzedLeaves(index).output.headOption
          (start, end, text) <- relationText(parser, sql, leaf)
        } yield Some(Target(start, end, text, quote(name), quote(column.name)))
      }
  }

  private def quote(name: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*")) name else "`" + name.replace("`", "``") + "`"

  private def traverse[A, B](items: Seq[A])(f: A => Option[B]): Option[Seq[B]] = {
    val mapped = items.map(f)
    if (mapped.forall(_.isDefined)) Some(mapped.map(_.get)) else None
  }

  private def spanOf(origins: Seq[(Option[Int], Option[Int])]): Option[(Int, Int)] = {
    val placed = origins.collect { case (Some(s), Some(e)) => (s, e) }
    if (placed.isEmpty) None else Some((placed.map(_._1).min, placed.map(_._2).max + 1))
  }

  private def bounds(node: TreeNode[_]): (Option[Int], Option[Int]) = (node.origin.startIndex, node.origin.stopIndex)

  private def expressionSpan(e: Expression): Option[(Int, Int)] = spanOf(e.collect { case x => bounds(x) })

  private def planSpan(plan: LogicalPlan): Option[(Int, Int)] =
    spanOf(plan.collect { case p => bounds(p) +: p.expressions.flatMap(_.collect { case x => bounds(x) }) }.flatten)

  private def exprText(parser: ParserInterface, sql: String, e: Expression): Option[String] =
    expressionSpan(e).map { case (s, t) => sql.substring(s, t) }.filter(sameExpression(parser, _, e))

  /** A FROM item or relation list as written, without the FROM keyword a comma join's span starts with. */
  private def relationText(parser: ParserInterface, sql: String, plan: LogicalPlan): Option[(Int, Int, String)] =
    planSpan(plan).flatMap { case (s, e) =>
      val keyword = "(?is)^FROM\\s+".r.findPrefixMatchOf(sql.substring(s, e)).map(_.end).getOrElse(0)
      val text    = sql.substring(s + keyword, e)
      if (sameRelation(parser, text, plan)) Some((s + keyword, e, text)) else None
    }

  /** The span of a WHERE term. IN carries the span of its own keywords; EXISTS can carry that of its context. */
  private def termSpan(sql: String, term: Expression, w: Term): Option[(Int, Int)] = term match {
    case n @ Not(_: Exists) =>
      for (s <- n.origin.startIndex; e <- n.origin.stopIndex if keywordAt(sql, s, "NOT")) yield (s, e + 1)
    case _: Exists =>
      parenthesized(sql, w.position).flatMap { case (_, close) =>
        val word = skipBack(sql, skipBack(sql, w.position) - 1)
        if (word >= 6 && keywordAt(sql, word - 6, "EXISTS")) Some((word - 6, close + 1)) else None
      }
    case _ =>
      expressionSpan(term).flatMap { case (s, e) =>
        val first = (w.values.flatMap(expressionSpan).map(_._1) :+ s).min
        if (w.values.size <= 1) Some((first, e))
        else {
          val before = skipBack(sql, first)
          if (before > 0 && sql.charAt(before - 1) == '(') Some((before - 1, e)) else None
        }
      }
  }

  /** The text between the parentheses around a subquery that starts at `start`. */
  private def parenthesized(sql: String, start: Int): Option[(Int, Int)] = {
    val open = skipBack(sql, start) - 1
    if (open < 0 || sql.charAt(open) != '(') None else closing(sql, open).map(close => (open + 1, close))
  }

  private def whereKeyword(sql: String, termStart: Int): Option[Int] = {
    val word = skipBack(sql, termStart)
    if (word >= 5 && keywordAt(sql, word - 5, "WHERE")) Some(word - 5) else None
  }

  private def skipBack(sql: String, index: Int): Int = {
    var i = index
    while (i > 0 && Character.isWhitespace(sql.charAt(i - 1))) i -= 1
    i
  }

  private def keywordAt(sql: String, index: Int, keyword: String): Boolean =
    index >= 0 && sql.regionMatches(true, index, keyword, 0, keyword.length) &&
      (index == 0 || !identifierPart(sql.charAt(index - 1))) &&
      (index + keyword.length >= sql.length || !identifierPart(sql.charAt(index + keyword.length)))

  private def identifierPart(c: Char): Boolean = Character.isLetterOrDigit(c) || c == '_'

  /** The index of the `)` closing the `(` at `open`, skipping quoted text and comments. */
  private def closing(sql: String, open: Int): Option[Int] = {
    var depth = 0
    var i     = open
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (c == '(') { depth += 1; i += 1 }
      else if (c == ')') {
        depth -= 1
        if (depth == 0) return Some(i)
        i += 1
      } else if (c == '\'' || c == '"' || c == '`') {
        i += 1
        while (i < sql.length && sql.charAt(i) != c) i += (if (sql.charAt(i) == '\\' && c != '`') 2 else 1)
        i += 1
      } else if (sql.startsWith("--", i)) {
        val end = sql.indexOf('\n', i)
        i = if (end < 0) sql.length else end + 1
      } else if (sql.startsWith("/*", i)) {
        var level = 1
        i += 2
        while (i < sql.length && level > 0) {
          if (sql.startsWith("/*", i)) { level += 1; i += 2 }
          else if (sql.startsWith("*/", i)) { level -= 1; i += 2 }
          else i += 1
        }
      } else i += 1
    }
    None
  }

  private def normalized(node: TreeNode[_]): String = node.treeString.replaceAll("#\\d+", "")

  private def sameExpression(parser: ParserInterface, text: String, e: Expression): Boolean =
    Try(normalized(parser.parseExpression(text)) == normalized(e)).getOrElse(false)

  private def sameQuery(parser: ParserInterface, text: String, plan: LogicalPlan): Boolean =
    Try(normalized(parser.parsePlan(text)) == normalized(plan)).getOrElse(false)

  private def sameRelation(parser: ParserInterface, text: String, plan: LogicalPlan): Boolean =
    Try(parser.parsePlan(s"SELECT * FROM $text") match {
      case Project(_, child) => normalized(child) == normalized(plan)
      case _                 => false
    }).getOrElse(false)

  // ----- Rendering -----------------------------------------------------------------------------------------------

  private def freshPrefix(sql: String): String = {
    val lower = sql.toLowerCase(Locale.ROOT)
    Iterator.from(0).map(n => if (n == 0) "semi_join" else s"semi_join$n").find(p => !lower.contains(p + "_")).get
  }

  private def column(alias: String, i: Int): String = s"${alias}_k$i"

  /** One comparison a join makes: the subquery's expression, the outer one and whether that reads a column. */
  private final case class Compared(inner: String, outer: String, nullSafe: Boolean, reads: Boolean)

  /** The joins that replace one membership and the filters it needs on the joined rows. `anchor` is a column of the
    * table a membership filters, or `None` without FROM; `grouped` says the query deduplicates or groups its rows.
    */
  private def render(
      alias: String,
      m: Membership,
      anchor: Option[String],
      grouped: Boolean
  ): (Seq[String], Seq[String]) = {
    val outerOnly = m.outerOnly.map(p => s"($p)")
    def filtered(where: Seq[String]) =
      if (where.isEmpty) "" else where.map(p => s"($p)").mkString(" WHERE ", " AND ", "")
    def compared(keys: Seq[Key]): Seq[Compared] = keys.map(k => Compared(k.inner, k.outer, k.nullSafe, k.reads))
    // Every join compares an expression of the table it filters, which bounds it in a scoped refresh, and a left join
    // tests that comparison's column for NULL: the compiler misses right-side changes when the test reads another one.
    def join(a: String, kind: String, keys: Seq[Compared], where: Seq[String]): (String, String) = {
      val joined = anchor match {
        case _ if keys.exists(_.reads) => keys
        case Some(c) => keys :+ Compared("TRUE", s"(($c) IS NULL OR ($c) IS NOT NULL)", nullSafe = false, reads = true)
        case None if keys.isEmpty => Seq(Compared("1", "1", nullSafe = false, reads = true))
        case None                 => keys
      }
      val select = joined.indices.map(i => s"${joined(i).inner} AS ${column(a, i)}")
      val on = joined.indices.map { i =>
        val c = joined(i)
        if (c.nullSafe) s"(${c.outer}) IS NOT DISTINCT FROM $a.${column(a, i)}"
        else s"(${c.outer}) = $a.${column(a, i)}"
      } ++ outerOnly
      val rows = s"(SELECT DISTINCT ${select.mkString(", ")} FROM ${m.from}${filtered(where)}) $a"
      (s"$kind $rows ON ${on.mkString(" AND ")}", s"$a.${column(a, math.max(0, joined.indexWhere(_.reads)))} IS NULL")
    }
    m.kind match {
      case Semi =>
        (Seq(join(alias, "JOIN", compared(m.keys), m.local)._1), Nil)
      case Anti =>
        val (anti, filter) = join(alias, "LEFT JOIN", compared(m.keys), m.local)
        (Seq(anti), Seq(filter))
      case NotIn =>
        val value = m.value.get
        val keys  = compared(m.keys)
        val matched =
          join(alias, "LEFT JOIN", Compared(value.inner, value.outer, nullSafe = false, value.reads) +: keys, m.local)
        if (grouped) {
          // Rows recomputed by group keep the NULL rules as two more left joins, while the compiler recomputes a count
          // joined to deduplicated rows in full.
          val any = Compared("TRUE", s"(${value.outer}) IS NULL", nullSafe = false, value.reads)
          val nulls =
            if (m.rowNullable) Seq(join(s"${alias}_null", "LEFT JOIN", keys, m.local :+ s"${value.inner} IS NULL"))
            else Nil
          val outer = if (m.valueNullable) Seq(join(s"${alias}_any", "LEFT JOIN", any +: keys, m.local)) else Nil
          val all   = matched +: (nulls ++ outer)
          (all.map(_._1), all.map(_._2))
        } else {
          // Rows maintained one by one read the NULL rules from a count of the subquery's rows and values: the compiler
          // misses changes to all but one left join of such a query.
          val counts = s"${alias}_count"
          val count =
            if (!m.rowNullable && !m.valueNullable) Nil
            else
              Seq(
                s"CROSS JOIN (SELECT COUNT(*) AS ${counts}_rows, COUNT(${value.inner}) AS ${counts}_values FROM ${m.from}" +
                  filtered(m.local) + s") $counts"
              )
          val filters = Seq(matched._2) ++
            (if (m.rowNullable) Seq(s"$counts.${counts}_rows = $counts.${counts}_values") else Nil) ++
            (if (m.valueNullable) Seq(s"(${value.outer}) IS NOT NULL OR $counts.${counts}_rows = 0") else Nil)
          (matched._1 +: count, filters)
        }
    }
  }

  // ----- Verification ------------------------------------------------------------------------------------------------

  /** Every join key compares the distinct side's own values, cast at most without merging two of them, and an IN key
    * compares them as the type the IN compared them as.
    */
  private def exactKeys(analyzed: LogicalPlan, placed: Seq[Placed]): Boolean = {
    val joins = nodes(analyzed).collect { case j @ Join(_, s: SubqueryAlias, _, _, _) => s.alias -> j }.toMap
    placed.forall { p =>
      joins.get(p.alias).forall { j =>
        val distinct  = j.right.outputSet
        val conjuncts = j.condition.toSeq.flatMap(splitConjunctivePredicates)
        conjuncts.forall {
          case EqualTo(_, side)       => distinctSide(side, distinct)
          case EqualNullSafe(_, side) => distinctSide(side, distinct)
          case _                      => true
        }
      } && joins.get(p.alias).forall { j =>
        p.membership.inTypes.indices.forall { i =>
          j.condition.toSeq.flatMap(splitConjunctivePredicates).exists {
            case EqualTo(outer, side) =>
              side.references.exists(_.name == column(p.alias, i)) && outer.dataType == p.membership.inTypes(i)
            case _ => false
          }
        }
      }
    }
  }

  private def distinctSide(e: Expression, output: AttributeSet): Boolean = e match {
    case _: Attribute => true
    case c: Cast =>
      c.child match {
        case a: Attribute if output.contains(a) => injective(a.dataType, c.dataType)
        case _                                  => !c.references.exists(output.contains)
      }
    case other => !other.references.exists(output.contains)
  }

  private def injective(from: DataType, to: DataType): Boolean = {
    def width(t: DataType): Int = t match {
      case ByteType    => 3
      case ShortType   => 5
      case IntegerType => 10
      case LongType    => 19
      case _           => 0
    }
    (from, to) match {
      case (a, b) if width(a) > 0 && width(b) > 0 => width(a) <= width(b)
      case (a, d: DecimalType) if width(a) > 0    => d.precision - d.scale >= width(a)
      case (a: DecimalType, b: DecimalType) => b.scale >= a.scale && b.precision - b.scale >= a.precision - a.scale
      case (a, DoubleType) if width(a) > 0  => width(a) <= 10
      case (FloatType, DoubleType)          => true
      case (DateType, TimestampType)        => true
      case (a, b)                           => a == b
    }
  }

  private def applied(sql: String, edits: Seq[Edit]): Option[String] = {
    val ordered = edits.distinct.sortBy(e => (-e.start, -e.end))
    if (ordered.zip(ordered.drop(1)).exists { case (later, earlier) => overlaps(later, earlier) }) None
    else {
      val builder = new StringBuilder(sql)
      ordered.foreach(e => builder.replace(e.start, e.end, e.text))
      Some(builder.toString)
    }
  }

  private def overlaps(a: Edit, b: Edit): Boolean = a.start < b.end && b.start < a.end

  // ----- Refusals ----------------------------------------------------------------------------------------------------

  private def describeTerm(t: Term, sql: String): String =
    parenthesized(sql, t.position).fold("A subquery") { case (s, e) =>
      val keyword = t.kind match {
        case Semi if t.values.nonEmpty => "IN"
        case Semi                      => "EXISTS"
        case Anti                      => "NOT EXISTS"
        case NotIn                     => "NOT IN"
      }
      clip(s"$keyword (${sql.substring(s, e).trim})")
    }

  private def describe(node: TreeNode[_], sql: String): String =
    (for (s <- node.origin.startIndex; e <- node.origin.stopIndex if e < sql.length) yield sql.substring(s, e + 1))
      .fold("A subquery")(clip)

  private def nonEquality(predicate: Expression, sql: String): String =
    s"correlates its subquery through ${describe(predicate, sql)}, which is not an equality"

  private def clip(text: String): String = {
    val flat = text.replaceAll("\\s+", " ").trim
    if (flat.length <= 120) flat else flat.take(117) + "..."
  }

  private def refusal(what: String, why: String, fix: String): Finding =
    Finding(
      Incrementalization.OperatorCode,
      s"$what $why, so every refresh would recompute the whole view. $fix, or use REFRESH POLICY AUTO or FULL."
    )

  private val CombinedWhy = "is combined with other conditions through OR, NOT or CASE"
  private val CombinedFix = "Use it as a condition of its own, joined to the others with AND"
  private val HavingWhy   = "filters groups in HAVING"
  private val HavingFix =
    "Move it to WHERE when it reads only grouped columns, or filter in the query that reads the view"
  private val ShapeWhy = "correlates a subquery that aggregates, deduplicates, limits or nests another subquery"
  private val ShapeFix =
    "Correlate a plain SELECT ... FROM ... WHERE subquery, or keep the aggregate in a view of its own"
  private val NonEqualityFix =
    "Correlate it only through equalities between a column of each side, and filter the subquery's rows inside it"
  private val NullableWhy =
    "compares several columns that can be NULL, so its result depends on each combination of NULLs " +
      s"(${Incrementalization.NullableNotInIssue})"
  private val NullableFix =
    "Filter NULLs out on both sides with IS NOT NULL, or use NOT EXISTS with equalities if rows with NULLs should stay"
  private val CorrelatedNullableWhy =
    "compares values that can be NULL with a correlated subquery, so each correlation's NULLs decide its result"
  private val AntiJoinsWhy =
    "keeps rows through more than one anti-join or NOT IN, which the compiler can't maintain together here " +
      s"(${Incrementalization.LeftJoinIssue})"
  private val AntiJoinsFix = "Keep one of them in this view and apply the others in a view that reads it"
  private val CastFix      = "Cast the value and the subquery's column to one type explicitly"
  private val NullSafeWhy  = "matches NULL to NULL with <=> between columns that can both be NULL"
  private val NullSafeFix  = "Filter NULLs out with IS NOT NULL and compare with =, or deduplicate in a view of its own"
  private val PaddedWhy    = "which an outer join pads with NULLs"
  private val PaddedFix =
    "Read that table through an inner join, or write the condition as a join to the subquery's keys"
  private val SeveralWhy    = "while it can filter only one table"
  private val SeveralFix    = "Compare columns of one table, and join the others after it"
  private val PlacementWhy  = "filters rows that don't come from one table or subquery of its FROM clause"
  private val PlacementFix  = "Filter a table or a subquery of the FROM clause"
  private val OuterQueryWhy = "reads a column of a query that encloses its own"
  private val OuterQueryFix = "Correlate it only with its own query"
}
