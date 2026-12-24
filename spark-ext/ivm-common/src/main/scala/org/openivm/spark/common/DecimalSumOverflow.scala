package org.openivm.spark.common

import java.util.Locale
import java.util.regex.{Matcher, Pattern}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Add, Expression}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{
  Assignment,
  InsertAction,
  LogicalPlan,
  MergeIntoTable,
  SubqueryAlias,
  UnresolvedWith,
  UpdateAction,
  UpdateTable
}
import org.apache.spark.sql.types.{DecimalType, StructType}

import scala.util.Try
import scala.util.control.NoStackTrace

/** INCREMENTAL STRICT refused a refresh: a DECIMAL sum of the view overflowed its type, or an earlier overflow left
  * the stored sum unknown, and only a recompute stores what the view's query returns. The view keeps its rows.
  */
final class DecimalSumOverflowException(val view: String, message: String, cause: Throwable)
    extends ArithmeticException(message) {
  initCause(cause)
}

/** Keeps the DECIMAL sums of an incremental refresh exact past their type's range.
  *
  * A refresh maintains a DECIMAL SUM, and the sum behind a DECIMAL AVG, by adding each batch's signed sum to the
  * stored one. With `spark.sql.ansi.enabled=false` a DECIMAL addition or SUM that overflows returns NULL, and the
  * program reads that NULL as no change: `COALESCE(s, 0) + ...` restarts the sum from the next batch, and
  * `COALESCE(v.s + d.s, v.s, d.s)` keeps the old one. The view's query returns NULL while the sum is out of range
  * and the exact sum once it is back, so the view diverged from it silently. Every such sum has a column that counts
  * its non-NULL inputs, and a NULL sum with a non-zero count is one an overflow lost.
  *
  * [[guard]] makes each write of a sum fail with [[Marker]] when a batch's signed sum overflows, when the new sum
  * overflows or does not fit its column, or when the stored sum is one an overflow lost. The program writes nothing,
  * and the refresh recomputes the view from its query or, under INCREMENTAL STRICT, refuses with
  * [[DecimalSumOverflowException]]. With ANSI on, Spark fails the overflowing addition itself, as it fails the query.
  */
private[spark] object DecimalSumOverflow {

  /** Names the error a guarded write raises. */
  val Marker = "OPENIVM_DECIMAL_SUM_OVERFLOW"

  /** A DECIMAL sum a program maintains, and the column counting its non-NULL inputs when the table has one. */
  final case class Sum(column: String, count: Option[String], dataType: DecimalType)

  final case class Guarded(statements: Seq[String], sums: Seq[Sum])

  /** Ends a refresh whose program raised [[Marker]] before it wrote the view, so the refresh recomputes it. */
  final class Recompute(cause: Throwable) extends RuntimeException(cause) with NoStackTrace

  private val NonNullCount = "^openivm_nonnull_sum_count_\\w+$".r
  private val SignedSum    = "(?i)(?<![\\w.$`])sum\\s*\\(\\s*openivm_multiplicity\\s*\\*"
  // Spark quotes the failing SQL in its own errors, so the marker inside a guard's string literal does not count.
  private val Raised = s"(?<!')$Marker".r

  /** Whether `error`, or an error it wraps, is one a guarded write raised. */
  def raised(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(32)
      .exists(e => Option(e.getMessage).exists(Raised.findFirstIn(_).isDefined))

  def refusal(view: String, cause: Throwable): DecimalSumOverflowException =
    new DecimalSumOverflowException(
      view,
      s"INCREMENTAL STRICT refuses to refresh $view: a DECIMAL sum it maintains overflowed its type, or an earlier " +
        "overflow left the stored sum unknown, and only a recompute stores what its query returns (NULL while the " +
        "sum is out of range and spark.sql.ansi.enabled is false). The view keeps its rows. Run ALTER MATERIALIZED " +
        s"VIEW $view SET REFRESH POLICY AUTO, or recompute it with ALTER MATERIALIZED VIEW $view SET REFRESH POLICY " +
        "FULL, then SET REFRESH POLICY INCREMENTAL STRICT",
      cause
    )

  /** Guard every write of a DECIMAL sum of a view's table in its refresh program.
    *
    * A sum is a DECIMAL column of `schema` whose batch the program adds up as `sum(openivm_multiplicity * column)`.
    * Each such aggregate fails when a row's signed value overflowed or a row holds a NULL sum of non-NULL inputs, or
    * when the aggregate overflows. Each UPDATE of the column that adds to it fails when the stored sum is one an
    * overflow lost, when the addition overflows, or when the result does not fit the column; each INSERT of it, when
    * the value does not fit. A write that sets the column without adding to it, such as a floating-point repair's,
    * stays as written, and so does a statement the parser rejects. Returns None when the program maintains no DECIMAL
    * sum.
    *
    * @param statements the refresh program, in execution order
    * @param target     the table the program maintains
    * @param location   the path of `target`, which a statement can write as `delta.<path>`
    * @param schema     the columns of `target`
    */
  def guard(
      parser: ParserInterface,
      statements: Seq[String],
      target: TableIdentifier,
      location: String,
      schema: => StructType
  ): Option[Guarded] = {
    if (!statements.exists(s => SignedSum.r.findFirstIn(s).isDefined)) return None
    val fields                  = schema.fields.toSeq
    val columns                 = fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.name).toMap
    def path(p: String): String = p.stripSuffix("/").stripPrefix("file:")
    def isTarget(plan: LogicalPlan): Boolean = relation(plan).exists {
      case Seq(format, at) if format.equalsIgnoreCase("delta") && path(at) == path(location) => true
      case parts =>
        parts.lastOption.exists(_.equalsIgnoreCase(target.table)) &&
        (parts.size == 1 || target.database.forall(_.equalsIgnoreCase(parts.init.last)))
    }
    // Each write to the target: its text without a trailing semicolon, and its assignments.
    val writes = statements.map { statement =>
      val sql = statement.trim.stripSuffix(";").trim
      if (SparkRefreshRewriter.stripExecutionMarker(statement) != statement.trim) None
      else Try(parser.parsePlan(sql)).toOption.flatMap(assignments(_, isTarget)).map(sql -> _)
    }

    val sums = fields.flatMap { field =>
      (field.dataType, field.name) match {
        case (t: DecimalType, column) if statements.exists(s => signedSum(column).matcher(s).find()) =>
          val lower = column.toLowerCase(Locale.ROOT)
          val hidden =
            if (lower.startsWith("openivm_sum_")) columns.get(s"openivm_count_${lower.stripPrefix("openivm_sum_")}")
            else None
          // A SUM's NULL when it has no non-NULL input reads the column that counts them.
          val count = hidden.orElse {
            writes.flatten
              .flatMap(_._2)
              .filter(w => name(w.assignment).exists(_.equalsIgnoreCase(column)))
              .flatMap(_.assignment.value.collect {
                case u: UnresolvedAttribute
                    if NonNullCount.findFirstIn(u.nameParts.last.toLowerCase(Locale.ROOT)).isDefined =>
                  u.nameParts.last.toLowerCase(Locale.ROOT)
              })
              .flatMap(columns.get)
              .headOption
          }
          Some(Sum(column, count, t))
        case _ => None
      }
    }
    if (sums.isEmpty) return None
    val byColumn = sums.map(s => s.column.toLowerCase(Locale.ROOT) -> s).toMap

    val guarded = statements.zip(writes).map {
      case (statement, Some((sql, assigned))) =>
        val spliced = assigned
          .flatMap(w => name(w.assignment).flatMap(c => byColumn.get(c.toLowerCase(Locale.ROOT))).map(w -> _))
          .map { case (w, sum) => replacement(sql, w, sum).getOrElse(return None) }
          .flatten
          .sortBy(-_._1)
          .foldLeft(sql) { case (text, (from, until, value)) =>
            text.substring(0, from) + value + text.substring(until)
          }
        val text = checked(spliced, sums)
        if (text == sql) statement else if (Try(parser.parsePlan(text)).isSuccess) text else return None
      case (statement, None) =>
        val text = checked(statement, sums)
        if (text == statement) statement
        else if (Try(parser.parsePlan(text.trim.stripSuffix(";").trim)).isSuccess) text
        else return None
    }
    Some(Guarded(guarded, sums))
  }

  /** An assignment of a write to the target, the qualifier of the target's stored columns, and whether it updates. */
  private final case class Write(assignment: Assignment, qualifier: Option[String], update: Boolean)

  private def assignments(plan: LogicalPlan, isTarget: LogicalPlan => Boolean): Option[Seq[Write]] = plan match {
    case u: UpdateTable if isTarget(u.table) =>
      Some(u.assignments.map(Write(_, alias(u.table), update = true)))
    case w: UnresolvedWith => assignments(w.child, isTarget)
    case m: MergeIntoTable if isTarget(m.targetTable) =>
      val stored = alias(m.targetTable)
      Some(
        m.matchedActions.flatMap {
          case u: UpdateAction => u.assignments.map(Write(_, stored, update = true))
          case _               => Nil
        } ++ m.notMatchedActions.flatMap {
          case i: InsertAction => i.assignments.map(Write(_, None, update = false))
          case _               => Nil
        }
      )
    case _ => None
  }

  /** The span of an assignment's value and the guarded value, None when it needs no guard. Fails the whole guard
    * (an outer None) when it cannot locate the value's text.
    */
  private def replacement(sql: String, write: Write, sum: Sum): Option[Option[(Int, Int, String)]] = {
    val value  = write.assignment.value
    val column = sum.column
    def mentions(e: Expression): Boolean = e.exists {
      case u: UnresolvedAttribute => u.nameParts.last.equalsIgnoreCase(column)
      case _                      => false
    }
    val additions = value.collect { case a: Add if mentions(a.left) || mentions(a.right) => a }
    if (write.update && additions.isEmpty) return Some(None)
    def text(e: Expression): Option[String] = span(sql, e).map { case (from, until) => sql.substring(from, until) }
    val (from, until)                       = span(sql, value).getOrElse(return None)
    val current                             = sql.substring(from, until)
    // The addition can widen past the column's integer digits without overflowing, and the cast to the column's type
    // then does, inside the program's own COALESCE, which falls back to the stored sum.
    val overflowed = additions.map { a =>
      val (left, right) = (for (l <- text(a.left); r <- text(a.right)) yield (l, r)).getOrElse(return None)
      val added         = s"(($left) + ($right))"
      s"(($left) IS NOT NULL AND ($right) IS NOT NULL AND ($added IS NULL OR CAST($added AS ${sum.dataType.sql}) IS NULL))"
    }
    def stored(c: String): String = write.qualifier.fold(quote(c))(q => s"${quote(q)}.${quote(c)}")
    val lost =
      if (write.update) sum.count.map(count => s"(${stored(column)} IS NULL AND COALESCE(${stored(count)}, 0) <> 0)")
      else None
    // A cast, not a bound comparison or try_cast: Spark can widen the new sum past the column's integer digits, where
    // comparing through a common type overflows, and TRY evaluation would also swallow the error ANSI raises inside
    // the value. Without ANSI the cast is NULL when the value does not fit; with ANSI it fails, as the write would.
    val misfit = s"(($current) IS NOT NULL AND CAST(($current) AS ${sum.dataType.sql}) IS NULL)"
    val failed = (lost.toSeq ++ overflowed :+ misfit).mkString(" OR ")
    Some(Some((from, until, s"CASE WHEN $failed THEN raise_error(${message(column)}) ELSE ($current) END")))
  }

  /** `sql` with each batch sum of a DECIMAL sum checked for an overflow. */
  private def checked(sql: String, sums: Seq[Sum]): String =
    sums.foldLeft(sql) { (text, sum) =>
      val x      = quote(sum.column)
      val signed = s"(openivm_multiplicity * $x)"
      val total  = s"sum(openivm_multiplicity * $x)"
      val lost =
        sum.count.fold(s"count_if($signed IS NULL AND $x IS NOT NULL) > 0 OR ($total IS NULL AND count($x) > 0)") {
          count =>
            val c = quote(count)
            s"count_if($signed IS NULL AND COALESCE($c, 0) <> 0) > 0 OR " +
              s"($total IS NULL AND count_if(COALESCE($c, 0) <> 0) > 0)"
        }
      val checkedSum = s"(CASE WHEN $lost THEN raise_error(${message(sum.column)}) ELSE $total END)"
      signedSum(sum.column).matcher(text).replaceAll(Matcher.quoteReplacement(checkedSum))
    }

  private def signedSum(column: String): Pattern =
    Pattern.compile(
      s"$SignedSum\\s*(?:${Pattern.quote(quote(column))}|${Pattern.quote(column)})\\s*\\)",
      Pattern.CASE_INSENSITIVE
    )

  private def message(column: String): String =
    s"'$Marker: the DECIMAL sum ${column.replaceAll("[^A-Za-z0-9_]", "_")} overflowed its type'"

  private def name(assignment: Assignment): Option[String] = assignment.key match {
    case u: UnresolvedAttribute => u.nameParts.lastOption
    case _                      => None
  }

  private def alias(plan: LogicalPlan): Option[String] = plan match {
    case s: SubqueryAlias => Some(s.alias)
    case _                => None
  }

  private def relation(plan: LogicalPlan): Option[Seq[String]] = plan match {
    case SubqueryAlias(_, r: UnresolvedRelation) => Some(r.multipartIdentifier)
    case r: UnresolvedRelation                   => Some(r.multipartIdentifier)
    case _                                       => None
  }

  /** The text an expression parsed from, widened to the backquotes the parser strips from an identifier. */
  private def span(sql: String, e: Expression): Option[(Int, Int)] =
    for {
      start <- e.origin.startIndex
      stop  <- e.origin.stopIndex
      if start >= 0 && start <= stop && stop < sql.length
    } yield {
      val from  = if (start > 0 && sql.charAt(start - 1) == '`') start - 1 else start
      val until = if (stop + 1 < sql.length && sql.charAt(stop + 1) == '`') stop + 2 else stop + 1
      from -> until
    }

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
