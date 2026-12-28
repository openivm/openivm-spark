package org.openivm.spark.common

import java.util.Locale
import java.util.regex.{Matcher, Pattern}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Cast, Expression, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{
  Assignment,
  InsertAction,
  LogicalPlan,
  MergeIntoTable,
  Project,
  SubqueryAlias,
  UnresolvedWith,
  UpdateAction,
  UpdateTable
}
import org.apache.spark.sql.types.{DecimalType, IntegerType, LongType, StructType}

import scala.util.Try
import scala.util.control.NoStackTrace

/** INCREMENTAL STRICT refused a refresh: a DECIMAL sum of the view overflowed its type, or an earlier overflow left
  * the stored sum unknown, and only a recompute stores what the view's query returns. The view keeps its rows.
  */
final class DecimalSumOverflowException(val view: String, message: String, cause: Throwable)
    extends ArithmeticException(message) {
  initCause(cause)
}

/** Keeps the DECIMAL sums of an incremental refresh exact: at their full scale, and past their type's range.
  *
  * A refresh maintains a DECIMAL SUM, and the sum behind a DECIMAL AVG, by adding each batch's signed sum to the
  * stored one. Under `spark.sql.decimalOperations.allowPrecisionLoss=true`, Spark's default, a DECIMAL product or sum
  * whose exact result would need more than 38 digits keeps its integer digits and rounds its fraction, to as few as
  * 6 digits, even when the value itself fits: `openivm_multiplicity * s` over DECIMAL(38,18) is DECIMAL(38,7), and
  * DECIMAL(38,18) plus that is DECIMAL(38,6). So a sum with more than 6 fractional digits lost digits at every refresh,
  * where the query's own SUM is exact. [[guard]] negates a value whose multiplicity is -1 instead of multiplying it,
  * and computes a larger multiplicity's product and every addition to the sum in types narrow enough that Spark keeps
  * the scale.
  *
  * With `spark.sql.ansi.enabled=false` a DECIMAL addition or SUM that overflows returns NULL, and the program reads
  * that NULL as no change: `COALESCE(s, 0) + ...` restarts the sum from the next batch, and
  * `COALESCE(v.s + d.s, v.s, d.s)` keeps the old one. The view's query returns NULL while the sum is out of range
  * and the exact sum once it is back, so the view diverged from it silently. Every such sum has a column that counts
  * its non-NULL inputs, and a NULL sum with a non-zero count is one an overflow lost.
  *
  * [[guard]] makes each write of a sum fail with [[Marker]] when a batch's signed sum overflows, when the new sum
  * overflows or does not fit its column, or when the stored sum is one an overflow lost. An exact batch or addition
  * that cannot keep every digit counts as an overflow. The program writes nothing, and the refresh
  * recomputes the view from its query or, under INCREMENTAL STRICT, refuses with [[DecimalSumOverflowException]].
  * With ANSI on, Spark fails the overflowing addition itself, as it fails the query.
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
      s"INCREMENTAL STRICT refuses to refresh $view: a DECIMAL sum it maintains overflowed its type or could not be " +
        "added without rounding its scale, or an earlier overflow left the stored sum unknown, and only a recompute " +
        "stores what its query returns (NULL while the sum is out of range and spark.sql.ansi.enabled is false). The " +
        s"view keeps its rows. Run ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO, or recompute it with ALTER " +
        s"MATERIALIZED VIEW $view SET REFRESH POLICY FULL, then SET REFRESH POLICY INCREMENTAL STRICT",
      cause
    )

  /** Guard every write of a DECIMAL sum of a view's table in its refresh program.
    *
    * A sum is a DECIMAL column of `schema` whose batch the program adds up as `sum(openivm_multiplicity * column)`,
    * other than an AVG's column beside the `openivm_sum_*` it divides.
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
        // An AVG's own column, beside the `openivm_sum_*` it divides, is derived from that sum, never added to.
        case (t: DecimalType, column)
            if statements.exists(s => signedSum(column).matcher(s).find()) &&
              !columns.contains(s"openivm_sum_${column.toLowerCase(Locale.ROOT)}") =>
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
          .map { w =>
            val sum =
              if (w.derived) None else name(w.assignment).flatMap(c => byColumn.get(c.toLowerCase(Locale.ROOT)))
            replacement(sql, w, sum, sums).getOrElse(return None)
          }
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

  /** An assignment of a write to the target, the qualifier of the target's stored columns, whether it updates, and
    * whether it is a column the write's source derives rather than a stored one.
    */
  private final case class Write(
      assignment: Assignment,
      qualifier: Option[String],
      update: Boolean,
      derived: Boolean = false
  )

  private def assignments(plan: LogicalPlan, isTarget: LogicalPlan => Boolean): Option[Seq[Write]] = plan match {
    case u: UpdateTable if isTarget(u.table) =>
      Some(u.assignments.map(Write(_, alias(u.table), update = true)))
    case w: UnresolvedWith => assignments(w.child, isTarget)
    case m: MergeIntoTable if isTarget(m.targetTable) =>
      val stored = alias(m.targetTable)
      // A source can derive a column from the stored and the changed sums, such as a product or quotient of them.
      val derived = m.sourceTable.collect { case p: Project =>
        p.projectList.collect { case a: Alias =>
          Write(Assignment(UnresolvedAttribute(Seq(a.name)), a.child), None, update = false, derived = true)
        }
      }.flatten
      Some(
        m.matchedActions.flatMap {
          case u: UpdateAction => u.assignments.map(Write(_, stored, update = true))
          case _               => Nil
        } ++ m.notMatchedActions.flatMap {
          case i: InsertAction => i.assignments.map(Write(_, None, update = false))
          case _               => Nil
        } ++ derived
      )
    case _ => None
  }

  /** The span of an assignment's value and its rewritten value, None when it stays as written. Fails the whole guard
    * (an outer None) when it cannot locate the text of the value or of an addition in it.
    *
    * Each addition of a batch to a sum Spark would round becomes exact at the sum's scale, in any assignment and in
    * any column a MERGE's source derives, and fails the write when it cannot be. Arithmetic between values stays as
    * written, and reads each such sum at the sum's own type, as the query reads SUM. An assignment of `sum` that adds
    * to it, and an insert of it, also fail on an overflow.
    */
  private def replacement(
      sql: String,
      write: Write,
      sum: Option[Sum],
      sums: Seq[Sum]
  ): Option[Option[(Int, Int, String)]] = {
    val value = write.assignment.value
    def mentions(e: Expression, column: String): Boolean = e.exists {
      case u: UnresolvedAttribute => u.nameParts.last.equalsIgnoreCase(column)
      case _                      => false
    }
    // An addition to a sum adds a batch to the stored value: `v.s + d.s` in a MERGE, `COALESCE(s, 0) + (SELECT ...)`
    // in the scalar program. Arithmetic between values, such as a definition's SUM(a) + SUM(b), stays Spark's own,
    // which rounds each step of it.
    def added(a: Add): Option[Sum] = (read(a.left), read(a.right)) match {
      case (Some(Stored(stored, column)), Some(Stored(changed, other)))
          if stored != changed && column.equalsIgnoreCase(other) =>
        sums.find(_.column.equalsIgnoreCase(column))
      case (Some(Stored(_, column)), Some(Batch)) => sums.find(_.column.equalsIgnoreCase(column))
      case (Some(Batch), Some(Stored(_, column))) => sums.find(_.column.equalsIgnoreCase(column))
      case _                                      => None
    }
    // A batch sum is DECIMAL(38, s). A column derived from sums reads each narrower one at the sum's own type, as the
    // query reads SUM: beside a batch sum, such a sum rounds SUM(e) - SUM(f) where the query does not.
    def retyped(u: UnresolvedAttribute): Option[Sum] =
      if (sum.nonEmpty) None
      else
        sums.find(s =>
          lossy(s) && s.dataType.precision < DecimalType.MAX_PRECISION && s.column.equalsIgnoreCase(u.nameParts.last)
        )
    def exact(e: Expression): Boolean = e.exists {
      case a: Add                 => added(a).exists(lossy)
      case u: UnresolvedAttribute => retyped(u).nonEmpty
      case _                      => false
    }
    // The text of `e` with each addition to a sum Spark would round, at any depth, computed exactly, and each sum a
    // derived column reads at its own type.
    def render(e: Expression): Option[String] = span(sql, e).flatMap { case (from, until) =>
      e match {
        case a: Add if added(a).exists(lossy) =>
          val into = added(a).get
          for (l <- operand(a.left, into); r <- operand(a.right, into)) yield exactAdd(l, r, into)
        case u: UnresolvedAttribute if retyped(u).nonEmpty =>
          Some(s"CAST(${sql.substring(from, until)} AS ${retyped(u).get.dataType.sql})")
        case _ =>
          val parts = e.children.filter(exact).map(child => span(sql, child).map(child -> _))
          if (parts.contains(None)) None
          else
            parts.flatten.sortBy(-_._2._1).foldLeft(Option(sql.substring(from, until))) {
              case (text, (child, (start, end))) =>
                for (t <- text; c <- render(child)) yield t.substring(0, start - from) + c + t.substring(end - from)
            }
      }
    }
    // Spark 4 widens COALESCE(x, 0) to keep the INT's 10 integer digits, which rounds a sum of more than 28
    // fractional digits before the exact addition reads it, so that zero takes the sum's type.
    def operand(e: Expression, into: Sum): Option[String] = render(e).map { text =>
      e match {
        case f: UnresolvedFunction if isCoalesce(f) && f.arguments.lastOption.exists(isZero) =>
          ZeroFallback.replaceFirstIn(text, Matcher.quoteReplacement(s", CAST(0 AS ${into.dataType.sql}))"))
        case _ => text
      }
    }
    val (from, until) = span(sql, value).getOrElse(return None)
    val current       = render(value).getOrElse(return None)
    val own = sum.toSeq.flatMap { s =>
      value.collect { case a: Add if mentions(a.left, s.column) || mentions(a.right, s.column) => a }
    }
    sum match {
      case Some(s) if !write.update || own.nonEmpty =>
        def stored(c: String): String = write.qualifier.fold(quote(c))(q => s"${quote(q)}.${quote(c)}")
        val lost =
          if (write.update)
            s.count.map(count => s"(${stored(s.column)} IS NULL AND COALESCE(${stored(count)}, 0) <> 0)")
          else None
        val raise = s"raise_error(${message(s)})"
        if (lossy(s)) {
          // Each exact addition fails on its own, and returns the column's type or DECIMAL(38, s), which is the type
          // of a column of 38 digits. A narrower column can be set to a batch's sum alone, which may not fit it: the
          // cast is NULL then without ANSI, and with ANSI it fails, as the write would.
          val written =
            if (s.dataType.precision == 38) s"CAST(($current) AS ${s.dataType.sql})"
            else
              s"COALESCE(CAST(($current) AS ${s.dataType.sql}), CASE WHEN ($current) IS NULL THEN NULL ELSE $raise END)"
          Some(Some((from, until, lost.fold(written)(l => s"CASE WHEN $l THEN $raise ELSE $written END"))))
        } else {
          // The addition can widen past the column's integer digits without overflowing, and the cast to the
          // column's type then does, inside the program's own COALESCE, which falls back to the stored sum.
          val overflowed = own.map { a =>
            val (left, right) = (for (l <- render(a.left); r <- render(a.right)) yield (l, r)).getOrElse(return None)
            val total         = s"(($left) + ($right))"
            s"(($left) IS NOT NULL AND ($right) IS NOT NULL AND ($total IS NULL OR " +
              s"CAST($total AS ${s.dataType.sql}) IS NULL))"
          }
          // A cast, not a bound comparison or try_cast: Spark can widen the new sum past the column's integer digits,
          // where comparing through a common type overflows, and TRY evaluation would also swallow the error ANSI
          // raises inside the value. Without ANSI the cast is NULL when the value does not fit; with ANSI it fails, as
          // the write would.
          val misfit = s"(($current) IS NOT NULL AND CAST(($current) AS ${s.dataType.sql}) IS NULL)"
          val failed = (lost.toSeq ++ overflowed :+ misfit).mkString(" OR ")
          Some(Some((from, until, s"CASE WHEN $failed THEN $raise ELSE ($current) END")))
        }
      case _ => Some(if (current == sql.substring(from, until)) None else Some((from, until, current)))
    }
  }

  /** The `, 0)` that closes a `COALESCE(x, 0)`. */
  private val ZeroFallback = "(?s),\\s*0\\s*\\)\\s*$".r

  private def isCoalesce(f: UnresolvedFunction): Boolean =
    f.nameParts.map(_.toLowerCase(Locale.ROOT)) == Seq("coalesce")

  private def isZero(e: Expression): Boolean = e match {
    case Literal(value: Number, IntegerType | LongType) => value.longValue == 0L
    case _                                              => false
  }

  /** What an operand of an addition reads: a stored column with its qualifier, or the scalar program's batch. */
  private sealed trait Read
  private final case class Stored(qualifier: Seq[String], column: String) extends Read
  private case object Batch                                               extends Read

  /** The column or batch `e` reads, through `COALESCE(.., 0)` or a cast. */
  private def read(e: Expression): Option[Read] = e match {
    case u: UnresolvedAttribute =>
      Some(Stored(u.nameParts.init.map(_.toLowerCase(Locale.ROOT)), u.nameParts.last))
    case f: UnresolvedFunction if isCoalesce(f) => f.arguments.headOption.flatMap(read)
    case c: Cast                                => read(c.child)
    case _: ScalarSubquery                      => Some(Batch)
    case _                                      => None
  }

  /** A zero a DECIMAL of scale `scale` compares with exactly. Spark 4 widens a DECIMAL beside an INT 0 to keep the
    * INT's 10 integer digits, which rounds a value of more than 28 fractional digits, 1e-38 to 0 among them.
    */
  private def zero(scale: Int): String = s"CAST(0 AS DECIMAL(38,$scale))"

  /** Spark's precision loss keeps at least this many fractional digits, so it rounds only a sum with more. */
  private val KeptScale = 6

  /** Whether Spark's precision loss can round `sum`'s additions, which [[guard]] then computes exactly. */
  private def lossy(sum: Sum): Boolean = sum.dataType.scale > KeptScale

  private def unit(scale: Int): String =
    s"CAST('${java.math.BigDecimal.ONE.movePointLeft(scale).toPlainString}' AS DECIMAL($scale,$scale))"

  /** `left + right` of `sum`'s scale s, exactly. Two DECIMAL(37, s) values add in DECIMAL(38, s), which needs no
    * rounding, and hold every value of a column of fewer than 38 digits: its sum is cast back to the column's type.
    * For a column of 38 digits, a larger value plus 0 is itself, and larger values add in DECIMAL(38, s - 1), the type
    * Spark rounds the program's own addition to, which keeps every digit when the sum of their last digits is a
    * multiple of 10. At scale 38 Spark adds those last digits in DECIMAL(38,37) too, so no such check is exact and
    * two non-zero values fail. Otherwise the addition fails with [[Marker]] where both operands hold a value, as for
    * an overflow.
    *
    * Each form returns one type: where the types a COALESCE or CASE returns need more than 38 digits, Spark 4 keeps the
    * integer digits and rounds the fraction of every one.
    */
  private def exactAdd(left: String, right: String, sum: Sum): String = {
    val column = sum.dataType
    val scale  = column.scale
    val narrow = s"try_cast(($left) AS DECIMAL(37,$scale)) + try_cast(($right) AS DECIMAL(37,$scale))"
    val failed = s"CASE WHEN ($left) IS NOT NULL AND ($right) IS NOT NULL THEN raise_error(${message(sum)}) END"
    if (column.precision < 38) s"COALESCE(try_cast($narrow AS ${column.sql}), $failed)"
    else {
      val wide = s"DECIMAL(38,$scale)"
      val z    = zero(scale)
      val digits =
        if (scale > 37) ""
        else {
          val last = unit(scale - 1)
          s"WHEN (($left) % $last + ($right) % $last) % $last = $z " +
            s"THEN try_cast(CAST(($left) AS $wide) + CAST(($right) AS $wide) AS $wide) "
        }
      val rounded =
        s"CASE WHEN ($right) = $z THEN CAST(($left) AS $wide) WHEN ($left) = $z THEN CAST(($right) AS $wide) " +
          s"${digits}END"
      s"COALESCE(${((if (scale > 37) Nil else Seq(narrow)) :+ rounded :+ failed).mkString(", ")})"
    }
  }

  /** `openivm_multiplicity * x` at the scale s of `x`, exactly, as DECIMAL(38, s). A multiplicity of 1 keeps `x`, and
    * -1 subtracts `x` narrowed to DECIMAL(37, s) from 0: Spark 4 negates a DECIMAL through a Scala BigDecimal, which
    * rounds it to 34 digits. A larger multiplicity of at most k digits multiplies `x` narrowed to DECIMAL(37 - k, s), so
    * the product fits DECIMAL(38, s) without rounding. Spark's own product keeps at least 6 fractional digits, all of an
    * `x` with no more. Otherwise the product is NULL, which the guard counts as an overflow.
    */
  private def exactSigned(x: String, scale: Int): String = {
    val m = "openivm_multiplicity"
    val negated =
      if (scale > 37) Nil
      else Seq(s"CASE WHEN $m = -1 THEN CAST(0 AS DECIMAL(1,1)) - try_cast($x AS DECIMAL(37,$scale)) END")
    val products = Seq(2, 4, 10).filter(digits => 37 - digits >= scale).map { digits =>
      val product = s"try_cast($x AS DECIMAL(${37 - digits},$scale)) * try_cast($m AS DECIMAL($digits,0))"
      if (digits == 10) product else s"CASE WHEN $m BETWEEN -${"9" * digits} AND ${"9" * digits} THEN $product END"
    }
    val kept = s"CASE WHEN $x % ${unit(KeptScale)} = ${zero(scale)} THEN try_cast($m * $x AS DECIMAL(38,$scale)) END"
    s"(CASE WHEN $m = 1 THEN $x ELSE COALESCE(${(negated ++ products :+ kept).mkString(", ")}) END)"
  }

  /** `sql` with each batch sum of a DECIMAL sum checked for an overflow, and computed exactly when Spark would round
    * it.
    */
  private def checked(sql: String, sums: Seq[Sum]): String =
    sums.foldLeft(sql) { (text, sum) =>
      val x     = quote(sum.column)
      val raise = s"raise_error(${message(sum)})"
      val checkedSum =
        if (lossy(sum)) {
          val signed = exactSigned(x, sum.dataType.scale)
          val held   = sum.count.fold(s"$x IS NOT NULL")(count => s"COALESCE(${quote(count)}, 0) <> 0")
          s"(CASE WHEN count_if($signed IS NULL AND $held) > 0 THEN $raise ELSE COALESCE(sum($signed), CASE WHEN " +
            s"count_if($held) > 0 THEN $raise END) END)"
        } else {
          val signed = s"(openivm_multiplicity * $x)"
          val total  = s"sum(openivm_multiplicity * $x)"
          val lost = sum.count.fold(
            s"count_if($signed IS NULL AND $x IS NOT NULL) > 0 OR ($total IS NULL AND count($x) > 0)"
          ) { count =>
            val c = quote(count)
            s"count_if($signed IS NULL AND COALESCE($c, 0) <> 0) > 0 OR " +
              s"($total IS NULL AND count_if(COALESCE($c, 0) <> 0) > 0)"
          }
          s"(CASE WHEN $lost THEN $raise ELSE $total END)"
        }
      signedSum(sum.column).matcher(text).replaceAll(Matcher.quoteReplacement(checkedSum))
    }
  private def signedSum(column: String): Pattern =
    Pattern.compile(
      s"$SignedSum\\s*(?:${Pattern.quote(quote(column))}|${Pattern.quote(column)})\\s*\\)",
      Pattern.CASE_INSENSITIVE
    )

  private def message(sum: Sum): String = {
    val name = sum.column.replaceAll("[^A-Za-z0-9_]", "_")
    if (lossy(sum)) s"'$Marker: the DECIMAL sum $name overflowed its type or could not keep its scale'"
    else s"'$Marker: the DECIMAL sum $name overflowed its type'"
  }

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
