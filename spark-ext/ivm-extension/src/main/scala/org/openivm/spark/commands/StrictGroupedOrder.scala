package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, First, Last, MaxBy, MinBy}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.types.{DoubleType, FloatType}
import org.openivm.spark.common.{FloatingPointBits, StatementSnapshots}

import scala.collection.mutable

private[commands] object StrictGroupedOrder {
  import StrictWindowOrder.{normalized, Source, Span}

  final case class Edit(at: Span, text: String, key: String, columns: Seq[String])
  final case class Result(sql: String, edits: Seq[Edit]) {
    val offsets: Set[Int] = edits.map(_.at.start).toSet
    // Windows keep their original authored offsets even when a grouped call earlier in the text grew.
    private def translate(pos: Int, reverse: Boolean): Option[Int] = {
      var delta = 0
      val spans = edits.iterator
      while (spans.hasNext) {
        val e     = spans.next()
        val start = if (reverse) e.at.start + delta else e.at.start
        val end   = if (reverse) start + e.text.length else e.at.end
        if (pos < start) return Some(if (reverse) pos - delta else pos + delta)
        if (pos < end) return None
        delta += e.text.length - (e.at.end - e.at.start)
      }
      Some(if (reverse) pos - delta else pos + delta)
    }
    def before(pos: Int): Option[Int] = translate(pos, reverse = true)
    def after(pos: Int): Option[Int]  = translate(pos, reverse = false)
  }

  private val Names = Set("max_by", "min_by", "first_value", "last_value", "first", "last")
  def mayContain(text: String): Boolean = {
    val lower = text.toLowerCase(Locale.ROOT)
    Names.exists(n => lower.contains(n))
  }
  def writtenPicker(e: Expression): Boolean = e match {
    case f: UnresolvedFunction  => f.nameParts.size == 1 && Names(f.nameParts.head.toLowerCase(Locale.ROOT))
    case a: AggregateExpression => picker(a)
    case _                      => false
  }

  private def picker(a: AggregateExpression): Boolean = a.aggregateFunction match {
    case _: First | _: Last | _: MaxBy | _: MinBy => true
    case _                                        => false
  }

  private def winners(a: Aggregate): Seq[AggregateExpression] =
    a.aggregateExpressions.flatMap(_.collect { case c: AggregateExpression if picker(c) => c })

  private def columns(a: Aggregate, calls: Seq[AggregateExpression]): Seq[Attribute] = {
    val used = AttributeSet(calls.flatMap(_.aggregateFunction.children.head.references))
    a.child.output.filter(used.contains)
  }
  private def floating(a: Attribute): Boolean = a.dataType == FloatType || a.dataType == DoubleType
  private def sortable(a: Attribute): Boolean =
    UniqueKeys.orderable(a.dataType) && (UniqueKeys.exact(a.dataType) || floating(a))
  def unsupported(a: Aggregate): Seq[Attribute] =
    columns(a, winners(a)).filterNot(c => UniqueKeys.orderable(c.dataType))

  private case class Written(value: String, rank: Option[String], filter: Option[String])
  private def written(e: Expression, src: Source): Option[Written] = {
    def text(x: Expression) = src.span(x).map(src.text)
    val (args, filter) = e match {
      case f: UnresolvedFunction if writtenPicker(f) && !f.isDistinct => (f.arguments, f.filter)
      case a: AggregateExpression if picker(a) && !a.isDistinct       => (a.aggregateFunction.children, a.filter)
      case _                                                          => return None
    }
    val rank = e match {
      case f: UnresolvedFunction if Set("min_by", "max_by")(f.nameParts.head.toLowerCase(Locale.ROOT)) =>
        if (args.size != 2) return None
        Some(args(1))
      case _ => None
    }
    for {
      value <- args.headOption.flatMap(text)
      if rank.forall(text(_).isDefined) && filter.forall(text(_).isDefined)
    } yield Written(value, rank.flatMap(text), filter.flatMap(text))
  }

  private def quoted(s: String): String = "`" + s.replace("`", "``") + "`"

  def inspect(spark: SparkSession, sql: String, forced: Option[Set[Int]], saved: Map[Int, Seq[String]]): Result = {
    val unchanged = Result(sql, Nil)
    if (forced.exists(_.isEmpty)) return unchanged
    val src = new Source(sql)
    val parsed = CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql))
      .collectWithSubqueries { case p =>
        p.expressions.flatMap(_.collect {
          case e if writtenPicker(e) => for (at <- src.span(e); args <- written(e, src)) yield at -> args
        }.flatten)
      }
      .flatten
      .toMap
    if (parsed.isEmpty) return unchanged

    try {
      val original = StatementSnapshots.analyzed(spark, sql)
      val keys     = new UniqueKeys(spark, new UniqueKeys.Memo)
      keys.registerCtes(original)
      val edits = mutable.ArrayBuffer.empty[Edit]
      val expected = original.transformUpWithSubqueries { case a: Aggregate =>
        val calls = winners(a)
        val cols  = columns(a, calls)
        val max   = calls.exists(_.aggregateFunction.isInstanceOf[MaxBy])
        val min   = calls.exists(_.aggregateFunction.isInstanceOf[MinBy])
        // Spark's min_by and max_by BOTH keep the last equal-ranked row. Opposite suffix directions
        // would pick different rows if the whole group tied; don't synthesize that impossible pair.
        if (
          calls.isEmpty || cols.isEmpty || !cols.forall(sortable) ||
          !calls.forall(c => UniqueKeys.orderable(c.aggregateFunction.children.head.dataType)) || (max && min)
        ) a
        else {
          val names = a.child.output.groupBy(_.name.toLowerCase(Locale.ROOT))
          val suffix = cols.map { c =>
            if (names(c.name.toLowerCase(Locale.ROOT)).size == 1) quoted(c.name)
            else (c.qualifier :+ c.name).map(quoted).mkString(".")
          }
          a.mapExpressions(_.transformDown {
            case c: AggregateExpression if picker(c) && !c.isDistinct =>
              val fn = c.aggregateFunction
              val targets = for {
                at   <- src.span(c).orElse(src.span(fn))
                args <- parsed.get(at)
                if forced.fold(TieOrder.aggregateGap(a, c, keys).nonEmpty)(_(at.start))
                if (fn.children ++ c.filter).forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
                fields = saved.getOrElse(at.start, suffix)
                if fields.distinct == fields && fields.toSet == suffix.toSet && fields.size == cols.size
              } yield {
                val value = fn.children.head
                val (high, rank, skipValue) = fn match {
                  case MaxBy(_, r)      => (true, Some(r), false)
                  case MinBy(_, r)      => (false, Some(r), false)
                  case First(_, ignore) => (min, None, ignore)
                  case Last(_, ignore)  => (!min, None, ignore)
                  case _                => throw new IllegalStateException("Not a grouped picker")
                }
                val guard  = rank.orElse(if (skipValue) Some(value) else None)
                val test   = guard.map(IsNotNull(_))
                val keep   = (c.filter.toSeq ++ test).reduceOption(And)
                val byName = suffix.zip(cols).toMap
                // STRUCT(*) can include the rank itself. Repeating it does not separate peers
                // and would give the native struct constructor two fields with the same name.
                val secondary = fields.filterNot(n => rank.exists(_.semanticEquals(byName(n))))
                val bits      = fields.filter(n => floating(byName(n)))
                val order = CreateStruct(
                  rank.toSeq ++ secondary.map(byName) ++
                    bits.map(n => FloatingPointBits.Function._3(Seq(byName(n))))
                )
                val name = if (high) "MAX_BY" else "MIN_BY"
                val key = (args.rank.toSeq ++ secondary ++ bits.map(n => s"${FloatingPointBits.FunctionName}($n)"))
                  .mkString("STRUCT(", ", ", ")")
                val cond    = args.rank.orElse(if (skipValue) Some(args.value) else None).map(g => s"($g) IS NOT NULL")
                val filters = args.filter.map(p => s"($p)").toSeq ++ cond
                val where   = if (filters.isEmpty) "" else filters.mkString(" FILTER (WHERE ", " AND ", ")")
                edits += Edit(at, s"$name(${args.value}, $key)$where", key, fields)
                c.copy(aggregateFunction = if (high) MaxBy(value, order) else MinBy(value, order), filter = keep)
              }
              targets.getOrElse(c)
          })
        }
      }
      val selected = edits.toVector.distinct.sortBy(_.at.start)
      if (selected.isEmpty || selected.zip(selected.drop(1)).exists { case (a, b) => a.at.end > b.at.start })
        return unchanged
      val candidate = selected.reverse.foldLeft(sql) { (s, e) =>
        s.substring(0, e.at.start) + e.text + s.substring(e.at.end)
      }
      val result = StatementSnapshots.analyzed(spark, candidate)
      // Compare to the transformation of the *original bound expressions*, not just an absence of tie findings.
      // This also checks aliases, duplicated CTE references, name shadowing, filters, and the actual ranking fields.
      if (result.schema == original.schema && normalized(expected).sameResult(normalized(result)))
        Result(candidate, selected)
      else unchanged
    } catch {
      case _: AnalysisException => unchanged
    }
  }
}
