package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, UnresolvedAttribute, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, First, Last, MaxBy, MinBy}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.openivm.spark.common.StatementSnapshots

import scala.collection.mutable

/** Complete sibling guarded MAX_BYs with one ordering of the same qualifying input rows. */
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

  def mayContain(sql: String): Boolean = {
    val text = sql.toUpperCase(Locale.ROOT)
    text.contains("MAX_BY") && text.contains("CASE")
  }

  def writtenPicker(e: Expression): Boolean = e match {
    case f: UnresolvedFunction  => f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("max_by")
    case a: AggregateExpression => a.aggregateFunction.isInstanceOf[MaxBy]
    case _                      => false
  }

  private case class Written(value: String, guard: String, rank: String)
  private def written(e: UnresolvedFunction, src: Source): Option[Written] =
    if (!writtenPicker(e) || e.isDistinct || e.filter.nonEmpty) None
    else
      e.arguments match {
        case Seq(v: UnresolvedAttribute, CaseWhen(Seq((test, r: UnresolvedAttribute)), None)) =>
          for (value <- src.span(v); guard <- src.span(test); rank <- src.span(r))
            yield Written(src.text(value), src.text(guard), src.text(rank))
        case _ => None
      }

  private case class Pick(
      call: AggregateExpression,
      at: Span,
      args: Written,
      value: Attribute,
      test: Expression,
      rank: Attribute
  )
  private def stable(a: Attribute): Boolean = UniqueKeys.orderable(a.dataType) && UniqueKeys.exact(a.dataType)
  private def predicate(e: Expression): Boolean = e match {
    case _: Attribute | _: Literal => true
    case _: And | _: Or | _: Not | _: EqualTo | _: EqualNullSafe | _: IsNull | _: IsNotNull =>
      e.children.forall(predicate)
    case _ => false
  }

  def inspect(spark: SparkSession, sql: String, forced: Option[Set[Int]], saved: Map[Int, Seq[String]]): Result = {
    val unchanged = Result(sql, Nil)
    if (forced.exists(_.isEmpty)) return unchanged
    val src = new Source(sql)
    val parsed = CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql))
      .collectWithSubqueries { case p =>
        p.expressions.flatMap(_.collect { case f: UnresolvedFunction =>
          for (at <- src.span(f); args <- written(f, src)) yield at -> args
        }.flatten)
      }
      .flatten
      .toMap
    if (parsed.size < 2) return unchanged
    try {
      val original = StatementSnapshots.analyzed(spark, sql)
      val keys     = new UniqueKeys(spark, new UniqueKeys.Memo)
      keys.registerCtes(original)
      val edits = mutable.ArrayBuffer.empty[Edit]
      val expected = original.transformUpWithSubqueries { case a: Aggregate =>
        val calls = a.aggregateExpressions.flatMap(_.collect {
          case c: AggregateExpression if (c.aggregateFunction match {
                case _: MaxBy | _: MinBy | _: First | _: Last => true
                case _                                        => false
              }) =>
            c
        })
        val picks = calls
          .flatMap { c =>
            c.aggregateFunction match {
              case MaxBy(v: Attribute, CaseWhen(Seq((test, r: Attribute)), None))
                  if !c.isDistinct && c.filter.isEmpty && stable(v) && stable(r) && predicate(test) =>
                for (at <- src.span(c).orElse(src.span(c.aggregateFunction)); args <- parsed.get(at))
                  yield Pick(c, at, args, v, test, r)
              case _ => None
            }
          }
          .sortBy(_.at.start)
        val values = picks.foldLeft(Vector.empty[Pick]) { (out, p) =>
          if (out.exists(_.value.semanticEquals(p.value))) out else out :+ p
        }
        val common = picks.headOption.exists(h =>
          picks.forall(p => p.test.semanticEquals(h.test) && p.rank.semanticEquals(h.rank))
        )
        val names = values.map(_.args.value)
        val fieldNames =
          (picks.headOption.map(_.rank.name).toSeq ++ values.map(_.value.name)).map(_.toLowerCase(Locale.ROOT))
        if (
          a.groupingExpressions.isEmpty || picks.size != calls.size || values.size < 2 || !common ||
          fieldNames.distinct != fieldNames || !picks.forall(p => saved.get(p.at.start).forall(_ == names)) ||
          !forced.fold(
            picks.exists(p => keys.gap(a.child, a.groupingExpressions :+ p.rank, star = true, Seq(p.value)).nonEmpty)
          )(mask => picks.forall(p => mask(p.at.start)))
        ) a
        else {
          val bySpan = picks.map(p => p.at -> p).toMap
          a.mapExpressions(_.transformDown {
            case c: AggregateExpression if src.span(c).orElse(src.span(c.aggregateFunction)).exists(bySpan.contains) =>
              val p   = bySpan(src.span(c).orElse(src.span(c.aggregateFunction)).get)
              val key = (p.args.rank +: names).mkString("STRUCT(", ", ", ")")
              val text =
                s"MAX_BY(${p.args.value}, $key) FILTER (WHERE (${p.args.guard}) AND (${p.args.rank}) IS NOT NULL)"
              edits += Edit(p.at, text, key, names)
              c.copy(
                aggregateFunction = MaxBy(p.value, CreateStruct(p.rank +: values.map(_.value))),
                filter = Some(And(p.test, IsNotNull(p.rank)))
              )
          })
        }
      }
      val selected = edits.toVector.distinct.sortBy(_.at.start)
      if (selected.isEmpty || selected.zip(selected.drop(1)).exists { case (x, y) => x.at.end > y.at.start })
        return unchanged
      val candidate =
        selected.reverse.foldLeft(sql)((s, e) => s.substring(0, e.at.start) + e.text + s.substring(e.at.end))
      val result = StatementSnapshots.analyzed(spark, candidate)
      if (original.schema == result.schema && normalized(expected).sameResult(normalized(result)))
        Result(candidate, selected)
      else unchanged
    } catch {
      case _: AnalysisException => unchanged
    }
  }
}
