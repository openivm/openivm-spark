package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.CTESubstitution
import org.apache.spark.sql.catalyst.expressions.{
  Expression,
  RowFrame,
  SpecifiedWindowFrame,
  UnresolvedWindowExpression,
  WindowExpression,
  WindowSpecReference
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Window}
import org.apache.spark.sql.types.MapType
import org.openivm.spark.common.{RefreshPolicy, StatementSnapshots}

/** Completes only an ambiguous ROWS order at its own call site. In particular a named window can also be used by a
  * rank or a RANGE aggregate whose peer groups must not change.
  */
private[commands] object StrictWindowOrder {
  private final case class Span(start: Int, end: Int)
  private final case class Edit(span: Span, text: String)

  def complete(spark: SparkSession, sql: String, policy: RefreshPolicy): String = {
    if (policy != RefreshPolicy.IncrementalStrict || !sql.toUpperCase(java.util.Locale.ROOT).contains("OVER")) return sql
    val parser = spark.sessionState.sqlParser
    // Catalyst records code-point offsets, not UTF-16 indices.
    val length = sql.codePointCount(0, sql.length)
    val unicode = length != sql.length
    def index(n: Int): Int = if (unicode) sql.offsetByCodePoints(0, n) else n
    def span(e: Expression): Option[Span] =
      for {
        from <- e.origin.startIndex
        to   <- e.origin.stopIndex
        if e.origin.sqlText.contains(sql) && from >= 0 && from <= to && to < length
      } yield Span(index(from), index(to + 1))

    def calls(plan: LogicalPlan): Seq[WindowExpression] =
      plan.collectWithSubqueries { case p =>
        p.expressions.flatMap(_.collect { case w: WindowExpression => w })
      }.flatten

    def quote(name: String): String = "`" + name.replace("`", "``") + "`"
    def suffix(w: Window): Option[String] = {
      val columns = UniqueKeys.fromColumns(w.child)
      if (!UniqueKeys.starInScope(w.child) || columns.isEmpty) None
      else if (columns.forall(a => UniqueKeys.orderable(a.dataType))) Some("STRUCT(*)")
      else {
        // The sorted entries distinguish logical maps; the original entries also separate observable key orders.
        val terms = columns.flatMap { a =>
          val id = (a.qualifier.takeRight(1) :+ a.name).map(quote).mkString(".")
          a.dataType match {
            case m: MapType if UniqueKeys.exact(m) && UniqueKeys.orderable(m.keyType) && UniqueKeys.orderable(m.valueType) =>
              Some(s"sort_array(map_entries($id)), map_entries($id)")
            case t if UniqueKeys.orderable(t) => Some(id)
            case _ => None
          }
        }
        if (terms.size == columns.size) Some(terms.mkString(", ")) else None
      }
    }

    try {
      val analyzed = StatementSnapshots.analyzed(spark, sql)
      val inlined  = TieOrder.inline(analyzed)
      val keys     = new UniqueKeys(spark)
      keys.registerCtes(inlined)
      val targets = inlined.collectWithSubqueries { case w: Window =>
        val sensitive = w.windowExpressions.flatMap(_.collect {
          case e: WindowExpression
              if TieOrder.tieSensitive(e) && (e.windowSpec.frameSpecification match {
                case SpecifiedWindowFrame(RowFrame, _, _) => true
                case _                                    => false
              }) => e
        })
        if (sensitive.isEmpty || w.orderSpec.isEmpty ||
            keys.gap(w.child, w.partitionSpec ++ w.orderSpec.map(_.child), star = false).isEmpty) Nil
        else for (key <- suffix(w).toSeq; e <- sensitive; at <- span(e)) yield at -> key
      }.flatten.distinct.groupBy(_._1).collect { case (at, Seq((_, key))) => at -> key }
      if (targets.isEmpty) return sql

      val parsed = spark.sessionState.analyzer.WindowsSubstitution(CTESubstitution(parser.parsePlan(sql)))
      val edits = calls(parsed).flatMap { w =>
        for {
          at   <- span(w)
          key  <- targets.get(at)
          spec <- span(w.windowSpec)
          last <- w.windowSpec.orderSpec.lastOption.flatMap(span)
          if spec.start <= last.start && last.end <= spec.end
          if !w.windowSpec.orderSpec.exists(_.child.sql.equalsIgnoreCase("struct(*)"))
          call = sql.substring(at.start, at.end)
          updated = sql.substring(spec.start, last.end) + ", " + key + sql.substring(last.end, spec.end)
          edit <- if (spec.end == at.end && spec.start >= at.start) Some(Edit(Span(last.end, last.end), ", " + key))
                  else parser.parseExpression(call) match {
                    case UnresolvedWindowExpression(_, WindowSpecReference(name)) =>
                      Seq(quote(name), name).find(call.endsWith).map(n => Edit(Span(at.end - n.length, at.end), updated))
                    case _ => None
                  }
        } yield edit
      }.distinct.sortBy(-_.span.start)
      if (edits.isEmpty || edits.zip(edits.drop(1)).exists { case (right, left) => left.span.end > right.span.start }) sql
      else {
        val candidate = edits.foldLeft(sql)((s, e) => s.substring(0, e.span.start) + e.text + s.substring(e.span.end))
        // Do not silently rename an unaliased output, or alter its type, even through a star or CTE.
        val result = StatementSnapshots.analyzed(spark, candidate)
        if (result.schema == analyzed.schema && !TieOrder.findings(spark, result).exists(_.code == TieOrder.WindowCode))
          candidate
        else sql
      }
    } catch {
      // Leave invalid or unresolvable definitions to the normal CREATE/EXPLAIN path and its original diagnostics.
      case _: AnalysisException => sql
    }
  }
}
