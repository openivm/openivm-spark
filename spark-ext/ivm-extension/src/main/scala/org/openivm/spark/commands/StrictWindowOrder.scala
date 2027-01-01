package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, UnresolvedFunction, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationDef,
  CTERelationRef,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Window
}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.MapType
import org.openivm.spark.common.{RefreshPolicy, StatementSnapshots}

import scala.collection.mutable

/** Completes an ambiguous ROWS order at its call, never at a shared WINDOW declaration. */
private[commands] object StrictWindowOrder {
  final case class Completion(sql: String, offsets: Set[Int], orders: Seq[String], groupedOrders: Seq[String] = Nil)
  final case class Span(start: Int, end: Int)
  private final case class Edit(
      call: Span,
      change: Span,
      text: String,
      original: WindowExpression,
      suffix: Seq[SortOrder],
      key: String
  )

  final class Source(val sql: String) {
    private val length             = sql.codePointCount(0, sql.length)
    private def index(n: Int): Int = if (length == sql.length) n else sql.offsetByCodePoints(0, n)
    def span(e: Expression): Option[Span] =
      for {
        a <- e.origin.startIndex
        b <- e.origin.stopIndex
        if e.origin.sqlText.contains(sql) && a >= 0 && a <= b && b < length
      } yield Span(index(a), index(b + 1))
    def text(s: Span): String = sql.substring(s.start, s.end)
  }

  private def quote(s: String): String = "`" + s.replace("`", "``") + "`"

  // A computed map need not replay its entry iteration order, even when its logical key/value pairs replay.
  private[commands] def storedMap(p: LogicalPlan, a: Attribute): Boolean =
    p.outputSet.contains(a) && (p match {
      case _: LogicalRelation | _: DataSourceV2Relation => MvCommandHelper.relationDeltaLogs(p).exists(_.nonEmpty)
      case Project(list, child) =>
        list.find(_.exprId == a.exprId).exists {
          case x: Attribute           => storedMap(child, x)
          case Alias(x: Attribute, _) => storedMap(child, x)
          case _                      => false
        }
      case s: SubqueryAlias => storedMap(s.child, a)
      case f: Filter        => storedMap(f.child, a)
      case w: Window        => storedMap(w.child, a)
      case j: Join          => j.children.count(c => storedMap(c, a)) == 1
      case _                => false
    })

  private def from(p: LogicalPlan): LogicalPlan = p match {
    case w: Window  => from(w.child)
    case p: Project => p.child
    case other      => other
  }

  private def terms(w: Window): Option[String] = {
    val input   = from(w.child)
    val columns = input.output
    if (!UniqueKeys.starInScope(w.child) || columns.isEmpty) return None
    val names = columns.groupBy(_.name.toLowerCase(java.util.Locale.ROOT))
    def name(a: Attribute): String =
      if (names(a.name.toLowerCase(java.util.Locale.ROOT)).size == 1) quote(a.name)
      else (a.qualifier :+ a.name).map(quote).mkString(".")
    // Spell out the star at CREATE: adding an unread column later must not change the persisted tiebreak.
    if (columns.forall(a => UniqueKeys.orderable(a.dataType))) Some(columns.map(name).mkString("STRUCT(", ", ", ")"))
    else {
      val ordered = columns.flatMap { a =>
        val id = name(a)
        a.dataType match {
          case m: MapType
              if UniqueKeys.exact(m) && UniqueKeys.orderable(m.keyType) &&
                UniqueKeys.orderable(m.valueType) && storedMap(input, a) =>
            Some(s"sort_array(map_entries($id)), map_entries($id)")
          case t if UniqueKeys.orderable(t) => Some(id)
          case _                            => None
        }
      }
      if (ordered.size == columns.size) Some(ordered.mkString(", ")) else None
    }
  }

  private def rows(w: WindowExpression): Boolean = w.windowSpec.frameSpecification match {
    case SpecifiedWindowFrame(RowFrame, _, _) => TieOrder.tieSensitive(w)
    case _                                    => false
  }

  private def fullStar(order: SortOrder): Boolean = order.child match {
    case f: UnresolvedFunction if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("struct") =>
      f.arguments.size == 1 && f.arguments.head.isInstanceOf[UnresolvedStar]
    case s: CreateNamedStruct => s.valExprs.size == 1 && s.valExprs.head.isInstanceOf[UnresolvedStar]
    case _                    => false
  }

  private val Whole = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"

  // Each analysis assigns fresh CTE IDs. Rename bindings and references together instead of expanding a shared DAG.
  private[commands] def normalized(plan: LogicalPlan): LogicalPlan = {
    val ids                    = mutable.Map.empty[Long, Long]
    def stable(id: Long): Long = ids.getOrElseUpdate(id, ids.size.toLong)
    plan.transformDownWithSubqueries {
      case d: CTERelationDef => d.copy(id = stable(d.id))
      case r: CTERelationRef => r.copy(cteId = stable(r.cteId))
    }
  }

  private def edit(source: Source, w: WindowExpression, key: String, parser: ParserInterface): Option[Edit] = {
    val spec = w.windowSpec
    for {
      call <- source.span(w)
      body <- source.span(spec)
      if !spec.orderSpec.exists(fullStar)
      if source.text(body).startsWith("(") && source.text(body).endsWith(")")
      at <- spec.orderSpec.lastOption match {
        case Some(last)                                          => source.span(last).map(_.end)
        case None if spec.frameSpecification == UnspecifiedFrame => Some(body.end - 1)
        case None => spec.partitionSpec.lastOption.fold(Option(body.start + 1))(source.span(_).map(_.end))
      }
      if body.start < at && at < body.end
      insert =
        if (spec.orderSpec.nonEmpty) ", " + key
        else " ORDER BY " + key + (if (spec.frameSpecification == UnspecifiedFrame) " " + Whole else " ")
      suffix <- parser.parseExpression(s"row_number() OVER (ORDER BY $key)") match {
        case e: WindowExpression => Some(e.windowSpec.orderSpec)
        case _                   => None
      }
      result <-
        if (body.end == call.end && body.start >= call.start)
          Some(Edit(call, Span(at, at), insert, w, suffix, key))
        else
          parser.parseExpression(source.text(call)) match {
            case UnresolvedWindowExpression(_, WindowSpecReference(id)) =>
              Seq(quote(id), id).find(source.text(call).endsWith).map { ref =>
                val expanded = source.sql.substring(body.start, at) + insert + source.sql.substring(at, body.end)
                Edit(call, Span(call.end - ref.length, call.end), expanded, w, suffix, key)
              }
            case _ => None
          }
    } yield result
  }

  def complete(spark: SparkSession, sql: String, policy: RefreshPolicy): String = inspect(spark, sql, policy).sql

  def plan(spark: SparkSession, sql: String, policy: RefreshPolicy, forced: Option[Set[Int]]): (String, Set[Int]) = {
    val result = inspect(spark, sql, policy, forced)
    result.sql -> result.offsets
  }

  def inspect(spark: SparkSession, sql: String, policy: RefreshPolicy, forced: Option[Set[Int]] = None): Completion = {
    if (policy != RefreshPolicy.IncrementalStrict || !StrictGroupedOrder.mayContain(sql))
      return inspectWindows(spark, sql, policy, forced)
    val grouped = StrictGroupedOrder.inspect(spark, sql, forced)
    if (grouped.edits.isEmpty) return inspectWindows(spark, sql, policy, forced)
    val remaining = forced.map(_ -- grouped.offsets)
    val translated = remaining.map(_.flatMap(grouped.after))
    if (remaining.map(_.size) != translated.map(_.size)) return Completion(sql, Set.empty, Nil)
    val windows = inspectWindows(spark, grouped.sql, policy, translated)
    val original = windows.offsets.flatMap(grouped.before)
    val selected = original ++ grouped.offsets
    if (original.size != windows.offsets.size || forced.exists(_ != selected)) Completion(sql, Set.empty, Nil)
    else windows.copy(offsets = selected, groupedOrders = grouped.edits.map(_.key).distinct)
  }

  private def inspectWindows(spark: SparkSession, sql: String, policy: RefreshPolicy, forced: Option[Set[Int]]): Completion = {
    val unchanged = Completion(sql, Set.empty, Nil)
    if (policy != RefreshPolicy.IncrementalStrict || !sql.toUpperCase(java.util.Locale.ROOT).contains("OVER"))
      return unchanged
    val src    = new Source(sql)
    val parser = spark.sessionState.sqlParser
    def parsed(text: String): LogicalPlan =
      spark.sessionState.analyzer.WindowsSubstitution(CTESubstitution(parser.parsePlan(text)))
    try {
      val analyzed = StatementSnapshots.analyzed(spark, sql)
      val inlined  = TieOrder.inline(analyzed)
      val memo     = new UniqueKeys.Memo(storedMapOrder = true)
      val keys     = new UniqueKeys(spark, memo)
      keys.registerCtes(inlined)
      val targets = inlined
        .collectWithSubqueries { case w: Window =>
          val sensitive = w.windowExpressions.flatMap(_.collect { case e: WindowExpression if rows(e) => e })
          if (
            sensitive.isEmpty || (forced.isEmpty && keys
              .gap(w.child, w.partitionSpec ++ w.orderSpec.map(_.child), star = false)
              .isEmpty)
          ) Nil
          else
            for (key <- terms(w).toSeq; e <- sensitive; at <- src.span(e) if forced.forall(_(at.start))) yield at -> key
        }
        .flatten
        .distinct
        .groupBy(_._1)
        .collect { case (at, Seq((_, key))) => at -> key }
      if (targets.isEmpty) return unchanged

      // Spark extracts just one occurrence of repeated expressions in a SELECT. Edit the equivalent calls within
      // that same operator, not a matching call in a different CTE or a subquery with other bindings.
      val edits = parsed(sql)
        .collectWithSubqueries { case p =>
          p.expressions.flatMap(_.collect { case w: WindowExpression => w }).groupBy(identity).values.toSeq.flatMap {
            group =>
              group.flatMap(src.span).flatMap(targets.get).distinct match {
                case Seq(key) => group.flatMap(edit(src, _, key, parser))
                case _        => Nil
              }
          }
        }
        .flatten
        .distinct
        .sortBy(_.call.start)
      val selected = edits.map(_.call.start).toSet
      if (
        edits.isEmpty || forced.exists(_ != selected) ||
        edits.zip(edits.drop(1)).exists { case (a, b) => a.call.end > b.call.start }
      ) return unchanged
      val candidate = edits.reverse.foldLeft(sql) { (s, e) =>
        s.substring(0, e.change.start) + e.text + s.substring(e.change.end)
      }

      val after = new Source(candidate)
      var shift = 0
      val expected = edits.map { e =>
        val start = e.call.start + shift
        shift += e.text.length - (e.change.end - e.change.start)
        Span(start, e.call.end + shift) -> e
      }.toMap
      val seen = mutable.Set.empty[Span]
      val restored = parsed(candidate).transformAllExpressionsWithSubqueries {
        case w: WindowExpression if after.span(w).exists(expected.contains) =>
          val at   = after.span(w).get
          val e    = expected(at)
          val orig = e.original.windowSpec
          val spec = w.windowSpec
          val frame = orig.frameSpecification == spec.frameSpecification ||
            (orig.orderSpec.isEmpty && orig.frameSpecification == UnspecifiedFrame &&
              spec.frameSpecification == SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
          if (
            w.windowFunction == e.original.windowFunction && orig.partitionSpec == spec.partitionSpec &&
            spec.orderSpec == orig.orderSpec ++ e.suffix && frame
          ) {
            seen += at
            e.original
          } else w
      }
      if (
        seen.toSet != expected.keySet ||
        !normalized(spark.sessionState.executePlan(restored).analyzed).sameResult(normalized(analyzed))
      ) return unchanged
      val result = StatementSnapshots.analyzed(spark, candidate)
      if (
        result.schema == analyzed.schema && !TieOrder
          .findings(spark, result, memo)
          .exists(_.code == TieOrder.WindowCode)
      )
        Completion(candidate, selected, edits.map(_.key))
      else unchanged
    } catch {
      // The normal admission path reports the original refusal if a generated name or expression doesn't bind.
      case _: AnalysisException => unchanged
    }
  }
}
