package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, UnresolvedAttribute, UnresolvedFunction, UnresolvedStar}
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
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType, MapType, StructType}
import org.openivm.spark.common.{FloatingPointBits, RefreshPolicy, StatementSnapshots, UsedAttributes}

import scala.collection.mutable

/** Completes an ambiguous ROWS order at its call, never at a shared WINDOW declaration. */
private[commands] object StrictWindowOrder {
  final case class Completion(
      sql: String,
      offsets: Set[Int],
      orders: Seq[String],
      columns: Map[Int, Seq[String]] = Map.empty,
      groupedOrders: Seq[String] = Nil
  )
  final case class Span(start: Int, end: Int)
  private final case class Edit(
      call: Span,
      change: Span,
      text: String,
      original: WindowExpression,
      suffix: Seq[SortOrder],
      key: String,
      columns: Seq[String]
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

  // Older registrations stamped the completed SQL's digest but not its field names. Read only
  // identifiers from the stored text; inspect regenerates every term and verifies the exact digest.
  def legacyColumns(
      spark: SparkSession,
      authored: String,
      executed: String,
      offsets: Set[Int]
  ): Map[Int, Seq[String]] = {
    def windows(sql: String): Seq[(Int, WindowExpression)] = {
      val src = new Source(sql)
      val plan =
        spark.sessionState.analyzer.WindowsSubstitution(CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql)))
      plan
        .collectWithSubqueries { case p =>
          p.expressions.flatMap(_.collect { case w: WindowExpression => src.span(w).map(_.start -> w) }.flatten)
        }
        .flatten
        .distinct
        .sortBy(_._1)
    }
    val before = windows(authored)
    val after  = windows(executed)
    if (before.size != after.size) Map.empty
    else
      before
        .zip(after)
        .collect {
          case ((at, original), (_, saved)) if offsets(at) && original.windowFunction == saved.windowFunction =>
            at -> saved.windowSpec.orderSpec
              .drop(original.windowSpec.orderSpec.size)
              .flatMap(_.collect { case a: UnresolvedAttribute =>
                a.nameParts.map(quote).mkString(".")
              })
              .distinct
        }
        .toMap
  }

  private[commands] def storedColumn(p: LogicalPlan, a: Attribute): Boolean = storedSource(p, a).isDefined

  private def storedSource(p: LogicalPlan, a: Attribute): Option[Attribute] =
    if (!p.outputSet.contains(a)) None
    else
      p match {
        case _: LogicalRelation | _: DataSourceV2Relation =>
          if (MvCommandHelper.relationDeltaLogs(p).exists(_.nonEmpty)) Some(a) else None
        case Project(list, child) =>
          list.find(_.exprId == a.exprId).flatMap {
            case x: Attribute           => storedSource(child, x)
            case Alias(x: Attribute, _) => storedSource(child, x)
            case _                      => None
          }
        case s: SubqueryAlias => storedSource(s.child, a)
        case f: Filter        => storedSource(f.child, a)
        case w: Window        => storedSource(w.child, a)
        case j: Join =>
          j.children.flatMap(c => storedSource(c, a)) match {
            case Seq(one) => Some(one)
            case _        => None
          }
        case _ => None
      }

  private def from(p: LogicalPlan): LogicalPlan = p match {
    case w: Window  => from(w.child)
    case p: Project => p.child
    case other      => other
  }

  private def columnName(input: LogicalPlan): Attribute => String = {
    val names = input.output.groupBy(_.name.toLowerCase(java.util.Locale.ROOT))
    a =>
      if (names(a.name.toLowerCase(java.util.Locale.ROOT)).size == 1) quote(a.name)
      else (a.qualifier :+ a.name).map(quote).mkString(".")
  }

  private def terms(
      w: Window,
      saved: Option[Seq[String]],
      live: Set[ExprId],
      legacy: Boolean
  ): Option[(String, Seq[String])] = {
    val input = from(w.child)
    if (!UniqueKeys.starInScope(w.child) || input.output.isEmpty) return None
    val name = columnName(input)
    val columns = saved match {
      case None => input.output.filter(a => legacy || live(a.exprId))
      case Some(written) =>
        val byName = input.output.groupBy(name)
        val found  = written.flatMap(n => byName.get(n).collect { case Seq(a) => a })
        if (found.size != written.size || found.isEmpty || (!legacy && !found.forall(a => live(a.exprId)))) return None
        found
    }
    if (columns.isEmpty) return None
    val selected = columns.map(name)
    if (selected.distinct.size != selected.size) return None
    def bits(id: String, t: DataType): Option[Seq[String]] = t match {
      case FloatType | DoubleType   => Some(Seq(s"${FloatingPointBits.FunctionName}($id)"))
      case t if UniqueKeys.exact(t) => Some(Nil)
      case s: StructType =>
        val fields = s.fields.toIndexedSeq.map(f => bits(s"$id.${quote(f.name)}", f.dataType))
        if (fields.forall(_.isDefined)) Some(fields.flatten.flatten) else None
      case _ => None
    }
    val raw = columns.map(a => bits(name(a), a.dataType))
    if (raw.exists(_.isEmpty)) return None
    val ordered =
      if (columns.forall(a => UniqueKeys.orderable(a.dataType))) Seq(selected.mkString("STRUCT(", ", ", ")"))
      else
        columns.flatMap { a =>
          val id = name(a)
          a.dataType match {
            case m: MapType
                if UniqueKeys.exact(m) && UniqueKeys.orderable(m.keyType) &&
                  UniqueKeys.orderable(m.valueType) && storedColumn(input, a) =>
              Some(s"sort_array(map_entries($id)), map_entries($id)")
            case t if UniqueKeys.orderable(t) => Some(id)
            case _                            => return None
          }
        }
    Some((ordered ++ raw.flatten.flatten).mkString(", ") -> selected)
  }

  // A scoped refresh must be able to renumber its stored rows. A proven exact key separates
  // the rows without ordering by an unrelated measure (or its computed IEEE-bit suffix).
  private def ordinalKey(w: Window, live: Set[ExprId], keys: UniqueKeys): Option[Seq[String]] = {
    if (
      w.partitionSpec.nonEmpty || !w.windowExpressions.forall {
        case Alias(WindowExpression(_: RowNumber, _), _) => true
        case _                                           => false
      }
    ) return None
    val input = from(w.child)
    if (!input.output.exists(a => live(a.exprId) && !UniqueKeys.exact(a.dataType))) return None
    val named  = columnName(input)
    val prefix = w.orderSpec.map(_.child)
    keys
      .outputKeyPositions(input)
      .toSeq
      .sortBy(k => (k.size, k.mkString(",")))
      .flatMap { indices =>
        val key   = indices.map(input.output)
        val extra = key.filterNot(a => prefix.exists(_.semanticEquals(a)))
        if (
          extra.nonEmpty && key.forall(a => UniqueKeys.exact(a.dataType) && UniqueKeys.orderable(a.dataType)) &&
          extra.forall(a => live(a.exprId))
        ) Some(extra.map(named))
        else None
      }
      .headOption
  }

  // A CTE has one authored order even when inlining gives each reader its own ExprIds. A field read by
  // another consumer may extend this copy's order only if reading it forces no otherwise pruned computation.
  private def sharedTerms(
      windows: Seq[Window],
      saved: Option[Seq[String]],
      live: Set[ExprId],
      legacy: Boolean,
      keys: UniqueKeys,
      partitioned: => Boolean
  ): Option[(String, Seq[String])] = {
    if (windows.size == 1) {
      val w = windows.head
      val chosen =
        if (saved.isEmpty && !legacy && w.partitionSpec.isEmpty && partitioned)
          ordinalKey(w, live, keys).flatMap(names => terms(w, Some(names), live, legacy))
        else None
      return chosen.orElse(terms(w, saved, live, legacy))
    }
    val inputs = windows.map(w => from(w.child))
    val schema = inputs.head.schema
    if (!inputs.forall(_.schema == schema)) return None
    // An omitted derived value may already be fixed by these fields (for example a unique upstream winner).
    // The final window proof must still cover every value observed by every copy.
    val wanted = schema.fields.indices.filter(i => inputs.exists(p => live(p.output(i).exprId)))
    val safe =
      wanted.filter(i => legacy || inputs.forall(p => live(p.output(i).exprId) || storedColumn(p, p.output(i))))
    lazy val prior = saved.map { columns =>
      val name = columnName(inputs.head)
      inputs.head.output.map(a => columns.contains(name(a)))
    }
    val key =
      if (safe.size == wanted.size) Nil
      else
        inputs
          .map(keys.outputKeyPositions)
          .reduce(_ intersect _)
          .toSeq
          .filter(_.forall { i =>
            val sources = inputs.map(p => storedSource(p, p.output(i)))
            // Follow aliases to catch reads by a lower window. Never add an unread table key to a fresh order.
            sources.forall(_.isDefined) && prior.fold(legacy || sources.flatten.exists(a => live(a.exprId)))(_(i))
          })
          .sortBy(k => (k.size, k.mkString(",")))
          .headOption
          .getOrElse(Nil)
    val used = (safe ++ key).distinct.sorted
    val choices = windows.zip(inputs).map { case (w, p) =>
      val columns = used.map(p.output)
      terms(w, saved, columns.iterator.map(_.exprId).toSet, legacy)
    }
    choices.distinct match {
      case Seq(one) => one
      case _        => None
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

  private def bitsBound(plan: LogicalPlan, source: Source, expected: Map[Span, Edit]): Boolean = {
    val needed = expected.flatMap { case (span, edit) =>
      val args = edit.suffix.flatMap(_.child match {
        case f: UnresolvedFunction if f.nameParts == Seq(FloatingPointBits.FunctionName) =>
          f.arguments.collect { case a: UnresolvedAttribute => a.nameParts }
        case _ => Nil
      })
      if (args.isEmpty) None else Some(span -> args)
    }
    if (needed.isEmpty) return true
    def path(e: Expression): Seq[String] = e match {
      case a: Attribute      => a.qualifier :+ a.name
      case g: GetStructField => path(g.child) :+ g.child.dataType.asInstanceOf[StructType](g.ordinal).name
      case _                 => Nil
    }
    val checked = plan.collectWithSubqueries { case w: Window =>
      val aliases = UniqueKeys.aliases(w.child)
      w.windowExpressions.flatMap(_.collect { case e: WindowExpression => e }).flatMap(source.span).flatMap { at =>
        needed.get(at).map { args =>
          val keys = w.orderSpec.takeRight(args.size).map(_.child).map {
            case a: Attribute => aliases.getOrElse(a.exprId, a)
            case other        => other
          }
          at -> (keys.size == args.size && keys.zip(args).forall { case (key, names) =>
            FloatingPointBits.input(key).exists(value => path(value).endsWith(names))
          })
        }
      }
    }.flatten
    checked.map(_._1).toSet == needed.keySet && checked.forall(_._2)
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

  private def edit(
      source: Source,
      w: WindowExpression,
      key: String,
      columns: Seq[String],
      parser: ParserInterface
  ): Option[Edit] = {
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
          Some(Edit(call, Span(at, at), insert, w, suffix, key, columns))
        else
          parser.parseExpression(source.text(call)) match {
            case UnresolvedWindowExpression(_, WindowSpecReference(id)) =>
              Seq(quote(id), id).find(source.text(call).endsWith).map { ref =>
                val expanded = source.sql.substring(body.start, at) + insert + source.sql.substring(at, body.end)
                Edit(call, Span(call.end - ref.length, call.end), expanded, w, suffix, key, columns)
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

  def inspect(
      spark: SparkSession,
      sql: String,
      policy: RefreshPolicy,
      forced: Option[Set[Int]] = None,
      savedColumns: Map[Int, Seq[String]] = Map.empty,
      legacy: Boolean = false
  ): Completion = {
    if (policy != RefreshPolicy.IncrementalStrict || !StrictGroupedOrder.mayContain(sql))
      return inspectWindows(spark, sql, policy, forced, savedColumns, legacy)
    val grouped = StrictGroupedOrder.inspect(spark, sql, forced, savedColumns)
    if (grouped.edits.isEmpty) return inspectWindows(spark, sql, policy, forced, savedColumns, legacy)
    val remaining  = forced.map(_ -- grouped.offsets)
    val translated = remaining.map(_.flatMap(grouped.after))
    if (remaining.map(_.size) != translated.map(_.size)) return Completion(sql, Set.empty, Nil)
    val windowFields = savedColumns.flatMap { case (pos, fields) => grouped.after(pos).map(_ -> fields) }
    val windows      = inspectWindows(spark, grouped.sql, policy, translated, windowFields, legacy)
    val original     = windows.offsets.flatMap(grouped.before)
    val selected     = original ++ grouped.offsets
    if (original.size != windows.offsets.size || forced.exists(_ != selected)) Completion(sql, Set.empty, Nil)
    else {
      val columns = windows.columns.flatMap { case (pos, fields) => grouped.before(pos).map(_ -> fields) } ++
        grouped.edits.map(e => e.at.start -> e.columns)
      windows.copy(offsets = selected, groupedOrders = grouped.edits.map(_.key).distinct, columns = columns)
    }
  }

  private def inspectWindows(
      spark: SparkSession,
      sql: String,
      policy: RefreshPolicy,
      forced: Option[Set[Int]],
      savedColumns: Map[Int, Seq[String]],
      legacy: Boolean
  ): Completion = {
    val unchanged = Completion(sql, Set.empty, Nil)
    if (policy != RefreshPolicy.IncrementalStrict || !sql.toUpperCase(java.util.Locale.ROOT).contains("OVER"))
      return unchanged
    val src    = new Source(sql)
    val parser = spark.sessionState.sqlParser
    def parsed(text: String): LogicalPlan =
      spark.sessionState.analyzer.WindowsSubstitution(CTESubstitution(parser.parsePlan(text)))
    try {
      val analyzed         = StatementSnapshots.analyzed(spark, sql)
      val inlined          = TieOrder.inline(analyzed)
      val memo             = new UniqueKeys.Memo(storedMapOrder = true)
      val keys             = new UniqueKeys(spark, memo)
      lazy val live        = UsedAttributes(inlined)
      lazy val partitioned = WindowPartitionKeys.partitioned(inlined)
      keys.registerCtes(inlined)
      val targets = inlined
        .collectWithSubqueries { case w: Window =>
          val sensitive = w.windowExpressions.flatMap(_.collect { case e: WindowExpression if rows(e) => e })
          lazy val needs =
            forced.isDefined || keys.gap(w.child, w.partitionSpec ++ w.orderSpec.map(_.child), star = false).nonEmpty
          for {
            e  <- sensitive
            at <- src.span(e)
            if forced.forall(_(at.start))
          } yield at -> (w -> needs)
        }
        .flatten
        .groupBy(_._1)
        .flatMap { case (at, occurrences) =>
          if (occurrences.exists(_._2._2))
            sharedTerms(occurrences.map(_._2._1), savedColumns.get(at.start), live, legacy, keys, partitioned)
              .map(at -> _)
          else None
        }
      if (targets.isEmpty) return unchanged

      // Spark extracts just one occurrence of repeated expressions in a SELECT. Edit the equivalent calls within
      // that same operator, not a matching call in a different CTE or a subquery with other bindings.
      val edits = parsed(sql)
        .collectWithSubqueries { case p =>
          p.expressions.flatMap(_.collect { case w: WindowExpression => w }).groupBy(identity).values.toSeq.flatMap {
            group =>
              group.flatMap(src.span).flatMap(targets.get).distinct match {
                case Seq((key, columns)) => group.flatMap(edit(src, _, key, columns, parser))
                case _                   => Nil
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
        result.schema == analyzed.schema && bitsBound(result, after, expected) && !TieOrder
          .findings(spark, result, memo)
          .exists(_.code == TieOrder.WindowCode)
      )
        Completion(candidate, selected, edits.map(_.key), edits.map(e => e.call.start -> e.columns).toMap)
      else unchanged
    } catch {
      // The normal admission path reports the original refusal if a generated name or expression doesn't bind.
      case _: AnalysisException => unchanged
    }
  }
}
