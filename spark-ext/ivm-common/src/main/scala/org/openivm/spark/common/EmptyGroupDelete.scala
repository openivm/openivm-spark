package org.openivm.spark.common

import java.util.Locale

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  UnresolvedAttribute,
  UnresolvedFunction,
  UnresolvedIdentifier,
  UnresolvedRelation
}
import org.apache.spark.sql.catalyst.expressions.{And, EqualNullSafe, Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{
  Assignment,
  DeleteAction,
  DeleteFromTable,
  InsertAction,
  InsertIntoStatement,
  LogicalPlan,
  MergeIntoTable,
  SubqueryAlias,
  UnresolvedWith,
  UpdateAction
}

import scala.util.Try

/** Recognises an aggregate refresh program's emptied-group cleanup.
  *
  * OpenIVM ends an aggregate program with
  * `DELETE FROM <data> WHERE COALESCE(<c1>, 0) = 0 AND COALESCE(<c2>, 0) = 0 ...` over the view's
  * COUNT-type columns. Each of them counts a subset of the rows that the group's COUNT(*) column
  * counts, so when that COUNT(*) column is one of the conjuncts the statement removes every row
  * whose COUNT(*) is zero. If no later statement writes the target, a second
  * `DELETE ... WHERE <count> = 0` scans the target and finds nothing to remove.
  */
private[spark] object EmptyGroupDelete {

  private val Ident        = """(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)"""
  private val QualifiedRef = s"""($Ident(?:\\s*\\.\\s*$Ident)*)"""
  private val DeleteRe     = s"""(?is)^\\s*DELETE\\s+FROM\\s+$QualifiedRef\\s+WHERE\\s+(.+?)\\s*;?\\s*$$""".r
  private val WriteRe =
    s"""(?is)\\b(?:MERGE\\s+INTO|INSERT\\s+INTO|INSERT\\s+OVERWRITE(?:\\s+TABLE)?|UPDATE|DELETE\\s+FROM)\\s+$QualifiedRef""".r
  private val ConjunctRe = s"""(?is)^\\(?\\s*COALESCE\\s*\\(\\s*($Ident)\\s*,\\s*0\\s*\\)\\s*=\\s*0\\s*\\)?$$""".r
  private val AndRe      = """(?i)\s+AND\s+""".r

  private val UpdateClause = """(?i)\bWHEN\s+MATCHED\s+THEN\s+UPDATE\b""".r
  private val InsertClause = """(?i)\bWHEN\s+NOT\s+MATCHED\s+THEN\s+INSERT\b""".r
  private val MergeInto    = """(?i)\bMERGE\s+INTO\b""".r

  /** A group MERGE that also removes the rows the program's emptied-group cleanup removes.
    *
    * @param index     statement index of the MERGE
    * @param deletes   indices of the program's cleanup deletes it absorbs
    * @param keys      target columns the MERGE matches null-safely
    * @param merge     the MERGE for a target that holds no row the cleanup removes
    * @param stale     the MERGE that also deletes such rows of the target
    * @param staleRows a query that returns a row when the target holds one
    * @param nullGroup a query that returns a row when the MERGE changes a group whose keys are all NULL
    */
  final case class Fold(
      index: Int,
      deletes: Seq[Int],
      keys: Seq[String],
      merge: String,
      stale: String,
      staleRows: String,
      nullGroup: String
  )

  /** Fold the emptied-group cleanup into the program's MERGE of `target`.
    *
    * The cleanup is the program's DELETE of the target, when it is the next statement after the MERGE that reads
    * or writes the target, and the `DELETE ... WHERE <cleanupColumn> = 0` that runs after the program, which
    * requires that no statement after the MERGE reads or writes it. Either removes the rows a predicate P holds
    * for once the MERGE has run. The MERGE must have one unconditional UPDATE and one unconditional INSERT and
    * match on null-safe key equalities. The fold deletes a matched row when P holds for its updated values and
    * skips an insert when P holds for the inserted values. `stale` also deletes an unmatched target row when P
    * holds for it. Each rewrite must parse back to the original MERGE plus exactly those clauses; otherwise this
    * returns None and the program keeps its statements.
    *
    * @param statements    the refresh program, in execution order
    * @param target        the table the program maintains
    * @param cleanupColumn the column of the cleanup that runs after the program, if it runs
    */
  def fold(
      parser: ParserInterface,
      statements: Seq[String],
      target: TableIdentifier,
      cleanupColumn: Option[String]
  ): Option[Fold] = {
    val sql   = statements.map(s => SparkRefreshRewriter.stripExecutionMarker(s).trim.stripSuffix(";").trim)
    val plans = sql.map(text => Try(parser.parsePlan(text)).toOption)
    def named(parts: Seq[String]): Boolean = parts.lastOption.exists(_.equalsIgnoreCase(target.table))
    def isTarget(plan: LogicalPlan): Boolean = relation(plan).exists { parts =>
      named(parts) && (parts.size == 1 || target.database.exists(_.equalsIgnoreCase(parts.init.last)))
    }
    // A statement that does not parse counts as reading the target.
    def touches(index: Int): Boolean = plans(index).forall(plan => names(plan).exists(named))
    def parsesTo(text: String, expected: Expression): Boolean =
      Try(parser.parseExpression(text)).toOption.contains(expected)
    def quote(name: String): String = s"`${name.replace("`", "``")}`"

    val index = plans.zipWithIndex.collect {
      case (Some(plan), i) if mergeOf(plan).exists(m => isTarget(m._2.targetTable)) => i
    } match {
      case Seq(i) => i
      case _      => return None
    }
    val mergeSql  = sql(index)
    val (ctes, m) = plans(index).flatMap(mergeOf).getOrElse(return None)
    val update = m.matchedActions match {
      case Seq(u: UpdateAction) if u.condition.isEmpty => u
      case _                                           => return None
    }
    val insert = m.notMatchedActions match {
      case Seq(i: InsertAction) if i.condition.isEmpty => i
      case _                                           => return None
    }
    if (m.notMatchedBySourceActions.nonEmpty) return None
    val (v, d) = (m.targetTable, m.sourceTable) match {
      case (t: SubqueryAlias, s: SubqueryAlias) => t.alias -> s.alias
      case _                                    => return None
    }

    def qualified(e: Expression, alias: String): Option[String] = e match {
      case UnresolvedAttribute(Seq(q, c)) if q.equalsIgnoreCase(alias) => Some(c)
      case _                                                           => None
    }
    val keys = conjuncts(m.mergeCondition).map {
      case EqualNullSafe(l, r) =>
        (for (k <- qualified(l, v); s <- qualified(r, d)) yield k -> s)
          .orElse(for (k <- qualified(r, v); s <- qualified(l, d)) yield k -> s)
          .getOrElse(return None)
      case _ => return None
    }

    def assigned(assignments: Seq[Assignment]): Option[Map[String, Expression]] = {
      val pairs = assignments.map { a =>
        (a.key match {
          case UnresolvedAttribute(Seq(c))                             => Some(c)
          case UnresolvedAttribute(Seq(q, c)) if q.equalsIgnoreCase(v) => Some(c)
          case _                                                       => None
        }).map(_.toLowerCase(Locale.ROOT) -> a.value)
      }
      if (pairs.exists(_.isEmpty) || pairs.flatten.map(_._1).distinct.size != pairs.size) None
      else Some(pairs.flatten.toMap)
    }
    val updates = assigned(update.assignments).getOrElse(return None)
    val inserts = assigned(insert.assignments).getOrElse(return None)

    val later = (index + 1 until sql.size).filter(touches)
    val programDelete = later.headOption.filter { j =>
      plans(j).exists {
        case delete: DeleteFromTable => isTarget(delete.table)
        case _                       => false
      }
    }
    val supplementary = cleanupColumn.map(c => s"${quote(c)} = 0")
    if (supplementary.isDefined && later.exists(j => !programDelete.contains(j))) return None
    val deleteWhere = programDelete.map { j =>
      (sql(j), plans(j)) match {
        case (DeleteRe(_, where), Some(delete: DeleteFromTable)) if parsesTo(where, delete.condition) => where
        case _                                                                                        => return None
      }
    }
    val cleanup = deleteWhere.toSeq ++ supplementary match {
      case Seq()     => return None
      case Seq(only) => only
      case all       => all.map(p => s"($p)").mkString(" OR ")
    }
    val predicate = Try(parser.parseExpression(cleanup)).getOrElse(return None)
    // The cleanup compares target columns, through COALESCE, with literals. Anything else stays a separate DELETE.
    val opaque = predicate.exists {
      case _: SubqueryExpression => true
      case f: UnresolvedFunction => f.nameParts.map(_.toLowerCase(Locale.ROOT)) != Seq("coalesce")
      case _                     => false
    }
    val refs = predicate.collect { case a: UnresolvedAttribute => a }
    if (opaque || refs.isEmpty || refs.exists(_.nameParts.size != 1)) return None
    val spans = refs.map { ref =>
      span(cleanup, ref)
        .filter { case (from, until) => parsesTo(cleanup.substring(from, until), ref) }
        .getOrElse(return None) -> ref.nameParts.head
    }
    def substitute(replacement: String => Option[String]): Option[String] =
      spans.sortBy(-_._1._1).foldLeft(Option(cleanup)) { case (text, ((from, until), column)) =>
        for (t <- text; r <- replacement(column)) yield t.substring(0, from) + r + t.substring(until)
      }
    def written(e: Expression): Option[String] =
      span(mergeSql, e).map { case (from, until) => s"(${mergeSql.substring(from, until)})" }.filter(parsesTo(_, e))
    def key(column: String): String          = column.toLowerCase(Locale.ROOT)
    def targetColumn(column: String): String = s"${quote(v)}.${quote(column)}"

    val matched   = substitute(c => updates.get(key(c)).fold(Option(targetColumn(c)))(written)).getOrElse(return None)
    val inserted  = substitute(c => inserts.get(key(c)).flatMap(written)).getOrElse(return None)
    val untouched = substitute(c => Some(targetColumn(c))).getOrElse(return None)
    def replaced(value: String => Expression): Expression = predicate.transformUp {
      case a: UnresolvedAttribute if a.nameParts.size == 1 => value(a.nameParts.head)
    }
    val targetAttribute    = (column: String) => UnresolvedAttribute(Seq(v, column))
    val matchedCondition   = replaced(c => updates.getOrElse(key(c), targetAttribute(c)))
    val insertedCondition  = replaced(c => inserts(key(c)))
    val untouchedCondition = replaced(targetAttribute)
    if (
      !parsesTo(matched, matchedCondition) || !parsesTo(inserted, insertedCondition) ||
      !parsesTo(untouched, untouchedCondition)
    ) return None

    // The rewrites keep the text before MERGE INTO, so the common table expressions stay as written.
    val head = MergeInto.findFirstMatchIn(mergeSql).map(_.start).getOrElse(return None)
    val (updateAt, insertAt) =
      (UpdateClause.findAllMatchIn(mergeSql).toList, InsertClause.findAllMatchIn(mergeSql).toList) match {
        case (List(u), List(i)) if head < u.start && u.start < i.start => (u, i)
        case _                                                         => return None
      }
    val insertGuard = s"NOT COALESCE(($inserted), FALSE)"
    val merge = mergeSql.substring(0, updateAt.start) + s"WHEN MATCHED AND ($matched) THEN DELETE " +
      mergeSql.substring(updateAt.start, insertAt.start) + s"WHEN NOT MATCHED AND $insertGuard THEN INSERT" +
      mergeSql.substring(insertAt.end)
    val stale = s"$merge WHEN NOT MATCHED BY SOURCE AND ($untouched) THEN DELETE"
    // A MERGE target's relation records the write privileges its clauses need, so compare its name and alias.
    def sameTarget(plan: LogicalPlan): Boolean = (plan, m.targetTable) match {
      case (a: SubqueryAlias, b: SubqueryAlias) => a.alias == b.alias && relation(a) == relation(b)
      case _                                    => false
    }
    def rewrites(text: String, bySource: Boolean): Boolean =
      Try(parser.parsePlan(text)).toOption.flatMap(mergeOf).exists { case (with2, m2) =>
        with2.isDefined == ctes.isDefined && sameTarget(m2.targetTable) &&
        m2.sourceTable == m.sourceTable && m2.mergeCondition == m.mergeCondition &&
        (m2.matchedActions match {
          case Seq(delete: DeleteAction, u: UpdateAction) =>
            delete.condition.contains(matchedCondition) && u.condition.isEmpty && u.assignments == update.assignments
          case _ => false
        }) &&
        (m2.notMatchedActions match {
          case Seq(i: InsertAction) =>
            i.condition == Try(parser.parseExpression(insertGuard)).toOption && i.assignments == insert.assignments
          case _ => false
        }) &&
        (m2.notMatchedBySourceActions match {
          case Seq()                     => !bySource
          case Seq(delete: DeleteAction) => bySource && delete.condition.contains(untouchedCondition)
          case _                         => false
        })
      }
    if (!rewrites(merge, bySource = false) || !rewrites(stale, bySource = true)) return None

    // The probe reads the MERGE's own source behind the same common table expressions.
    val using  = s"(?is)\\bUSING\\s+(.+?)\\s+(?:AS\\s+)?${java.util.regex.Pattern.quote(d)}\\s+ON\\b".r
    val source = using.findFirstMatchIn(mergeSql.substring(head)).map(_.group(1)).getOrElse(return None)
    val nullGroup = s"${mergeSql.substring(0, head)}SELECT 1 FROM $source ${quote(d)} WHERE " +
      keys.map { case (_, s) => s"${quote(d)}.${quote(s)} IS NULL" }.mkString(" AND ") + " LIMIT 1"
    val probed = Try(parser.parsePlan(nullGroup)).toOption.exists { plan =>
      val (with2, body) = plan match {
        case w: UnresolvedWith => Some(w) -> w.child
        case other             => None    -> other
      }
      with2.isDefined == ctes.isDefined && body.collectFirst {
        case s: SubqueryAlias if s == m.sourceTable => s
      }.isDefined
    }
    if (!probed) return None
    // The stale-row probe resolves the table as the MERGE does.
    val table = relation(m.targetTable).getOrElse(return None).map(quote).mkString(".")
    Some(
      Fold(
        index,
        programDelete.toSeq,
        keys.map(_._1),
        merge,
        stale,
        s"SELECT 1 FROM $table WHERE $cleanup LIMIT 1",
        nullGroup
      )
    )
  }

  private def mergeOf(plan: LogicalPlan): Option[(Option[UnresolvedWith], MergeIntoTable)] = plan match {
    case w: UnresolvedWith =>
      w.child match {
        case m: MergeIntoTable => Some(Some(w) -> m)
        case _                 => None
      }
    case m: MergeIntoTable => Some(None -> m)
    case _                 => None
  }

  private def relation(plan: LogicalPlan): Option[Seq[String]] = plan match {
    case SubqueryAlias(_, r: UnresolvedRelation) => Some(r.multipartIdentifier)
    case r: UnresolvedRelation                   => Some(r.multipartIdentifier)
    case _                                       => None
  }

  /** Every table name a parsed statement reads or writes, including in its common table expressions. */
  private def names(plan: LogicalPlan): Seq[Seq[String]] =
    plan.collectWithSubqueries {
      case r: UnresolvedRelation   => Seq(r.multipartIdentifier)
      case u: UnresolvedIdentifier => Seq(u.nameParts)
      case i: InsertIntoStatement  => names(i.table)
      case w: UnresolvedWith       => w.innerChildren.collect { case p: LogicalPlan => p }.flatMap(names)
    }.flatten

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(l, r) => conjuncts(l) ++ conjuncts(r)
    case other     => Seq(other)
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

  /** True when the last statement of `statements` that writes `targetTable` is an emptied-group
    * delete whose conjuncts include `countColumn`.
    *
    * @param statements  rewritten refresh program, in execution order
    * @param targetTable unqualified name of the table the program maintains
    * @param countColumn column holding the group's COUNT(*)
    */
  def programDeletesEmptyGroups(statements: Seq[String], targetTable: String, countColumn: String): Boolean = {
    val target = normalize(targetTable)
    statements
      .map(SparkRefreshRewriter.stripExecutionMarker)
      .filter(sql => WriteRe.findAllMatchIn(sql).exists(m => lastPart(m.group(1)) == target))
      .lastOption
      .exists {
        case DeleteRe(ref, where) if lastPart(ref) == target =>
          countColumns(where).exists(_.toLowerCase(Locale.ROOT) == normalize(countColumn))
        case _ => false
      }
  }

  private def countColumns(where: String): Set[String] = {
    val columns = AndRe.split(where.trim).toSeq.map(c => ConjunctRe.findFirstMatchIn(c.trim).map(_.group(1)))
    if (columns.forall(_.isDefined)) columns.flatten.map(unquote).toSet else Set.empty
  }

  private def lastPart(ref: String): String =
    normalize(ref.split("""\s*\.\s*(?=(?:[^`]*`[^`]*`)*[^`]*$)""").last)

  private def normalize(ident: String): String = unquote(ident).toLowerCase(Locale.ROOT)

  private def unquote(ident: String): String = {
    val trimmed = ident.trim
    if (trimmed.length >= 2 && trimmed.startsWith("`") && trimmed.endsWith("`"))
      trimmed.substring(1, trimmed.length - 1).replace("``", "`")
    else trimmed
  }
}
