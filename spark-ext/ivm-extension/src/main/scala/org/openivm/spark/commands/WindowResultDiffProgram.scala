package org.openivm.spark.commands

import org.openivm.spark.common.SparkRefreshRewriter.{NullSafePartitionMembership, RecomputeSnapshot}

/** Native result-diff window programs rewritten as whole-target recomputes.
  *
  * When the native compiler cannot prove which source columns determine a window's
  * partition key (a join to a dimension on a non-key column, for instance), it scopes the
  * refresh by diffing the whole recomputed result against the whole stored target:
  *
  * {{{
  * CREATE OR REPLACE TEMPORARY VIEW openivm_affected_v AS
  *   WITH openivm_window_current AS (<query>), openivm_window_previous AS (<target>)
  *   SELECT DISTINCT <keys> FROM (<current EXCEPT ALL previous> UNION ALL <previous EXCEPT ALL current>) ...
  * CREATE OR REPLACE TEMPORARY VIEW openivm_old_v AS SELECT * FROM <target> openivm_target WHERE EXISTS (<affected>)
  * CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS SELECT * FROM (<query>) openivm_target WHERE EXISTS (<affected>)
  * MERGE INTO <target> AS v USING openivm_affected_v AS d ON <keys match> WHEN MATCHED THEN DELETE
  * INSERT INTO <target> SELECT * FROM openivm_new_v
  * }}}
  *
  * On Spark every statement re-evaluates the whole query, and the key diff also scans and
  * shuffles the whole target, so the program costs several full recomputes. Dropping the
  * key scope gives the whole-target program (old and new snapshots unfiltered, a whole
  * DELETE, the same INSERT), which recomputes once and is exact by construction: it is
  * the full recompute the key scope only narrows. The Spark whole-target fast paths then
  * apply to it unchanged.
  */
private[commands] object WindowResultDiffProgram {

  private case class Scope(
      affected: (Int, RecomputeSnapshot),
      old: (Int, String),
      current: (Int, String),
      delete: Int
  )

  /** The whole-target program, or None unless the statements are exactly one result-diff scope. */
  def wholeTarget(statements: Seq[String], view: String, target: String): Option[Seq[String]] =
    scope(statements, view, target).map { plan =>
      statements.indices.flatMap { i =>
        if (i == plan.affected._1) None
        else if (i == plan.old._1) Some(plan.old._2)
        else if (i == plan.current._1) Some(plan.current._2)
        else if (i == plan.delete) Some(s"DELETE FROM $target")
        else Some(statements(i))
      }
    }

  /** Both target writes use the same result-diff key set. */
  def affectedSnapshot(
      statements: Seq[String],
      view: String,
      target: String
  ): Option[(Int, RecomputeSnapshot)] = scope(statements, view, target).map(_.affected)

  final case class SharedCurrent(
      affected: Int,
      old: Int,
      replacement: Int,
      query: String,
      affectedSql: String,
      replacementSql: String,
      previousQuery: Option[(String, Seq[String])]
  )

  /** Both arms of the native EXCEPT ALL share these input bags. */
  private def previousBag(diff: String, afterCurrent: Int, unscopedOld: String): Option[(String, Seq[String])] = {
    val prefix     = """(?is)\s*,\s*openivm_window_previous\s+AS\s*\(""".r
    val current    = """SELECT \* FROM openivm_window_current"""
    val prior      = """SELECT \* FROM openivm_window_previous"""
    val identifier = """`?[A-Za-z_][A-Za-z_0-9]*`?"""
    val tail = (
      raw"""(?is)^\s*SELECT DISTINCT ($identifier(?:\s*,\s*$identifier)*)\s+FROM\s*\(""" +
        raw"""\($current EXCEPT ALL $prior\)\s+UNION ALL\s+\($prior EXCEPT ALL $current\)""" +
        """\)\s+openivm_changed_rows\s*$"""
    ).r
    val select = "SELECT * FROM "
    val query  = unscopedOld.substring(unscopedOld.indexOf('\n') + 1)
    if (!query.startsWith(select) || !query.endsWith(" openivm_target")) return None
    val relation = query.stripPrefix(select).stripSuffix(" openivm_target")
    val source   = s" FROM $relation openivm_old_rows"
    for {
      p <- prefix.findPrefixMatchOf(diff.substring(afterCurrent))
      from = afterCurrent + p.end
      end  = closingParen(diff, from - 1)
      if end >= 0
      keys <- tail.findFirstMatchIn(diff.substring(end + 1))
      prev = diff.substring(from, end)
      if prev == s"SELECT *$source" || (prev.startsWith("SELECT *, ") && prev.endsWith(source))
    } yield query -> keys.group(1).split(",").toSeq.map(_.trim.stripPrefix("`").stripSuffix("`"))
  }

  /** Reuse one evaluation when the diff and the replacement contain the same query. */
  def shareCurrent(
      statements: Seq[String],
      view: String,
      target: String,
      snapshot: String
  ): Option[SharedCurrent] = scope(statements, view, target).flatMap { plan =>
    val replacement = statements(plan.current._1)
    val start       = """(?is)\bAS\s+SELECT\s+\*\s+FROM\s*\(""".r
    val diffStart   = """(?is)^WITH\s+openivm_window_current\s+AS\s*\(""".r
    val diff        = plan.affected._2.body
    for {
      q <- start.findFirstMatchIn(replacement)
      end = closingParen(replacement, q.end - 1)
      if end >= 0
      x <- diffStart.findPrefixMatchOf(diff)
      diffEnd = closingParen(diff, x.end - 1)
      if diffEnd >= 0
      query = replacement.substring(q.end, end)
      from  = diff.substring(x.end, diffEnd)
      // The native diff may add representation columns, such as the sign of zero.
      shared =
        if (from == query) Some(s"SELECT * FROM ${snapshot}")
        else {
          val source = s"($query) openivm_current_rows"
          if (from.startsWith("SELECT ") && from.endsWith(source) && from.indexOf(source) == from.lastIndexOf(source))
            Some(from.stripSuffix(source) + s"${snapshot} openivm_current_rows")
          else None
        }
      current <- shared
    } yield SharedCurrent(
      plan.affected._1,
      plan.old._1,
      plan.current._1,
      query,
      diff.substring(0, x.end) + current + diff.substring(diffEnd),
      replacement.substring(0, q.end - 1) + snapshot + replacement.substring(end + 1),
      previousBag(diff, diffEnd + 1, plan.old._2)
    )
  }

  final case class CompositeKeys(index: Int, delete: Int, view: String, columns: Seq[String])

  /** The same composite key must constrain both snapshots and the target DELETE. */
  def compositeKeys(statements: Seq[String], view: String, target: String): Option[CompositeKeys] =
    scope(statements, view, target).flatMap { plan =>
      import java.util.regex.Pattern.quote
      val affected   = s"openivm_affected_$view"
      val current    = s"openivm_new_$view"
      val identifier = "`?([A-Za-z_][A-Za-z_0-9_]*)`?"
      def columns(predicate: String, left: String, right: String): Option[Seq[String]] = {
        val comparison = s"(?i)^$left\\.$identifier\\s*<=>\\s*$right\\.$identifier$$".r
        val terms      = predicate.trim.split("(?i)\\s+AND\\s+").toSeq
        val keys       = terms.collect { case comparison(a, b) if a == b => b }
        if (keys.size > 1 && keys.size == terms.size && keys.distinct.size == keys.size) Some(keys) else None
      }
      val delete = """(?is)\bON\s+(.+)\s+WHEN\s+MATCHED\s+THEN\s+DELETE\s*;?\s*$""".r
      val filter =
        (s"(?is)\\bopenivm_target\\s+WHERE\\s+EXISTS\\s*\\(\\s*SELECT\\s+1\\s+FROM\\s+`?${quote(affected)}`?\\s+" +
          "(?:AS\\s+)?openivm_aff\\s+WHERE\\s+(.+?)\\s*\\)\\s*;?\\s*$").r
      val insert =
        (s"(?is)^\\s*INSERT\\s+INTO\\s+${quote(target)}\\s+SELECT\\s+\\*\\s+FROM\\s+`?${quote(current)}`?\\s*;?\\s*$$").r
      for {
        d    <- delete.findFirstMatchIn(statements(plan.delete))
        keys <- columns(d.group(1), "d", "v")
        if Seq(plan.old._1, plan.current._1).forall { index =>
          filter
            .findFirstMatchIn(statements(index))
            .flatMap(m => columns(m.group(1), "openivm_aff", "openivm_target"))
            .exists(_.toSet == keys.toSet)
        }
        if statements.lift(plan.delete + 1).exists(insert.pattern.matcher(_).matches())
      } yield CompositeKeys(plan.affected._1, plan.delete, affected, keys)
    }

  private def scope(statements: Seq[String], view: String, target: String): Option[Scope] = {
    val affected                  = s"openivm_affected_$view"
    def name(raw: String): String = raw.stripPrefix("`").stripSuffix("`").replace("``", "`")
    val createRe =
      """(?is)^\s*CREATE\s+OR\s+REPLACE\s+TEMPORARY\s+VIEW\s+(`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)\s+AS\s+(.*)$""".r
    def created(sql: String): Option[(String, String)] =
      createRe.findFirstMatchIn(sql).map(m => name(m.group(1)) -> m.group(2))

    val affectedStages = statements.zipWithIndex.flatMap { case (sql, index) =>
      created(sql).collect {
        case (viewName, body)
            if viewName.equalsIgnoreCase(affected) &&
              """(?is)^WITH\s+openivm_window_current\s+AS\s*\(""".r.findFirstIn(body).isDefined &&
              body.contains("openivm_window_previous") && body.contains("EXCEPT ALL") &&
              """(?is)\)\s*openivm_changed_rows\s*$""".r.findFirstIn(body).isDefined =>
          index -> RecomputeSnapshot(viewName, body)
      }
    }
    if (affectedStages.size != 1) return None
    val affectedStage = affectedStages.head
    val affectedIndex = affectedStage._1

    // Native uses EXISTS for tuples and IN plus a separate NULL probe for a single key.
    // In either form require the entire WHERE to be the affected-key restriction.
    def unscoped(snapshot: String)(sql: String): Option[(String, Option[String])] =
      created(sql).filter(_._1.equalsIgnoreCase(snapshot)).flatMap { case (_, body) =>
        val whereRe = """(?is)\s+openivm_target\s+WHERE\s+(EXISTS\s*)?(?=\()""".r
        whereRe.findAllMatchIn(body).toSeq.lastOption.flatMap { m =>
          val predicate  = body.substring(m.end)
          val relation   = body.substring(0, m.start)
          val unfiltered = s"CREATE OR REPLACE TEMPORARY VIEW $snapshot AS\n$relation openivm_target"
          if (
            closingParen(body, m.end) != body.length - 1 ||
            """(?is)^SELECT\s+\*\s+FROM\s""".r.findFirstIn(body).isEmpty
          ) None
          else if (m.group(1) != null)
            if (
              """(?is)^\(\s*SELECT\s+1\s+FROM\s+`?""".r.findFirstIn(predicate).isDefined &&
              predicate.toLowerCase(java.util.Locale.ROOT).contains(affected.toLowerCase(java.util.Locale.ROOT))
            ) Some(unfiltered -> None)
            else None
          else
            predicate match {
              case NullSafePartitionMembership(column, key, source)
                  if name(column) == name(key) && name(source).equalsIgnoreCase(affected) =>
                Some(unfiltered -> Some(name(key)))
              case _ => None
            }
        }
      }
    def single(snapshot: String): Option[(Int, String, Option[String])] = {
      val found = statements.zipWithIndex.flatMap { case (sql, i) =>
        unscoped(snapshot)(sql).map { case (query, key) => (i, query, key) }
      }
      if (found.size == 1) found.headOption else None
    }
    val (oldIdx, oldSql, oldKey) = single(s"openivm_old_$view").getOrElse(return None)
    val (newIdx, newSql, newKey) = single(s"openivm_new_$view").getOrElse(return None)
    if (oldKey != newKey) return None

    val mergeRe =
      ("""(?is)^\s*MERGE\s+INTO\s+""" + java.util.regex.Pattern.quote(target) +
        """\s+AS\s+v\s+USING\s+`?""" + java.util.regex.Pattern.quote(affected) +
        """`?\s+AS\s+d\s+ON\s+.+\s+WHEN\s+MATCHED\s+THEN\s+DELETE\s*;?\s*$""").r
    val deletes = statements.indices.filter(i => mergeRe.findFirstIn(statements(i)).isDefined)
    if (deletes.size != 1) return None

    // Only those statements and DROPs may name the key view: nothing else depends on it.
    val rewritten = Set(affectedIndex, oldIdx, newIdx, deletes.head)
    val dropRe    = """(?is)^\s*DROP\s+VIEW\s+IF\s+EXISTS\s+""".r
    if (
      statements.indices.exists { i =>
        !rewritten.contains(i) && dropRe.findFirstIn(statements(i)).isEmpty &&
        statements(i).toLowerCase(java.util.Locale.ROOT).contains(affected.toLowerCase(java.util.Locale.ROOT))
      }
    ) return None
    if (!(affectedIndex < oldIdx && oldIdx < deletes.head && newIdx < deletes.head)) return None

    Some(Scope(affectedStage, oldIdx -> oldSql, newIdx -> newSql, deletes.head))
  }

  /** Index of the parenthesis closing the one at `open`, skipping quoted text; -1 if unbalanced. */
  private def closingParen(sql: String, open: Int): Int = {
    var depth = 0
    var i     = open
    var quote = 0.toChar
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (quote != 0) {
        if (c == quote) {
          if (i + 1 < sql.length && sql.charAt(i + 1) == quote) i += 1 else quote = 0.toChar
        }
      } else
        c match {
          case '\'' | '`' | '"' => quote = c
          case '('              => depth += 1
          case ')' =>
            depth -= 1
            if (depth == 0) return i
          case _ => ()
        }
      i += 1
    }
    -1
  }
}
