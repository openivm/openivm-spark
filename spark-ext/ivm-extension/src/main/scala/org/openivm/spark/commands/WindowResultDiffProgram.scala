package org.openivm.spark.commands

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

  /** The whole-target program, or None unless the statements are exactly one result-diff scope. */
  def wholeTarget(statements: Seq[String], view: String, target: String): Option[Seq[String]] = {
    val affected                  = s"openivm_affected_$view"
    def name(raw: String): String = raw.stripPrefix("`").stripSuffix("`").replace("``", "`")
    val createRe =
      """(?is)^\s*CREATE\s+OR\s+REPLACE\s+TEMPORARY\s+VIEW\s+(`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)\s+AS\s+(.*)$""".r
    def created(sql: String): Option[(String, String)] =
      createRe.findFirstMatchIn(sql).map(m => name(m.group(1)) -> m.group(2))

    val affectedIdx = statements.indices.filter { i =>
      created(statements(i)).exists { case (viewName, body) =>
        viewName.equalsIgnoreCase(affected) &&
        """(?is)^WITH\s+openivm_window_current\s+AS\s*\(""".r.findFirstIn(body).isDefined &&
        body.contains("openivm_window_previous") && body.contains("EXCEPT ALL") &&
        """(?is)\)\s*openivm_changed_rows\s*$""".r.findFirstIn(body).isDefined
      }
    }
    if (affectedIdx.size != 1) return None

    // `SELECT * FROM <relation> openivm_target WHERE EXISTS (... openivm_affected_v ...)`, with the
    // EXISTS predicate as the whole top-level WHERE clause.
    def unscoped(snapshot: String)(sql: String): Option[String] =
      created(sql).filter(_._1.equalsIgnoreCase(snapshot)).flatMap { case (_, body) =>
        val whereRe = """(?is)\s+openivm_target\s+WHERE\s+EXISTS\s*\(""".r
        whereRe.findAllMatchIn(body).toSeq.lastOption.flatMap { m =>
          val open      = m.end - 1
          val predicate = body.substring(open)
          if (
            closingParen(body, open) == body.length - 1 &&
            """(?is)^\(\s*SELECT\s+1\s+FROM\s+`?""".r.findFirstIn(predicate).isDefined &&
            predicate.toLowerCase(java.util.Locale.ROOT).contains(affected.toLowerCase(java.util.Locale.ROOT)) &&
            """(?is)^SELECT\s+\*\s+FROM\s""".r.findFirstIn(body).isDefined
          ) {
            val relation = body.substring(0, m.start)
            Some(s"CREATE OR REPLACE TEMPORARY VIEW $snapshot AS\n$relation openivm_target")
          } else None
        }
      }
    def single(snapshot: String): Option[(Int, String)] = {
      val found = statements.zipWithIndex.flatMap { case (sql, i) => unscoped(snapshot)(sql).map(i -> _) }
      if (found.size == 1) found.headOption else None
    }
    val (oldIdx, oldSql) = single(s"openivm_old_$view").getOrElse(return None)
    val (newIdx, newSql) = single(s"openivm_new_$view").getOrElse(return None)

    val mergeRe =
      ("""(?is)^\s*MERGE\s+INTO\s+""" + java.util.regex.Pattern.quote(target) +
        """\s+AS\s+v\s+USING\s+`?""" + java.util.regex.Pattern.quote(affected) +
        """`?\s+AS\s+d\s+ON\s+.+\s+WHEN\s+MATCHED\s+THEN\s+DELETE\s*;?\s*$""").r
    val deletes = statements.indices.filter(i => mergeRe.findFirstIn(statements(i)).isDefined)
    if (deletes.size != 1) return None

    // Only those statements and DROPs may name the key view: nothing else depends on it.
    val rewritten = Set(affectedIdx.head, oldIdx, newIdx, deletes.head)
    val dropRe    = """(?is)^\s*DROP\s+VIEW\s+IF\s+EXISTS\s+""".r
    if (
      statements.indices.exists { i =>
        !rewritten.contains(i) && dropRe.findFirstIn(statements(i)).isEmpty &&
        statements(i).toLowerCase(java.util.Locale.ROOT).contains(affected.toLowerCase(java.util.Locale.ROOT))
      }
    ) return None
    if (!(affectedIdx.head < oldIdx && oldIdx < deletes.head && newIdx < deletes.head)) return None

    Some(statements.indices.flatMap { i =>
      if (i == affectedIdx.head) None
      else if (i == oldIdx) Some(oldSql)
      else if (i == newIdx) Some(newSql)
      else if (i == deletes.head) Some(s"DELETE FROM $target")
      else Some(statements(i))
    })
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
