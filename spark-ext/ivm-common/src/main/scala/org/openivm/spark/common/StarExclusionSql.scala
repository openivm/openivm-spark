package org.openivm.spark.common

import java.util.Locale

import org.apache.spark.sql.catalyst.analysis.{
  UnresolvedAlias,
  UnresolvedAttribute,
  UnresolvedRelation,
  UnresolvedStar,
  UnresolvedSubqueryColumnAliases
}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, NamedExpression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftSemi, NaturalJoin, UsingJoin}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Except,
  Filter,
  Generate,
  GlobalLimit,
  Intersect,
  Join,
  LocalLimit,
  LogicalPlan,
  Project,
  Sort,
  SubqueryAlias,
  Union,
  UnresolvedWith
}
import org.apache.spark.sql.execution.SparkSqlParser

import scala.util.Try

/** Translates the DuckDB column exclusion `[q.]* EXCEPT (c, ...)` that compiled programs can still contain. Spark 3.5
  * does not parse it and reads `EXCEPT` as its set operator. A FULL OUTER join chain emits it where it rebuilds a
  * source's earlier rows from the source's change view, inside a parenthesized relation with a `LATERAL VIEW`, which
  * neither Spark line accepts.
  *
  * Each exclusion becomes the explicit list of the columns its star covers, read from Spark's parse of the statement.
  * A source table and its `openivm_delta_<source>` change view have the caller's source columns, and a subquery or a
  * CTE has its output names. An exclusion whose columns cannot be proven that way stays as written, so the statement
  * still fails validation instead of running with a guessed column list.
  */
private[common] object StarExclusionSql {

  /** A change view's bookkeeping columns. Change views order them differently, so a star covers them only when its
    * exclusion removes both.
    */
  private val Bookkeeping = Seq("openivm_timestamp", "openivm_multiplicity")
  private val ChangeView  = "(?i)openivm_delta_(.+)".r
  private val QueryStart  = Set("SELECT", "WITH", "FROM", "VALUES", "TABLE", "MAP", "REDUCE")
  private val FromEnd = Set(
    "WHERE",
    "GROUP",
    "HAVING",
    "WINDOW",
    "QUALIFY",
    "ORDER",
    "SORT",
    "CLUSTER",
    "DISTRIBUTE",
    "LIMIT",
    "OFFSET",
    "UNION",
    "EXCEPT",
    "MINUS",
    "INTERSECT"
  )

  def translate(
      sql: String,
      sourceSchemas: Map[String, Seq[String]],
      sourceQualifiedNames: Map[String, String],
      caseSensitive: Boolean
  ): String = {
    val upper = sql.toUpperCase(Locale.ROOT)
    if (!upper.contains("LATERAL") && !upper.contains("EXCEPT") && !upper.contains("EXCLUDE")) return sql
    val lexed = new Lexed(unwrapLateralViews(new Lexed(sql)))
    val found = exclusions(lexed)
    if (found.isEmpty) lexed.sql
    else new Expansion(lexed.sql, found, sourceSchemas, sourceQualifiedNames, caseSensitive).result
  }

  /** A lexed token whose `kind` is `w` (word), `q` (backticked name), `d` (double-quoted), `s` (string), `n` (number)
    * or `p` (a punctuation character).
    */
  private final case class Token(start: Int, end: Int, kind: Char)

  private final class Lexed(val sql: String) {
    val tokens: IndexedSeq[Token] = tokenize(sql)

    def text(t: Int): String = sql.substring(tokens(t).start, tokens(t).end)

    def word(t: Int, keyword: String): Boolean =
      t >= 0 && t < tokens.size && tokens(t).kind == 'w' && text(t).equalsIgnoreCase(keyword)

    def words(t: Int, keywords: Set[String]): Boolean =
      t >= 0 && t < tokens.size && tokens(t).kind == 'w' && keywords.contains(text(t).toUpperCase(Locale.ROOT))

    def symbol(t: Int, c: Char): Boolean =
      t >= 0 && t < tokens.size && tokens(t).kind == 'p' && sql.charAt(tokens(t).start) == c

    def name(t: Int): Boolean = t >= 0 && t < tokens.size && (tokens(t).kind == 'w' || tokens(t).kind == 'q')

    def unquoted(t: Int): String = tokens(t).kind match {
      case 'q' => text(t).drop(1).dropRight(1).replace("``", "`")
      case 'd' => text(t).drop(1).dropRight(1).replace("\"\"", "\"")
      case _   => text(t)
    }

    /** The closing token of each `(` token. */
    val closing: Map[Int, Int] = {
      val pairs = Map.newBuilder[Int, Int]
      var open  = List.empty[Int]
      tokens.indices.foreach { t =>
        if (symbol(t, '(')) open = t :: open
        else if (symbol(t, ')') && open.nonEmpty) {
          pairs += open.head -> t
          open = open.tail
        }
      }
      pairs.result()
    }
  }

  private def tokenize(sql: String): IndexedSeq[Token] = {
    val tokens = IndexedSeq.newBuilder[Token]
    var i      = 0
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (c.isWhitespace) i += 1
      else if (sql.startsWith("--", i)) {
        val newline = sql.indexOf('\n', i)
        i = if (newline < 0) sql.length else newline + 1
      } else if (sql.startsWith("/*", i)) {
        val close = sql.indexOf("*/", i + 2)
        i = if (close < 0) sql.length else close + 2
      } else if (c == '\'' || c == '"' || c == '`') {
        val end = quotedEnd(sql, i)
        tokens += Token(i, end, if (c == '`') 'q' else if (c == '"') 'd' else 's')
        i = end
      } else if (c.isLetterOrDigit || c == '_') {
        var end = i + 1
        while (end < sql.length && (sql.charAt(end).isLetterOrDigit || sql.charAt(end) == '_')) end += 1
        tokens += Token(i, end, if (c.isDigit) 'n' else 'w')
        i = end
      } else {
        tokens += Token(i, i + 1, 'p')
        i += 1
      }
    }
    tokens.result()
  }

  private def quotedEnd(sql: String, start: Int): Int = {
    val quote = sql.charAt(start)
    var i     = start + 1
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (c == '\\' && quote != '`') i += 2
      else if (c != quote) i += 1
      else if (i + 1 < sql.length && sql.charAt(i + 1) == quote) i += 2
      else return i + 1
    }
    sql.length
  }

  /** Removes the parentheses around a FROM clause's only relation when they enclose a `LATERAL VIEW`. Spark accepts a
    * lateral view after the FROM clause's relations, but not inside a parenthesized relation, and the parentheses do
    * not change which rows the clause produces.
    */
  private def unwrapLateralViews(lexed: Lexed): String = {
    import lexed._
    val chars   = sql.toCharArray
    var changed = false
    tokens.indices.foreach { from =>
      val open = from + 1
      if (word(from, "FROM") && symbol(open, '(')) closing.get(open).foreach { close =>
        val relation = !symbol(open + 1, '(') && !words(open + 1, QueryStart)
        var depth    = 0
        val lateral = (open + 1 until close).exists { t =>
          if (symbol(t, '(')) depth += 1
          else if (symbol(t, ')')) depth -= 1
          depth == 0 && word(t, "LATERAL") && word(t + 1, "VIEW")
        }
        val last =
          close + 1 >= tokens.size || symbol(close + 1, ')') || symbol(close + 1, ';') || words(close + 1, FromEnd)
        if (relation && lateral && last) {
          chars(tokens(open).start) = ' '
          chars(tokens(close).start) = ' '
          changed = true
        }
      }
    }
    if (changed) new String(chars) else sql
  }

  /** One `[q.]* EXCEPT (...)`, from its qualifier or star at `start` to just past its closing parenthesis at `end`.
    * `clause` is where `EXCEPT` begins.
    */
  private final case class Exclusion(
      start: Int,
      clause: Int,
      end: Int,
      qualifier: Seq[String],
      qualifierSql: Option[String],
      columns: Seq[String]
  )

  private def exclusions(lexed: Lexed): Seq[Exclusion] = {
    import lexed._
    def columnList(first: Int): Option[(Seq[String], Int)] = {
      val columns = Seq.newBuilder[String]
      var t       = first
      while (t < tokens.size) {
        val column = tokens(t).kind == 'q' || tokens(t).kind == 'd' || (tokens(t).kind == 'w' && !words(t, QueryStart))
        if (!column) return None
        columns += unquoted(t)
        if (symbol(t + 1, ')')) return Some((columns.result(), t + 1))
        if (!symbol(t + 1, ',')) return None
        t += 2
      }
      None
    }
    def qualifier(star: Int): Option[Seq[Int]] =
      if (symbol(star - 1, '.')) {
        if (!name(star - 2)) None
        else {
          var first = star - 2
          while (symbol(first - 1, '.') && name(first - 2)) first -= 2
          Some(first until star - 1 by 2)
        }
      } else if (
        word(star - 1, "SELECT") || word(star - 1, "DISTINCT") || word(star - 1, "ALL") || symbol(star - 1, ',')
      )
        Some(Seq.empty)
      else None
    tokens.indices.flatMap { star =>
      val clause = star + 1
      if (!symbol(star, '*') || !(word(clause, "EXCEPT") || word(clause, "EXCLUDE")) || !symbol(clause + 1, '(')) None
      else
        for {
          (columns, close) <- columnList(clause + 2)
          parts            <- qualifier(star)
        } yield Exclusion(
          start = tokens(parts.headOption.getOrElse(star)).start,
          clause = tokens(clause).start,
          end = tokens(close).end,
          qualifier = parts.map(unquoted),
          qualifierSql = if (parts.isEmpty) None else Some(parts.map(text).mkString(".")),
          columns = columns
        )
    }
  }

  /** A column a star covers. A change view's bookkeeping pair is one column with two names in an unknown order. */
  private final case class Column(names: Seq[String], qualifier: Seq[String])

  /** The CTEs visible at a point of the statement, each with the scope it was defined in. */
  private final case class Scope(ctes: Map[String, (LogicalPlan, Scope)])

  private final class Expansion(
      sql: String,
      found: Seq[Exclusion],
      sourceSchemas: Map[String, Seq[String]],
      sourceQualifiedNames: Map[String, String],
      caseSensitive: Boolean
  ) {
    private def norm(name: String): String = if (caseSensitive) name else name.toLowerCase(Locale.ROOT)

    private val byStart = found.map(exclusion => exclusion.start -> exclusion).toMap
    private val schemas = sourceSchemas.map { case (short, columns) => norm(short) -> columns }
    private val qualified =
      sourceQualifiedNames.map { case (short, name) => norm(short) -> name.split('.').toSeq.map(norm) }
    private val stars    = scala.collection.mutable.Map.empty[Int, (UnresolvedStar, LogicalPlan, Scope)]
    private val expanded = scala.collection.mutable.Map.empty[Int, Option[Seq[Column]]]

    def result: String = {
      val masked = sql.toCharArray
      found.foreach(exclusion => (exclusion.clause until exclusion.end).foreach(i => masked(i) = ' '))
      Try(new SparkSqlParser().parsePlan(new String(masked))).toOption.fold(sql) { plan =>
        visit(plan, Scope(Map.empty))
        found.sortBy(-_.start).foldLeft(sql) { (text, exclusion) =>
          expansion(exclusion.start).fold(text) { columns =>
            text.substring(0, exclusion.start) + render(exclusion, columns) + text.substring(exclusion.end)
          }
        }
      }
    }

    private def render(exclusion: Exclusion, columns: Seq[Column]): String =
      columns
        .map { column =>
          val name = "`" + column.names.head.replace("`", "``") + "`"
          exclusion.qualifierSql.fold(name)(qualifier => s"$qualifier.$name")
        }
        .mkString(", ")

    private def define(scope: Scope, name: String, plan: LogicalPlan): Scope =
      Scope(scope.ctes + (norm(name) -> ((plan, scope))))

    /** Records each exclusion's star with the plan it expands over and the CTEs visible there. */
    private def visit(plan: LogicalPlan, scope: Scope): Unit = plan match {
      case cte: UnresolvedWith =>
        val inner = cte.cteRelations.foldLeft(scope) { (visible, relation) =>
          visit(relation._2, visible)
          define(visible, relation._1, relation._2)
        }
        visit(cte.child, inner)
      case _ =>
        val list = plan match {
          case project: Project     => project.projectList
          case aggregate: Aggregate => aggregate.aggregateExpressions
          case _                    => Nil
        }
        list.foreach {
          case star: UnresolvedStar =>
            star.origin.startIndex
              .filter(byStart.contains)
              .foreach(start => stars(start) = (star, plan.children.head, scope))
          case _ =>
        }
        plan.children.foreach(visit(_, scope))
        plan.expressions.foreach(_.foreach {
          case subquery: SubqueryExpression => visit(subquery.plan, scope)
          case _                            =>
        })
        plan.innerChildren.foreach {
          case inner: LogicalPlan => visit(inner, scope)
          case _                  =>
        }
    }

    private def expansion(start: Int): Option[Seq[Column]] = expanded.get(start) match {
      case Some(columns) => columns
      case None =>
        expanded(start) = None
        val exclusion = byStart(start)
        val columns = stars.get(start).flatMap { case (star, child, scope) =>
          val target = star.target.map(_.map(norm))
          if (target != Some(exclusion.qualifier.map(norm)).filter(_.nonEmpty)) None
          else starColumns(star.target, child, scope).flatMap(exclude(_, exclusion.columns))
        }
        expanded(start) = columns
        columns
    }

    private def exclude(columns: Seq[Column], excluded: Seq[String]): Option[Seq[Column]] = {
      val removed = excluded.map(norm).toSet
      val covered = columns.flatMap(_.names).map(norm).toSet
      val kept    = columns.filterNot(_.names.forall(name => removed.contains(norm(name))))
      val names   = kept.flatMap(_.names).map(norm)
      // DuckDB rejects an exclusion of a column the star does not cover, and each kept column needs a known position.
      if (
        !removed.subsetOf(covered) || kept.isEmpty || kept.exists(_.names.size != 1) ||
        names.distinct.size != names.size
      ) None
      else Some(kept)
    }

    private def starColumns(target: Option[Seq[String]], child: LogicalPlan, scope: Scope): Option[Seq[Column]] =
      output(child, scope).flatMap { columns =>
        target.fold(Option(columns)) { parts =>
          val wanted = parts.map(norm)
          val matched = columns.filter { column =>
            column.qualifier.size >= wanted.size && column.qualifier.takeRight(wanted.size).map(norm) == wanted
          }
          if (matched.isEmpty) None else Some(matched)
        }
      }

    private def output(plan: LogicalPlan, scope: Scope): Option[Seq[Column]] = plan match {
      case alias: SubqueryAlias =>
        val qualifier = alias.identifier.qualifier :+ alias.identifier.name
        output(alias.child, scope).map(_.map(_.copy(qualifier = qualifier)))
      case aliases: UnresolvedSubqueryColumnAliases =>
        Some(aliases.outputColumnNames.map(name => Column(Seq(name), Nil)))
      case relation: UnresolvedRelation => relationColumns(relation.multipartIdentifier, scope)
      case project: Project             => listOutput(project.projectList, project.child, scope)
      case aggregate: Aggregate         => listOutput(aggregate.aggregateExpressions, aggregate.child, scope)
      case generate: Generate if generate.generatorOutput.nonEmpty =>
        output(generate.child, scope).map(_ ++ generate.generatorOutput.map { attribute =>
          Column(Seq(attributeName(attribute)), generate.qualifier.toSeq)
        })
      case join: Join =>
        join.joinType match {
          case LeftSemi | LeftAnti           => output(join.left, scope)
          case _: UsingJoin | _: NaturalJoin => None
          case _ => for (left <- output(join.left, scope); right <- output(join.right, scope)) yield left ++ right
        }
      case union: Union if !union.byName && !union.allowMissingCol => output(union.children.head, scope)
      case intersect: Intersect                                    => output(intersect.left, scope)
      case except: Except                                          => output(except.left, scope)
      case cte: UnresolvedWith =>
        val inner = cte.cteRelations.foldLeft(scope)((visible, relation) => define(visible, relation._1, relation._2))
        output(cte.child, inner)
      case _: Filter | _: Sort | _: Distinct | _: GlobalLimit | _: LocalLimit => output(plan.children.head, scope)
      case _                                                                  => None
    }

    private def attributeName(attribute: Attribute): String = attribute match {
      case unresolved: UnresolvedAttribute => unresolved.nameParts.last
      case other                           => other.name
    }

    private def listOutput(items: Seq[NamedExpression], child: LogicalPlan, scope: Scope): Option[Seq[Column]] =
      items.foldLeft(Option(Seq.empty[Column])) { (prefix, item) =>
        prefix.flatMap(columns => itemOutput(item, child, scope).map(columns ++ _))
      }

    private def itemOutput(item: NamedExpression, child: LogicalPlan, scope: Scope): Option[Seq[Column]] = item match {
      case star: UnresolvedStar =>
        star.origin.startIndex.filter(byStart.contains) match {
          case Some(start) => expansion(start)
          case None        => starColumns(star.target, child, scope)
        }
      case attribute: UnresolvedAttribute => Some(Seq(Column(Seq(attribute.nameParts.last), Nil)))
      case alias: Alias                   => Some(Seq(Column(Seq(alias.name), Nil)))
      case alias: UnresolvedAlias =>
        alias.child match {
          case attribute: UnresolvedAttribute => Some(Seq(Column(Seq(attribute.nameParts.last), Nil)))
          case _                              => None
        }
      case _ => None
    }

    /** A CTE's output, or a source table's or its change view's columns from the caller's schemas. */
    private def relationColumns(parts: Seq[String], scope: Scope): Option[Seq[Column]] = {
      val key = parts.map(norm)
      scope.ctes.get(key.head).filter(_ => key.size == 1) match {
        case Some((definition, definedIn)) => output(definition, definedIn)
        case None =>
          val changeView = key match {
            case Seq(ChangeView(short)) => Some(short)
            case _                      => None
          }
          val short  = changeView.getOrElse(key.last)
          val path   = if (key.size > 1 && key.head == "spark_catalog") key.tail else key
          val source = changeView.nonEmpty || path == Seq(short) || qualified.get(short).contains(path)
          schemas.get(short).filter(_ => source).map { columns =>
            columns.map(column => Column(Seq(column), parts)) ++ changeView.map(_ => Column(Bookkeeping, parts)).toSeq
          }
      }
    }
  }
}
