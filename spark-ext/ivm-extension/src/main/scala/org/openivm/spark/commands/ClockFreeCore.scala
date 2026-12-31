package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.openivm.spark.common.SparkRefreshRewriter

/** Splits only a row-wise clock layer. A candidate is not admission: the child still needs its own STRICT verdict,
  * pinned input policies and durable ownership. No SQL is synthesized from expression display strings.
  */
private[commands] object ClockFreeCore {
  final class Split private[ClockFreeCore] (val coreSql: String, val core: LogicalPlan, parent: LogicalPlan) {

    /** `rows` must be the user columns of the proven child generation, in their original order. */
    def bind(rows: LogicalPlan): Option[LogicalPlan] = {
      if (!rows.resolved || layout(rows) != layout(core)) None
      else {
        val columns = rows.output.zip(core.output).map { case (actual, expected) =>
          Alias(actual, expected.name)(
            exprId = expected.exprId,
            qualifier = expected.qualifier,
            explicitMetadata = Some(expected.metadata)
          )
        }
        def replace(p: LogicalPlan): LogicalPlan =
          if (p eq core) Project(columns, rows) else p.withNewChildren(p.children.map(replace))
        Some(replace(parent)).filter(_.resolved)
      }
    }
  }

  private def layout(p: LogicalPlan)            = p.output.map(a => a.name -> a.dataType)
  private def hasClock(p: LogicalPlan): Boolean = p.exists(_.expressions.exists(MaintainedReads.clocked))

  private def clockRow(p: LogicalPlan): Boolean = p match {
    case _: OneRowRelation => true
    case s: SubqueryAlias  => clockRow(s.child)
    case p: Project        => clockRow(p.child)
    case _                 => false
  }

  private def boundary(p: LogicalPlan): Option[LogicalPlan] =
    if (!hasClock(p)) Some(p)
    else
      p match {
        case p: Project       => boundary(p.child)
        case f: Filter        => boundary(f.child)
        case s: SubqueryAlias => boundary(s.child)
        case j: Join if j.joinType == Cross || j.joinType == Inner =>
          if (clockRow(j.left) && hasClock(j.left)) boundary(j.right)
          else if (clockRow(j.right) && hasClock(j.right)) boundary(j.left)
          else None
        case _ => None
      }

  def split(spark: SparkSession, querySql: String, analyzed: LogicalPlan): Option[Split] =
    split(
      spark,
      querySql,
      analyzed,
      sql => {
        val candidate = spark.sessionState.executePlan(spark.sessionState.sqlParser.parseQuery(sql)).analyzed
        Some(candidate).filter(_.exists(WindowRefreshSources.identifier(_).isDefined))
      }
    )

  /** The supplied analyzer must prove each candidate reads the journaled inputs, not the live catalog.
    * Schema-only bindings need not carry a catalog table on their leaves. None never retries live.
    */
  def split(
      spark: SparkSession,
      querySql: String,
      analyzed: LogicalPlan,
      analyzeCore: String => Option[LogicalPlan]
  ): Option[Split] = {
    val plan = InlineCTE(alwaysInline = true)(analyzed)
    def permitted(e: Expression): Boolean = e.deterministic && !SubqueryExpression.hasSubquery(e) &&
      !e.exists(FullSourceSnapshot.changesWithoutCommit)
    if (!plan.resolved || !hasClock(plan) || plan.exists(_.expressions.exists(e => !permitted(e)))) return None
    val core = boundary(plan)
      .filter { p =>
        val names = p.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
        names.nonEmpty && names.distinct == names
      }
      .getOrElse(return None)
    val parsed =
      try spark.sessionState.sqlParser.parseQuery(querySql)
      catch { case _: AnalysisException => return None }
    def start(p: LogicalPlan): Option[Int] = p.origin.startIndex.orElse {
      for {
        line   <- p.origin.line if line >= 1
        column <- p.origin.startPosition if column >= 0
        lines = querySql.split("\n", -1) if line <= lines.length && column <= lines(line - 1).length
      } yield lines.take(line - 1).map(_.length + 1).sum + column
    }
    def span(p: LogicalPlan): Option[String] = {
      val offsets = for {
        from <- p.origin.startIndex
        end  <- p.origin.stopIndex if from >= 0 && end >= from && end < querySql.length
      } yield querySql.substring(from, end + 1)
      offsets.orElse(start(p).flatMap { i =>
        val open = querySql.lastIndexWhere(c => !c.isWhitespace, i - 1)
        if (open < 0 || querySql(open) != '(') None
        else {
          val close = SparkRefreshRewriter.findMatchingCloseParen(querySql, open)
          if (close > i) Some(querySql.substring(i, close)) else None
        }
      })
    }
    def definition(p: LogicalPlan): LogicalPlan = p match {
      case s: SubqueryAlias                              => definition(s.child)
      case p: Project if p.projectList == p.child.output => definition(p.child)
      case _                                             => p
    }
    def unwrap(p: LogicalPlan): Seq[LogicalPlan] = p match {
      case a: SubqueryAlias => a +: unwrap(a.child)
      case _                => Seq(p)
    }
    val spans = unwrap(core).filter(_.origin.sqlText.contains(querySql)).flatMap(span)
    val ctes = parsed match {
      case w: UnresolvedWith =>
        // Spark 3.5's Aggregate origin may point to GROUP BY, not the start of SELECT. Follow the parsed
        // CTE names from the start of WITH and the matching delimiters; never search literals for SQL.
        def skip(i: Int): Int = i + querySql.view.drop(i).takeWhile(_.isWhitespace).size
        val first             = skip(0)
        var cursor            = if (querySql.regionMatches(true, first, "WITH", 0, 4)) Some(skip(first + 4)) else None
        def nextBody(name: String): Option[String] = {
          val found = for {
            i <- cursor
            spelling <- Seq(DistinctPresence.quote(name), name).find(k =>
              querySql.regionMatches(true, i, k, 0, k.length)
            )
            open <- SparkRefreshRewriter.cteBodyOpen(querySql, i + spelling.length)
            close = SparkRefreshRewriter.findMatchingCloseParen(querySql, open) if close > open
          } yield (querySql.substring(open + 1, close), skip(close + 1))
          cursor = found.collect { case (_, i) if i < querySql.length && querySql(i) == ',' => skip(i + 1) }
          found.map(_._1)
        }
        var prior = Vector.empty[(String, String, Set[String])]
        w.cteRelations.flatMap { r =>
          val body = r._2.child
          val refs = body.collect {
            case u: UnresolvedRelation if u.multipartIdentifier.size == 1 => u.multipartIdentifier.head
          }
          val needed = prior
            .collect { case (name, _, deps) if refs.exists(spark.sessionState.conf.resolver(_, name)) => deps + name }
            .flatten
            .toSet
          nextBody(r._1).orElse(span(body)).map { text =>
            val dependencies = prior.collect {
              case (name, sql, _) if needed(name) => DistinctPresence.quote(name) + " AS (" + sql + ")"
            }
            prior :+= ((r._1, text, needed))
            if (dependencies.isEmpty) text else dependencies.mkString("WITH ", ", ", " ") + text
          }
        }
      case _ => Nil
    }
    val candidates = (spans ++ ctes ++ spans.map("SELECT * FROM " + _)).distinct
    candidates.iterator
      .flatMap { sql =>
        try {
          analyzeCore(sql).filter(_.resolved).map(InlineCTE(alwaysInline = true)(_)).collect {
            case candidate
                if !hasClock(candidate) && layout(candidate) == layout(core) &&
                  definition(candidate).sameResult(definition(core)) =>
              new Split(sql, core, plan)
          }
        } catch { case _: AnalysisException => None }
      }
      .take(1)
      .toList
      .headOption
  }
}
