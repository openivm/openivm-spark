package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._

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

  def split(spark: SparkSession, querySql: String, analyzed: LogicalPlan): Option[Split] = {
    val plan = InlineCTE(alwaysInline = true)(analyzed)
    def permitted(e: Expression): Boolean = e.deterministic && !SubqueryExpression.hasSubquery(e) &&
      !e.exists(FullSourceSnapshot.changesWithoutCommit)
    if (!plan.resolved || !hasClock(plan) || plan.exists(_.expressions.exists(e => !permitted(e)))) return None
    val core   = boundary(plan).filter(p => !clockRow(p) && p.output.nonEmpty).getOrElse(return None)
    val parsed = spark.sessionState.sqlParser.parseQuery(querySql)
    def span(p: LogicalPlan): Option[String] = for {
      from <- p.origin.startIndex
      end  <- p.origin.stopIndex if from >= 0 && end >= from && end < querySql.length
    } yield querySql.substring(from, end + 1)
    def start(p: LogicalPlan): Option[Int] = p.origin.startIndex.orElse {
      for {
        line   <- p.origin.line if line >= 1
        column <- p.origin.startPosition if column >= 0
        lines = querySql.split("\n", -1) if line <= lines.length && column <= lines(line - 1).length
      } yield lines.take(line - 1).map(_.length + 1).sum + column
    }
    def definition(p: LogicalPlan): LogicalPlan = p match {
      case s: SubqueryAlias                              => definition(s.child)
      case p: Project if p.projectList == p.child.output => definition(p.child)
      case _                                             => p
    }
    val prefix = parsed match {
      case w: UnresolvedWith =>
        start(w.child).filter(i => i > 0 && i < querySql.length).map(querySql.substring(0, _))
      case _ => None
    }
    def unwrap(p: LogicalPlan): Seq[LogicalPlan] = p match {
      case a: SubqueryAlias => a +: unwrap(a.child)
      case _                => Seq(p)
    }
    val spans = unwrap(core).flatMap(span)
    val ctes = parsed match {
      case w: UnresolvedWith =>
        w.cteRelations.flatMap { r =>
          span(r._2.child).toSeq ++ prefix.map(_ + "SELECT * FROM " + DistinctPresence.quote(r._1))
        }
      case _ => Nil
    }
    val candidates = (spans ++ ctes ++ spans.map("SELECT * FROM " + _)).distinct
    candidates.iterator
      .flatMap { sql =>
        try {
          val candidate = InlineCTE(alwaysInline = true)(
            spark.sessionState.executePlan(spark.sessionState.sqlParser.parseQuery(sql)).analyzed
          )
          if (
            !hasClock(candidate) && layout(candidate) == layout(core) && definition(candidate).sameResult(
              definition(core)
            )
          )
            Some(new Split(sql, core, plan))
          else None
        } catch { case _: AnalysisException => None }
      }
      .take(1)
      .toList
      .headOption
  }
}
