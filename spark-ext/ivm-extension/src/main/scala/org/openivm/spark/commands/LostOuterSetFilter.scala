package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedSubqueryColumnAliases
import org.apache.spark.sql.catalyst.expressions.{Expression, UnresolvedWindowExpression, WindowExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Offset,
  Project,
  RepartitionOperation,
  Sort,
  SubqueryAlias,
  UnresolvedHint,
  UnresolvedWith,
  WithCTE
}
import org.openivm.spark.common.RefreshTypeCode

private[commands] object LostOuterSetFilter {
  def requireSupported(
      spark: SparkSession,
      name: TableIdentifier,
      querySql: String,
      refreshType: Int,
      existing: Boolean = false
  ): Unit =
    if (refreshType == RefreshTypeCode.GroupRecompute) {
      val parsed = spark.sessionState.sqlParser.parsePlan(querySql)
      // An aggregate call in an outer SELECT is a Project until Spark resolves it.
      outerFilter(parsed)
        .filterNot { _ =>
          hasOuterAggregate(spark.sessionState.executePlan(parsed).analyzed)
        }
        .foreach { predicate =>
          val recreate =
            if (existing) " Recreate the materialized view with the rewritten definition before refreshing." else ""
          throw new IllegalStateException(
            s"Materialized view ${MvCommandHelper.sqlIdent(name)} cannot safely maintain outer filter (${predicate.sql}) " +
              s"above a DISTINCT or UNION subquery. Move it below DISTINCT or into both UNION inputs.$recreate"
          )
        }
    }

  private def outerFilter(plan: LogicalPlan): Option[Expression] = plan match {
    case Filter(condition, child) if isDistinctSubquery(child) => Some(condition)
    case other                                                 => outerChild(other).flatMap(outerFilter)
  }

  private def hasOuterAggregate(plan: LogicalPlan): Boolean = plan match {
    case _: Aggregate => true
    case other        => outerChild(other).exists(hasOuterAggregate)
  }

  private def outerChild(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case p: Project if !p.projectList.exists(_.exists {
          case _: WindowExpression | _: UnresolvedWindowExpression => true
          case _                                                   => false
        }) =>
      Some(p.child)
    case f: Filter               => Some(f.child)
    case s: Sort                 => Some(s.child)
    case l: GlobalLimit          => Some(l.child)
    case l: LocalLimit           => Some(l.child)
    case o: Offset               => Some(o.child)
    case a: SubqueryAlias        => Some(a.child)
    case w: UnresolvedWith       => Some(w.child)
    case w: WithCTE              => Some(w.plan)
    case h: UnresolvedHint       => Some(h.child)
    case r: RepartitionOperation => Some(r.child)
    case _                       => None
  }

  // Spark parses UNION (without ALL) as DISTINCT over UNION. Don't follow CTE references across the native projection.
  private def isDistinctSubquery(plan: LogicalPlan): Boolean = plan match {
    case a: SubqueryAlias                   => isDistinctSubquery(a.child)
    case a: UnresolvedSubqueryColumnAliases => isDistinctSubquery(a.child)
    case h: UnresolvedHint                  => isDistinctSubquery(h.child)
    case w: UnresolvedWith                  => isDistinctSubquery(w.child)
    case _: Distinct                        => true
    case _                                  => false
  }
}
