package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Expression, UnresolvedWindowExpression, WindowExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  Distinct,
  Filter,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Offset,
  Project,
  Sort,
  SubqueryAlias,
  UnresolvedWith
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
    if (refreshType == RefreshTypeCode.GroupRecompute)
      outerFilter(spark.sessionState.sqlParser.parsePlan(querySql)).foreach { predicate =>
        val recreate =
          if (existing) " Recreate the materialized view with the rewritten definition before refreshing." else ""
        throw new IllegalStateException(
          s"Materialized view ${MvCommandHelper.sqlIdent(name)} cannot safely maintain outer filter (${predicate.sql}) " +
            s"above a DISTINCT or UNION subquery. Move it below DISTINCT or into both UNION inputs.$recreate"
        )
      }

  private def outerFilter(plan: LogicalPlan): Option[Expression] = plan match {
    case Filter(condition, child) if isDistinctSubquery(child) => Some(condition)
    case f: Filter                                             => outerFilter(f.child)
    case p: Project if !p.projectList.exists(_.exists {
          case _: WindowExpression | _: UnresolvedWindowExpression => true
          case _                                                   => false
        }) =>
      outerFilter(p.child)
    case s: Sort           => outerFilter(s.child)
    case l: GlobalLimit    => outerFilter(l.child)
    case l: LocalLimit     => outerFilter(l.child)
    case o: Offset         => outerFilter(o.child)
    case a: SubqueryAlias  => outerFilter(a.child)
    case w: UnresolvedWith => outerFilter(w.child)
    case _                 => None
  }

  // Spark parses UNION (without ALL) as DISTINCT over UNION. Don't follow CTE references across the native projection.
  private def isDistinctSubquery(plan: LogicalPlan): Boolean = plan match {
    case a: SubqueryAlias => isDistinctSubquery(a.child)
    case _: Distinct      => true
    case _                => false
  }
}
