package org.openivm.spark.analyzer

import org.apache.spark.sql.catalyst.analysis.{RelationTimeTravel, UnresolvedRelation, UnresolvedTableOrView}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.PathInputs

/** Resolves the name OpenIVM gives a Delta table that a definition reads by path ([[PathInputs]]) to that path. A scan
  * keeps the name as its alias, so columns qualified by the name still resolve.
  */
private[spark] object ResolvePathInputs extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan =
    plan.resolveOperatorsDown {
      case travel @ RelationTimeTravel(relation: UnresolvedRelation, _, _) if byPath(relation).nonEmpty =>
        SubqueryAlias(relation.multipartIdentifier, travel.copy(relation = byPath(relation).get))
      case relation: UnresolvedRelation if byPath(relation).nonEmpty =>
        SubqueryAlias(relation.multipartIdentifier, byPath(relation).get)
      case target: UnresolvedTableOrView if PathInputs.pathOf(target.multipartIdentifier).nonEmpty =>
        target.copy(multipartIdentifier = Seq("delta", PathInputs.pathOf(target.multipartIdentifier).get.toString))
    }

  private def byPath(relation: UnresolvedRelation): Option[UnresolvedRelation] =
    PathInputs.pathOf(relation.multipartIdentifier).map { path =>
      relation.copy(multipartIdentifier = Seq("delta", path.toString))
    }
}
