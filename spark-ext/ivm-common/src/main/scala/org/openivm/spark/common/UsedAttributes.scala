package org.openivm.spark.common

import org.apache.spark.sql.catalyst.expressions.{ExprId, Expression, NamedExpression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._

import scala.collection.mutable

/** The attributes an analyzed plan's result depends on, as Spark's column pruning keeps them (#319).
  *
  * A projected, aggregated or window column that nothing above uses does not count, such as one that a `SELECT *` in
  * a CTE or a subquery brings in and a later projection drops. A CTE reference and a UNION ALL use their inputs column
  * by column. DISTINCT, INTERSECT and EXCEPT compare whole rows. Any other operator uses everything it references, and
  * one this does not know uses all of its inputs.
  */
private[spark] object UsedAttributes {

  def apply(plan: LogicalPlan): Set[ExprId] = {
    val nodes       = plan.collectWithSubqueries { case node => node }
    val definitions = nodes.collect { case definition: CTERelationDef => definition.id -> definition }.toMap
    val used        = mutable.HashSet.empty[ExprId]
    def all(input: LogicalPlan): Unit = input.output.foreach(attribute => used += attribute.exprId)
    def subqueries(expression: Expression): Unit = expression.foreach {
      case subquery: SubqueryExpression => all(subquery.plan)
      case _                            => ()
    }
    def use(expression: Expression): Unit = {
      expression.references.foreach(attribute => used += attribute.exprId)
      subqueries(expression)
    }
    def referenced(node: LogicalPlan): Unit = {
      node.references.foreach(attribute => used += attribute.exprId)
      node.expressions.foreach(subqueries)
    }
    def needed(expressions: Seq[NamedExpression]): Seq[NamedExpression] = expressions.filter(e => used(e.exprId))

    all(plan)
    var known = -1
    while (known != used.size) {
      known = used.size
      nodes.foreach {
        case project: Project => needed(project.projectList).foreach(use)
        case aggregate: Aggregate =>
          aggregate.groupingExpressions.foreach(use)
          needed(aggregate.aggregateExpressions).foreach(use)
        case window: Window => needed(window.windowExpressions).foreach(use)
        case union: Union if !union.byName && !union.allowMissingCol =>
          union.output.indices.filter(i => used(union.output(i).exprId)).foreach { i =>
            union.children.foreach(child => used += child.output(i).exprId)
          }
        case reference: CTERelationRef =>
          definitions.get(reference.cteId).foreach { definition =>
            if (reference.output.size != definition.output.size) all(definition)
            else
              reference.output.zip(definition.output).foreach { case (read, defined) =>
                if (used(read.exprId)) used += defined.exprId
              }
          }
        case _: LeafNode => ()
        case whole @ (_: Distinct | _: Intersect | _: Except) =>
          referenced(whole)
          whole.children.foreach(all)
        case node @ (_: Filter | _: Join | _: Sort | _: GlobalLimit | _: LocalLimit | _: Offset | _: Sample |
            _: SubqueryAlias | _: View | _: WithCTE | _: CTERelationDef | _: ResolvedHint | _: Repartition |
            _: RepartitionByExpression | _: RebalancePartitions | _: Generate | _: Expand | _: Deduplicate |
            _: LateralJoin) =>
          referenced(node)
        case node =>
          referenced(node)
          node.children.foreach(all)
      }
    }
    used.toSet
  }
}
