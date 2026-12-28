package org.openivm.spark.commands

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  Expression,
  ExprId,
  NamedExpression,
  SortOrder,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.rules.Rule

/** Test only. Analyzes a window the way Fabric's Spark (3.5.1.5.4) does: a computed sort key, such as an appended
  * struct(*), stays in the window's ordering instead of being computed as `_wN` in a projection below it, and that
  * projection carries every column the key reads.
  */
class InlineWindowSortKeysExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPostHocResolutionRule(_ => InlineWindowSortKeys)
}

object InlineWindowSortKeys extends Rule[LogicalPlan] {
  // Spark computes the key below the window and carries it through the projection right above it.
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithSubqueries {
    case above @ Project(_, w: Window) if w.child.isInstanceOf[Project] =>
      val below    = w.child.asInstanceOf[Project]
      val sortKeys = w.orderSpec.collect { case SortOrder(a: Attribute, _, _, _) => a.exprId }.toSet
      val computed: Map[ExprId, Expression] = below.projectList.collect {
        case a: Alias if a.name.matches("_w\\d+") && sortKeys(a.exprId) => a.exprId -> a.child
      }.toMap
      def inline(order: SortOrder): SortOrder = order.child match {
        case a: Attribute if computed.contains(a.exprId) => order.copy(child = computed(a.exprId))
        case _                                           => order
      }
      if (computed.isEmpty) above
      else {
        val expressions = w.windowExpressions.map(_.transform { case s: WindowSpecDefinition =>
          s.copy(orderSpec = s.orderSpec.map(inline))
        }.asInstanceOf[NamedExpression])
        val used    = AttributeSet(expressions.flatMap(_.references) ++ w.partitionSpec.flatMap(_.references))
        val dropped = computed.keySet.filterNot(id => used.exists(_.exprId == id))
        val kept    = below.projectList.filterNot(e => dropped(e.exprId))
        val read    = AttributeSet(computed.values.flatMap(_.references)) -- AttributeSet(kept.map(_.toAttribute))
        val window = w.copy(
          windowExpressions = expressions,
          orderSpec = w.orderSpec.map(inline),
          child = below.copy(projectList = kept ++ read.toSeq)
        )
        above.copy(projectList = above.projectList.filterNot(e => dropped(e.exprId)), child = window)
      }
  }
}
