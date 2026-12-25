package org.openivm.spark.compiler

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CreateNamedStruct,
  ExprId,
  Expression,
  ExpressionSet
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, SubqueryAlias, View, Window}

/** The struct sort keys of a window that only repeat what an earlier part of its ordering already fixes: the window's
  * PARTITION BY and the sort keys before them cover a unique key of its input, such as the GROUP BY key of a ranked
  * aggregate. Such a key, typically an appended `struct(*)`, never changes the window's order.
  */
object RedundantSortKeys {

  /** Each struct sort key of `window` by position, with whether it is redundant. */
  def structKeys(window: Window): Seq[(Int, CreateNamedStruct, Boolean)] = {
    val aliases = projected(window.child)
    def source(e: Expression): Expression = e match {
      case a: Attribute if aliases.contains(a.exprId) => aliases(a.exprId)
      case other                                      => other
    }
    val input = window.child.transformUp {
      case alias: SubqueryAlias => alias.child
      case view: View           => view.child
    }
    val keys = Try(input.distinctKeys).getOrElse(Set.empty[ExpressionSet])
    window.orderSpec.zipWithIndex.flatMap { case (order, i) =>
      source(order.child) match {
        case struct: CreateNamedStruct =>
          val prefix = window.partitionSpec ++ window.orderSpec.take(i).map(_.child)
          val fixed  = ExpressionSet(prefix ++ prefix.map(source))
          Some((i, struct, keys.exists(_.forall(fixed.contains))))
        case _ => None
      }
    }
  }

  /** Positions in `window.orderSpec` of the redundant struct sort keys. */
  def positions(window: Window): Set[Int] = structKeys(window).collect { case (i, _, true) => i }.toSet

  // Spark computes a sort key that isn't a column in a projection below the window, as `_w0`.
  private def projected(plan: LogicalPlan): Map[ExprId, Expression] = plan match {
    case project: Project => project.projectList.collect { case alias: Alias => alias.exprId -> alias.child }.toMap
    case window: Window   => projected(window.child)
    case _                => Map.empty
  }
}
