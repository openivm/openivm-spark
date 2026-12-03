package org.openivm.spark.common

import org.apache.spark.sql.catalyst.expressions.{Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, LogicalPlan, Project, Repartition, SubqueryAlias, Union}
import org.apache.spark.sql.execution.datasources.LogicalRelation

import scala.collection.mutable

private[spark] object GroupRecomputeAffectedUnion {
  private val MaxInputBytes = BigInt(32L << 20)
  private val MaxSharedBytes = BigInt(64L << 20)
  private val MinReferences = 3

  def shareScans(plan: LogicalPlan, partitions: Int): Option[LogicalPlan] = {
    val repeated = mutable.LinkedHashMap.empty[LogicalPlan, (Int, BigInt)]
    val isCandidate = (child: LogicalPlan) =>
      scanProjection(child) && child.stats.sizeInBytes > 0 && child.stats.sizeInBytes <= MaxInputBytes
    def count(node: LogicalPlan): Unit = node match {
      case union: Union =>
        union.children.filter(isCandidate).foreach { child =>
          val key = child.canonicalized
          val count = repeated.get(key).fold(1)(_._1 + 1)
          repeated.update(key, (count, child.stats.sizeInBytes))
        }
        union.children.foreach(count)
      case other if orderIndependent(other) => other.children.foreach(count)
      case _ =>
    }
    count(plan)
    var budget = MaxSharedBytes
    val shared = repeated.iterator.collect {
      case (key, (count, bytes)) if count >= MinReferences && bytes <= budget =>
        budget -= bytes
        key
    }.toSet
    if (shared.isEmpty) None
    else {
      // Keep every DISTINCT and branch intact. Spark decides whether the new
      // exchanges are physically equivalent within this one query.
      def rewrite(node: LogicalPlan): LogicalPlan = node match {
        case union: Union =>
          union.withNewChildren(union.children.map { child =>
            if (isCandidate(child) && shared(child.canonicalized)) Repartition(partitions, true, child)
            else rewrite(child)
          })
        case other if orderIndependent(other) => other.withNewChildren(other.children.map(rewrite))
        case other => other
      }
      Some(rewrite(plan))
    }
  }

  private def orderIndependent(plan: LogicalPlan): Boolean = plan match {
    case _: Distinct | _: SubqueryAlias => true
    case a: Aggregate => a.groupingExpressions.nonEmpty && a.expressions.forall(pure)
    case p: Project => p.projectList.forall(pure)
    case f: Filter => pure(f.condition)
    case _ => false
  }

  private def scanProjection(plan: LogicalPlan): Boolean = plan match {
    case _: LogicalRelation  => true
    case p: Project          => p.projectList.forall(pure) && scanProjection(p.child)
    case filter: Filter      => pure(filter.condition) && scanProjection(filter.child)
    case alias: SubqueryAlias => scanProjection(alias.child)
    case _                   => false
  }

  private def pure(expression: Expression): Boolean =
    expression.deterministic && !expression.exists {
      case _: SubqueryExpression | _: AggregateExpression => true
      case _ => false
    }
}
