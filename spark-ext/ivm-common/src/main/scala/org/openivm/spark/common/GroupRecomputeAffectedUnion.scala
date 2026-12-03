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

  def shareScans(plan: LogicalPlan, maxPartitions: Int): Option[LogicalPlan] = {
    val repeated = mutable.LinkedHashMap.empty[LogicalPlan, (Int, BigInt)]
    def count(node: LogicalPlan, inUnion: Boolean): Unit = node match {
      case union: Union =>
        union.children.foreach(count(_, inUnion = true))
      case relation: LogicalRelation if inUnion && eligible(relation) =>
        val key = relation.canonicalized
        val count = repeated.get(key).fold(1)(_._1 + 1)
        repeated.update(key, (count, relation.stats.sizeInBytes))
      case other if orderIndependent(other) => other.children.foreach(count(_, inUnion))
      case _ =>
    }
    count(plan, inUnion = false)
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
      def rewrite(node: LogicalPlan, inUnion: Boolean): LogicalPlan = node match {
        case u: Union => u.withNewChildren(u.children.map(rewrite(_, inUnion = true)))
        case relation: LogicalRelation if inUnion && eligible(relation) && shared(relation.canonicalized) =>
          val parts = ((relation.stats.sizeInBytes + (8L << 20) - 1) / (8L << 20)).toInt
          Repartition(math.min(parts, maxPartitions), true, relation)
        case other if orderIndependent(other) =>
          other.withNewChildren(other.children.map(rewrite(_, inUnion)))
        case other => other
      }
      Some(rewrite(plan, inUnion = false))
    }
  }

  private def orderIndependent(plan: LogicalPlan): Boolean = plan match {
    case _: Distinct | _: SubqueryAlias => true
    case a: Aggregate => a.groupingExpressions.nonEmpty && a.expressions.forall(pure)
    case p: Project => p.projectList.forall(pure)
    case f: Filter => pure(f.condition)
    case _ => false
  }

  private def eligible(relation: LogicalRelation): Boolean =
    relation.stats.sizeInBytes > 0 && relation.stats.sizeInBytes <= MaxInputBytes

  private def pure(expression: Expression): Boolean =
    expression.deterministic && !expression.exists {
      case _: SubqueryExpression | _: AggregateExpression => true
      case _ => false
    }
}
