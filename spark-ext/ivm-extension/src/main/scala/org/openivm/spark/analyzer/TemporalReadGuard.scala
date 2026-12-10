package org.openivm.spark.analyzer

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, UnaryNode, View}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.openivm.spark.commands.TemporalLifecycle
import org.openivm.spark.common.FeatureGate

private[spark] final class TemporalReadGuard(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = if (!FeatureGate.enabled(session)) plan
  else
    plan.transformUpWithSubqueries {
      case alias: SubqueryAlias
          if alias.identifier.qualifier.exists(_.equalsIgnoreCase(TemporalLifecycle.PrivateNamespace)) &&
            !TemporalLifecycle.internalReadAllowed(alias.identifier.name) =>
        throw new IllegalStateException(s"OPENIVM_TEMPORAL_UNAVAILABLE ${alias.identifier}: private temporal relation")
      case view: View
          if view.desc.properties.contains(TemporalLifecycle.Marker) &&
            !TemporalLifecycle.mayAccess(view.desc.properties(TemporalLifecycle.Marker)) =>
        if (plan.isStreaming)
          throw new IllegalStateException(
            "OPENIVM_TEMPORAL_UNAVAILABLE temporal materialized views are not stream sources"
          )
        val generation = view.desc.properties(TemporalLifecycle.Marker)
        val anchor     = view.desc.properties.getOrElse(TemporalLifecycle.Anchor, "")
        val revision   = TemporalLifecycle.admitRead(session, view.desc.identifier, anchor, generation)
        TemporalRead(view, anchor, generation, revision)
      case view: View if !view.isTempView && !view.desc.properties.contains(TemporalLifecycle.Marker) =>
        TemporalLifecycle.verifyUnmarkedRead(session, view.desc.identifier)
        view
      case alias: SubqueryAlias
          if alias.identifier.qualifier.nonEmpty &&
            !alias.child.isInstanceOf[TemporalRead] && !alias.child.isInstanceOf[View] =>
        val qualifier = alias.identifier.qualifier
        TemporalLifecycle.verifyUnmarkedRead(
          session,
          TableIdentifier(alias.identifier.name, qualifier.lastOption, qualifier.dropRight(1).lastOption)
        )
        alias
    }
}

private[spark] final case class TemporalRead(child: LogicalPlan, anchor: String, generation: String, revision: Long)
    extends UnaryNode {
  override def output: Seq[Attribute]                                              = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): TemporalRead = copy(child = newChild)
}

private[spark] final case class TemporalReadExec(child: SparkPlan, anchor: String, generation: String, revision: Long)
    extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def doExecute(): RDD[InternalRow] = {
    TemporalLifecycle.checkRead(anchor, generation, revision)
    val locator = anchor
    val id      = generation
    val version = revision
    child.execute().mapPartitions { rows =>
      TemporalLifecycle.checkRead(locator, id, version)
      rows
    }
  }
  override protected def withNewChildInternal(newChild: SparkPlan): TemporalReadExec = copy(child = newChild)
}

private[spark] object TemporalReadStrategy extends SparkStrategyCompat {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case TemporalRead(child, anchor, generation, revision) =>
      TemporalReadExec(planLater(child), anchor, generation, revision) :: Nil
    case _ => Nil
  }
}

private[spark] object TemporalCacheGuard extends Rule[LogicalPlan] {
  private def includesTemporalRead(plan: SparkPlan): Boolean = plan.exists {
    case _: TemporalReadExec             => true
    case adaptive: AdaptiveSparkPlanExec => includesTemporalRead(adaptive.inputPlan)
    case _                               => false
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val temporalCaches = plan.collectWithSubqueries {
      case cached: InMemoryRelation if includesTemporalRead(cached.cacheBuilder.cachedPlan) => cached
    }
    if (temporalCaches.nonEmpty)
      throw new IllegalStateException("OPENIVM_TEMPORAL_UNAVAILABLE persisted Spark results are not temporal reads")
    plan
  }
}
