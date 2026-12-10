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
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.openivm.spark.commands.TemporalLifecycle
import org.openivm.spark.common.{FeatureGate, MvProjectionSource}

private[spark] final class TemporalReadGuard(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = if (!FeatureGate.enabled(session)) plan
  else {
    def dependencies(node: LogicalPlan, props: Map[String, String]): LogicalPlan = {
      val roots = TemporalLifecycle.admitDependencies(session, props)
      if (roots.isEmpty) node
      else if (plan.isStreaming)
        throw new IllegalStateException(
          "OPENIVM_TEMPORAL_UNAVAILABLE temporal materialized views are not stream sources"
        )
      else TemporalDependencyRead(node, roots)
    }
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
        val id         = view.desc.identifier
        val relation = id.database.map(db => s"`${db.replace("`", "``")}`.").getOrElse("") +
          s"`${id.table.replace("`", "``")}`"
        val (revision, snapshot) = TemporalLifecycle.admitRead(session, id, anchor, generation)
        TemporalRead(view, TemporalLifecycle.ReadGeneration(relation, generation, anchor, revision), snapshot)
      case view: View if !view.isTempView && !view.desc.properties.contains(TemporalLifecycle.Marker) =>
        TemporalLifecycle.verifyUnmarkedRead(session, view.desc.identifier)
        dependencies(view, view.desc.properties)
      case relation: LogicalRelation =>
        relation.relation match {
          case fs: HadoopFsRelation =>
            fs.location match {
              case index: TahoeFileIndex => dependencies(relation, index.metadata.configuration)
              case _                     => relation
            }
          case _ => relation
        }
      case relation: DataSourceV2Relation =>
        relation.table match {
          case table: DeltaTableV2 =>
            val key   = TemporalLifecycle.DependencyProperty
            val props = Option(table.properties().get(key)).map(key -> _).toMap
            dependencies(relation, props)
          case _ => relation
        }
      case alias: SubqueryAlias
          if alias.identifier.qualifier.nonEmpty &&
            MvProjectionSource.barrier(alias.child).isEmpty && !alias.child.isInstanceOf[View] =>
        val qualifier = alias.identifier.qualifier
        val id        = TableIdentifier(alias.identifier.name, qualifier.lastOption, qualifier.dropRight(1).lastOption)
        TemporalLifecycle.verifyUnmarkedRead(session, id)
        if (id.catalog.forall(_ == "spark_catalog")) dependencies(alias, TemporalLifecycle.catalogProps(session, id))
        else alias
    }
  }
}

private[spark] final case class TemporalRead(
    child: LogicalPlan,
    guard: TemporalLifecycle.ReadGeneration,
    snapshot: MvProjectionSource.PublishedSnapshot
) extends UnaryNode
    with MvProjectionSource.PublicationRead {
  override def checkPublication(): Unit                                            = guard.check()
  override def guardPublication(plan: LogicalPlan): LogicalPlan                    = copy(child = plan)
  override def publicationChild: LogicalPlan                                       = child
  override def output: Seq[Attribute]                                              = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): TemporalRead = copy(child = newChild)
}

private[spark] final case class TemporalDependencyRead(
    child: LogicalPlan,
    guards: Seq[TemporalLifecycle.ReadGeneration]
) extends UnaryNode
    with MvProjectionSource.ReadBarrier {
  override def checkPublication(): Unit                                                      = guards.foreach(_.check())
  override def guardPublication(plan: LogicalPlan): LogicalPlan                              = copy(child = plan)
  override def publicationChild: LogicalPlan                                                 = child
  override def output: Seq[Attribute]                                                        = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): TemporalDependencyRead = copy(child = newChild)
}

private[spark] final case class TemporalReadExec(child: SparkPlan, guards: Seq[TemporalLifecycle.ReadGeneration])
    extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def doExecute(): RDD[InternalRow] = {
    guards.foreach(_.check())
    val fences = guards
    child.execute().mapPartitions { rows =>
      fences.foreach(_.check())
      rows
    }
  }
  override protected def withNewChildInternal(newChild: SparkPlan): TemporalReadExec = copy(child = newChild)
}

private[spark] object TemporalReadStrategy extends SparkStrategyCompat {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case TemporalRead(child, guard, _)         => TemporalReadExec(planLater(child), Seq(guard)) :: Nil
    case TemporalDependencyRead(child, guards) => TemporalReadExec(planLater(child), guards) :: Nil
    case _                                     => Nil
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
