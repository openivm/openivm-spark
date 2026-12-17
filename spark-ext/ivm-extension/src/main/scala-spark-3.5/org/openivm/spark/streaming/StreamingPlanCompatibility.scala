package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSource
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.streaming.{StateStoreRestoreExec, StateStoreSaveExec}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2Relation
import org.apache.spark.sql.execution.streaming.StreamingRelation

private[streaming] object StreamingPlanCompatibility {
  def policyReader(
      spark: SparkSession,
      log: DeltaLog,
      options: DeltaOptions,
      snapshot: Snapshot,
      metadataPath: String
  ): DeltaSource with StreamingDeltaStart =
    new DeltaSource(spark, log, options, snapshot, metadataPath) with StreamingDeltaStart {
      override def configuredStart: Option[Long] = getStartingVersion
    }

  def replayFromCommit(plan: LogicalPlan, version: Long): LogicalPlan = plan.transformUp { case r: StreamingRelation =>
    r.copy(dataSource = r.dataSource.copy(options = r.dataSource.options + ("startingVersion" -> version.toString)))
  }

  def enableReset(plan: LogicalPlan, owner: String): LogicalPlan = plan.transformUp {
    case r: StreamingRelation if r.dataSource.className == StreamingRawDelta.Provider =>
      r.copy(dataSource = r.dataSource.copy(options = r.dataSource.options.updated(StreamingDeltaReset.Owner, owner)))
  }

  def initialRestore(plan: SparkPlan, keys: Seq[Attribute]): Option[SparkPlan] = plan match {
    case r: StateStoreRestoreExec if r.stateInfo.exists(_.storeVersion == 0L) && r.keyExpressions == keys =>
      Some(r.child)
    case _ => None
  }

  def appendStateKeys(plan: SparkPlan): Option[Seq[Attribute]] = plan match {
    case s: StateStoreSaveExec if s.outputMode.contains(OutputMode.Append()) && s.stateInfo.nonEmpty =>
      Some(s.keyExpressions)
    case _ => None
  }

  def extract(plan: LogicalPlan): Option[CompatibleStreamingPlan] = plan match {
    case relation: StreamingRelation =>
      Some(CompatibleV1StreamingRelation(relation.dataSource, relation.sourceName, relation.output))
    case relation: StreamingDataSourceV2Relation =>
      Some(
        CompatibleStreamingDataSource(
          relation.stream,
          relation.output,
          relation.identifier.map { identifier =>
            relation.catalog.map(_.name()).toSeq ++ identifier.namespace().toSeq :+ identifier.name()
          },
          relation.identifier
        )
      )
    case LogicalRelation(relation: HadoopFsRelation, output, catalogTable, isStreaming) =>
      Some(CompatibleV1Relation(relation, output, catalogTable.map(_.identifier.nameParts), isStreaming))
    case _ => None
  }
}
