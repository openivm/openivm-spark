package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSource
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.streaming.operators.stateful.{StateStoreRestoreExec, StateStoreSaveExec}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2Relation
import org.apache.spark.sql.execution.streaming.runtime.StreamingRelation

import scala.jdk.CollectionConverters._

private[streaming] object StreamingPlanCompatibility {
  def policyReader(
      spark: SparkSession,
      log: DeltaLog,
      options: DeltaOptions,
      snapshot: Snapshot,
      metadataPath: String
  ): DeltaSource with StreamingDeltaStart =
    new DeltaSource(spark, log, None, options, snapshot, metadataPath) with StreamingDeltaStart {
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
        CompatibleStreamingTable(
          relation.table,
          relation.output,
          relation.options.asCaseSensitiveMap().asScala.toSeq,
          relation.identifier,
          relation.catalog.map(_.name()),
          relation.table.name()
        )
      )
    case LogicalRelation(relation: HadoopFsRelation, output, catalogTable, isStreaming, stream) =>
      stream
        .map(value => CompatibleStreamingDataSource(value, output, catalogTable.map(_.identifier.nameParts), None))
        .orElse(
          Some(CompatibleV1Relation(relation, output, catalogTable.map(_.identifier.nameParts), isStreaming))
        )
    case _ => None
  }
}
