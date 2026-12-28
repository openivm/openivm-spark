package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, Snapshot}
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.delta.sources.DeltaSource
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.streaming.operators.stateful.{StateStoreRestoreExec, StateStoreSaveExec}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.execution.datasources.{DataSource, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2Relation
import org.apache.spark.sql.execution.streaming.runtime.StreamingRelation

import scala.jdk.CollectionConverters._

private[streaming] object StreamingPlanCompatibility {
  def policyReader(
      spark: SparkSession,
      log: DeltaLog,
      options: DeltaOptions,
      snapshot: Snapshot,
      metadataPath: String,
      read: Option[Set[String]] = None
  ): DeltaSource with StreamingDeltaStart =
    new DeltaSource(spark, log, None, options, snapshot, metadataPath) with StreamingDeltaStart {
      override def configuredStart: Option[Long] = getStartingVersion

      // A restart or a backfill sees the columns the stream does not read as they were when it started.
      override protected def checkReadIncompatibleSchemaChanges(
          metadata: Metadata,
          version: Long,
          batchStartVersion: Long,
          batchEndVersionOpt: Option[Long],
          validatedDuringStreamStart: Boolean
      ): Unit =
        super.checkReadIncompatibleSchemaChanges(
          read
            .filter(_ => validatedDuringStreamStart || version < snapshotAtSourceInit.version)
            .fold(metadata)(StreamingRawDelta.throughReadColumns(snapshotAtSourceInit.metadata, metadata, _)),
          version,
          batchStartVersion,
          batchEndVersionOpt,
          validatedDuringStreamStart
        )
    }

  def mapStreamingSources(plan: LogicalPlan)(f: DataSource => DataSource): LogicalPlan =
    plan.transformUp { case r: StreamingRelation => r.copy(dataSource = f(r.dataSource)) }

  def replayFromCommit(plan: LogicalPlan, version: Long): LogicalPlan = plan.transformUp { case r: StreamingRelation =>
    r.copy(dataSource = r.dataSource.copy(options = r.dataSource.options + ("startingVersion" -> version.toString)))
  }

  def enableReset(plan: LogicalPlan, owner: String): LogicalPlan = plan.transformUp {
    case r: StreamingRelation if r.dataSource.className == StreamingRawDelta.Provider =>
      r.copy(dataSource = r.dataSource.copy(options = r.dataSource.options.updated(StreamingDeltaReset.Owner, owner)))
  }

  /** `plan` with each raw Delta source told the columns `read` selects from its output. */
  def withReadColumns(plan: LogicalPlan, read: Seq[Attribute] => Set[String]): LogicalPlan = plan.transformUp {
    case r: StreamingRelation if r.dataSource.className == StreamingRawDelta.Provider =>
      val columns = StreamingRawDelta.encodeColumns(read(r.output))
      r.copy(dataSource =
        r.dataSource.copy(options = r.dataSource.options.updated(StreamingRawDelta.ReadColumns, columns))
      )
  }

  def readsRawDelta(plan: LogicalPlan): Boolean =
    plan.find {
      case r: StreamingRelation => r.dataSource.className == StreamingRawDelta.Provider
      case _                    => false
    }.nonEmpty

  /** `plan` with each Delta stream that reads the change data feed natively read by [[StreamingChangeFeedProvider]]. */
  def withChangeFeedReplay(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case r: StreamingRelation if StreamingChangeFeed.takesOver(r.dataSource.className, r.dataSource.options) =>
      StreamingChangeFeed
        .withPath(r.dataSource.paths, r.dataSource.options, r.dataSource.catalogTable)
        .fold(r) { options =>
          r.copy(dataSource = r.dataSource.copy(className = StreamingChangeFeed.Provider, options = options))
        }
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
