package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.commands.{DeltaInputPlan, RetainedProjection}
import org.openivm.spark.common.DeltaSourcePolicy

/** A command-local binding. Versions are observations, not permission to change the source,
  * checkpoint, storage roots, or retained shape while a writer is running.
  */
private[streaming] final class StreamingInputScope private (
    val scope: DeltaInputPlan.Scope,
    val projections: Map[String, RetainedProjection],
    target: String,
    checkpoint: String,
    inputs: Seq[DeltaInputPlan.Source]
) {
  def verify(spark: SparkSession): Unit = {
    scope.verifyRoots(spark)
    inputs.foreach { source =>
      val snapshot = DeltaLog.forTable(spark, new Path(source.path)).update()
      if (
        snapshot.version < source.version || snapshot.metadata.id != source.tableId ||
        snapshot.schema != source.schema ||
        DeltaSourcePolicy.isManaged(spark, source.path, source.tableId) != source.managed
      )
        StreamingTableErrors.invalid("Delta input identity, schema or ownership changed after scope validation")
    }
  }

  def verifyTarget(spark: SparkSession, owner: String, path: String): Unit =
    if (owner != target || StreamingInputScope.checkpointPath(spark, path) != checkpoint)
      StreamingTableErrors.invalid("Streaming target or checkpoint changed after scope validation")

  def verifyRetention(spark: SparkSession, owned: StreamingTableTarget): Unit = {
    verify(spark)
    val current = StreamingTableMetadata.resolveDeltaTarget(spark, owned.name, requireTableIdMarker = true)
    verifyTarget(spark, current.identity, current.dataPath)
    if (current.tableId != owned.tableId || current.deltaTableId != owned.deltaTableId)
      StreamingTableErrors.invalid("Streaming target changed generation before a retained lookup write")
  }
}

private[streaming] object StreamingInputScope {
  private def checkpointPath(spark: SparkSession, path: String): String =
    StreamingTableMetadata.normalizePath(spark, new Path(path, StreamingTableMetadata.CheckpointDirectory))

  def prepare(
      spark: SparkSession,
      spec: StreamingTableSpec,
      analyzed: LogicalPlan,
      identity: String,
      plannedPath: Option[String],
      definition: StreamingTableDefinition
  ): Option[StreamingInputScope] = {
    if (!definition.sources.exists(_.semanticOptions.contains(StreamingRawDelta.Mode))) return None
    val (targetPath, targetId) = if (StreamingTableMetadata.catalogTableExists(spark, spec.name)) {
      val existing = StreamingTableMetadata
        .interruptedCreation(spark, spec.name)
        .getOrElse(
          StreamingTableMetadata.resolveDeltaTarget(spark, spec.name, requireTableIdMarker = true)
        )
      if (spec.location.exists(path => StreamingTableMetadata.normalizePath(spark, path) != existing.dataPath))
        StreamingTableErrors.invalid("The requested LOCATION does not match the owned streaming checkpoint")
      existing.dataPath -> Some(existing.deltaTableId)
    } else
      plannedPath.getOrElse(
        StreamingTableErrors.invalid("Cannot determine the streaming checkpoint; specify LOCATION")
      ) -> None
    StreamingTableMetadata.validateNoSourceTargetOverlap(spark, definition.sourcePaths, Some(targetPath))
    val checkpoint = checkpointPath(spark, targetPath)
    val lookups    = StreamingTableDefinition.lookups(analyzed).filter(_.policy.skip)
    val projections =
      if (lookups.isEmpty) Map.empty[String, RetainedProjection]
      else {
        RetainedProjection.derive(
          analyzed,
          (leaf: LogicalPlan) =>
            leaf match {
              case l: LogicalRelation if l.relation.isInstanceOf[StreamingDeltaLookup] =>
                val lookup = l.relation.asInstanceOf[StreamingDeltaLookup]
                if (lookup.policy.skip) Some(lookup.subscription) else None
              case _ => None
            }
        )
      }
    if (projections.keySet != definition.lookupVersions.keySet)
      StreamingTableErrors.invalid("Incomplete retained projection for a static Delta lookup")

    val inputs = definition.sources.filter(_.provider == "delta").map { source =>
      val path = source.deltaPath.getOrElse(StreamingTableErrors.invalid("Missing physical Delta source path"))
      val id   = source.deltaTableId.getOrElse(StreamingTableErrors.invalid("Missing physical Delta source identity"))
      val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
      if (snapshot.version < 0 || snapshot.metadata.id != id)
        StreamingTableErrors.invalid("Delta input changed identity after stream analysis")
      val managed  = DeltaSourcePolicy.isManaged(spark, path, id)
      val explicit = source.semanticOptions.contains(StreamingRawDelta.Mode)
      if (managed && explicit) StreamingTableErrors.invalid("Managed inputs cannot take raw Delta settings")
      val policy =
        if (explicit) StreamingRawDelta.policy(source.semanticOptions)
        else {
          val nativeCdf = Seq("readchangefeed", "readchangedata")
            .exists(key => source.semanticOptions.get(key).exists(_.equalsIgnoreCase("true")))
          DeltaSourcePolicy(
            if (nativeCdf) "cdf" else "log",
            source.isStreaming && source.operationalOptions
              .get(StreamingRawDelta.Skip)
              .exists(_.equalsIgnoreCase("true"))
          )
        }
      val retained = if (!source.isStreaming && policy.skip) {
        val lookup = lookups
          .find(l => l.identity == source.identity && l.policy == policy)
          .getOrElse(StreamingTableErrors.invalid("Missing retained Delta lookup binding"))
        Some(projections(lookup.subscription))
      } else None
      DeltaInputPlan.Source(
        source.identity,
        path,
        id,
        snapshot.version,
        if (source.isStreaming) "stream" else "lookup",
        policy,
        managed,
        snapshot.schema,
        retained
      )
    }
    val scope = DeltaInputPlan.streaming(spark, identity, checkpoint, definition.fingerprint, inputs, targetId)
    Some(new StreamingInputScope(scope, projections, identity, checkpoint, inputs))
  }
}
