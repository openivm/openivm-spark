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
    inputs: Seq[DeltaInputPlan.Source],
    generation: Option[String],
    val readDigest: Option[String],
    // The read scope's location-free digest, when `readDigest` is one an earlier build bound to its location (#511).
    val readPortable: Option[String] = None,
    guarded: Boolean = false
) {
  def forApprovedDispatch: StreamingInputScope =
    new StreamingInputScope(
      scope,
      projections,
      target,
      checkpoint,
      inputs,
      generation,
      readDigest,
      readPortable,
      guarded = true
    )

  /** The input scope's location-free digest, when the scope keeps one an earlier build bound to its location (#511). */
  def portable: Option[String] = Some(scope.portable).filter(_ != scope.digest)

  /** Absence is a pinned generation too. Check the target chosen by the locked branch before
    * touching its journal, manifest or checkpoint, not after a new generation has been created.
    */
  def verifyUnderLock(spark: SparkSession, current: Option[StreamingTableTarget]): Unit = {
    if (guarded && current.map(StreamingDeltaReset.generation) != generation)
      StreamingTableErrors.invalid("Streaming target generation changed during lifecycle admission")
    verifyInputs(spark, admission = guarded)
  }

  def verifyAdmission(spark: SparkSession): Unit =
    if (guarded) verifyInputs(spark, admission = true)

  def verify(spark: SparkSession): Unit = verifyInputs(spark, admission = false)

  private def verifyInputs(spark: SparkSession, admission: Boolean): Unit = {
    scope.verifyRoots(spark)
    inputs.foreach { source =>
      val log      = DeltaLog.forTable(spark, new Path(source.path))
      val snapshot = log.update()
      if (
        snapshot.version < source.version || snapshot.metadata.id != source.tableId ||
        snapshot.schema != source.schema ||
        DeltaSourcePolicy.isManaged(spark, source.path, source.tableId) != source.managed
      )
        StreamingTableErrors.invalid("Delta input identity, schema or ownership changed after scope validation")
      // The ticket checked inspection -> preparation. Prove the rest of the interval without
      // skipping mutations; after admission normal per-batch policy handling takes over.
      if (admission && snapshot.version > source.version) source.pin.verifyAdvance(log, snapshot.version)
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

  // The stream's target path, its generation when the stream exists, and that target.
  private def target(
      spark: SparkSession,
      spec: StreamingTableSpec,
      plannedPath: Option[String]
  ): (String, Option[String], Option[StreamingTableTarget]) =
    if (StreamingTableMetadata.catalogTableExists(spark, spec.name)) {
      val existing = StreamingTableMetadata
        .interruptedCreation(spark, spec.name)
        .getOrElse(
          StreamingTableMetadata.resolveDeltaTarget(spark, spec.name, requireTableIdMarker = true)
        )
      if (spec.location.exists(path => StreamingTableMetadata.normalizePath(spark, path) != existing.dataPath))
        StreamingTableErrors.invalid("The requested LOCATION does not match the owned streaming checkpoint")
      (existing.dataPath, Some(StreamingDeltaReset.generation(existing)), Some(existing))
    } else
      (
        plannedPath.getOrElse(
          StreamingTableErrors.invalid("Cannot determine the streaming checkpoint; specify LOCATION")
        ),
        None,
        None
      )

  /** Under `spark.openivm.retention.requireScope`, the scope a stream whose Delta sources take no raw Delta options
    * needs approved: each Delta source as the stream reads it natively (#429). None when it reads no Delta source. It
    * binds approval only; the stream reads and records its definition as it does without the setting.
    */
  def approval(
      spark: SparkSession,
      spec: StreamingTableSpec,
      identity: String,
      plannedPath: Option[String],
      definition: StreamingTableDefinition
  ): Option[DeltaInputPlan.Scope] = {
    val deltaSources = definition.sources.filter(_.provider == "delta")
    if (deltaSources.isEmpty) None
    else {
      val (targetPath, generation, _) = target(spark, spec, plannedPath)
      val inputs = deltaSources.map { source =>
        val path = source.deltaPath.getOrElse(StreamingTableErrors.invalid("Missing physical Delta source path"))
        val id   = source.deltaTableId.getOrElse(StreamingTableErrors.invalid("Missing physical Delta source identity"))
        val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
        if (snapshot.version < 0 || snapshot.metadata.id != id)
          StreamingTableErrors.invalid("Delta input changed identity after stream analysis")
        val nativeCdf = Seq("readchangefeed", "readchangedata")
          .exists(key => source.semanticOptions.get(key).exists(_.equalsIgnoreCase("true")))
        val skip =
          source.isStreaming && source.operationalOptions.get(StreamingRawDelta.Skip).exists(_.equalsIgnoreCase("true"))
        DeltaInputPlan.Source(
          source.identity,
          path,
          id,
          snapshot.version,
          if (source.isStreaming) "stream" else "lookup",
          DeltaSourcePolicy(if (nativeCdf) "cdf" else "log", skip),
          DeltaSourcePolicy.isManaged(spark, path, id),
          snapshot.schema,
          None,
          operationalSkip = source.isStreaming
        )
      }
      Some(
        DeltaInputPlan.streaming(
          spark,
          identity,
          checkpointPath(spark, targetPath),
          definition.fingerprint,
          inputs,
          generation
        )
      )
    }
  }

  def prepare(
      spark: SparkSession,
      spec: StreamingTableSpec,
      analyzed: LogicalPlan,
      identity: String,
      plannedPath: Option[String],
      definition: StreamingTableDefinition
  ): Option[StreamingInputScope] = {
    if (!definition.sources.exists(_.semanticOptions.contains(StreamingRawDelta.Mode))) return None
    val (targetPath, generation, existing) = target(spark, spec, plannedPath)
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

    val deltaSources = definition.sources.filter(_.provider == "delta")
    val inputs = deltaSources.map { source =>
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
        retained,
        operationalSkip = source.isStreaming && !explicit
      )
    }
    // The scopes the stream's checkpoint recorded, which stay its scopes while this driver proves them (#511).
    val recorded = existing.flatMap { owned =>
      val path = StreamingTableMetadata.definitionPath(owned)
      if (path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path))
        Some(StreamingTableMetadata.readManifest(spark, owned))
      else None
    }
    val scope = DeltaInputPlan.streaming(
      spark,
      identity,
      checkpoint,
      definition.fingerprint,
      inputs,
      generation,
      recorded = recorded.flatMap(_.inputScopeDigest),
      portable = recorded.flatMap(_.inputScopePortableDigest)
    )
    // Drift in what a stream does not read leaves its read scope unchanged (#297).
    val reads = deltaSources.zip(inputs).map { case (source, input) =>
      input.copy(read = if (source.isStreaming) definition.sourceReads.get(source.occurrence) else None)
    }
    val readScope = StreamingDefinitionDrift
      .readIdentity(definition)
      .map(id =>
        DeltaInputPlan.streaming(
          spark,
          identity,
          checkpoint,
          id,
          reads,
          generation,
          whole = false,
          recorded = recorded.flatMap(_.inputReadScopeDigest),
          portable = recorded.flatMap(_.inputReadScopePortableDigest)
        )
      )
    Some(
      new StreamingInputScope(
        scope,
        projections,
        identity,
        checkpoint,
        inputs,
        generation,
        readScope.map(_.digest),
        readScope.filter(r => r.portable != r.digest).map(_.portable)
      )
    )
  }
}
