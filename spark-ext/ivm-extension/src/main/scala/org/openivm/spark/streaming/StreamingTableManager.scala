package org.openivm.spark.streaming

import org.apache.spark.SparkContext
import org.apache.spark.openivm.OpenIvmSchedulerObservation
import org.apache.hadoop.fs.Path
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnsupportedOperationChecker
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.util.StringUtils
import org.apache.spark.sql.openivm.{OpenIvmListenerQueue, SparkSessionAccess, StreamingDatasetAccess}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, Snapshot}
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, StreamingQueryListener}
import org.apache.spark.sql.types.{TimestampNTZType, TimestampType}
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  DeltaInputPlan,
  MaterializedCascadeSources,
  MaterializedViewLifecycle,
  MaterializedViewReplacement,
  RefreshMutex
}
import org.openivm.spark.common.rocksdb.{OpenIvmStateBarrier, OpenIvmStateSync}
import org.openivm.spark.common.{
  FeatureGate,
  LifecycleDeadline,
  LifecycleDeadlineContext,
  LifecycleReadWriteLock,
  RetainedDeltaRows,
  LifecycleLockTimeoutException,
  MvCatalog,
  MvMetadata,
  StatementSnapshots,
  StreamingDependencyCatalog,
  StreamingDependencySource,
  StreamingDependencyTarget
}
import org.slf4j.LoggerFactory

import java.io.FileNotFoundException
import java.util.concurrent.{ConcurrentHashMap, ScheduledFuture}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.{Collections, UUID, WeakHashMap}
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

final case class StreamingTableStatus(
    tableName: String,
    queryId: Option[String],
    runId: Option[String],
    status: String,
    checkpointLocation: Option[String],
    definitionHash: Option[String],
    isActive: Boolean,
    lastProgress: Option[String],
    lastFailure: Option[String]
)

/** Native Structured Streaming lifecycle for extension-owned Delta targets. */
object StreamingTableManager {

  private final class InsightOperation(
      val operationId: String,
      val targetRelation: String,
      val command: String
  ) {
    var branchCode: Option[String]                           = None
    private var observed: Option[StreamingTableStatus]       = None
    private var settings: Option[StreamingLifecycleSettings] = None
    private var admissionBudget: Option[LifecycleDeadline]   = None
    private var stopBudget: Option[LifecycleDeadline]        = None

    def initialize(configured: StreamingLifecycleSettings): Unit =
      settings = Some(configured)

    def startAdmission(): LifecycleDeadline =
      admissionBudget.getOrElse {
        val started = planningAdmission()
        admissionBudget = Some(started)
        started
      }

    def planningAdmission(): LifecycleDeadline =
      LifecycleDeadline.start(
        lifecycleSettings.lifecycleAdmissionTimeout,
        nanoTime = () => admissionNanoTime(),
        context = LifecycleDeadlineContext(
          phase = "lifecycle_admission",
          operationId = Some(operationId),
          command = Some(command),
          targetRelation = Some(targetRelation)
        )
      )

    def stopDeadline: LifecycleDeadline =
      stopBudget.getOrElse {
        val started = LifecycleDeadline.start(
          lifecycleSettings.stopTimeout,
          context = LifecycleDeadlineContext(
            phase = "stream_stop",
            operationId = Some(operationId),
            command = Some(command),
            targetRelation = Some(targetRelation)
          )
        )
        stopBudget = Some(started)
        started
      }

    private def lifecycleSettings: StreamingLifecycleSettings =
      settings.getOrElse(throw new IllegalStateException("Streaming lifecycle settings were not initialized"))

    def selectBranch(code: String): Unit =
      branchCode = Some(code)

    def observe(status: StreamingTableStatus): Unit =
      observed = Some(status)

    def terminalStatus(result: StreamingTableStatus): StreamingTableStatus =
      observed
        .map { previous =>
          result.copy(
            queryId = result.queryId.orElse(previous.queryId),
            runId = result.runId.orElse(previous.runId),
            checkpointLocation = result.checkpointLocation.orElse(previous.checkpointLocation),
            definitionHash = result.definitionHash.orElse(previous.definitionHash),
            lastProgress = result.lastProgress.orElse(previous.lastProgress),
            lastFailure = result.lastFailure.orElse(previous.lastFailure)
          )
        }
        .getOrElse(result)

    def observedStatus: Option[StreamingTableStatus] = observed
  }

  @volatile private var beforeCascadeDropHookForTesting: StreamingTableCascadeTarget => Unit =
    (_: StreamingTableCascadeTarget) => ()

  @volatile private var admissionNanoTime: () => Long               = () => System.nanoTime()
  @volatile private var afterRebuildPlanHookForTesting: () => Unit  = () => ()
  @volatile private var afterStatusHandleHookForTesting: () => Unit = () => ()

  private[streaming] def setAdmissionNanoTimeForTesting(clock: () => Long): Unit =
    admissionNanoTime = clock

  private[streaming] def setAfterRebuildPlanHookForTesting(hook: () => Unit): Unit =
    afterRebuildPlanHookForTesting = hook

  private[streaming] def setAfterStatusHandleHookForTesting(hook: () => Unit): Unit =
    afterStatusHandleHookForTesting = hook

  private[streaming] def setBeforeCascadeDropHookForTesting(
      hook: StreamingTableCascadeTarget => Unit
  ): Unit =
    beforeCascadeDropHookForTesting = hook

  def create(
      spark: SparkSession,
      spec: StreamingTableSpec,
      expectedScope: Option[String] = None
  ): StreamingTableStatus = {
    // Reusing a name whose DROP only lacks marker retirement finishes that DROP through its supported retry.
    if (StreamingDropRecovery.onlyRetirementPending(spark, spec.name)) drop(spark, spec.name, ifExists = true)
    withInsightOperation(spark, spec.name.mkString("."), command = "create") { insight =>
      createInternal(spark, spec, insight, expectedScope)
    }
  }

  private final case class Prepared(
      frame: DataFrame,
      runtime: StreamingRuntimeOptions,
      identity: String,
      definition: StreamingTableDefinition,
      plannedPath: Option[String],
      expandsViews: Boolean,
      inputs: Option[StreamingInputScope],
      // What a dispatch must have approved: the inputs' scope, or with requireScope that of every Delta source (#429).
      approval: Option[DeltaInputPlan.Scope]
  )

  /** A cascade plan. Equality compares the plan, not what the pass that found it read on the way, which the pass that
    * verifies it under the DROP's guards reuses.
    */
  private[spark] final case class CascadePlan(
      root: StreamingTableCascadeTarget,
      descendants: Seq[StreamingTableCascadeTarget],
      parentsByIdentity: Map[String, Seq[StreamingTableCascadeTarget]]
  )(val observed: MaterializedCascadeSources.Observed)

  private[spark] def inputPlan(spark: SparkSession, spec: StreamingTableSpec): Option[DeltaInputPlan.Scope] =
    SparkSessionAccess.withActiveSession(spark) {
      prepare(spark, spec).approval
    }

  private def prepare(spark: SparkSession, spec: StreamingTableSpec): Prepared = {
    StreamingLifecycleSettings.validateProgressRetention(spark)
    StreamingTableMetadata.validateProvider(spec)
    StreamingTableMetadata.validateUserProperties(spec.tableProperties)
    spec.location.foreach(location => StreamingTableMetadata.validateRequestedLocation(spark, location, spec.name))
    val runtime       = StreamingRuntimeOptions.parse(spec.options)
    val expandedQuery = StreamingViewResolver.expand(spark, spec.query)
    val frame         = StreamingDatasetAccess.ofRows(spark, expandedQuery)
    validateStreamingQuery(spark, frame, spec, runtime)

    val identity = StreamingTableMetadata.canonicalIdentity(spark, spec.name)
    val definition = StreamingTableDefinition.build(
      spark,
      spec,
      frame.queryExecution.analyzed,
      identity,
      runtime,
      sourceDeclaration = if (expandedQuery eq spec.query) None else Some(frame.queryExecution.analyzed)
    )
    if (definition.sourceIdentities.exists(source => source == identity || source.startsWith(identity + "|")))
      StreamingTableErrors.invalid(
        s"Streaming target ${StreamingTableMetadata.quoteMultipart(spec.name)} cannot also be a source"
      )
    val plannedPath = StreamingTableMetadata.plannedTargetPath(spark, spec.name, spec.location)
    plannedPath.foreach(path => StreamingTableMetadata.validateTargetPath(spark, path))
    StreamingTableMetadata.validateNoSourceTargetOverlap(spark, definition.sourcePaths, plannedPath)
    val inputs =
      StreamingInputScope.prepare(spark, spec, frame.queryExecution.analyzed, identity, plannedPath, definition)
    val scoped = definition.copy(
      inputScopeDigest = inputs.map(_.scope.digest),
      inputReadScopeDigest = inputs.flatMap(_.readDigest),
      inputScopePortableDigest = inputs.flatMap(_.portable),
      inputReadScopePortableDigest = inputs.flatMap(_.readPortable)
    )
    val approval = inputs
      .map(_.scope)
      .orElse(
        if (DeltaInputPlan.required(spark)) StreamingInputScope.approval(spark, spec, identity, plannedPath, definition)
        else None
      )
    Prepared(frame, runtime, identity, scoped, plannedPath, !(expandedQuery eq spec.query), inputs, approval)
  }

  private def createInternal(
      spark: SparkSession,
      spec: StreamingTableSpec,
      insight: InsightOperation,
      expectedScope: Option[String]
  ): StreamingTableStatus = {
    val Prepared(frame, runtime, identity, definition, plannedPath, expandsViews, preparedInputs, approval) =
      prepare(spark, spec)
    DeltaInputPlan.validate(spark, expectedScope, approval)
    val inputs            = if (expectedScope.isDefined) preparedInputs.map(_.forApprovedDispatch) else preparedInputs
    val dependencySources = resolveManagedDependencySources(spark, definition)
    def planRebuild() =
      prepareRebuildAdmission(spark, spec, runtime, definition, expandsViews)
        .orElse(StreamingTableMetadata.pendingResetIntent(spark, identity, plannedPath).map(_.descendants))
    val rebuildAdmission =
      if (runtime.onQueryChange == "rebuild") afterCascades(spark, insight)(planRebuild()) else planRebuild()
    val descendants = rebuildAdmission.getOrElse(Seq.empty)
    val lockKeys = StreamingTableRegistry.provisionalKey(identity, plannedPath) +:
      descendants
        .filter(_.kind == "streaming")
        .map(target => StreamingTableRegistry.lifecycleLockKey(target.identity))
    // A stream only reads its managed upstreams, so streams over one upstream share its guard while each waits for
    // its own synchronous publication; the upstream's own CREATE, rebuild or DROP still excludes them (#531).
    val sourceLockKeys = dependencySources.map(source => StreamingTableRegistry.lifecycleLockKey(source.parentIdentity))
    val readLockKeys = dependencySources.map(_.parentIdentity) ++
      (if (rebuildAdmission.isDefined) Seq(cascadeKey(spark)) else Nil)
    val writeLockKeys  = identity +: descendants.map(_.identity)
    val admissionDeadline = insight.startAdmission()

    RefreshMutex.withLocks(readLockKeys, writeLockKeys, admissionDeadline) {
      StreamingTableRegistry.withTargetLocks(spark, lockKeys, sourceLockKeys, admissionDeadline) {
        val verifiedDependencySources = resolveManagedDependencySources(spark, definition)
        if (verifiedDependencySources != dependencySources)
          StreamingTableErrors.invalid(
            s"Streaming sources for ${StreamingTableMetadata.quoteMultipart(spec.name)} changed during lifecycle admission"
          )
        StreamingTableRegistry.requireNoPendingStop(spark, identity)
        StreamingDropRecovery.requireNoPendingDrop(spark, identity)
        verifiedDependencySources.foreach { source =>
          requireAvailableSource(
            spark,
            source.parentIdentity,
            source.parentPath,
            StreamingTableMetadata.quoteMultipart(spec.name)
          )
          val log = DeltaLog.forTable(spark, new Path(source.parentPath))
          StreamingTargetContinuity.requireReadable(
            spark,
            log,
            log.update(),
            source.parentIdentity,
            StreamingTableMetadata.quoteMultipart(spec.name)
          )
        }
        val interrupted = StreamingTableMetadata.interruptedCreation(spark, spec.name).filterNot { candidate =>
          // An empty old generation can have a moved checkpoint, not an unfinished creation.
          StreamingTableMetadata.pendingResetIntent(spark, candidate).exists(_.original(candidate))
        }
        if (interrupted.isEmpty && StreamingTableMetadata.catalogTableExists(spark, spec.name)) {
          val target = StreamingTableMetadata.resolveDeltaTarget(spark, spec.name, requireTableIdMarker = true)
          inputs.foreach(_.verifyUnderLock(spark, Some(target)))
          val manifest =
            if (rebuildAdmission.isDefined && runtime.onQueryChange == "rebuild")
              StreamingDropRecovery.rebuildManifest(spark, target, identity)
            else StreamingTableMetadata.readManifest(spark, target)
          StreamingTableMetadata.verifyOwned(spark, target, manifest)
          inputs.foreach(_.verifyTarget(spark, target.identity, target.dataPath))
          // A re-issue that spells a source unlike the recorded CREATE continues with what that CREATE recorded.
          val recorded = declaredAsRecorded(spark, spec, manifest, definition)
          val declared = recorded.fold(definition)(_.definition)
          val declaredInputs = recorded.fold(inputs) { found =>
            val scoped = if (expectedScope.isDefined) found.inputs.map(_.forApprovedDispatch) else found.inputs
            scoped.foreach(_.verifyTarget(spark, target.identity, target.dataPath))
            scoped
          }
          // Resumable drift in what the stream does not read keeps its read scope (#297).
          val sameDefinition = compatibleDefinition(manifest, declared)
          if (
            DeltaInputPlan.required(spark) && manifest.inputScopeDigest != declared.inputScopeDigest &&
            !(manifest.inputReadScopeDigest.nonEmpty &&
              manifest.inputReadScopeDigest == declared.inputReadScopeDigest &&
              resumableDrift(spark, manifest, spec, declared, expandsViews))
          ) {
            if (sameDefinition) StreamingTableErrors.subscriptionChanged(target.sqlIdentifier)
            StreamingTableErrors.invalid(
              "Guarded streaming input scope changed; cannot adopt or rebuild a different definition"
            )
          }
          if (sameDefinition && manifest.inputScopeDigest != declared.inputScopeDigest)
            StreamingTableErrors.subscriptionChanged(target.sqlIdentifier)
          StreamingTableMetadata.validateNoSourceTargetOverlap(
            spark,
            declared.sourcePaths,
            Some(target.dataPath)
          )
          StreamingTableMetadata.validateExistingTargetAgainstManifest(spark, target, manifest)
          reconcileExisting(
            spark,
            frame,
            spec,
            runtime,
            declared,
            target,
            manifest,
            insight,
            rebuildAdmission,
            expandsViews,
            declaredInputs
          )
        } else {
          inputs.foreach(_.verifyUnderLock(spark, interrupted))
          val knownPath = interrupted.map(_.dataPath).orElse(plannedPath)
          val recovery = StreamingTableMetadata.pendingResetIntent(spark, identity, knownPath).map { intent =>
            if (!rebuildAdmission.contains(intent.descendants))
              StreamingTableErrors.invalid("Reset dependencies changed during CREATE admission")
            intent
          }
          StreamingDependencyWitness.requireParents(spark, dependencySources)
          if (recovery.isEmpty)
            interrupted.foreach(StreamingTableMetadata.verifyFirstCreation(spark, _, definition))
          interrupted.foreach(StreamingCheckpointProgress.verifyUnstarted(spark, _))
          if (plannedPath.isEmpty)
            StreamingTableErrors.invalid(
              "Cannot resolve a catalog-native target path before CREATE; specify LOCATION for this catalog"
            )
          inputs.foreach { approved =>
            val current = interrupted
              .map(_.dataPath)
              .orElse(StreamingTableMetadata.plannedTargetPath(spark, spec.name, spec.location))
              .getOrElse(StreamingTableErrors.invalid("Cannot verify the streaming checkpoint path"))
            approved.verifyTarget(spark, StreamingTableMetadata.canonicalIdentity(spark, spec.name), current)
          }
          val prepared: (Option[StreamingTableResetIntent], StreamingTableDefinition) = recovery match {
            case Some(saved) =>
              if (runtime.onQueryChange != "rebuild" || !definition.matchesFingerprint(saved.replacementDefinitionHash))
                StreamingTableErrors.invalid(
                  s"A reset recovery for ${StreamingTableMetadata.quoteMultipart(spec.name)} is pending; " +
                    "resubmit the exact replacement with onQueryChange=rebuild"
                )
              if (
                !plannedPath.contains(saved.destination) ||
                interrupted
                  .exists(t => !saved.replacement(t) && !StreamingDropRecovery.baseReplacement(spark, saved, t))
              )
                StreamingTableErrors.invalid(
                  s"Reset recovery does not match the journaled replacement at '${saved.destination}'"
                )
              // A proven base replacement occupies the old path. Never run original cleanup against it.
              val intent   = if (interrupted.isDefined) saved.copy(upstreamDropped = true) else saved
              val original = StreamingTableMetadata.originalResetTarget(spark, spec.name, intent)
              preflightRebuild(spark, definition, resetRoot(original, intent), intent.destination, intent.descendants)
              val pinned = interrupted.fold(definition)(
                StreamingTableMetadata.verifyStagedReplacement(spark, _, definition, intent)
              )
              StreamingTableMetadata.validateRebuildDestination(
                spark,
                intent.targetPath,
                intent.destination,
                mustBeAbsent =
                  interrupted.isEmpty && (intent.upstreamDropped || intent.destination != intent.targetPath)
              )
              val incompleteDescendants =
                intent.descendants.map(_.identity).filterNot(intent.completedDescendantIdentities.contains)
              if (incompleteDescendants.nonEmpty)
                StreamingTableErrors.invalid(
                  s"Reset recovery for ${StreamingTableMetadata.quoteMultipart(spec.name)} cannot recreate the " +
                    s"upstream target while downstream cleanup is incomplete: ${incompleteDescendants.mkString(", ")}"
                )

              insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S7)
              intent.rebuildDecision match {
                case Some(decision) =>
                  StreamingInsightEvents.semanticBranch(
                    spark,
                    insight.operationId,
                    insight.targetRelation,
                    org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S7,
                    decision,
                    policy = runtime.onQueryChange,
                    details = recoveryDetails(intent)
                  )
                case None =>
                  StreamingInsightEvents.branch(
                    spark,
                    insight.operationId,
                    insight.targetRelation,
                    org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S7,
                    policy = runtime.onQueryChange,
                    details = recoveryDetails(intent)
                  )
              }
              StreamingInsightEvents.cascadePlan(
                spark,
                insight.operationId,
                insight.targetRelation,
                intent.targetIdentity,
                intent.descendants,
                intent.completedDescendantIdentities.toSet,
                reason = intent.rebuildDecision.map(_.code).getOrElse("rebuild_recovery")
              )
              StreamingInsightEvents.recoveryState(
                spark,
                insight.operationId,
                insight.targetRelation,
                intent,
                phase = "resuming"
              )
              emitAlreadyCompletedDescendants(spark, insight, intent)
              StreamingDependencyCatalog.lookup(spark, identity).foreach(validateDependencyTarget(spark, _, original))
              val sourcePaths = (intent.sourcePaths ++ definition.sourcePaths).distinct
              if (!intent.upstreamDropped) {
                StreamingTableMetadata.assertSafeForDeletion(spark, original, sourcePaths)
                StreamingTableMetadata.requireOwnedResidue(spark, original)
                verifyResetClosure(spark, original, intent)
              }
              inputs.foreach(_.verifyAdmission(spark))
              stopRecoveryWriter(spark, spec.name, intent, insight.stopDeadline)
              StreamingTableMetadata.repairResetIntent(spark, intent)
              val dropped =
                if (intent.upstreamDropped) intent
                else {
                  retireResetOriginal(spark, original)
                  val archived = StreamingTableMetadata.deleteResetOwnedPath(
                    spark,
                    original,
                    intent,
                    sourcePaths,
                    operationId = Some(intent.operationId)
                  )
                  emitArchiveAction(
                    spark,
                    insight,
                    insight.targetRelation,
                    targetKind = "streaming",
                    targetIdentity = intent.targetIdentity,
                    causedBy = None,
                    archived
                  )
                  StreamingInsightEvents.action(
                    spark,
                    insight.operationId,
                    insight.targetRelation,
                    targetKind = "streaming",
                    targetIdentity = intent.targetIdentity,
                    causedBy = None,
                    stage = "target_cleanup",
                    code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetDropped,
                    message = "Removed the residual streaming target during rebuild recovery.",
                    status = "recovery_cleanup_completed",
                    details = Seq("target_path" -> intent.targetPath)
                  )
                  StreamingTableRegistry.forget(spark, StreamingTableRegistry.targetKey(original))
                  RetainedDeltaRows.retire(spark, RetainedDeltaRows.streamOwner(intent.targetIdentity))
                  val advanced = intent.copy(upstreamDropped = true)
                  StreamingTableMetadata.updateResetIntent(spark, intent, advanced)
                  advanced
                }
              StreamingDependencyWitness.retireCompleted(spark, dropped)
              Some(dropped) -> pinned

            case None =>
              if (interrupted.isEmpty) StreamingDependencyWitness.prepareNameReuse(spark, identity)
              insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S1)
              StreamingInsightEvents.branch(
                spark,
                insight.operationId,
                insight.targetRelation,
                org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S1,
                policy = runtime.onQueryChange,
                details = StreamingInsightEvents.fingerprintDetails("requested", definition.fingerprint) ++ Seq(
                  "target_identity" -> identity,
                  "target_path"     -> plannedPath,
                  "source_count"    -> definition.sources.size
                )
              )
              if (interrupted.isEmpty && spec.location.isEmpty)
                discardUncommittedCreation(spark, spec.name, identity, plannedPath.get, definition, insight)
              None -> definition
          }
          val (ready, targetDefinition) = prepared
          inputs.foreach(_.verifyAdmission(spark))
          val target =
            try
              StreamingTableMetadata.createOwnedTarget(spark, spec, frame.schema, targetDefinition, interrupted, ready)
            catch {
              case NonFatal(error) if interrupted.isEmpty && recovery.isEmpty && spec.location.isEmpty =>
                try discardUncommittedCreation(spark, spec.name, identity, plannedPath.get, definition, insight)
                catch { case NonFatal(cleanup) => error.addSuppressed(cleanup) }
                throw error
            }
          if (interrupted.nonEmpty)
            try
              StreamingTableMetadata.validateExistingTargetAgainstManifest(
                spark,
                target,
                StreamingTableMetadata.manifestFor(target, targetDefinition)
              )
            catch {
              case NonFatal(error) =>
                StreamingTableErrors.invalid(
                  s"Interrupted target ${target.sqlIdentifier} does not match the requested definition; drop it " +
                    s"and retry: ${error.getMessage}"
                )
            }
          StreamingInsightEvents.action(
            spark,
            insight.operationId,
            target.sqlIdentifier,
            targetKind = "streaming",
            targetIdentity = target.identity,
            causedBy = None,
            stage = "target",
            code =
              if (recovery.nonEmpty)
                org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetRecreated
              else org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetCreated,
            message =
              if (interrupted.nonEmpty) "Finished the interrupted creation of the owned streaming target."
              else if (recovery.nonEmpty) "Recreated the owned streaming target."
              else "Created the owned streaming target.",
            details = Seq(
              "target_path"         -> target.dataPath,
              "checkpoint_location" -> target.checkpointLocation
            )
          )
          StreamingTableMetadata.validateNoSourceTargetOverlap(
            spark,
            definition.sourcePaths,
            Some(target.dataPath)
          )
          inputs.foreach(_.verifyTarget(spark, target.identity, target.dataPath))
          DeltaInputPlan.bindTarget(expectedScope, StreamingDeltaReset.generation(target))
          inputs.foreach(_.verifyAdmission(spark))
          val manifest = StreamingTableMetadata.writeManifest(spark, target, targetDefinition, ready)
          publishDependencyTarget(
            spark,
            target,
            targetDefinition,
            if (ready.isEmpty || verifiedDependencySources.nonEmpty) Some(verifiedDependencySources)
            else None,
            completingReset = ready.nonEmpty
          )
          val status =
            startNative(
              spark,
              frame,
              spec,
              runtime,
              target,
              manifest,
              "initializing",
              insight.operationId,
              inputs,
              fresh = true
            )
          insight.observe(status)
          StreamingInsightEvents.action(
            spark,
            insight.operationId,
            target.sqlIdentifier,
            targetKind = "streaming",
            targetIdentity = target.identity,
            causedBy = None,
            stage = "query",
            code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStarted,
            message =
              if (recovery.nonEmpty) "Started the recreated native streaming query."
              else "Started the new native streaming query.",
            status = status.status,
            runtime = Some(status)
          )
          ready.foreach { intent =>
            StreamingTableMetadata.clearResetIntent(spark, intent)
            StreamingInsightEvents.recoveryState(
              spark,
              insight.operationId,
              insight.targetRelation,
              intent,
              phase = "completed"
            )
          }
          status
        }
      }
    }
  }

  def stop(spark: SparkSession, name: Seq[String]): StreamingTableStatus =
    withInsightOperation(spark, name.mkString("."), command = "stop") { insight =>
      stopInternal(spark, name, insight)
    }

  private def stopInternal(
      spark: SparkSession,
      name: Seq[String],
      insight: InsightOperation
  ): StreamingTableStatus = {
    val target   = StreamingTableMetadata.resolveDeltaTarget(spark, name, requireTableIdMarker = true)
    val manifest = StreamingTableMetadata.readManifest(spark, target)
    StreamingTableMetadata.verifyOwned(spark, target, manifest)
    val registryKey       = StreamingTableRegistry.targetKey(target)
    val lockKey           = StreamingTableRegistry.lifecycleLockKey(target)
    val admissionDeadline = insight.startAdmission()
    RefreshMutex.withLock(target.identity, admissionDeadline) {
      StreamingTableRegistry.withTargetLock(spark, lockKey, admissionDeadline) {
        val current = StreamingTableMetadata.resolveDeltaTarget(spark, name, requireTableIdMarker = true)
        if (
          current.dataPath != target.dataPath ||
          current.deltaTableId != target.deltaTableId ||
          current.tableId != target.tableId
        )
          StreamingTableErrors.invalid(
            s"Target ${target.sqlIdentifier} changed before STOP acquired its lifecycle guard"
          )
        val before = statusFor(spark, current, manifest, forcedStatus = None)
        insight.observe(before)
        stopNative(spark, current, registryKey, insight.stopDeadline, insight.operationId)
        val status = statusFor(spark, current, manifest, forcedStatus = Some("stopped"))
        insight.observe(status)
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          current.sqlIdentifier,
          targetKind = "streaming",
          targetIdentity = current.identity,
          causedBy = None,
          stage = "query",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStopped,
          message =
            if (before.isActive) "Stopped the native streaming query."
            else "The native streaming query was already stopped.",
          status = if (before.isActive) "stopped" else "already_stopped",
          runtime = Some(status)
        )
        status
      }
    }
  }

  def drop(spark: SparkSession, name: Seq[String], ifExists: Boolean): StreamingTableStatus =
    withInsightOperation(spark, name.mkString("."), command = "drop") { insight =>
      dropInternal(spark, name, ifExists, insight)
    }

  private def dropInternal(
      spark: SparkSession,
      name: Seq[String],
      ifExists: Boolean,
      insight: InsightOperation
  ): StreamingTableStatus = {
    // A local IF EXISTS of an externally removed table keeps its residual row unless a DROP ticket
    // is pending or OpenIVM already archived that row's generation.
    val planned =
      if (
        ifExists && !StreamingDependencyWitness.configured(spark) &&
        !StreamingTableMetadata.catalogTableExists(spark, name) &&
        !StreamingDropRecovery.pendingDrop(spark, StreamingTableMetadata.canonicalIdentity(spark, name)) &&
        !StreamingDropRecovery.archivedGenerationPending(spark, name)
      ) None
      else StreamingDropRecovery.resolve(spark, name)
    if (planned.isEmpty) {
      val identity = StreamingTableMetadata.canonicalIdentity(spark, name)
      insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S8)
      StreamingInsightEvents.branch(
        spark,
        insight.operationId,
        insight.targetRelation,
        org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S8,
        policy = "explicit_drop",
        details = Seq(
          "target_identity" -> identity,
          "target_exists"   -> false,
          "if_exists"       -> ifExists
        )
      )
      StreamingInsightEvents.cascadePlan(
        spark,
        insight.operationId,
        insight.targetRelation,
        identity,
        descendants = Seq.empty,
        completedIdentities = Set.empty,
        reason = "explicit_drop"
      )
      if (ifExists) {
        val publish = RefreshMutex.withLocks(Seq(identity), insight.startAdmission()) {
          if (StreamingTableMetadata.catalogTableExists(spark, name))
            StreamingTableErrors.invalid(s"Streaming target '$identity' appeared during DROP admission")
          StreamingDependencyCatalog.lookup(spark, identity) match {
            case Some(record) if StreamingDependencyWitness.configured(spark) =>
              val (onRemoved, publishDrop) = OpenIvmStateSync.prepareDropBackup(spark)
              StreamingDependencyWitness.finishMissing(spark, record, onRemoved)
              publishDrop
            case _ => OpenIvmStateSync.retryDropBackup(spark)
          }
        }
        publish()
        return StreamingTableStatus(
          tableName = StreamingTableMetadata.quoteMultipart(name),
          queryId = None,
          runId = None,
          status = "not_found",
          checkpointLocation = None,
          definitionHash = None,
          isActive = false,
          lastProgress = None,
          lastFailure = None
        )
      }
      StreamingTableErrors.invalid(
        s"Streaming table ${StreamingTableMetadata.quoteMultipart(name)} does not exist"
      )
    }

    val drop        = planned.get
    val target      = drop.target
    val manifest    = drop.manifest
    val plan = afterCascades(spark, insight) {
      resolveCascadePlan(spark, dropNode(drop), forDrop = true, new MaterializedCascadeSources(spark))
    }
    CommandConcurrencyInjection.sampleStage.value.foreach(_("streaming_drop_plan"))
    val descendants = plan.descendants
    insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S8)
    StreamingInsightEvents.branch(
      spark,
      insight.operationId,
      insight.targetRelation,
      org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S8,
      policy = "explicit_drop",
      details = Seq(
        "target_identity"  -> target.identity,
        "target_exists"    -> drop.registered,
        "if_exists"        -> ifExists,
        "descendant_count" -> descendants.size
      )
    )
    StreamingInsightEvents.cascadePlan(
      spark,
      insight.operationId,
      insight.targetRelation,
      target.identity,
      descendants,
      completedIdentities = Set.empty,
      reason = "explicit_drop"
    )
    val streamingLockKeys = (target.identity +: descendants.filter(_.kind == "streaming").map(_.identity))
      .map(StreamingTableRegistry.lifecycleLockKey)
    val materializedLockKeys =
      target.identity +: descendants.map(_.identity)
    val admissionDeadline               = insight.startAdmission()
    val (onCatalogRemoved, publishDrop) = OpenIvmStateSync.prepareDropBackup(spark)
    val result =
      try
        RefreshMutex.withLocks(Seq(cascadeKey(spark)), materializedLockKeys, admissionDeadline) {
          StreamingTableRegistry.withTargetLocks(spark, streamingLockKeys, admissionDeadline) {
            if (StreamingDropRecovery.resolve(spark, name) != planned)
              StreamingTableErrors.invalid(s"Target ${target.sqlIdentifier} changed during DROP admission")
            val verifiedPlan = resolveCascadePlan(
              spark,
              dropNode(drop),
              forDrop = true,
              new MaterializedCascadeSources(spark, plan.observed)
            )
            if (verifiedPlan.root != plan.root || !admittedDescendants(plan.descendants, verifiedPlan.descendants))
              StreamingTableErrors.invalid(
                s"Downstream dependencies for ${target.sqlIdentifier} changed during DROP admission"
              )
            val descendants = verifiedPlan.descendants
            val registryKey = StreamingTableRegistry.targetKey(target)
            val before      = statusFor(spark, target, manifest, forcedStatus = None)
            insight.observe(before)
            StreamingTableStopLifecycle.afterStops(
              Seq(
                () => stopCascadeWriters(spark, descendants, insight.stopDeadline, insight.operationId),
                () => stopNative(spark, target, registryKey, insight.stopDeadline, insight.operationId)
              )
            ) {
              if (
                StreamingDropRecovery.resolve(spark, name) != planned ||
                resolveCascadePlan(
                  spark,
                  dropNode(drop),
                  forDrop = true,
                  new MaterializedCascadeSources(spark, verifiedPlan.observed)
                ) != verifiedPlan
              )
                StreamingTableErrors.invalid(
                  s"Target or dependencies of ${target.sqlIdentifier} changed after stopping"
                )
              dropResolvedCascade(
                spark,
                descendants,
                StreamingArchiveContext(
                  action = "cascade",
                  operationId = insight.operationId,
                  rootTarget = target.identity,
                  causedBy = Some(target.identity)
                ),
                deadline = insight.stopDeadline,
                insightOperation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Streaming,
                root = Some(verifiedPlan.root),
                parentsByIdentity = verifiedPlan.parentsByIdentity,
                onCatalogRemoved = onCatalogRemoved
              )
              val stopped = before.copy(status = "stopped", isActive = false)
              StreamingInsightEvents.action(
                spark,
                insight.operationId,
                target.sqlIdentifier,
                targetKind = "streaming",
                targetIdentity = target.identity,
                causedBy = None,
                stage = "query",
                code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStopped,
                message =
                  if (before.isActive) "Stopped the root native streaming query before DROP."
                  else "The root native streaming query was already stopped before DROP.",
                status = if (before.isActive) "stopped" else "already_stopped",
                runtime = Some(stopped)
              )
              val archived = StreamingDropRecovery.finish(
                spark,
                drop,
                StreamingArchiveContext(
                  action = "drop",
                  operationId = insight.operationId,
                  rootTarget = target.identity
                ),
                onCatalogRemoved
              )
              emitArchiveAction(
                spark,
                insight,
                target.sqlIdentifier,
                targetKind = "streaming",
                targetIdentity = target.identity,
                causedBy = None,
                Some(archived)
              )
              StreamingInsightEvents.action(
                spark,
                insight.operationId,
                target.sqlIdentifier,
                targetKind = "streaming",
                targetIdentity = target.identity,
                causedBy = None,
                stage = "target_cleanup",
                code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetDropped,
                message = "Dropped the owned streaming target.",
                details = Seq("target_path" -> target.dataPath)
              )
              val status = StreamingTableStatus(
                tableName = target.sqlIdentifier,
                queryId = None,
                runId = None,
                status = "dropped",
                checkpointLocation = Some(target.checkpointLocation),
                definitionHash = Some(manifest.definitionHash),
                isActive = false,
                lastProgress = None,
                lastFailure = None
              )
              status
            }
          }
        }
      finally publishDrop()
    result
  }

  def show(
      spark: SparkSession,
      namespace: Option[Seq[String]],
      pattern: Option[String] = None
  ): Seq[StreamingTableStatus] = SparkSessionAccess.withActiveSession(spark) {
    val catalogNames = candidateCatalogNames(spark, namespace, pattern)
    val knownTargets = StreamingTableRegistry
      .registeredTargets(spark)
      .filter(target => namespace.forall(matchesNamespace(spark, target.name, _)))
    val knownByIdentity = knownTargets.map(target => target.identity -> target).toMap
    val registryNames   = knownTargets.map(_.name)
    val candidates = (catalogNames ++ registryNames)
      .groupBy(name => StreamingTableMetadata.canonicalIdentity(spark, name))
      .toSeq
      .sortBy(_._1)
      .map { case (_, names) => names.head }
    resolveShowCandidates(candidates, pattern) { name =>
      val identity                             = StreamingTableMetadata.canonicalIdentity(spark, name)
      val known                                = knownByIdentity.get(identity)
      var resolutionFailure: Option[Throwable] = None
      val target =
        try
          Some(
            retryTransientCatalogFailure(spark, resolvingKnownTarget = known.nonEmpty) {
              StreamingTableMetadata.resolveDeltaTarget(
                spark,
                name,
                requireTableIdMarker = true,
                preserveResolutionFailure = true
              )
            }
          )
        catch {
          case NonFatal(error) if known.nonEmpty =>
            resolutionFailure = Some(error)
            None
          case _: org.apache.spark.sql.AnalysisException => None
        }
      target
        .map { owned =>
          try {
            val manifest = retryTransientCatalogFailure(spark) {
              val manifest = StreamingTableMetadata.readManifest(spark, owned)
              StreamingTableMetadata.verifyOwned(spark, owned, manifest)
              manifest
            }
            statusFor(spark, owned, manifest, forcedStatus = None)
          } catch {
            case NonFatal(error) if transientCatalogFailure(error) =>
              activeRunStatus(spark, owned).getOrElse(
                metadataErrorStatus(spark, owned, Option(error.getMessage).getOrElse(error.getClass.getName))
              )
            case NonFatal(error) =>
              metadataErrorStatus(spark, owned, Option(error.getMessage).getOrElse(error.getClass.getName))
          }
        }
        .orElse {
          known.flatMap { target =>
            val transient   = resolutionFailure.exists(transientCatalogFailure)
            lazy val active = activeRunStatus(spark, target)
            if (resolutionFailure.exists(missingFromCatalog) && !catalogObjectMayExist(spark, target.name))
              uncommittedStatus(spark, target)
            else if (transient && active.nonEmpty) active
            else
              Some(
                metadataErrorStatus(
                  spark,
                  target,
                  "The known owned target could not be resolved; ownership could not be verified. " +
                    resolutionFailure
                      .map(resolutionFailureDetails)
                      .getOrElse("No readable Delta relation was returned"),
                  fallbackStatus = if (transient) "metadata_unavailable" else "metadata_error"
                )
              )
          }
        }
    }
  }

  /** Status of a target this session registered but no catalog object names.
    *
    * While its run is active the run's own status is reported, so a slow or lagging catalog commit does
    * not fail the run. Once no run is active the target is absent, so the next CREATE replaces the
    * uncommitted residue; a failed run keeps reporting its failure.
    */
  private def uncommittedStatus(
      spark: SparkSession,
      target: StreamingTableTarget
  ): Option[StreamingTableStatus] =
    activeRunStatus(spark, target).orElse {
      val entry = StreamingTableRegistry.entry(spark, StreamingTableRegistry.targetKey(target), target)
      if (entry.snapshot.lastFailure.nonEmpty)
        Some(metadataErrorStatus(spark, target, "The owned target is not in the catalog"))
      else None
    }

  /** Status of the session's own active run for a target, reported from the registry alone. */
  private def activeRunStatus(
      spark: SparkSession,
      target: StreamingTableTarget
  ): Option[StreamingTableStatus] = {
    val entry    = StreamingTableRegistry.entry(spark, StreamingTableRegistry.targetKey(target), target)
    val snapshot = entry.snapshot
    entry.currentQuery.filter(_.isActive).map { query =>
      StreamingTableStatus(
        tableName = target.sqlIdentifier,
        queryId = Some(query.id.toString),
        runId = Some(query.runId.toString),
        status = snapshot.diagnosticStatus.getOrElse("active"),
        checkpointLocation = Some(target.checkpointLocation),
        definitionHash = Option(entry.definitionHash),
        isActive = true,
        lastProgress = snapshot.lastProgress,
        lastFailure = snapshot.lastFailure
      )
    }
  }

  /** Whether a failure is a metastore or storage connection timeout that a later attempt can survive. */
  private[streaming] def transientCatalogFailure(error: Throwable): Boolean =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(16).exists { cause =>
      val className = cause.getClass.getName
      val message   = Option(cause.getMessage).getOrElse("")
      cause.isInstanceOf[java.net.SocketTimeoutException] ||
      cause.isInstanceOf[java.util.concurrent.TimeoutException] ||
      className.endsWith(".ConnectionPoolTimeoutException") ||
      className.endsWith(".ConnectTimeoutException") ||
      message.contains("Failed to get database metadata") ||
      message.contains("Timeout waiting for connection from pool")
    }

  private def blobServerBusy(error: Throwable): Boolean = {
    def matches(cause: Throwable): Boolean =
      cause.getClass.getName == "com.azure.storage.blob.models.BlobStorageException" &&
        Option(cause.getMessage).exists(m =>
          m.startsWith("Status code 503,") && m.contains("<Error><Code>ServerBusy</Code>")
        )
    matches(error) || (error.getClass == classOf[RuntimeException] && Option(error.getCause).exists(matches))
  }

  /** ServerBusy permits another known-target read, never an active-run fallback on exhaustion. */
  private[streaming] def retryTransientCatalogFailure[A](
      spark: SparkSession,
      resolvingKnownTarget: Boolean = false
  )(read: => A): A = {
    val deadline = System.nanoTime() + StreamingLifecycleSettings.fromSpark(spark).catalogRetryTimeout.toNanos
    @scala.annotation.tailrec
    def attempt(backoffMillis: Long): A =
      scala.util.Try(read) match {
        case scala.util.Success(value) => value
        case scala.util.Failure(error @ NonFatal(_))
            if transientCatalogFailure(error) || (resolvingKnownTarget && blobServerBusy(error)) =>
          val remainingMillis = (deadline - System.nanoTime()) / 1000000L
          if (remainingMillis <= 0L) throw error
          Thread.sleep(math.min(backoffMillis, remainingMillis))
          attempt(math.min(backoffMillis * 2L, 8000L))
        case scala.util.Failure(error) => throw error
      }
    attempt(250L)
  }

  private def missingFromCatalog(error: Throwable): Boolean =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(8).exists {
      case _: org.apache.spark.sql.catalyst.analysis.NoSuchTableException => true
      case cause => Option(cause.getMessage).exists(_.contains("TABLE_OR_VIEW_NOT_FOUND"))
    }

  private def catalogObjectMayExist(spark: SparkSession, name: Seq[String]): Boolean =
    try StreamingTableMetadata.catalogTableExists(spark, name)
    catch { case NonFatal(_) => true }

  /** Remove OpenIVM-owned residue that an interrupted first CREATE left without committing its catalog
    * table, so the creation starts fresh instead of failing on the occupied location.
    *
    * @param spark      active session
    * @param name       requested streaming-table name
    * @param identity   canonical identity of the requested target
    * @param path       managed path the creation uses
    * @param definition requested definition, whose sources the deletion must not overlap
    * @param insight    operation receiving the cleanup events
    */
  private def discardUncommittedCreation(
      spark: SparkSession,
      name: Seq[String],
      identity: String,
      path: String,
      definition: StreamingTableDefinition,
      insight: InsightOperation
  ): Unit =
    StreamingTableMetadata.uncommittedCreationResidue(spark, name, identity, path).foreach { residue =>
      val registryKey = StreamingTableRegistry.targetKey(residue)
      stopNative(spark, residue, registryKey, insight.stopDeadline, insight.operationId)
      val archived = StreamingTableMetadata.discardUncommittedCreation(
        spark,
        residue,
        definition.sourcePaths,
        StreamingArchiveContext(action = "interrupted-create", operationId = insight.operationId, rootTarget = identity)
      )
      StreamingTableRegistry.forget(spark, registryKey)
      emitArchiveAction(
        spark,
        insight,
        insight.targetRelation,
        targetKind = "streaming",
        targetIdentity = identity,
        causedBy = None,
        archived
      )
      StreamingInsightEvents.action(
        spark,
        insight.operationId,
        insight.targetRelation,
        targetKind = "streaming",
        targetIdentity = identity,
        causedBy = None,
        stage = "target_cleanup",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetDropped,
        message = "Removed the residue of an interrupted creation that never committed its catalog table.",
        status = "interrupted_create_cleanup",
        details = Seq("target_path" -> path)
      )
    }

  private[streaming] def resolveShowCandidates[A](
      names: Seq[Seq[String]],
      pattern: Option[String]
  )(resolve: Seq[String] => Option[A]): Seq[A] =
    names
      .filter(name => pattern.forall(value => StringUtils.filterPattern(Seq(name.last), value).nonEmpty))
      .flatMap(name => resolve(name).toSeq)

  private[streaming] def resolutionFailureDetails(error: Throwable): String =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .map { cause =>
        val message = StreamingTableDefinition.redactText(Option(cause.getMessage).getOrElse("")).take(120)
        s"${cause.getClass.getName.take(80)}: $message"
      }
      .mkString(" caused by ")

  private def metadataErrorStatus(
      spark: SparkSession,
      target: StreamingTableTarget,
      message: String,
      fallbackStatus: String = "metadata_error"
  ): StreamingTableStatus = {
    val entry    = StreamingTableRegistry.entry(spark, StreamingTableRegistry.targetKey(target), target)
    val snapshot = entry.snapshot
    StreamingTableStatus(
      tableName = target.sqlIdentifier,
      queryId = snapshot.queryId,
      runId = snapshot.runId,
      status = snapshot.diagnosticStatus.getOrElse(fallbackStatus),
      checkpointLocation = Some(target.checkpointLocation),
      definitionHash = Option(entry.definitionHash),
      isActive = entry.currentQuery.exists(_.isActive),
      lastProgress = snapshot.lastProgress,
      lastFailure = snapshot.lastFailure.orElse(Some(StreamingTableDefinition.redactText(message).take(2048)))
    )
  }

  private def compatibleDefinition(
      manifest: StreamingTableManifest,
      definition: StreamingTableDefinition
  ): Boolean =
    manifest.definitionHash == definition.fingerprint ||
      definition.legacyFingerprints.contains(manifest.definitionHash) ||
      StreamingTableDefinition.semanticallyEquivalent(manifest.semanticJson, definition.semanticJson)

  /** The statement as the CREATE that recorded `manifest` declared it, when a re-issue spells a source differently but
    * each of its relations resolves to the same catalog entry: by a bare name, one qualified by its schema or catalog,
    * or one under the internal database a managed lakehouse reports. The statement is prepared again with the recorded
    * spellings, in the namespace the recorded bare names resolved in, and counts only when its fingerprint is exactly
    * the recorded one and it reads the same physical sources. The re-issue then resumes the target with the recorded
    * definition and input scope, without rewriting its manifest.
    */
  private def declaredAsRecorded(
      spark: SparkSession,
      spec: StreamingTableSpec,
      manifest: StreamingTableManifest,
      definition: StreamingTableDefinition
  ): Option[Prepared] = {
    def physical(sources: Seq[StreamingSourceDefinition]) = sources.map(s => (s.deltaPath, s.deltaTableId))
    if (manifest.definitionHash == definition.fingerprint) None
    else
      scala.util
        .Try {
          StreamingTableDefinition.declaredAsRecorded(spark, spec.query, manifest.semanticJson).map {
            case (query, namespace) =>
              def again(session: SparkSession) = prepare(session, spec.copy(query = query))
              namespace.fold(again(spark)) { database =>
                SparkSessionAccess.withIsolatedSession(spark) { isolated =>
                  isolated.catalog.setCurrentDatabase(database)
                  again(isolated)
                }
              }
          }
        }
        .toOption
        .flatten
        .filter(recorded =>
          recorded.definition.fingerprint == manifest.definitionHash &&
            physical(recorded.definition.sources) == physical(definition.sources)
        )
  }

  private def resumableDrift(
      spark: SparkSession,
      manifest: StreamingTableManifest,
      spec: StreamingTableSpec,
      definition: StreamingTableDefinition,
      expandsViews: Boolean
  ): Boolean =
    manifest.definitionHash != definition.fingerprint &&
      !StreamingTableDefinition.semanticallyEquivalent(manifest.semanticJson, definition.semanticJson) &&
      (StreamingDefinitionDrift.resumable(
        manifest.semanticJson,
        definition,
        expandsViews,
        StreamingDefinitionDrift.ignoreAnalyzedPlanDrift(spark),
        manifest.readSignature
      ) || StreamingDefinitionDrift.equivalentTextPath(spark, manifest, spec, definition))

  private def prepareRebuildAdmission(
      spark: SparkSession,
      spec: StreamingTableSpec,
      runtime: StreamingRuntimeOptions,
      definition: StreamingTableDefinition,
      expandsViews: Boolean
  ): Option[Seq[StreamingTableCascadeTarget]] =
    if (
      runtime.onQueryChange != "rebuild" ||
      StreamingTableMetadata.interruptedCreation(spark, spec.name).nonEmpty ||
      !StreamingTableMetadata.catalogTableExists(spark, spec.name)
    ) None
    else {
      val target   = StreamingTableMetadata.resolveDeltaTarget(spark, spec.name, requireTableIdMarker = true)
      val manifest = StreamingDropRecovery.rebuildManifest(spark, target, target.identity)
      StreamingTableMetadata.verifyOwned(spark, target, manifest)
      if (
        compatibleDefinition(manifest, definition) ||
        resumableDrift(spark, manifest, spec, definition, expandsViews) ||
        declaredAsRecorded(spark, spec, manifest, definition).isDefined
      ) None
      else {
        val descendants = StreamingTableMetadata
          .pendingResetIntent(spark, target)
          .map(_.descendants)
          .getOrElse(resolveCascadeDescendantsForRebuild(spark, target, manifest))
        afterRebuildPlanHookForTesting()
        Some(descendants)
      }
    }

  private def reconcileExisting(
      spark: SparkSession,
      frame: DataFrame,
      spec: StreamingTableSpec,
      runtime: StreamingRuntimeOptions,
      definition: StreamingTableDefinition,
      target: StreamingTableTarget,
      storedManifest: StreamingTableManifest,
      insight: InsightOperation,
      rebuildAdmission: Option[Seq[StreamingTableCascadeTarget]],
      expandsViews: Boolean,
      inputs: Option[StreamingInputScope]
  ): StreamingTableStatus = {
    inputs.foreach(_.verifyAdmission(spark))
    val reset  = reconcileResetJournal(spark, target, storedManifest, definition, runtime, spec, rebuildAdmission)
    val replay = reset.exists(_.original(target))
    // A replayed reset keeps the journaled generation's definition; it never adopts resumable drift.
    val adoptedDrift = !replay && resumableDrift(spark, storedManifest, spec, definition, expandsViews)
    val manifest =
      if (adoptedDrift) StreamingTableMetadata.manifestFor(target, definition) else storedManifest

    val exactDefinition            = manifest.definitionHash == definition.fingerprint
    val compatibleLegacyDefinition = !exactDefinition && compatibleDefinition(manifest, definition)
    if (replay || (!exactDefinition && !compatibleLegacyDefinition)) {
      val rebuildDecision = StreamingTableDefinition.rebuildDecision(
        manifest.definitionHash,
        manifest.semanticJson,
        manifest.diagnosticJson,
        definition
      )
      if (runtime.onQueryChange != "rebuild") {
        val current = statusFor(spark, target, manifest, forcedStatus = None)
        insight.observe(current)
        insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S6)
        StreamingInsightEvents.semanticBranch(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S6,
          rebuildDecision,
          policy = runtime.onQueryChange,
          details = Seq(
            "target_identity" -> target.identity,
            "target_path"     -> target.dataPath,
            "active"          -> current.isActive
          ),
          level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Warn
        )
        StreamingTableErrors.invalid(
          s"Streaming table ${target.sqlIdentifier} has a different semantic definition; " +
            "submit OPTIONS ('onQueryChange'='rebuild') to replace this owned target"
        )
      }
      rebuild(
        spark,
        frame,
        spec,
        runtime,
        definition,
        target,
        manifest,
        rebuildDecision,
        insight,
        rebuildAdmission,
        reset,
        inputs
      )
    } else {
      val completedReset = reset.filter(_.upstreamDropped)
      completedReset.foreach(StreamingDependencyWitness.retireCompleted(spark, _))
      val registryKey   = StreamingTableRegistry.targetKey(target)
      val observedQuery = StreamingTableRegistry.findActive(spark, registryKey, target)
      if (observedQuery.exists(query => !query.isActive))
        stopNative(spark, target, registryKey, insight.stopDeadline, insight.operationId)
      val active        = StreamingTableRegistry.findActive(spark, registryKey, target)
      val changedTuning = storedManifest.operationalHash != definition.operationalHash
      val before        = statusFor(spark, target, manifest, forcedStatus = None)
      insight.observe(before)
      // A manifest from before read signatures gains one, so later unread-column drift can resume.
      val recordsReads = StreamingDefinitionDrift.recordsReads(storedManifest.readSignature, definition)
      // One keeping an input scope an earlier build bound to its location records that scope's location-free digest,
      // so a driver with any state path or state-sync destination resumes it (#511).
      val recordsPortable =
        definition.inputScopePortableDigest.exists(_ => storedManifest.inputScopePortableDigest.isEmpty) ||
          definition.inputReadScopePortableDigest.exists(_ => storedManifest.inputReadScopePortableDigest.isEmpty)
      lazy val effectiveManifest =
        if (adoptedDrift || compatibleLegacyDefinition || changedTuning || recordsReads || recordsPortable)
          StreamingTableMetadata.replaceManifest(spark, target, definition)
        else manifest
      if (active.nonEmpty && !changedTuning) {
        publishDependencyTarget(
          spark,
          target,
          definition,
          reuseActive = completedReset.isEmpty,
          completingReset = completedReset.nonEmpty
        )
        completedReset.foreach(StreamingTableMetadata.clearResetIntent(spark, _))
        insight.selectBranch(org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S2)
        StreamingInsightEvents.branch(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S2,
          policy = runtime.onQueryChange,
          details = StreamingInsightEvents.fingerprintDetails("definition", definition.fingerprint) ++ Seq(
            "target_identity"              -> target.identity,
            "compatible_legacy_definition" -> compatibleLegacyDefinition,
            "adopted_definition_drift"     -> adoptedDrift
          )
        )
        val status = statusFor(spark, target, effectiveManifest, forcedStatus = Some("active"))
        insight.observe(status)
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          targetKind = "streaming",
          targetIdentity = target.identity,
          causedBy = None,
          stage = "query",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetReused,
          message = "Reused the active native streaming query.",
          status = "active_reused",
          runtime = Some(status)
        )
        status
      } else {
        val branchCode =
          if (changedTuning) org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S4
          else org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S3
        insight.selectBranch(branchCode)
        StreamingInsightEvents.branch(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          branchCode,
          policy = runtime.onQueryChange,
          details = StreamingInsightEvents.fingerprintDetails("definition", definition.fingerprint) ++
            (if (changedTuning)
               StreamingInsightEvents.fingerprintDetails("previous_operational", storedManifest.operationalHash) ++
                 StreamingInsightEvents.fingerprintDetails("requested_operational", definition.operationalHash)
             else Seq.empty) ++
            Seq(
              "target_identity"              -> target.identity,
              "was_active"                   -> before.isActive,
              "compatible_legacy_definition" -> compatibleLegacyDefinition,
              "adopted_definition_drift"     -> adoptedDrift
            )
        )
        inputs.foreach(_.verifyAdmission(spark))
        def publishResume(): Unit =
          publishDependencyTarget(spark, target, definition, completingReset = completedReset.nonEmpty)
        if (active.nonEmpty) {
          publishResume()
          stopNative(spark, target, registryKey, insight.stopDeadline, insight.operationId)
          StreamingInsightEvents.action(
            spark,
            insight.operationId,
            target.sqlIdentifier,
            targetKind = "streaming",
            targetIdentity = target.identity,
            causedBy = None,
            stage = "query",
            code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStopped,
            message = "Stopped the active native query before applying operational tuning.",
            status = "stopped_for_restart",
            runtime = Some(before.copy(status = "stopped", isActive = false))
          )
          inputs.foreach(_.verifyAdmission(spark))
        }
        val committedEnd = StreamingCheckpointProgress.verify(spark, target, definition.semanticJson, frame)
        if (active.isEmpty) publishResume()
        val status = startNative(
          spark,
          frame,
          spec,
          runtime,
          target,
          effectiveManifest,
          if (changedTuning) "restarted" else "initializing",
          insight.operationId,
          inputs,
          committedEnd
        )
        completedReset.foreach(StreamingTableMetadata.clearResetIntent(spark, _))
        insight.observe(status)
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          targetKind = "streaming",
          targetIdentity = target.identity,
          causedBy = None,
          stage = "query",
          code =
            if (changedTuning)
              org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryRestarted
            else org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryResumed,
          message =
            if (changedTuning) "Restarted the native streaming query with operational tuning."
            else "Resumed the native streaming query from its checkpoint.",
          status = status.status,
          runtime = Some(status)
        )
        status
      }
    }
  }

  private def preflightRebuild(
      spark: SparkSession,
      definition: StreamingTableDefinition,
      original: StreamingTableCascadeTarget,
      destination: String,
      descendants: Seq[StreamingTableCascadeTarget]
  ): Unit = {
    checkCascadeArchives(spark, Some(original), descendants, Some(destination))
    (original +: descendants)
      .flatMap(deletionPaths(spark, _))
      .foreach(path => StreamingTableMetadata.validateNoSourceTargetOverlap(spark, definition.sourcePaths, Some(path)))
  }

  private def admittedDescendants(
      admitted: Seq[StreamingTableCascadeTarget],
      verified: Seq[StreamingTableCascadeTarget]
  ): Boolean = {
    val generations = admitted.map(t => t.identity -> t.copy(causedBy = None)).toMap
    verified.forall(t => generations.get(t.identity).contains(t.copy(causedBy = None)))
  }

  private def cascadeKey(spark: SparkSession): String = s"drop-cascade:${FeatureGate.stateWarehouse(spark)}"

  private def afterCascades[A](spark: SparkSession, insight: InsightOperation)(plan: => A): A =
    try plan
    catch {
      case _: org.apache.spark.sql.AnalysisException | _: FileNotFoundException =>
        CommandConcurrencyInjection.sampleStage.value.foreach(_("cascade_retry"))
        RefreshMutex.withLock(cascadeKey(spark), insight.planningAdmission())(plan)
    }

  private def rebuild(
      spark: SparkSession,
      frame: DataFrame,
      spec: StreamingTableSpec,
      runtime: StreamingRuntimeOptions,
      definition: StreamingTableDefinition,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      rebuildDecision: StreamingRebuildDecision,
      insight: InsightOperation,
      rebuildAdmission: Option[Seq[StreamingTableCascadeTarget]],
      pending: Option[StreamingTableResetIntent],
      inputs: Option[StreamingInputScope]
  ): StreamingTableStatus = {
    val destination = StreamingTableMetadata
      .plannedTargetPath(spark, spec.name, spec.location)
      .getOrElse(StreamingTableErrors.invalid("Cannot verify the replacement streaming checkpoint path"))
    inputs.foreach(_.verifyTarget(spark, target.identity, destination))
    StreamingTableMetadata.validateRebuildDestination(
      spark,
      target.dataPath,
      destination,
      mustBeAbsent = destination != target.dataPath
    )
    val descendants = pending
      .map(_.descendants)
      .getOrElse(resolveCascadeDescendantsForRebuild(spark, target, manifest))
    descendants.filter(_.kind == "streaming").foreach { child =>
      if (StreamingTableMetadata.pendingResetIntent(spark, child.identity, Some(child.dataPath)).nonEmpty)
        StreamingTableErrors.invalid(s"Complete or drop the pending rebuild of '${child.identity}' first")
    }
    if (!rebuildAdmission.exists(admittedDescendants(_, descendants)))
      StreamingTableErrors.invalid(
        s"Downstream dependencies for ${target.sqlIdentifier} changed during rebuild admission; resubmit CREATE"
      )
    val root = streamingTarget(target, manifest)
    pending.foreach { intent =>
      StreamingDependencyWitness.verifyReset(spark, withOriginalTableId(intent, target))
      verifyResetClosure(spark, target, intent)
    }
    StreamingDependencyWitness.requireParents(spark, resolveManagedDependencySources(spark, definition))
    preflightRebuild(spark, definition, root, destination, descendants)
    val branchCode =
      if (pending.nonEmpty) org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S7
      else org.openivm.spark.insights.OpenIvmInsightsContract.BranchCode.S5
    val authoritativeDecision = pending
      .flatMap(_.rebuildDecision)
      .getOrElse(rebuildDecision)
    insight.selectBranch(branchCode)
    StreamingInsightEvents.semanticBranch(
      spark,
      insight.operationId,
      target.sqlIdentifier,
      branchCode,
      authoritativeDecision,
      policy = runtime.onQueryChange,
      details = Seq(
        "target_identity"  -> target.identity,
        "target_path"      -> target.dataPath,
        "descendant_count" -> descendants.size
      ) ++ pending.toSeq.flatMap(recoveryDetails)
    )
    StreamingInsightEvents.cascadePlan(
      spark,
      insight.operationId,
      target.sqlIdentifier,
      target.identity,
      descendants,
      pending.map(_.completedDescendantIdentities.toSet).getOrElse(Set.empty),
      reason = authoritativeDecision.code
    )
    pending.foreach { intent =>
      StreamingInsightEvents.recoveryState(
        spark,
        insight.operationId,
        target.sqlIdentifier,
        intent,
        phase = "resuming"
      )
    }
    val registryKey = StreamingTableRegistry.targetKey(target)
    val before      = statusFor(spark, target, manifest, forcedStatus = None)
    insight.observe(before)
    val completed = pending.map(_.completedDescendantIdentities.toSet).getOrElse(Set.empty[String])
    StreamingTableStopLifecycle.afterStops(
      Seq(
        () =>
          stopCascadeWriters(
            spark,
            descendants.filterNot(descendant => completed.contains(descendant.identity)),
            insight.stopDeadline,
            insight.operationId
          ),
        () => stopNative(spark, target, registryKey, insight.stopDeadline, insight.operationId)
      )
    ) {
      inputs.foreach(_.verifyAdmission(spark))
      pending.foreach(StreamingTableMetadata.repairResetIntent(spark, _))
      val intent = pending.getOrElse {
        val verified = resolveCascadeDescendantsForRebuild(spark, target, manifest)
        if (verified != descendants)
          StreamingTableErrors.invalid(
            s"Downstream dependencies for ${target.sqlIdentifier} changed during rebuild admission"
          )
        StreamingTableMetadata.writeOrVerifyResetIntent(
          spark,
          target,
          definition.fingerprint,
          manifest.sourcePaths,
          rebuildDecision,
          descendants,
          operationId = insight.operationId,
          replacementPath = Some(destination)
        )
      }
      pending.foreach(StreamingDependencyWitness.retireCompleted(spark, _))
      StreamingDependencyCatalog.backupNow(spark)
      val afterDescendants = dropCascadeDescendants(spark, intent, insight, recovering = pending.isDefined)
      StreamingInsightEvents.action(
        spark,
        insight.operationId,
        target.sqlIdentifier,
        targetKind = "streaming",
        targetIdentity = target.identity,
        causedBy = None,
        stage = "query",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStopped,
        message =
          if (before.isActive) "Stopped the root native streaming query before rebuild."
          else "The root native streaming query was already stopped before rebuild.",
        status = if (before.isActive) "stopped_for_rebuild" else "already_stopped",
        runtime = Some(before.copy(status = "stopped", isActive = false))
      )

      val current = StreamingTableMetadata.resolveDeltaTarget(spark, spec.name, requireTableIdMarker = true)
      if (
        current.dataPath != target.dataPath ||
        current.deltaTableId != target.deltaTableId ||
        current.tableId != target.tableId
      )
        StreamingTableErrors.invalid(
          s"Target ${target.sqlIdentifier} changed during rebuild admission; refusing destructive reset"
        )
      if (!StreamingTableMetadata.pendingResetIntent(spark, current).contains(afterDescendants))
        StreamingTableErrors.invalid(s"Reset journal changed before removing ${current.sqlIdentifier}")
      val archived = StreamingTableMetadata.dropOwnedCatalogAndData(
        spark,
        current,
        manifest.sourcePaths,
        StreamingArchiveContext(
          action = "rebuild",
          operationId = intent.operationId,
          rootTarget = intent.targetIdentity,
          rebuildDecision = intent.rebuildDecision
        )
      )
      emitArchiveAction(
        spark,
        insight,
        current.sqlIdentifier,
        targetKind = "streaming",
        targetIdentity = current.identity,
        causedBy = None,
        archived
      )
      StreamingInsightEvents.action(
        spark,
        insight.operationId,
        current.sqlIdentifier,
        targetKind = "streaming",
        targetIdentity = current.identity,
        causedBy = None,
        stage = "target_cleanup",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetDropped,
        message = "Dropped the previous owned streaming target generation.",
        status = "dropped_for_rebuild",
        details = Seq("target_path" -> current.dataPath)
      )
      StreamingTableRegistry.forget(spark, registryKey)
      RetainedDeltaRows.retire(spark, RetainedDeltaRows.streamOwner(target.identity))
      val upstreamDropped = afterDescendants.copy(upstreamDropped = true)
      StreamingTableMetadata.updateResetIntent(spark, afterDescendants, upstreamDropped)
      StreamingDependencyWitness.retire(spark, target.identity, target.deltaTableId)

      inputs.foreach(_.verifyAdmission(spark))
      val replacement =
        StreamingTableMetadata.createOwnedTarget(spark, spec, frame.schema, definition, reset = Some(upstreamDropped))
      StreamingInsightEvents.action(
        spark,
        insight.operationId,
        replacement.sqlIdentifier,
        targetKind = "streaming",
        targetIdentity = replacement.identity,
        causedBy = None,
        stage = "target",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingTargetRecreated,
        message = "Recreated the owned streaming target after semantic change.",
        details = Seq(
          "target_path"         -> replacement.dataPath,
          "checkpoint_location" -> replacement.checkpointLocation
        )
      )
      StreamingTableMetadata.validateNoSourceTargetOverlap(
        spark,
        definition.sourcePaths,
        Some(replacement.dataPath)
      )
      inputs.foreach(_.verifyTarget(spark, replacement.identity, replacement.dataPath))
      inputs.foreach(_.verifyAdmission(spark))
      val replacementManifest =
        StreamingTableMetadata.writeManifest(spark, replacement, definition, Some(upstreamDropped))
      publishDependencyTarget(spark, replacement, definition, completingReset = true)
      val status =
        startNative(
          spark,
          frame,
          spec,
          runtime,
          replacement,
          replacementManifest,
          "rebuilding",
          insight.operationId,
          inputs,
          fresh = true
        )
      insight.observe(status)
      StreamingInsightEvents.action(
        spark,
        insight.operationId,
        replacement.sqlIdentifier,
        targetKind = "streaming",
        targetIdentity = replacement.identity,
        causedBy = None,
        stage = "query",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStarted,
        message = "Started the rebuilt native streaming query.",
        status = status.status,
        runtime = Some(status)
      )
      StreamingTableMetadata.clearResetIntent(spark, upstreamDropped)
      pending.foreach { _ =>
        StreamingInsightEvents.recoveryState(
          spark,
          insight.operationId,
          target.sqlIdentifier,
          upstreamDropped,
          phase = "completed"
        )
      }
      status
    }
  }

  private[spark] def withCascadeLocks[A](
      spark: SparkSession,
      descendants: Seq[StreamingTableCascadeTarget],
      deadline: LifecycleDeadline
  )(body: => A): A = {
    val streamingKeys = descendants
      .filter(_.kind == "streaming")
      .map(target => StreamingTableRegistry.lifecycleLockKey(target.identity))
    if (descendants.nonEmpty && streamingKeys.isEmpty) {
      // Hold every MV before removing any sibling. A state-sync capture must not observe
      // just a prefix of the cascade. Mixed plans need a separate pre-move snapshot.
      def hold(remaining: List[StreamingTableCascadeTarget]): A = remaining match {
        case head :: tail => MvCatalog.withLifecycle(spark, tableIdentifier(head.name))(hold(tail))
        case Nil          => OpenIvmStateBarrier.withMutation(spark)(body)
      }
      hold(descendants.sortBy(_.identity).toList)
    } else StreamingTableRegistry.withTargetLocks(spark, streamingKeys, deadline)(body)
  }

  private[spark] def dropResolvedCascade(
      spark: SparkSession,
      descendants: Seq[StreamingTableCascadeTarget],
      context: StreamingArchiveContext,
      deadline: LifecycleDeadline,
      insightOperation: String = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
      root: Option[StreamingTableCascadeTarget] = None,
      parentsByIdentity: Map[String, Seq[StreamingTableCascadeTarget]] = Map.empty,
      onCatalogRemoved: () => Unit = () => ()
  ): Option[() => Unit] = {
    val parked = (root.toSeq ++ descendants).filter(_.kind == "streaming").map { target =>
      preflightDrop(spark, verifiedDrop(spark, target), context.rootTarget, target.causedBy)
    }
    checkCascadeArchives(spark, root, descendants, parked = parked)
    StreamingTableStopLifecycle.afterStops(
      Seq(() => stopCascadeWriters(spark, descendants, deadline, context.operationId, insightOperation))
    ) {
      // A prior async snapshot can omit both the child and its reverse edge. A restored
      // parent must be able to find the generation whose checkpoint we are about to move.
      val byIdentity = (root.toSeq ++ descendants).map(t => t.identity -> t).toMap
      val streaming  = byIdentity.values.exists(_.kind == "streaming")
      if (StreamingDependencyWitness.configured(spark) && streaming)
        StreamingDependencyCatalog.backupNow(spark)
      val previous =
        root.filter(_.kind == "materialized").toSeq.flatMap(StreamingDropRecovery.previousMaterializedProofs(spark, _))
      var rootArchive = Option.empty[String]
      // Retiring even one child can leave the same driver's next plan empty.
      if (descendants.nonEmpty) {
        root.filter(_.kind == "materialized").foreach { target =>
          val name = tableIdentifier(target.name)
          val meta = MvCatalog
            .lookup(spark, name)
            .getOrElse(
              StreamingTableErrors
                .invalid(s"Materialized cascade root '${name.unquotedString}' disappeared during DROP")
            )
          val current = materializedNode(spark, meta)
          if (current.target != target)
            StreamingTableErrors.invalid(s"Materialized cascade root '${name.unquotedString}' changed during DROP")
          // A local replacement leaves nothing OpenIVM owns at the location; dropOne retains it.
          if (current.replacedDeltaId.isEmpty) {
            val ownership = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
            if (ownership.dataOwned && !ownership.dataTableId.contains(target.deltaTableId))
              StreamingTableErrors
                .invalid(s"Materialized cascade root '${name.unquotedString}' changed physical generation")
            val proven = ownership.dataOwned ||
              (targetAbsent(spark, target) && StreamingDropRecovery.materializedRootArchive(spark, target).nonEmpty)
            // Storage removed outside OpenIVM leaves no generation to archive; the view's own row proves it (#433).
            if (!proven && !StreamingDependencyWitness.orphaned(spark, target))
              StreamingTableErrors.invalid(s"Cannot prove materialized cascade root '${name.unquotedString}'")
            if (proven)
              rootArchive = Some(
                StreamingTableMetadata
                  .archiveMaterializedTarget(spark, target, context, rootDrop = true, descendants = descendants)
              )
          }
        }
      }
      // Stage all generation proofs before the first unlink. A failed proof write for
      // a later sibling must leave every registration, data path and parent edge intact.
      val preparedArchives = if (descendants.nonEmpty && !streaming) {
        val proofs = descendants.flatMap { target =>
          val (_, ownership) = checkedMaterializedTarget(spark, target)
          val parents        = parentsByIdentity.getOrElse(target.identity, Seq.empty)
          if (ownership.dataOwned) {
            val path = StreamingTableMetadata.archiveMaterializedTarget(
              spark,
              target,
              context,
              target.causedBy.flatMap(byIdentity.get),
              parents
            )
            Some(target.identity -> path)
          } else {
            // A restored child can have lost its physical table before the original driver stopped.
            StreamingDropRecovery
              .materializedArchive(spark, target, parents)
              .map(path => target.identity -> path.toString)
          }
        }.toMap
        byIdentity.values.foreach(StreamingDependencyWitness.prepareMaterializedDeletion(spark, _))
        proofs
      } else Map.empty[String, String]
      val cleanup = StreamingTableMetadata.materializedProofCleanup(
        spark,
        preparedArchives.values.toVector ++ previous ++ rootArchive
      )
      descendants.foreach { descendant =>
        val targetName = descendant.name.mkString(".")
        val causedBy   = descendant.causedBy.orElse(context.causedBy)
        StreamingInsightEvents.action(
          spark,
          context.operationId,
          targetName,
          targetKind = descendant.kind,
          targetIdentity = descendant.identity,
          causedBy = causedBy,
          stage = "dependent_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupStarted,
          message = "Started cleanup of a dependent managed target.",
          status = "running",
          operation = insightOperation
        )
        try {
          val result = dropCascadeTarget(
            spark,
            descendant,
            context.copy(causedBy = causedBy),
            deadline,
            insightOperation,
            onCatalogRemoved = onCatalogRemoved,
            preparedArchive = preparedArchives.get(descendant.identity),
            normalDrop = true,
            dropParent = causedBy.flatMap(byIdentity.get),
            dropParents = parentsByIdentity.getOrElse(
              descendant.identity,
              causedBy.flatMap(byIdentity.get).toSeq
            )
          )
          emitCascadeDropActions(
            spark,
            context.operationId,
            descendant,
            causedBy,
            result,
            insightOperation
          )
          StreamingInsightEvents.action(
            spark,
            context.operationId,
            targetName,
            targetKind = descendant.kind,
            targetIdentity = descendant.identity,
            causedBy = causedBy,
            stage = "dependent_cleanup",
            code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupCompleted,
            message = "Completed cleanup of a dependent managed target.",
            operation = insightOperation
          )
        } catch {
          case error: Throwable =>
            StreamingInsightEvents.action(
              spark,
              context.operationId,
              targetName,
              targetKind = descendant.kind,
              targetIdentity = descendant.identity,
              causedBy = causedBy,
              stage = "dependent_cleanup",
              code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupFailed,
              message = "Dependent managed-target cleanup failed.",
              status = "failed",
              level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Error,
              operation = insightOperation,
              details = Seq("error_class" -> error.getClass.getName)
            )
            throw error
        }
      }
      cleanup
    }
  }

  private def stopCascadeWriters(
      spark: SparkSession,
      descendants: Seq[StreamingTableCascadeTarget],
      deadline: LifecycleDeadline,
      operationId: String,
      operation: String = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Streaming
  ): Unit =
    descendants.filter(_.kind == "streaming").foreach { descendant =>
      val target = StreamingTableTarget(
        descendant.name,
        descendant.identity,
        StreamingTableMetadata.quoteMultipart(descendant.name),
        descendant.dataPath,
        descendant.deltaTableId,
        descendant.tableId
      )
      stopNative(spark, target, StreamingTableRegistry.targetKey(target), deadline, operationId, operation)
    }

  private def stopRecoveryWriter(
      spark: SparkSession,
      name: Seq[String],
      intent: StreamingTableResetIntent,
      deadline: LifecycleDeadline
  ): Unit = {
    val known = StreamingTableRegistry
      .registeredTargets(spark)
      .find(target => target.identity == intent.targetIdentity && target.dataPath == intent.targetPath)
    known match {
      case Some(target) =>
        if (target.deltaTableId != intent.oldDeltaTableId)
          StreamingTableErrors.invalid(
            s"Writer ownership for ${target.sqlIdentifier} changed before reset recovery; refusing cleanup"
          )
        stopNative(spark, target, StreamingTableRegistry.targetKey(target), deadline, intent.operationId)
      case None =>
        if (
          StreamingTableRegistry
            .activeQueries(spark)
            .exists(query =>
              StreamingTableTarget.matchesQueryName(intent.targetIdentity, intent.targetPath, query.name)
            )
        )
          StreamingTableErrors.invalid(
            s"Cannot confirm writer ownership for ${StreamingTableMetadata.quoteMultipart(name)} " +
              "during reset recovery; retain its target/checkpoint and recycle the Spark session"
          )
    }
  }

  private def resolveCascadeDescendantsForRebuild(
      spark: SparkSession,
      root: StreamingTableTarget,
      manifest: StreamingTableManifest
  ): Seq[StreamingTableCascadeTarget] = {
    val rootNode = StreamingDependencyCatalog.lookup(spark, root.identity) match {
      case Some(rootRecord) =>
        validateDependencyTarget(spark, rootRecord, root)
        streamingNode(spark, rootRecord)
      case None if StreamingDependencyWitness.configured(spark) =>
        StreamingTableErrors.invalid(
          s"Missing streaming dependencies for ${root.sqlIdentifier}; resubmit its declaration before cleanup"
        )
      case None =>
        CascadeNode(streamingTarget(root, manifest), formatVersion = 1)
    }
    resolveCascadeDescendants(spark, rootNode)
  }

  /** Read-only inventory for an operator's leaf-first DROP list; never admits the foreign root to DROP. */
  private[spark] def foreignReplacementDependents(
      spark: SparkSession,
      meta: MvMetadata
  ): Seq[StreamingTableCascadeTarget] = {
    require(
      org.openivm.spark.commands.StaleMaterializedRegistration.proven(spark, meta),
      "Foreign replacement is unproven"
    )
    val root = CascadeNode(
      materializedTarget(spark, meta, meta.properties(MvMetadata.TargetDeltaTableIdKey))
        .copy(dependencySources = StreamingDependencyWitness.materializedSources(spark, meta)),
      formatVersion = 1
    )
    val descendants = resolveCascadePlan(
      spark,
      root,
      forDrop = false,
      new MaterializedCascadeSources(spark),
      restrict = true
    ).descendants
    descendants.foreach { target =>
      require(target.kind == "materialized", "A streaming dependent requires a separate recovery plan")
      val name = tableIdentifier(target.name)
      val current = MvCatalog
        .lookupStored(spark, name)
        .getOrElse(throw new IllegalStateException(s"Missing dependent registration $name"))
      require(
        MaterializedViewLifecycle.liveOwnership(spark, name, current).owned &&
          current.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.deltaTableId),
        s"Dependent $name is not a still-owned derived view"
      )
    }
    descendants
  }

  private[spark] def resolveMaterializedCascadeDescendants(
      spark: SparkSession,
      meta: MvMetadata
  ): Seq[StreamingTableCascadeTarget] =
    resolveMaterializedCascadePlan(spark, meta).descendants

  private[spark] def resolveMaterializedCascadePlan(
      spark: SparkSession,
      meta: MvMetadata,
      observed: MaterializedCascadeSources.Observed = MaterializedCascadeSources.Observed.Empty,
      restrict: Boolean = false,
      listed: Seq[MvMetadata] => Unit = _ => ()
  ): CascadePlan = {
    val sources = new MaterializedCascadeSources(spark, observed)
    listed(sources.registered)
    val root = materializedNode(spark, meta)
    val recovering = targetAbsent(spark, root.target) &&
      StreamingDropRecovery.materializedRootArchive(spark, root.target).nonEmpty
    resolveCascadePlan(spark, root.copy(unlinked = recovering), forDrop = true, sources, restrict)
  }

  private final case class CascadeNode(
      target: StreamingTableCascadeTarget,
      formatVersion: Int,
      replacedDeltaId: Option[String] = None,
      unlinked: Boolean = false,
      drop: Option[StreamingDropRecovery.Drop] = None
  )

  private def streamingTarget(
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      dependencySources: Seq[StreamingDependencySource] = Seq.empty
  ): StreamingTableCascadeTarget =
    StreamingTableCascadeTarget(
      "streaming",
      target.name,
      target.identity,
      target.dataPath,
      target.deltaTableId,
      target.tableId,
      manifest.sourcePaths,
      dependencySources = dependencySources
    )

  private def dropNode(drop: StreamingDropRecovery.Drop): CascadeNode =
    CascadeNode(
      streamingTarget(drop.target, drop.manifest, drop.record.sources),
      drop.record.formatVersion,
      unlinked = !drop.registered,
      drop = Some(drop)
    )

  private def verifiedDrop(spark: SparkSession, target: StreamingTableCascadeTarget): StreamingDropRecovery.Drop =
    StreamingDropRecovery
      .resolve(spark, target.name)
      .filter(d => dropNode(d).target.copy(causedBy = target.causedBy) == target)
      .getOrElse(StreamingTableErrors.invalid(s"Downstream target '${target.identity}' changed during DROP"))

  private def preflightDrop(
      spark: SparkSession,
      drop: StreamingDropRecovery.Drop,
      root: String,
      cause: Option[String]
  ): String = {
    val action = if (drop.target.identity == root) "drop" else "cascade"
    StreamingDropRecovery.verifyLiveEvent(spark, drop, action, root, cause)
    drop.parked.toString
  }

  private def targetAbsent(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean = {
    val data = new Path(target.dataPath)
    !data.getFileSystem(spark.sessionState.newHadoopConf()).exists(data) &&
    !MvCatalog.relationExists(spark, StreamingTableMetadata.quoteMultipart(target.name))
  }

  private def checkCascadeArchives(
      spark: SparkSession,
      root: Option[StreamingTableCascadeTarget],
      descendants: Seq[StreamingTableCascadeTarget],
      replacement: Option[String] = None,
      parked: Seq[String] = Seq.empty
  ): Unit = {
    val targets   = root.toSeq ++ descendants
    val deletes   = (targets.flatMap(deletionPaths(spark, _)) ++ replacement ++ parked).distinct
    val streaming = targets.exists(_.kind == "streaming")
    StreamingTableMetadata.checkArchiveRoot(spark, deletes, required = streaming)
    if (streaming || descendants.nonEmpty) {
      val archiveRoot = StreamingTableMetadata.materializedArchiveRoot(spark)
      targets.foreach { target =>
        val destination = StreamingTableMetadata.archivePath(spark, target.name, target.identity, archiveRoot)
        StreamingTableMetadata.checkArchiveDestination(spark, destination.toString, deletes)
      }
    }
  }

  private def deletionPaths(spark: SparkSession, target: StreamingTableCascadeTarget): Seq[String] =
    if (target.kind == "materialized")
      Seq(target.dataPath, MaterializedViewLifecycle.viewDeltaDirectory(spark, tableIdentifier(target.name)).toString)
    else Seq(target.dataPath)

  private def resolveCascadeDescendants(
      spark: SparkSession,
      root: CascadeNode,
      forDrop: Boolean = false
  ): Seq[StreamingTableCascadeTarget] =
    resolveCascadePlan(spark, root, forDrop, new MaterializedCascadeSources(spark)).descendants

  private def resolveCascadePlan(
      spark: SparkSession,
      root: CascadeNode,
      forDrop: Boolean,
      sources: MaterializedCascadeSources,
      restrict: Boolean = false
  ): CascadePlan = {
    val visiting = mutable.Set.empty[String]
    val visited  = mutable.Set.empty[String]
    val ordered  = mutable.ArrayBuffer.empty[StreamingTableCascadeTarget]
    val parents  = mutable.Map.empty[String, mutable.Map[String, StreamingTableCascadeTarget]]

    val parked = mutable.ArrayBuffer.empty[String]
    def visit(parent: CascadeNode, cause: Option[String]): Unit = {
      if (!visiting.add(parent.target.identity))
        StreamingTableErrors.invalid(s"Managed dependency graph contains a cycle at '${parent.target.identity}'")
      parent.drop.foreach(drop => parked += preflightDrop(spark, drop, root.target.identity, cause))
      // RESTRICT inventories live streams without requiring a checkpoint archive for a drop it will refuse.
      directCascadeChildren(spark, parent, sources, forDrop && !restrict).foreach { child =>
        val byParent = parents.getOrElseUpdate(child.target.identity, mutable.Map.empty)
        byParent.get(parent.target.identity).foreach { existing =>
          if (existing != parent.target)
            StreamingTableErrors.invalid(
              s"Managed dependency '${child.target.identity}' has conflicting parent generations"
            )
        }
        byParent.update(parent.target.identity, parent.target)
        if (!visited.contains(child.target.identity)) {
          val causedBy = Some(parent.target.identity)
          visit(child, causedBy)
          ordered += child.target.copy(causedBy = causedBy)
          visited += child.target.identity
        }
      }
      visiting -= parent.target.identity
    }

    visit(root, None)
    if (!restrict || ordered.isEmpty)
      checkCascadeArchives(spark, Some(root.target), ordered.toSeq, parked = parked.toSeq)
    val plan = CascadePlan(
      root.target,
      ordered.toSeq,
      parents.iterator.map { case (identity, byParent) =>
        identity -> byParent.values.toSeq.sortBy(_.identity)
      }.toMap
    )(sources.observations(root.target +: ordered.toSeq))
    if (forDrop && !restrict) plan.descendants.filter(_.kind == "materialized").foreach { target =>
      StreamingDropRecovery.materializedArchive(spark, target, plan.parentsByIdentity(target.identity))
    }
    plan
  }

  private def verifiedStreamingChildren(
      spark: SparkSession,
      parent: StreamingTableCascadeTarget,
      formatVersion: Int
  ): Seq[StreamingDependencyTarget] = {
    val records = StreamingDependencyCatalog.directChildren(spark, parent.identity)
    val source = StreamingDependencySource(
      parent.identity,
      parent.dataPath,
      parent.deltaTableId,
      parent.tableId,
      formatVersion
    )
    records.foreach { child =>
      if (!child.sources.contains(source))
        StreamingTableErrors.invalid(
          s"Streaming dependency child '${child.identity}' is bound to a stale generation of '${parent.identity}'"
        )
    }
    records
  }

  private def directCascadeChildren(
      spark: SparkSession,
      parent: CascadeNode,
      sources: MaterializedCascadeSources,
      forDrop: Boolean
  ): Seq[CascadeNode] = {
    val records = verifiedStreamingChildren(spark, parent.target, parent.formatVersion)
    val streamingChildren = records.map { child =>
      if (!forDrop) streamingNode(spark, child)
      else {
        val drop = StreamingDropRecovery
          .resolve(spark, child.name)
          .filter(_.record == child)
          .getOrElse(
            StreamingTableErrors.invalid(s"Cannot verify streaming child '${child.identity}' during DROP")
          )
        dropNode(drop)
      }
    }
    val archived = streamingChildren
      .filter(_.unlinked)
      .filter { child =>
        val path = new Path(child.target.dataPath)
        !path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
      }
      .map(_.target.identity)
      .toSet
    // MV children bind to the managed generation, even when an unowned replacement now occupies the location.
    val managed = parent.target.copy(deltaTableId = parent.replacedDeltaId.getOrElse(parent.target.deltaTableId))
    val readers = sources.childrenOf(managed, parent.unlinked)
    if (forDrop) CommandConcurrencyInjection.sampleStage.value.foreach(_("cascade_readers"))
    val materializedChildren = readers.map { meta =>
      val node = materializedNode(spark, meta)
      node.target.dependencySources.find(_.parentIdentity == parent.target.identity).foreach { source =>
        if (
          source.parentPath != managed.dataPath || source.parentDeltaTableId != managed.deltaTableId ||
          source.parentTableId != managed.tableId || source.formatVersion != parent.formatVersion
        )
          StreamingTableErrors
            .invalid(s"Stale materialized edge from '${parent.target.identity}' to '${node.target.identity}'")
      }
      val processed = forDrop && targetAbsent(spark, node.target) &&
        StreamingDropRecovery.materializedArchive(spark, node.target, parent.target).nonEmpty
      node.copy(unlinked = processed)
    }
    val path = new Path(parent.target.dataPath)
    // Its descendants were retired before a stopped delete of its storage, which can also have removed its witness.
    val deleting = records.isEmpty && materializedChildren.isEmpty && deletingMaterialized(spark, parent.target)
    if (!deleting && (!parent.unlinked || path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)))
      StreamingDependencyWitness.verify(
        spark,
        parent.target,
        records,
        materializedChildren.map(_.target),
        archived ++ materializedChildren.filter(_.unlinked).map(_.target.identity)
      )
    if (parent.unlinked && (materializedChildren ++ streamingChildren).exists(!_.unlinked))
      StreamingTableErrors.invalid(s"Unlinked streaming table '${parent.target.identity}' still has live children")
    (streamingChildren ++ materializedChildren)
      .groupBy(_.target.identity)
      .map(_._2.head)
      .toSeq
      .sortBy(_.target.identity)
  }

  private def streamingNode(
      spark: SparkSession,
      record: StreamingDependencyTarget
  ): CascadeNode = {
    StreamingDropRecovery.requireNoPendingDrop(spark, record.identity)
    if (!StreamingTableMetadata.catalogTableExists(spark, record.name)) {
      val node = CascadeNode(
        StreamingTableCascadeTarget(
          kind = "streaming",
          name = record.name,
          identity = record.identity,
          dataPath = record.dataPath,
          deltaTableId = record.deltaTableId,
          tableId = record.tableId,
          sourcePaths = record.sources.map(_.parentPath),
          dependencySources = record.sources
        ),
        record.formatVersion
      )
      StreamingDependencyWitness.requireRetired(spark, node.target)
      node
    } else {
      val target = StreamingTableMetadata.resolveDeltaTarget(
        spark,
        record.name,
        requireTableIdMarker = true
      )
      validateDependencyTarget(spark, record, target)
      val manifest = StreamingTableMetadata.readManifest(spark, target)
      StreamingTableMetadata.verifyOwned(spark, target, manifest)
      CascadeNode(streamingTarget(target, manifest, record.sources), record.formatVersion)
    }
  }

  private def materializedNode(spark: SparkSession, expected: MvMetadata): CascadeNode = {
    val meta = MvCatalog
      .lookup(spark, expected.name)
      .getOrElse(
        StreamingTableErrors.invalid(
          s"Materialized view '${materializedName(expected.name)}' is missing catalog metadata"
        )
      )
    if (meta != expected)
      StreamingTableErrors.invalid(
        s"Materialized view '${materializedName(expected.name)}' changed during cascade resolution"
      )
    // A registration whose Delta data is gone was dropped outside OpenIVM. It still joins the
    // cascade so its OpenIVM state is removed; MaterializedViewLifecycle.dropOne only drops what
    // OpenIVM still owns.
    val snapshot         = DeltaLog.forTable(spark, new Path(meta.location)).update()
    val persistedDeltaId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
    val changed          = snapshot.version >= 0L && persistedDeltaId.exists(_ != snapshot.metadata.id)
    lazy val dataOwned   = MaterializedViewLifecycle.liveOwnership(spark, meta.name, meta).dataOwned
    if (changed && (StreamingDependencyWitness.configured(spark) || dataOwned))
      StreamingTableErrors.invalid(
        s"Materialized view '${materializedName(meta.name)}' changed Delta generation during cascade resolution"
      )
    if (snapshot.version >= 0L && persistedDeltaId.isEmpty && dataOwned)
      StreamingTableErrors.invalid(s"Cannot prove the registered generation of '${materializedName(meta.name)}'")
    val deltaTableId = if (snapshot.version >= 0L) snapshot.metadata.id else persistedDeltaId.getOrElse("")
    if (StreamingDependencyWitness.configured(spark) && deltaTableId.isEmpty)
      StreamingTableErrors.invalid(
        s"Materialized view '${materializedName(meta.name)}' has no durable Delta generation identity"
      )
    val dependencySources = StreamingDependencyWitness.materializedSources(spark, meta)
    CascadeNode(
      materializedTarget(spark, meta, deltaTableId).copy(dependencySources = dependencySources),
      formatVersion = 1,
      // Keep the foreign ID in the cleanup target, but match MV children against the original managed generation.
      replacedDeltaId = if (changed) persistedDeltaId else None
    )
  }

  private def materializedTarget(spark: SparkSession, meta: MvMetadata, deltaId: String): StreamingTableCascadeTarget =
    StreamingTableCascadeTarget(
      kind = "materialized",
      name = tableNameParts(meta.name),
      identity = StreamingDependencyCatalog.materializedIdentity(materializedName(meta.name)),
      dataPath = StreamingTableMetadata.normalizePath(spark, meta.location),
      deltaTableId = deltaId,
      tableId = MvCatalog.mvIdentity(meta),
      sourcePaths = Seq.empty
    )

  private[spark] def archivedMaterializedRoot(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    val qualified = MvCatalog.qualifiedName(spark, name)
    val bare      = TableIdentifier(name.table)
    MvCatalog.lookupStored(spark, bare).filter { meta =>
      meta.name == bare && MvCatalog.legacyMatches(spark, qualified, meta).isEmpty &&
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).exists { id =>
        val target = materializedTarget(spark, meta, id).copy(name = tableNameParts(qualified))
        targetAbsent(spark, target) && StreamingDropRecovery.materializedRootArchive(spark, target).nonEmpty
      }
    }
  }

  private[streaming] def matchesReplacedParent(
      spark: SparkSession,
      target: StreamingTableCascadeTarget,
      managedDeltaId: String
  ): Boolean =
    MvCatalog.lookupStored(spark, tableIdentifier(target.name)).exists { meta =>
      val node = materializedNode(spark, meta)
      node.replacedDeltaId.contains(managedDeltaId) && node.target.copy(causedBy = target.causedBy) == target
    }

  private def tableNameParts(name: TableIdentifier): Seq[String] =
    name.catalog.toSeq ++ name.database.toSeq ++ Seq(name.table)

  private def materializedName(name: TableIdentifier): String =
    name.database.fold(name.table)(database => s"$database.${name.table}")

  private def validateDependencyTarget(
      spark: SparkSession,
      record: StreamingDependencyTarget,
      target: StreamingTableTarget
  ): Unit =
    if (
      record.identity != target.identity ||
      !record.matchesName(spark, target.name) ||
      record.dataPath != target.dataPath ||
      record.deltaTableId != target.deltaTableId ||
      record.tableId != target.tableId
    )
      StreamingTableErrors.invalid(
        s"Streaming dependency metadata for ${target.sqlIdentifier} does not match its owned target generation"
      )

  private def resetRoot(root: StreamingTableTarget, intent: StreamingTableResetIntent): StreamingTableCascadeTarget =
    StreamingTableCascadeTarget(
      "streaming",
      root.name,
      root.identity,
      root.dataPath,
      root.deltaTableId,
      root.tableId,
      intent.sourcePaths
    )

  // A legacy journal records no table ID; witness checks need the one its original proves.
  private def withOriginalTableId(
      intent: StreamingTableResetIntent,
      original: StreamingTableTarget
  ): StreamingTableResetIntent =
    if (intent.oldTableId.isEmpty && intent.original(original)) intent.copy(oldTableId = original.tableId)
    else intent

  // Like an ordinary DROP, synchronized cleanup of the original needs its retirement receipt before deletion.
  private def retireResetOriginal(spark: SparkSession, original: StreamingTableTarget): Unit =
    if (StreamingDependencyWitness.configured(spark)) {
      val data = new Path(original.dataPath)
      if (data.getFileSystem(spark.sessionState.newHadoopConf()).exists(data))
        StreamingDependencyWitness.beforeStreamingDeletion(spark, original)
      else {
        val record = StreamingDependencyCatalog
          .lookup(spark, original.identity)
          .filter(r =>
            r.dataPath == original.dataPath && r.deltaTableId == original.deltaTableId &&
              r.tableId == original.tableId && StreamingDependencyCatalog.isCurrent(spark, r)
          )
          .getOrElse(
            StreamingTableErrors.invalid(s"Missing streaming dependencies for live generation '${original.identity}'")
          )
        StreamingDependencyWitness.requireRetired(
          spark,
          StreamingTableCascadeTarget(
            "streaming",
            record.name,
            record.identity,
            record.dataPath,
            record.deltaTableId,
            record.tableId,
            Seq.empty,
            dependencySources = record.sources
          )
        )
      }
    }

  // A retry may see fewer edges, never a new child or a different generation. Re-read every remaining
  // parent under the admission locks, including MV edges and readers without a durable child marker.
  private def verifyResetClosure(
      spark: SparkSession,
      root: StreamingTableTarget,
      intent: StreamingTableResetIntent
  ): Unit = {
    val planned   = intent.descendants.map(t => t.identity -> t).toMap
    val completed = intent.completedDescendantIdentities.toSet
    val sources   = new MaterializedCascadeSources(spark)
    val parents   = mutable.Set.empty[(String, String)]
    val live      = mutable.Set.empty[String]
    def changed(identity: String): Nothing =
      StreamingTableErrors.invalid(
        s"Dependency '$identity' changed during rebuild recovery; refusing to replay the reset plan"
      )
    val original = resetRoot(root, intent)
    StreamingDependencyCatalog.lookup(spark, root.identity).foreach { record =>
      validateDependencyTarget(spark, record, root)
      if (
        !StreamingDependencyCatalog.isCurrent(spark, record) ||
        intent.rebuildDecision.exists(_.previousFingerprint != record.definitionHash)
      ) changed(root.identity)
    }
    // A completed local replacement keeps only its unowned table at the registered location.
    def retainedReplacement(parent: StreamingTableCascadeTarget): Boolean =
      parent.kind == "materialized" && !StreamingDependencyWitness.configured(spark) &&
        MvCatalog.lookup(spark, tableIdentifier(parent.name)).isEmpty && {
          val snapshot = DeltaLog.forTable(spark, new Path(parent.dataPath)).update()
          snapshot.version >= 0L && snapshot.metadata.id == parent.deltaTableId &&
          !snapshot.metadata.configuration
            .get(org.openivm.spark.common.InterceptLoadEdge.RecoveryMarkerKey)
            .exists(_.equalsIgnoreCase("true"))
        }
    (original +: intent.descendants).foreach { parent =>
      // Spark 4.1 analyzes the relation, which fails over storage a stopped DROP left without a Delta table.
      val registered =
        if (parent.kind == "materialized")
          MvCatalog.relationExists(spark, StreamingTableMetadata.quoteMultipart(parent.name))
        else StreamingTableMetadata.catalogTableExists(spark, parent.name)
      if (registered && parent != original && !completed(parent.identity)) live += parent.identity
      if (completed(parent.identity)) {
        if (!targetAbsent(spark, parent) && !retainedReplacement(parent)) changed(parent.identity)
      } else {
        val managed =
          if (parent.kind == "materialized") journaledView(spark, parent).getOrElse(parent)
          else {
            if (parent != original) {
              StreamingDropRecovery.requireNoPendingDrop(spark, parent.identity)
              val target = StreamingTableTarget(
                parent.name,
                parent.identity,
                StreamingTableMetadata.quoteMultipart(parent.name),
                parent.dataPath,
                parent.deltaTableId,
                parent.tableId
              )
              if (registered && StreamingTableMetadata.registeredTarget(spark, parent.name) != target)
                changed(parent.identity)
              if (registered) {
                val manifest = StreamingDropRecovery.rebuildManifest(spark, target, root.identity)
                StreamingTableMetadata.verifyOwned(spark, target, manifest)
                if (manifest.sourcePaths.distinct.sorted != parent.sourcePaths.distinct.sorted)
                  changed(parent.identity)
              } else StreamingTableMetadata.requireOwnedResidue(spark, target)
              StreamingTableMetadata.verifyResetChild(spark, parent)
            }
            parent
          }
        verifiedStreamingChildren(spark, parent, StreamingTableDefinition.FormatVersion).foreach { child =>
          val expected = planned.getOrElse(child.identity, changed(child.identity))
          if (
            expected.kind != "streaming" || child.name != expected.name || child.dataPath != expected.dataPath ||
            child.deltaTableId != expected.deltaTableId || child.tableId != expected.tableId ||
            !StreamingDependencyCatalog.isCurrent(spark, child)
          ) changed(child.identity)
          parents += ((parent.identity, child.identity))
        }
        sources.childrenOf(managed, unlinked = !registered).foreach { meta =>
          val child = materializedNode(spark, meta).target
          if (!planned.get(child.identity).exists(sameJournaledView(spark, _, child))) changed(child.identity)
          parents += ((parent.identity, child.identity))
        }
      }
    }
    live.foreach { identity =>
      val parent = planned(identity).causedBy.getOrElse(root.identity)
      if (!parents.contains((parent, identity))) changed(identity)
    }
  }

  // A local journal predating parent bindings records no materialized sources.
  private def sameJournaledView(
      spark: SparkSession,
      planned: StreamingTableCascadeTarget,
      current: StreamingTableCascadeTarget
  ): Boolean =
    current.copy(causedBy = None) == (
      if (!StreamingDependencyWitness.configured(spark) && planned.dependencySources.isEmpty)
        planned.copy(dependencySources = current.dependencySources)
      else planned
    ).copy(causedBy = None)

  private def journaledViewGone(spark: SparkSession, descendant: StreamingTableCascadeTarget): Boolean =
    journaledView(spark, descendant).isEmpty

  /** Whether `target` is the generation of a materialized view whose own storage delete stopped partway. */
  private[streaming] def deletingMaterialized(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean =
    target.kind == "materialized" &&
      MaterializedViewLifecycle.deletionStarted(spark, target.dataPath, target.deltaTableId, target.tableId)

  /** Verifies a journaled view is still its planned generation or fully removed.
    *
    * @return
    *   the generation its children bind while the view remains, or `None` once it is gone
    */
  private def journaledView(
      spark: SparkSession,
      descendant: StreamingTableCascadeTarget
  ): Option[StreamingTableCascadeTarget] = {
    val name = tableIdentifier(descendant.name)
    def refuse(detail: String = ""): Nothing =
      StreamingTableErrors.invalid(
        s"Cannot verify cleanup of journaled materialized view '${materializedName(name)}'$detail"
      )
    if (
      descendant.identity != StreamingDependencyCatalog.materializedIdentity(materializedName(name)) ||
      descendant.deltaTableId.isEmpty || descendant.tableId.isEmpty
    ) refuse()
    MvCatalog.lookup(spark, name) match {
      case Some(meta) =>
        val node = materializedNode(spark, meta)
        if (!sameJournaledView(spark, descendant, node.target)) refuse()
        node.replacedDeltaId match {
          // The plan bound this unowned replacement; children still bind the managed generation.
          case Some(managed) => Some(descendant.copy(deltaTableId = managed))
          case None =>
            val owned = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
            val data  = new Path(descendant.dataPath)
            // A cascade that stopped while deleting this view's storage leaves a registration that DROP can finish.
            lazy val unfinished = !owned.dataPresent && MaterializedViewLifecycle.unfinishedDrop(spark, name, meta)
            if (
              !owned.dataPresent && data.getFileSystem(spark.sessionState.newHadoopConf()).exists(data) && !unfinished
            )
              refuse(s": '$data' holds no Delta table that OpenIVM can prove it was deleting; remove it and retry")
            if (
              (owned.publicPresent && !owned.publicOwned && !unfinished) ||
              (owned.dataPresent && (!owned.dataOwned || !owned.dataTableId.contains(descendant.deltaTableId)))
            ) refuse()
            Some(descendant)
        }
      case None =>
        if (
          !MaterializedViewLifecycle.removed(spark, name, new Path(descendant.dataPath)) ||
          StreamingDependencyCatalog.directChildren(spark, descendant.identity).nonEmpty
        ) refuse()
        None
    }
  }
  private def dropCascadeDescendants(
      spark: SparkSession,
      initial: StreamingTableResetIntent,
      insight: InsightOperation,
      recovering: Boolean
  ): StreamingTableResetIntent =
    initial.descendants.foldLeft(initial) { (intent, descendant) =>
      val targetName = descendant.name.mkString(".")
      val causedBy   = descendant.causedBy.orElse(Some(intent.targetIdentity))
      if (intent.completedDescendantIdentities.contains(descendant.identity)) {
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          targetName,
          targetKind = descendant.kind,
          targetIdentity = descendant.identity,
          causedBy = causedBy,
          stage = "dependent_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupCompleted,
          message = "Reused completed descendant cleanup from the rebuild journal.",
          status = "already_completed",
          details = recoveryDetails(intent)
        )
        intent
      } else {
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          targetName,
          targetKind = descendant.kind,
          targetIdentity = descendant.identity,
          causedBy = causedBy,
          stage = "dependent_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupStarted,
          message = "Started cleanup of a descendant for streaming rebuild.",
          status = "running",
          details = recoveryDetails(intent)
        )
        try {
          beforeCascadeDropHookForTesting(descendant)
          val result =
            if (recovering && descendant.kind == "materialized" && journaledViewGone(spark, descendant))
              CascadeDropResult(None, None)
            else
              dropCascadeTarget(
                spark,
                descendant,
                StreamingArchiveContext(
                  action = "cascade",
                  operationId = intent.operationId,
                  rootTarget = intent.targetIdentity,
                  causedBy = causedBy,
                  rebuildDecision = intent.rebuildDecision
                ),
                insight.stopDeadline,
                org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Streaming
              )
          val updated = intent.copy(
            completedDescendantIdentities = intent.completedDescendantIdentities :+ descendant.identity
          )
          StreamingTableMetadata.updateResetIntent(spark, intent, updated)
          emitCascadeDropActions(
            spark,
            insight.operationId,
            descendant,
            causedBy,
            result,
            org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Streaming
          )
          StreamingInsightEvents.action(
            spark,
            insight.operationId,
            targetName,
            targetKind = descendant.kind,
            targetIdentity = descendant.identity,
            causedBy = causedBy,
            stage = "dependent_cleanup",
            code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupCompleted,
            message = "Completed cleanup of a descendant for streaming rebuild.",
            details = recoveryDetails(updated)
          )
          updated
        } catch {
          case error: Throwable =>
            StreamingInsightEvents.action(
              spark,
              insight.operationId,
              targetName,
              targetKind = descendant.kind,
              targetIdentity = descendant.identity,
              causedBy = causedBy,
              stage = "dependent_cleanup",
              code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupFailed,
              message = "Descendant cleanup failed during streaming rebuild.",
              status = "failed",
              level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Error,
              details = Seq("error_class" -> error.getClass.getName) ++ recoveryDetails(intent)
            )
            throw error
        }
      }
    }

  private final case class CascadeDropResult(
      archiveLocation: Option[String],
      runtime: Option[StreamingTableStatus]
  )

  private def checkedMaterializedTarget(
      spark: SparkSession,
      descendant: StreamingTableCascadeTarget
  ): (MvMetadata, MaterializedViewLifecycle.LiveOwnership) = {
    val name = tableIdentifier(descendant.name)
    val meta = MvCatalog
      .lookup(spark, name)
      .getOrElse(
        StreamingTableErrors.invalid(
          s"Downstream materialized view '${materializedName(name)}' is missing during cascade cleanup"
        )
      )
    val current = materializedNode(spark, meta).target
    val expected =
      if (!StreamingDependencyWitness.configured(spark) && descendant.dependencySources.isEmpty)
        descendant.copy(dependencySources = current.dependencySources)
      else descendant
    if (current.copy(causedBy = descendant.causedBy) != expected)
      StreamingTableErrors.invalid(
        s"Downstream materialized view '${materializedName(name)}' changed during cascade cleanup"
      )
    val ownership = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
    if (ownership.dataOwned && !ownership.dataTableId.contains(descendant.deltaTableId))
      StreamingTableErrors.invalid(s"Materialized view '${materializedName(name)}' changed physical generation")
    if (
      StreamingDependencyWitness.configured(spark) && !ownership.dataOwned && !targetAbsent(spark, descendant) &&
      !MaterializedViewLifecycle.unfinishedDrop(spark, name, meta)
    )
      StreamingTableErrors.invalid(s"Cannot retire unowned materialized view '${materializedName(name)}'")
    meta -> ownership
  }

  private def dropCascadeTarget(
      spark: SparkSession,
      descendant: StreamingTableCascadeTarget,
      context: StreamingArchiveContext,
      deadline: LifecycleDeadline,
      insightOperation: String,
      onCatalogRemoved: () => Unit = () => (),
      normalDrop: Boolean = false,
      dropParent: Option[StreamingTableCascadeTarget] = None,
      dropParents: Seq[StreamingTableCascadeTarget] = Seq.empty,
      preparedArchive: Option[String] = None
  ): CascadeDropResult =
    descendant.kind match {
      case "streaming" if normalDrop =>
        val drop = verifiedDrop(spark, descendant)
        val before =
          if (drop.registered) Some(statusFor(spark, drop.target, drop.manifest, forcedStatus = None)) else None
        val archive = StreamingDropRecovery.finish(spark, drop, context, onCatalogRemoved)
        CascadeDropResult(Some(archive), before.map(_.copy(status = "stopped", isActive = false)))

      case "streaming" =>
        val (target, registered) = StreamingTableMetadata.verifyResetChild(spark, descendant)
        val registryKey          = StreamingTableRegistry.targetKey(target)
        val result = if (registered) {
          val manifest = StreamingDropRecovery.rebuildManifest(spark, target, context.rootTarget)
          StreamingTableMetadata.verifyOwned(spark, target, manifest)
          if (manifest.sourcePaths.distinct.sorted != descendant.sourcePaths.distinct.sorted)
            StreamingTableErrors.invalid(
              s"Downstream target ${target.sqlIdentifier} source metadata changed during cascade cleanup"
            )
          val before = statusFor(spark, target, manifest, forcedStatus = None)
          stopNative(spark, target, registryKey, deadline, context.operationId, insightOperation)
          val archived = StreamingTableMetadata.dropOwnedCatalogAndData(
            spark,
            target,
            manifest.sourcePaths,
            context
          )
          CascadeDropResult(
            archiveLocation = archived,
            runtime = Some(before.copy(status = "stopped", isActive = false))
          )
        } else {
          StreamingDependencyWitness.requireRetired(spark, descendant)
          stopNative(spark, target, registryKey, deadline, context.operationId, insightOperation)
          CascadeDropResult(archiveLocation = None, runtime = None)
        }
        StreamingTableRegistry.forget(spark, registryKey)
        RetainedDeltaRows.retire(spark, RetainedDeltaRows.streamOwner(descendant.identity))
        StreamingDependencyWitness.retire(
          spark,
          descendant.identity,
          descendant.deltaTableId,
          onCatalogRemoved
        )
        result

      case "materialized" =>
        val name              = tableIdentifier(descendant.name)
        val (meta, ownership) = checkedMaterializedTarget(spark, descendant)
        val archived =
          if (ownership.publicOwned || ownership.dataOwned)
            Some(
              preparedArchive.getOrElse(
                StreamingTableMetadata.archiveMaterializedTarget(
                  spark,
                  descendant,
                  context,
                  dropParent,
                  dropParents
                )
              )
            )
          else None
        MaterializedViewLifecycle.dropOne(
          spark,
          name,
          meta,
          context.operationId,
          Some(ownership),
          onCatalogRemoved,
          cascadeRoot = Some(context.rootTarget)
        )
        CascadeDropResult(archiveLocation = archived, runtime = None)

      case other =>
        StreamingTableErrors.invalid(s"Unsupported managed cascade target kind '$other'")
    }

  private def publishDependencyTarget(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition,
      resolvedSources: Option[Seq[StreamingDependencySource]] = None,
      reuseActive: Boolean = false,
      completingReset: Boolean = false
  ): Unit = {
    val sources = resolvedSources.getOrElse(resolveManagedDependencySources(spark, definition))

    val record = StreamingDependencyTarget(
      identity = target.identity,
      name = target.name,
      dataPath = target.dataPath,
      deltaTableId = target.deltaTableId,
      tableId = target.tableId,
      definitionHash = definition.fingerprint,
      formatVersion = definition.formatVersion,
      sources = sources
    )
    val entry = StreamingTableRegistry.entry(spark, StreamingTableRegistry.targetKey(target), target)
    if (reuseActive && entry.dependencyPublished.get() && StreamingDependencyCatalog.isCurrent(spark, record)) return
    // Only this request's callback can acknowledge it. An older async pass may finish after a retry.
    val published = new AtomicBoolean()
    entry.dependencyPublished = published
    StreamingDependencyWitness.record(spark, record)
    StreamingDependencyCatalog.publish(spark, record, () => published.set(true), completingReset)
  }

  private def requireAvailableSource(
      spark: SparkSession,
      identity: String,
      path: String,
      dependent: String
  ): Unit = {
    StreamingDropRecovery.requireNoPendingDrop(spark, identity)
    if (
      !identity.startsWith("materialized:") &&
      StreamingTableMetadata.pendingResetIntent(spark, identity, Some(path)).nonEmpty
    )
      StreamingTableErrors.invalid(
        s"Streaming source '$identity' has a pending rebuild; resubmit its exact replacement with " +
          s"onQueryChange=rebuild or drop it before creating $dependent"
      )
  }

  private[spark] def streamingSourceLockKeys(
      spark: SparkSession,
      logs: Seq[Option[DeltaLog]],
      dependent: String,
      admitted: Boolean
  ): Set[String] = {
    // Discovery only names the locks. Pending DROP and rebuild state is refused under them.
    def available(identity: String, path: String): Unit =
      if (admitted) requireAvailableSource(spark, identity, path, dependent)
    val resolved = logs.flatten.distinct.flatMap { log =>
      val head = StatementSnapshots.latest(log)
      val path = StreamingTableMetadata.normalizePath(spark, log.dataPath)
      streamingSource(spark, path, head.metadata.id, head).map { source =>
        available(source.parentIdentity, source.parentPath)
        if (admitted) StreamingTargetContinuity.requireReadable(spark, log, head, source.parentIdentity, dependent)
        source.parentIdentity
      }
    }.toSet
    if (!logs.contains(None)) return resolved

    // An opaque V2 leaf may read any managed source. Keep known Delta bindings above, and
    // check every known path as a reset sibling can exist before its index is published.
    val live = StreamingTableRegistry.registeredTargets(spark).map(t => t.identity -> t.dataPath)
    val all = (StreamingDependencyCatalog.targetPaths(spark) ++ live).distinct.map { case (identity, path) =>
      available(identity, path)
      identity
    }
    if (!admitted) return resolved ++ all

    // A relocation or DROP can outlive both the live writer and its catalog binding.
    def pending(dir: Path, entry: String => Boolean): Boolean = {
      val fs = dir.getFileSystem(spark.sessionState.newHadoopConf())
      fs.exists(dir) && fs.listStatus(dir).exists(status => entry(status.getPath.getName))
    }
    if (pending(StreamingDropRecovery.directory(spark), _.endsWith(".json")))
      StreamingTableErrors.invalid(
        s"A streaming DROP is pending; retry DROP STREAMING TABLE before creating $dependent"
      )
    // Retirement and creation receipts share this directory and outlive their operations.
    if (pending(StreamingTableMetadata.resetIndexDirectory(spark), _.matches("[0-9a-f]{32}\\.json")))
      StreamingTableErrors.invalid(s"A streaming source has a pending rebuild; finish it before creating $dependent")
    resolved ++ all
  }

  private def resolveManagedDependencySources(
      spark: SparkSession,
      definition: StreamingTableDefinition
  ): Seq[StreamingDependencySource] = {
    lazy val conf                       = spark.sessionState.newHadoopConf()
    def normalize(path: String): String = StreamingTableMetadata.normalizePath(conf, new Path(path))
    lazy val catalog                    = MvCatalog.list(spark)
    lazy val registered                 = catalog.groupBy(meta => normalize(meta.location))
    lazy val pending = catalog
      .flatMap(meta => MaterializedViewReplacement.pendingPaths(meta).map(path => normalize(path) -> meta))
      .groupBy(_._1)
      .map { case (path, owners) => path -> owners.head._2 }
    definition.sources
      .flatMap { source =>
        (source.deltaPath, source.deltaTableId) match {
          case (Some(path), Some(deltaTableId)) =>
            if (source.semanticOptions.contains(StreamingRawDelta.Mode))
              StreamingRawDelta.requireRaw(spark, path, deltaTableId)
            val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
            streamingSource(spark, path, deltaTableId, snapshot)
              .orElse(resolveMaterializedDependencySource(spark, path, deltaTableId, registered, pending))
          case _ if source.provider == "delta" =>
            StreamingTableErrors.invalid(s"Missing physical Delta source identity for '${source.identity}'")
          case _ => None
        }
      }
      .groupBy(_.parentIdentity)
      .map(_._2.head)
      .toSeq
      .sortBy(_.parentIdentity)
  }

  private def streamingSource(
      spark: SparkSession,
      path: String,
      deltaTableId: String,
      snapshot: Snapshot
  ): Option[StreamingDependencySource] = {
    import StreamingTableMetadata._
    val properties = snapshot.metadata.configuration
    if (snapshot.version < 0 || snapshot.metadata.id != deltaTableId)
      StreamingTableErrors.invalid(s"Delta source '$path' changed generation during CREATE admission")
    if (
      !Seq(OwnerMarkerKey, TargetIdentityMarkerKey, TableIdMarkerKey, TargetPathMarkerKey, DeltaIdMarkerKey)
        .exists(properties.contains)
    ) return None
    val identity = properties
      .get(TargetIdentityMarkerKey)
      .filter(_.nonEmpty)
      .getOrElse(
        StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its target identity")
      )
    val normalized = normalizePath(spark, path)
    if (
      !properties.get(OwnerMarkerKey).contains(OwnerMarkerValue) ||
      !properties.get(TargetPathMarkerKey).contains(normalized) ||
      !properties.get(DeltaIdMarkerKey).contains(deltaTableId)
    )
      StreamingTableErrors.invalid(s"Owned streaming source '$path' changed generation during CREATE admission")
    val parent = StreamingDependencyCatalog
      .lookup(spark, identity)
      .getOrElse(
        StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing durable dependency metadata")
      )
    if (
      parent.dataPath != normalized || parent.deltaTableId != deltaTableId ||
      parent.tableId.trim.isEmpty || !properties.get(TableIdMarkerKey).contains(parent.tableId)
    )
      StreamingTableErrors.invalid(s"Owned streaming source '$path' does not match its durable dependency metadata")
    Some(
      StreamingDependencySource(identity, parent.dataPath, parent.deltaTableId, parent.tableId, parent.formatVersion)
    )
  }

  private def resolveMaterializedDependencySource(
      spark: SparkSession,
      path: String,
      deltaTableId: String,
      registered: Map[String, Seq[MvMetadata]],
      pending: Map[String, MvMetadata]
  ): Option[StreamingDependencySource] = {
    val normalized = StreamingTableMetadata.normalizePath(spark, path)
    pending
      .get(normalized)
      .foreach(meta =>
        StreamingTableErrors.invalid(
          s"Materialized view ${materializedName(meta.name)} has not published a stable registration for '$path' " +
            "during CREATE OR REPLACE"
        )
      )
    registered.getOrElse(normalized, Seq.empty) match {
      case Seq() =>
        if (StreamingDependencyWitness.hasOwnerWitness(spark, normalized, deltaTableId))
          StreamingTableErrors.invalid(
            s"Managed materialized source '$path' is missing its restored OpenIVM catalog row"
          )
        None
      case Seq(meta) =>
        val persistedId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
        if (persistedId.exists(_ != deltaTableId))
          StreamingTableErrors.invalid(s"Materialized source '$path' changed generation during dependency resolution")
        if (StreamingDependencyWitness.configured(spark) && persistedId.isEmpty)
          StreamingTableErrors.invalid(s"Materialized source '$path' has no persisted Delta identity")
        Some(
          StreamingDependencySource(
            parentIdentity = StreamingDependencyCatalog.materializedIdentity(materializedName(meta.name)),
            parentPath = normalized,
            parentDeltaTableId = deltaTableId,
            parentTableId = MvCatalog.mvIdentity(meta),
            formatVersion = 1
          )
        )
      case many =>
        StreamingTableErrors.invalid(
          s"Delta source '$path' matches multiple managed materialized views: " +
            many.map(meta => materializedName(meta.name)).sorted.mkString(", ")
        )
    }
  }

  private def tableIdentifier(parts: Seq[String]): TableIdentifier =
    parts match {
      case Seq(table)                    => TableIdentifier(table)
      case Seq(database, table)          => TableIdentifier(table, Some(database))
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case _ =>
        StreamingTableErrors.invalid(
          s"Unsupported managed table name '${StreamingTableMetadata.quoteMultipart(parts)}'"
        )
    }

  private def reconcileResetJournal(
      spark: SparkSession,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      definition: StreamingTableDefinition,
      runtime: StreamingRuntimeOptions,
      spec: StreamingTableSpec,
      admission: Option[Seq[StreamingTableCascadeTarget]]
  ): Option[StreamingTableResetIntent] =
    StreamingTableMetadata.pendingResetIntent(spark, target).map { intent =>
      val planned = StreamingTableMetadata.plannedTargetPath(spark, spec.name, spec.location)
      val completed = StreamingDropRecovery.publishedReplacement(spark, intent, target, manifest) &&
        definition.matchesFingerprint(manifest.definitionHash)
      if (
        !admission.contains(intent.descendants) || !planned.contains(intent.destination) ||
        !definition.matchesFingerprint(intent.replacementDefinitionHash) ||
        (!completed && runtime.onQueryChange != "rebuild")
      )
        StreamingTableErrors.invalid(
          s"Streaming table ${target.sqlIdentifier} has an incomplete reset journal; " +
            "resubmit the exact replacement with onQueryChange=rebuild or recover manually"
        )
      if (
        !completed && (!intent.original(target) || intent.sourcePaths != manifest.sourcePaths.distinct.sorted ||
          intent.rebuildDecision.exists(_.previousFingerprint != manifest.definitionHash))
      )
        StreamingTableErrors.invalid(
          s"Streaming table ${target.sqlIdentifier} reset journal does not match the current target generation"
        )
      if (completed) intent.copy(upstreamDropped = true) else intent
    }

  private def startNative(
      spark: SparkSession,
      frame: DataFrame,
      spec: StreamingTableSpec,
      runtime: StreamingRuntimeOptions,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      status: String,
      operationId: String,
      inputs: Option[StreamingInputScope],
      committedEnd: Option[String] = None,
      fresh: Boolean = false
  ): StreamingTableStatus = {
    val key       = StreamingTableRegistry.targetKey(target)
    val queryName = target.queryName(runtime.displayName)
    if (manifest.inputScopeDigest != inputs.map(_.scope.digest) || (manifest.lookupVersions.nonEmpty && inputs.isEmpty))
      StreamingTableErrors.subscriptionChanged(target.sqlIdentifier)
    inputs.foreach(_.verifyAdmission(spark))
    inputs.foreach(approved => StreamingDeltaLookup.bind(frame.queryExecution.analyzed, target, manifest, approved))
    StreamingCommittedReplayRepair.beforeStart(spark, frame, target, Some(operationId))
    val bound = DeltaStreamStartingVersion.forCheckpoint(frame, target.checkpointLocation)
    val output =
      if (spec.partitionColumns.nonEmpty) StreamWinnerOutput.forSink(bound, runtime, manifest.sourcePaths)
      else bound
    val resumed    = StreamingCommittedReplayRepair.resumeFrame(output, runtime, target.checkpointLocation)
    val resettable = inputs.flatMap(_ => StreamingDeltaReset.enable(resumed, runtime, target))
    val routed     = StreamingReadColumns.annotate(StreamingChangeFeed.route(resettable.getOrElse(resumed)))
    val sized =
      if (fresh && runtime.trigger == "availablenow") StreamingSnapshotSizing.initial(routed, manifest.sourcePaths)
      else routed
    val writer = sized.writeStream
      .format(classOf[StreamingDeltaResetSink].getName)
      .outputMode(runtime.outputMode)
      .options(
        runtime.sinkOptions - StreamingCheckpointProgress.InputBinding - StreamingCheckpointProgress.InputCount -
          StreamingCheckpointProgress.CommittedEnd
      )
      .option("checkpointLocation", target.checkpointLocation)
      .queryName(queryName)
      .trigger(runtime.sparkTrigger)
    inputs.foreach(_.verifyAdmission(spark))
    StreamingTableRegistry.prepare(
      spark,
      key,
      target,
      manifest.definitionHash,
      queryName,
      StreamingLifecycleSettings.fromSpark(spark).firstProgressTimeout
    )
    val options =
      if (resettable.isDefined)
        Map(StreamingDeltaReset.Owner -> StreamingDeltaReset.generation(target))
      else
        StreamingCheckpointProgress.binding(target, manifest.semanticJson).fold(Map.empty[String, String]) { binding =>
          Map(
            StreamingCheckpointProgress.InputBinding -> binding,
            StreamingCheckpointProgress.InputCount   -> StreamingCheckpointProgress.inputCount(resumed).toString
          )
        }
    val sink       = writer.options(options ++ committedEnd.map(StreamingCheckpointProgress.CommittedEnd -> _))
    val configured = if (spec.partitionColumns.nonEmpty) sink.partitionBy(spec.partitionColumns: _*) else sink
    val query = StreamingStatePartitions.start(spark, queryName, target.checkpointLocation) {
      configured.start(target.dataPath)
    }
    StreamingTableRegistry.register(spark, key, target, manifest.definitionHash, query)
    val observed = statusFor(spark, target, manifest, forcedStatus = Some(status))
    if (!observed.isActive && observed.lastFailure.nonEmpty) observed.copy(status = "failed") else observed
  }

  private def stopNative(
      spark: SparkSession,
      target: StreamingTableTarget,
      key: String,
      deadline: LifecycleDeadline,
      operationId: String,
      operation: String = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Streaming
  ): Unit =
    StreamingTableRegistry.stop(spark, key, target, deadline).foreach { observation =>
      observation.cancellationErrorClass.foreach { errorClass =>
        StreamingTableRegistry.reportCancellationFailure(observation, errorClass)
        StreamingInsightEvents.action(
          spark,
          operationId,
          target.sqlIdentifier,
          targetKind = "streaming",
          targetIdentity = target.identity,
          causedBy = None,
          stage = "query",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryCancellationFailed,
          message = "Scoped job cancellation failed, but native stop confirmed termination.",
          status = "cancellation_warning",
          level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Warn,
          operation = operation,
          details = Seq(
            "query_id"                 -> observation.queryId,
            "run_id"                   -> observation.runId,
            "cancellation_error_class" -> errorClass
          )
        )
      }
    }

  private def statusFor(
      spark: SparkSession,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      forcedStatus: Option[String],
      attempts: Int = 3
  ): StreamingTableStatus = {
    val key   = StreamingTableRegistry.targetKey(target)
    val query = StreamingTableRegistry.findActive(spark, key, target)
    afterStatusHandleHookForTesting()
    val entry = StreamingTableRegistry.entry(spark, key, target)
    query.filterNot(_.isActive).foreach { current =>
      entry.reconcileNaturalTermination(
        current,
        math.max(1L, StreamingLifecycleSettings.fromSpark(spark).stopTimeout.toMillis)
      )
    }
    val nativeProgress = query.flatMap { current =>
      Option(current.lastProgress).map(value =>
        current.runId.toString -> StreamingTableDefinition.redactText(value.json)
      )
    }
    nativeProgress.foreach { case (run, value) => StreamingTableRegistry.recordProgress(spark, key, run, value) }
    val observed = entry.snapshot
    val run      = query.map(_.runId.toString).orElse(observed.runId)
    // A restart between the handle and registry reads must not attribute one run's state to another.
    if (observed.runId != run && attempts > 1)
      return statusFor(spark, target, manifest, forcedStatus, attempts - 1)
    val snapshot =
      if (observed.runId == run) observed
      else StreamingTableRegistry.EntrySnapshot(None, None, None, None)
    val progress = nativeProgress.map(_._2).orElse(snapshot.lastProgress)
    val failure = query
      .flatMap(_.exception.map(error => StreamingTableDefinition.redactText(error.getMessage)))
      .orElse(snapshot.lastFailure)
    val active = query.exists(_.isActive)
    val derived =
      if (active) "active"
      else if (failure.nonEmpty) "failed"
      else if (snapshot.terminationUnconfirmed) "stopping"
      else "stopped"
    val reportedStatus =
      snapshot.diagnosticStatus
        .orElse(forcedStatus.filterNot(forced => forced == "active" && !active))
        .getOrElse(derived)
    StreamingTableStatus(
      tableName = target.sqlIdentifier,
      queryId = query.map(_.id.toString).orElse(snapshot.queryId),
      runId = query.map(_.runId.toString).orElse(snapshot.runId),
      status = reportedStatus,
      checkpointLocation = Some(target.checkpointLocation),
      definitionHash = Some(manifest.definitionHash),
      isActive = active,
      lastProgress = progress,
      lastFailure = failure
    )
  }

  private def validateStreamingQuery(
      spark: SparkSession,
      frame: DataFrame,
      spec: StreamingTableSpec,
      runtime: StreamingRuntimeOptions
  ): Unit = {
    if (!frame.isStreaming)
      StreamingTableErrors.invalid(
        "CREATE STREAMING TABLE requires at least one STREAM source; batch SELECTs are not supported"
      )
    StreamingTableMetadata.validateDestinationLayout(
      frame.schema,
      spec.partitionColumns,
      spec.clusterColumns,
      spec.tableProperties,
      spark
    )
    val deltaOptions = new DeltaOptions(runtime.sinkOptions, spark.sessionState.conf)
    Seq[Any](
      deltaOptions.canMergeSchema,
      deltaOptions.canOverwriteSchema,
      deltaOptions.rearrangeOnly,
      deltaOptions.txnVersion
    ).foreach(_ => ())
    frame.queryExecution.analyzed.collect { case watermark: EventTimeWatermark => watermark }.foreach { watermark =>
      watermark.eventTime.dataType match {
        case TimestampType | TimestampNTZType =>
        case other =>
          StreamingTableErrors.invalid(
            s"WATERMARK column ${watermark.eventTime.sql} must resolve to a timestamp, found ${other.catalogString}"
          )
      }
      if (EventTimeWatermark.getDelayMs(watermark.delay) < 0L)
        StreamingTableErrors.invalid("WATERMARK delay must not be negative")
    }
    UnsupportedOperationChecker.checkForStreaming(frame.queryExecution.analyzed, runtime.sparkOutputMode)
  }

  private def withInsightOperation(
      spark: SparkSession,
      targetRelation: String,
      command: String
  )(body: InsightOperation => StreamingTableStatus): StreamingTableStatus =
    SparkSessionAccess.withActiveSession(spark) {
      // Delta's snapshot operations consult the thread-active session even when passed an explicit caller.
      val insight   = new InsightOperation(UUID.randomUUID().toString, targetRelation, command)
      val startedAt = System.nanoTime()
      StreamingInsightEvents.operationStarted(spark, insight.operationId, targetRelation, command)
      try {
        insight.initialize(StreamingLifecycleSettings.fromSpark(spark))
        val status = body(insight)
        if (status.status == "unhealthy")
          StreamingInsightEvents.action(
            spark,
            insight.operationId,
            targetRelation,
            targetKind = "streaming",
            targetIdentity = targetRelation,
            causedBy = None,
            stage = "query",
            code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryFirstProgressTimeout,
            message =
              "The active writer exceeded its first-progress deadline without progress or stream-scoped Spark work.",
            status = "unhealthy",
            level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Warn,
            runtime = Some(status)
          )
        StreamingInsightEvents.operationFinished(
          spark,
          insight.operationId,
          targetRelation,
          command,
          outcome = status.status,
          durationMs = (System.nanoTime() - startedAt) / 1000000L,
          failed = false,
          branchCode = insight.branchCode,
          runtime = Some(insight.terminalStatus(status))
        )
        status
      } catch {
        case error: StreamingQueryStopException =>
          StreamingInsightEvents.stopFailed(
            spark,
            insight.operationId,
            targetRelation,
            command,
            (System.nanoTime() - startedAt) / 1000000L,
            insight.branchCode,
            error
          )
          throw error
        case error: LifecycleLockTimeoutException =>
          StreamingInsightEvents.admissionFailed(
            spark,
            insight.operationId,
            targetRelation,
            command,
            (System.nanoTime() - startedAt) / 1000000L,
            error
          )
          throw error
        case error: Throwable =>
          StreamingInsightEvents.operationFinished(
            spark,
            insight.operationId,
            targetRelation,
            command,
            outcome = s"${command}_failed",
            durationMs = (System.nanoTime() - startedAt) / 1000000L,
            failed = true,
            branchCode = insight.branchCode,
            runtime = insight.observedStatus,
            error = Some(error)
          )
          throw error
      }
    }

  private def recoveryDetails(intent: StreamingTableResetIntent): Seq[(String, Any)] = {
    val completed = intent.completedDescendantIdentities.toSet
    Seq(
      "journal_operation_id"            -> intent.operationId,
      "completed_descendant_identities" -> intent.completedDescendantIdentities,
      "remaining_descendant_identities" -> intent.descendants.map(_.identity).filterNot(completed),
      "upstream_dropped"                -> intent.upstreamDropped
    )
  }

  private def emitAlreadyCompletedDescendants(
      spark: SparkSession,
      insight: InsightOperation,
      intent: StreamingTableResetIntent
  ): Unit =
    intent.descendants
      .filter(target => intent.completedDescendantIdentities.contains(target.identity))
      .foreach { descendant =>
        StreamingInsightEvents.action(
          spark,
          insight.operationId,
          descendant.name.mkString("."),
          targetKind = descendant.kind,
          targetIdentity = descendant.identity,
          causedBy = descendant.causedBy.orElse(Some(intent.targetIdentity)),
          stage = "dependent_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantCleanupCompleted,
          message = "Reused completed descendant cleanup from the rebuild journal.",
          status = "already_completed",
          details = recoveryDetails(intent)
        )
      }

  private def emitArchiveAction(
      spark: SparkSession,
      insight: InsightOperation,
      targetRelation: String,
      targetKind: String,
      targetIdentity: String,
      causedBy: Option[String],
      archiveLocation: Option[String]
  ): Unit =
    StreamingInsightEvents.action(
      spark,
      insight.operationId,
      targetRelation,
      targetKind,
      targetIdentity,
      causedBy,
      stage = "archive",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingCheckpointArchived,
      message = "Processed the managed target archive.",
      status = if (archiveLocation.nonEmpty) "archived" else "not_present",
      details = Seq("archive_location" -> archiveLocation)
    )

  private def emitCascadeDropActions(
      spark: SparkSession,
      operationId: String,
      descendant: StreamingTableCascadeTarget,
      causedBy: Option[String],
      result: CascadeDropResult,
      operation: String
  ): Unit = {
    val targetRelation = descendant.name.mkString(".")
    result.runtime.foreach { status =>
      StreamingInsightEvents.action(
        spark,
        operationId,
        targetRelation,
        targetKind = descendant.kind,
        targetIdentity = descendant.identity,
        causedBy = causedBy,
        stage = "query",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingQueryStopped,
        message = "Stopped the descendant native streaming query.",
        status = "stopped_for_cascade",
        runtime = Some(status),
        operation = operation
      )
    }
    StreamingInsightEvents.action(
      spark,
      operationId,
      targetRelation,
      targetKind = descendant.kind,
      targetIdentity = descendant.identity,
      causedBy = causedBy,
      stage = "dependent_archive",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StreamingDescendantArchiveCompleted,
      message = "Processed the descendant managed-target archive.",
      status = if (result.archiveLocation.nonEmpty) "archived" else "not_present",
      operation = operation,
      details = Seq("archive_location" -> result.archiveLocation)
    )
  }

  private def candidateCatalogNames(
      spark: SparkSession,
      namespace: Option[Seq[String]],
      pattern: Option[String]
  ): Seq[Seq[String]] = {
    val filter = pattern.map(value => " LIKE '" + value.replace("'", "\\'") + "'").getOrElse("")
    directOrListedCatalogNames(namespace, pattern) {
      namespace match {
        case Some(parts) =>
          val qualified = StreamingTableMetadata.quoteMultipart(parts)
          spark
            .sql(s"SHOW TABLES IN $qualified$filter")
            .collect()
            .toSeq
            .filterNot(_.getAs[Boolean]("isTemporary"))
            .map(row => parts :+ row.getAs[String]("tableName"))
        case None =>
          spark
            .sql(s"SHOW TABLES$filter")
            .collect()
            .toSeq
            .filterNot(_.getAs[Boolean]("isTemporary"))
            .map(row => Seq(row.getAs[String]("tableName")))
      }
    }
  }

  private[streaming] def directOrListedCatalogNames(
      namespace: Option[Seq[String]],
      pattern: Option[String]
  )(list: => Seq[Seq[String]]): Seq[Seq[String]] =
    pattern.map(_.trim) match {
      case Some(name) if name.matches("[A-Za-z0-9_]+") =>
        Seq(namespace.getOrElse(Seq.empty) :+ name)
      case _ => list
    }

  private def matchesNamespace(spark: SparkSession, name: Seq[String], namespace: Seq[String]): Boolean = {
    name.size > namespace.size &&
    name.take(namespace.size).zip(namespace).forall { case (target, requested) =>
      spark.sessionState.analyzer.resolver(target, requested)
    }
  }
}

private[streaming] object StreamingTableRegistry {

  private val log = LoggerFactory.getLogger(getClass)

  final class Entry(val target: StreamingTableTarget) {
    @volatile var query: StreamingQuery                  = null
    @volatile var queryId: String                        = null
    @volatile var runId: String                          = null
    @volatile var definitionHash: String                 = null
    @volatile var dependencyPublished: AtomicBoolean     = new AtomicBoolean()
    @volatile var lastFailure: String                    = null
    @volatile var lastProgress: String                   = null
    private var terminated                               = true
    private var stopRequested                            = false
    private var stopFailure: Option[(String, String)]    = None
    private var startupFailure: Option[String]           = None
    private var diagnosticFailure: Option[String]        = None
    private var progressObserved                         = false
    private var startupCheck: Option[ScheduledFuture[_]] = None
    private var startupTimeout: FiniteDuration =
      StreamingLifecycleSettings.parse(_ => None).firstProgressTimeout

    def configureStartup(timeout: FiniteDuration): Unit = synchronized {
      startupTimeout = timeout
    }

    def started(id: String, run: String): Option[LifecycleDeadline] = synchronized {
      if (runId == run) None
      else {
        if (!terminated && runId != null)
          StreamingTableErrors.invalid(
            s"Writer $runId for ${target.sqlIdentifier} has not confirmed termination; refusing another run"
          )
        cancelStartup()
        query = null
        queryId = id
        runId = run
        lastFailure = null
        lastProgress = null
        terminated = false
        stopRequested = false
        stopFailure = None
        startupFailure = None
        diagnosticFailure = None
        progressObserved = false
        Some(LifecycleDeadline.start(startupTimeout))
      }
    }

    def bind(current: StreamingQuery, definition: String): Option[LifecycleDeadline] = synchronized {
      val deadline = started(current.id.toString, current.runId.toString)
      definitionHash = definition
      if (!terminated) query = current
      deadline
    }

    def currentQuery: Option[StreamingQuery] = synchronized {
      if (terminated) None else Option(query)
    }

    /** Confirm natural completion without depending on termination-listener delivery.
      *
      * @param current Native query for the registered run.
      * @param timeoutMs Existing lifecycle budget for native termination confirmation.
      */
    def reconcileNaturalTermination(current: StreamingQuery, timeoutMs: Long): Unit = {
      val run = current.runId.toString
      val pending = synchronized {
        runId == run && !terminated && !stopRequested && stopFailure.isEmpty
      }
      if (pending && !current.isActive) {
        try {
          if (current.awaitTermination(timeoutMs)) {
            val progress = Option(current.lastProgress).map(value => StreamingTableDefinition.redactText(value.json))
            synchronized {
              if (runId == run && !terminated && !stopRequested && stopFailure.isEmpty) {
                progress.foreach(value => lastProgress = value)
                finish(run, Option(lastFailure))
              }
            }
          }
        } catch {
          case error: StreamingQueryException =>
            synchronized {
              if (runId == run && !terminated)
                lastFailure = StreamingTableDefinition.redactText(error.getMessage)
            }
        }
      }
    }

    def beginStop(run: String): Unit = synchronized {
      if (runId == run && !terminated) {
        stopRequested = true
        cancelStartup()
      }
    }

    def failedStop(run: String, error: Throwable): Unit = synchronized {
      if (runId == run && !terminated) {
        val status = error match {
          case _: StreamingQueryStopTimeoutException     => "stop_timed_out"
          case _: StreamingQueryStopRejectedException    => "stop_rejected"
          case _: StreamingQueryStopInterruptedException => "stop_interrupted"
          case _                                         => "stop_failed"
        }
        val message = error match {
          case stop: StreamingQueryStopException => stop.getMessage
          case other =>
            s"Native stop failed (${other.getClass.getName}); termination is unconfirmed. " +
              "Retain the target and checkpoint and recycle the Spark session if the writer cannot terminate."
        }
        stopFailure = Some(status -> message.take(2048))
      }
    }

    def progress(run: String, json: Option[String]): Unit = synchronized {
      if (runId == run && !terminated) {
        json.foreach(value => lastProgress = value)
        progressObserved = true
        startupFailure = None
        diagnosticFailure = None
        cancelStartup()
      }
    }

    def finish(run: String, failure: Option[String]): Unit = synchronized {
      if (runId == run) {
        query = null
        terminated = true
        stopRequested = false
        stopFailure = None
        startupFailure = None
        diagnosticFailure = None
        lastFailure = failure.map(StreamingTableDefinition.redactText).orNull
        cancelStartup()
      }
    }

    def unhealthy(run: String, timeout: FiniteDuration): Unit = synchronized {
      if (runId == run && !terminated && !progressObserved && !stopRequested)
        startupFailure = Some(
          s"Native writer $run for ${target.sqlIdentifier} emitted no first progress or idle event, " +
            s"showed no startup phase advancement or confirmed Spark work for $timeout, " +
            "and has no running stream-scoped Spark work. Inspect or recycle the Spark session."
        )
    }

    def diagnosticError(run: String, error: Throwable): Unit = synchronized {
      if (runId == run && !terminated)
        diagnosticFailure = Some(s"Startup observation is unavailable (${error.getClass.getName}).")
    }

    def observation(run: String, work: Option[Boolean]): StreamingStartupObservation = synchronized {
      StreamingStartupObservation(
        active = runId == run && !terminated,
        progressObserved = progressObserved || stopRequested,
        workActive = work
      )
    }

    def attachStartup(run: String, check: ScheduledFuture[_]): Unit = synchronized {
      if (runId == run && !terminated && !progressObserved && !stopRequested && !check.isDone)
        startupCheck = Some(check)
      else check.cancel(false)
    }

    def snapshot: EntrySnapshot = synchronized {
      EntrySnapshot(
        queryId = Option(queryId),
        runId = Option(runId),
        lastFailure =
          stopFailure.map(_._2).orElse(startupFailure).orElse(diagnosticFailure).orElse(Option(lastFailure)),
        lastProgress = Option(lastProgress),
        diagnosticStatus = stopFailure
          .map(_._1)
          .orElse(if (stopRequested && !terminated) Some("stopping") else None)
          .orElse(startupFailure.map(_ => "unhealthy"))
          .orElse(diagnosticFailure.map(_ => "diagnostic_error")),
        terminationUnconfirmed = !terminated,
        progressObserved = progressObserved
      )
    }

    def cancelStartup(): Unit = synchronized {
      startupCheck.foreach(_.cancel(false))
      startupCheck = None
    }
  }

  final case class EntrySnapshot(
      queryId: Option[String],
      runId: Option[String],
      lastFailure: Option[String],
      lastProgress: Option[String],
      diagnosticStatus: Option[String] = None,
      terminationUnconfirmed: Boolean = false,
      progressObserved: Boolean = false
  )

  private[streaming] final class ContextRegistry(workActive: String => Option[Boolean]) {
    val locks            = new ConcurrentHashMap[String, LifecycleReadWriteLock]()
    val entries          = new ConcurrentHashMap[String, Entry]()
    val queryToTarget    = new ConcurrentHashMap[String, String]()
    val preparedNames    = new ConcurrentHashMap[String, String]()
    val listenerSessions = Collections.synchronizedMap(new WeakHashMap[SparkSession, java.lang.Boolean]())
    val stopper          = new StreamingQueryStopper()
    private val watchdog = new StreamingFirstProgressWatchdog(error =>
      log.warn(s"[openivm-streaming] first-progress observation failed (${error.getClass.getName}).")
    )

    def watch(entry: Entry, run: String, deadline: LifecycleDeadline): Unit = {
      def pendingQuery: Option[StreamingQuery] =
        entry.currentQuery.filter { current =>
          Option(current.lastProgress) match {
            case Some(progress) =>
              entry.progress(run, Some(StreamingTableDefinition.redactText(progress.json)))
              false
            case None => true
          }
        }

      val check = watchdog.watch(
        deadline,
        () =>
          try {
            pendingQuery
            entry.observation(run, workActive(run))
          } catch {
            case NonFatal(error) =>
              entry.diagnosticError(run, error)
              throw error
          },
        () => entry.unhealthy(run, deadline.timeout),
        () =>
          try pendingQuery.map(current => StreamingTableDefinition.redactText(current.status.message))
          catch {
            case NonFatal(error) =>
              entry.diagnosticError(run, error)
              throw error
          }
      )
      entry.attachStartup(run, check)
    }

    def close(): Unit = {
      entries.values().asScala.foreach(_.cancelStartup())
      watchdog.shutdown()
      stopper.shutdown()
      entries.clear()
      locks.clear()
      queryToTarget.clear()
      preparedNames.clear()
      listenerSessions.synchronized { listenerSessions.clear() }
    }
  }

  private val registries = Collections.synchronizedMap(new WeakHashMap[SparkContext, ContextRegistry]())

  def provisionalKey(identity: String, declaredPath: Option[String]): String =
    s"identity:$identity"

  def targetKey(target: StreamingTableTarget): String = s"${target.identity}\n${target.dataPath}"

  def lifecycleLockKey(target: StreamingTableTarget): String = s"identity:${target.identity}"

  def lifecycleLockKey(identity: String): String = s"identity:$identity"

  def withTargetLock[A](spark: SparkSession, key: String)(body: => A): A = {
    val lock = targetLock(context(spark), key).writeLock()
    lock.lock()
    try body
    finally lock.unlock()
  }

  def withTargetLock[A](spark: SparkSession, key: String, deadline: LifecycleDeadline)(body: => A): A =
    deadline.withWriteLock(targetLock(context(spark), key), key)(body)

  private[streaming] def targetLock(registry: ContextRegistry, key: String): LifecycleReadWriteLock = {
    val proposed = new LifecycleReadWriteLock()
    val existing = registry.locks.putIfAbsent(key, proposed)
    if (existing == null) proposed else existing
  }

  def withTargetLocks[A](spark: SparkSession, keys: Seq[String])(body: => A): A = {
    val ordered = keys.distinct.sorted
    def acquire(index: Int): A =
      if (index == ordered.size) body
      else withTargetLock(spark, ordered(index))(acquire(index + 1))
    acquire(0)
  }

  def withTargetLocks[A](spark: SparkSession, keys: Seq[String], deadline: LifecycleDeadline)(body: => A): A =
    withTargetLocks(spark, keys, Seq.empty, deadline)(body)

  /** Takes the guards of `keys` exclusively and those of `shared`, which the command only reads, shared with other
    * readers, in one canonical order under `deadline`.
    */
  def withTargetLocks[A](spark: SparkSession, keys: Seq[String], shared: Seq[String], deadline: LifecycleDeadline)(
      body: => A
  ): A = {
    val exclusive = keys.toSet
    val ordered   = (keys ++ shared).distinct.sorted
    def acquire(index: Int): A =
      if (index == ordered.size) body
      else {
        val key  = ordered(index)
        val lock = targetLock(context(spark), key)
        if (exclusive(key)) deadline.withWriteLock(lock, key)(acquire(index + 1))
        else deadline.withReadLock(lock, key)(acquire(index + 1))
      }
    acquire(0)
  }

  def prepare(
      spark: SparkSession,
      key: String,
      target: StreamingTableTarget,
      definitionHash: String,
      queryName: String,
      firstProgressTimeout: FiniteDuration
  ): Unit = {
    ensureListener(spark)
    val registry = context(spark)
    val current  = entry(spark, key, target)
    current.definitionHash = definitionHash
    current.configureStartup(firstProgressTimeout)
    registry.preparedNames.put(queryName, key)
  }

  def requireNoPendingStop(spark: SparkSession, identity: String): Unit =
    context(spark).entries.values().asScala.filter(_.target.identity == identity).foreach { entry =>
      val snapshot = entry.snapshot
      if (snapshot.terminationUnconfirmed && snapshot.diagnosticStatus.exists(_.startsWith("stop")))
        StreamingTableErrors.invalid(
          s"Writer ${snapshot.runId.getOrElse("unknown")} for ${entry.target.sqlIdentifier} " +
            "has not confirmed termination; retain its target and checkpoint before retrying CREATE"
        )
    }

  def ensureListener(spark: SparkSession): Unit = {
    val registry = context(spark)
    val install = registry.listenerSessions.synchronized {
      if (registry.listenerSessions.containsKey(spark)) false
      else {
        registry.listenerSessions.put(spark, java.lang.Boolean.TRUE)
        true
      }
    }
    if (install) spark.streams.addListener(new RegistryListener(registry, Some(new java.lang.ref.WeakReference(spark))))
  }

  def register(
      spark: SparkSession,
      key: String,
      target: StreamingTableTarget,
      definitionHash: String,
      query: StreamingQuery
  ): Unit = {
    val registry  = context(spark)
    val candidate = new Entry(target)
    val existing  = registry.entries.putIfAbsent(key, candidate)
    val entry     = if (existing == null) candidate else existing
    entry.configureStartup(StreamingLifecycleSettings.fromSpark(spark).firstProgressTimeout)
    val deadline = entry.bind(query, definitionHash)
    registry.queryToTarget.put(query.id.toString, key)
    deadline.foreach(registry.watch(entry, query.runId.toString, _))
  }

  def findActive(spark: SparkSession, key: String, target: StreamingTableTarget): Option[StreamingQuery] = {
    val registry = context(spark)
    val cached   = Option(registry.entries.get(key)).flatMap(_.currentQuery)
    cached.orElse {
      activeQueries(spark).find(query => target.matchesQueryName(query.name)).map { query =>
        register(spark, key, target, Option(registry.entries.get(key)).map(_.definitionHash).orNull, query)
        query
      }
    }
  }

  def queryById(spark: SparkSession, queryId: String): Option[StreamingQuery] = {
    val registered = context(spark).entries
      .values()
      .asScala
      .iterator
      .flatMap(_.currentQuery)
      .find(_.id.toString == queryId)
    registered.orElse {
      try Option(spark.streams.get(queryId))
      catch { case _: NoSuchElementException => None }
    }
  }

  def activeQueries(spark: SparkSession): Seq[StreamingQuery] = {
    val registered = context(spark).entries.values().asScala.iterator.flatMap(_.currentQuery).filter(_.isActive).toSeq
    (spark.streams.active.toSeq ++ registered).groupBy(_.id).values.map(_.head).toSeq
  }

  def stop(
      spark: SparkSession,
      key: String,
      target: StreamingTableTarget,
      deadline: LifecycleDeadline
  ): Option[StreamingQueryStopObservation] =
    findActive(spark, key, target).map { query =>
      stopEntry(
        entry(spark, key, target),
        query,
        context(spark).stopper,
        deadline,
        () => spark.sparkContext.cancelJobGroup(query.runId.toString)
      )
    }

  private[streaming] def stopEntry(
      entry: Entry,
      query: StreamingQuery,
      stopper: StreamingQueryStopper,
      deadline: LifecycleDeadline,
      cancel: () => Unit
  ): StreamingQueryStopObservation = {
    val run = query.runId.toString
    entry.beginStop(run)
    try {
      val result = stopper.stop(query, entry.target.sqlIdentifier, deadline, cancel)
      entry.finish(run, query.exception.map(_.getMessage))
      result
    } catch {
      case error: Throwable =>
        entry.failedStop(run, error)
        throw error
    }
  }

  def recordProgress(spark: SparkSession, key: String, run: String, progress: String): Unit =
    Option(context(spark).entries.get(key)).foreach { entry =>
      entry.progress(run, Some(progress))
    }

  def reportCancellationFailure(observation: StreamingQueryStopObservation, errorClass: String): Unit =
    log.warn(
      s"[openivm-streaming] scoped cancellation for run ${observation.runId.take(64)} " +
        s"failed (${errorClass.take(160)}); native stop confirmed termination."
    )

  def entry(spark: SparkSession, key: String, target: StreamingTableTarget): Entry = {
    val registry  = context(spark)
    val candidate = new Entry(target)
    val existing  = registry.entries.putIfAbsent(key, candidate)
    if (existing == null) candidate else existing
  }

  def forget(spark: SparkSession, key: String): Unit = {
    val registry = context(spark)
    Option(registry.entries.remove(key)).foreach { entry =>
      entry.cancelStartup()
      Option(entry.queryId).foreach(registry.queryToTarget.remove)
      registry.preparedNames.entrySet().asScala.filter(_.getValue == key).foreach { prepared =>
        registry.preparedNames.remove(prepared.getKey, key)
      }
    }
  }

  def registeredTargets(spark: SparkSession): Seq[StreamingTableTarget] =
    context(spark).entries.values().asScala.toSeq.map(_.target)

  private def context(spark: SparkSession): ContextRegistry =
    registries.synchronized {
      val contextKey = spark.sparkContext
      val existing   = registries.get(contextKey)
      if (existing != null) existing
      else {
        val created = new ContextRegistry(run => OpenIvmSchedulerObservation.workActive(contextKey, run))
        registries.put(contextKey, created)
        OpenIvmListenerQueue.add(
          contextKey,
          new SparkListener {
            override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit =
              removeContext(contextKey)
          }
        )
        created
      }
    }

  private def removeContext(sparkContext: SparkContext): Unit =
    registries.synchronized {
      Option(registries.remove(sparkContext)).foreach { registry =>
        registry.close()
      }
    }

  private[streaming] final class RegistryListener(
      registry: ContextRegistry,
      session: Option[java.lang.ref.WeakReference[SparkSession]] = None
  ) extends StreamingQueryListener {
    override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
      Option(registry.preparedNames.remove(event.name)).foreach { key =>
        Option(registry.entries.get(key)).foreach { entry =>
          val deadline = entry.started(event.id.toString, event.runId.toString)
          registry.queryToTarget.put(event.id.toString, key)
          deadline.foreach(registry.watch(entry, event.runId.toString, _))
          session.flatMap(ref => Option(ref.get())).foreach { spark =>
            StreamingCheckpointFileManager.onStart(spark, event, entry.target)
          }
        }
      }

    override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
      val progress = event.progress
      Option(registry.queryToTarget.get(progress.id.toString)).foreach { key =>
        Option(registry.entries.get(key)).foreach { entry =>
          entry.progress(progress.runId.toString, Some(StreamingTableDefinition.redactText(progress.json)))
        }
      }
    }

    override def onQueryIdle(event: StreamingQueryListener.QueryIdleEvent): Unit =
      Option(registry.queryToTarget.get(event.id.toString)).foreach { key =>
        Option(registry.entries.get(key)).foreach(_.progress(event.runId.toString, None))
      }

    override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
      Option(registry.queryToTarget.get(event.id.toString)).foreach { key =>
        Option(registry.entries.get(key)).foreach { entry =>
          entry.finish(event.runId.toString, event.exception)
        }
      }
  }
}
