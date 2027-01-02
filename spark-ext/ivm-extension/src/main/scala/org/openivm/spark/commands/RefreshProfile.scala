package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MonotonicClockDomain, RefreshProfileCatalog, RefreshProfileRow}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBTelemetry, OpenIvmStateSync}
import org.openivm.spark.compiler.CompileTraceContext
import org.openivm.spark.insights.{OpenIvmInsightJson, OpenIvmInsightsBroker, OpenIvmInsightsContract}
import org.openivm.spark.telemetry.{BoundedTelemetryQueue, OpenIvmExecutionSpan}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import java.sql.Timestamp
import java.util.concurrent.atomic.AtomicInteger
import scala.util.control.NonFatal

/** Per-refresh / per-create lifecycle profile collector.
  *
  * Each REFRESH or CREATE MATERIALIZED VIEW invocation constructs ONE instance
  * via [[RefreshProfile.start]], times its phases via [[timeStep]] /
  * [[appendStep]], then calls [[flush]] in a finally block to persist all
  * collected rows in a single RocksDB batch.
  *
  * When `spark.openivm.profile.refresh=false` (the default), this collector
  * skips RocksDB profile rows but still bridges phase timers into Spark's
  * native metrics if `spark.openivm.metrics.enabled=true`. When enabled it
  * mirrors DuckDB-OpenIVM's `openivm_refresh_profile` table 1:1, including
  * the `<view>_<nanos>` / `<view>_create_mv_<nanos>` refresh-id convention.
  *
  * The `refresh_evidence` step ([[RefreshEvidence]]) is also recorded when
  * only `spark.openivm.queryLog.enabled=true`. Such a collector records no
  * other step and keeps only the details the evidence carries.
  *
  * Dual-write semantics: when active, every emitted step is ALSO recorded in
  * the existing [[RefreshPerf]] Log4j stream so log-based debug workflows
  * remain untouched. The Log4j stream is retired in a follow-up PR.
  */
final class RefreshProfile private (
    spark: SparkSession,
    val refreshId: String,
    val viewName: String,
    private val mode: RefreshProfile.Mode,
    private val active: Boolean,
    private val evidence: Boolean,
    private val rocksdbTelemetry: Option[OpenIvmRocksDBTelemetry.Session],
    private val spanStartEpochMs: Long,
    private val spanStartNanos: Long,
    private val executionSpan: OpenIvmExecutionSpan
) extends org.apache.spark.internal.Logging {

  private val stepOrder = new AtomicInteger(0)
  private val buffer    = scala.collection.mutable.ArrayBuffer.empty[RefreshProfileRow]
  private val carried   = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
  private val phaseTimeline =
    if (spark != null && spark.sparkContext.getConf.getBoolean(BoundedTelemetryQueue.EnabledKey, false))
      Some(
        new PhaseTimeline(
          refreshId,
          viewName,
          if (mode == RefreshProfile.Mode.Create) "create" else "refresh",
          requestId = OpenIvmInsightsBroker.currentRequestId(spark)
        )
      )
    else None
  private val previousTraceOperationId =
    if (phaseTimeline.nonEmpty)
      Option(spark.sparkContext.getLocalProperty(OpenIvmExecutionSpan.TraceOperationIdProperty))
    else None
  private var spanCompleted = false
  private var spanOutcome   = "failed_before_end"
  private var spanEndNanos  = 0L
  private var finished      = false

  private[commands] def compilerTrace: Option[CompileTraceContext] =
    phaseTimeline.map(_ =>
      CompileTraceContext(
        operationId = refreshId,
        requestId = OpenIvmInsightsBroker.currentRequestId(spark),
        materializedView = viewName,
        enabled = true,
        sqlExecutionId = Option(spark.sparkContext.getLocalProperty("spark.sql.execution.id"))
      )
    )

  private[commands] def activateTraceContext(): Unit =
    phaseTimeline.foreach(_ =>
      spark.sparkContext.setLocalProperty(OpenIvmExecutionSpan.TraceOperationIdProperty, refreshId)
    )

  private[commands] def clearTraceContext(): Unit =
    phaseTimeline.foreach(_ =>
      spark.sparkContext
        .setLocalProperty(OpenIvmExecutionSpan.TraceOperationIdProperty, previousTraceOperationId.orNull)
    )

  private[commands] def recordStateBarrier(
      requestedEpochMs: Long,
      requestedNs: Long,
      acquiredEpochMs: Long,
      acquiredNs: Long,
      releasedNs: Long,
      succeeded: Boolean
  ): Unit = {
    recordObservedInterval("state_barrier_wait", requestedEpochMs, requestedNs, acquiredNs, succeeded)
    recordObservedInterval("state_barrier_hold", acquiredEpochMs, acquiredNs, releasedNs, succeeded)
  }

  private def observesPhases: Boolean =
    active || phaseTimeline.nonEmpty || OpenIvmMetrics.enabled || OpenIvmInsightsBroker.hasActiveCapture(spark)

  private[commands] def recordObservedInterval(
      name: String,
      epochMs: Long,
      startNs: Long,
      endNs: Long,
      succeeded: Boolean
  ): Unit = if (observesPhases) {
    val duration = math.max(0L, endNs - startNs)
    phaseTimeline.foreach(_.external(name, epochMs, startNs, endNs, succeeded))
    appendStepInternal(
      name,
      s"clock_domain_id=${RefreshProfile.clockDomainId};start_epoch_ms=$epochMs;start_monotonic_ns=$startNs;" +
        s"duration_ns=$duration;status=${if (succeeded) "success" else "failed"}",
      duration / 1000000L,
      succeeded
    )
  }

  /** True when this profile is wired to a real RocksDB sink. False instances
    * pay zero allocation per step.
    */
  def isActive: Boolean = active

  /** True when this command records its refresh evidence, as with either
    * the refresh profile or the query log enabled.
    */
  private[commands] def recordsEvidence: Boolean = evidence

  /** Time `body` and append a profile row tagged with `stepName` + `detail`.
    * Body is always executed even when the profile is inactive. The inactive
    * path also measures proof and publication phases for slow-operation warnings.
    */
  def timeStep[A](stepName: String, detail: String = "")(body: => A): A = {
    val warnIfSlow = spark != null && (stepName == "stored_rows_proof" || stepName == "state_backup")
    val needsTiming =
      warnIfSlow || active || OpenIvmMetrics.enabled || OpenIvmExecutionSpan.needsProfileStepTiming(stepName) ||
        OpenIvmInsightsBroker.hasActiveCapture(spark)
    if (!needsTiming && phaseTimeline.isEmpty) return body
    val t0        = System.nanoTime()
    var succeeded = false
    try {
      val result = phaseTimeline.fold(body)(_.time(stepName, detail)(body))
      succeeded = true
      result
    } finally {
      val elapsedNanos = System.nanoTime() - t0
      val elapsedMs    = elapsedNanos / 1000000L
      if (warnIfSlow && elapsedMs >= 30000L)
        logWarning(
          s"[openivm-perf] refresh_id='$refreshId' view='$viewName' phase='$stepName' " +
            s"elapsed_ms=$elapsedMs status='${if (succeeded) "success" else "failed"}'"
        )
      if (active) appendStepInternal(stepName, detail, elapsedMs, succeeded)
      else {
        if (OpenIvmExecutionSpan.needsProfileStepTiming(stepName))
          executionSpan.recordProfileStep(stepName, detail, elapsedMs)
        OpenIvmMetrics.recordLifecyclePhase(
          if (mode == RefreshProfile.Mode.Create) "create" else "refresh",
          stepName,
          elapsedNanos
        )
        emitStepInsight(stepName, detail, elapsedMs, succeeded)
      }
    }
  }

  def timeObservedStep[A](stepName: String, detail: String = "")(body: => A): A =
    timeObservedStepWith(stepName, detail)(body)(_ => "")

  /** As [[timeObservedStep]], appending `outcome(result)` to the detail of a step that succeeded. `outcome`
    * runs after the step is timed, and a failure in it leaves the detail unchanged.
    */
  def timeObservedStepWith[A](stepName: String, detail: String)(body: => A)(outcome: A => String): A = {
    val needsTiming =
      active || OpenIvmMetrics.enabled || OpenIvmInsightsBroker.hasActiveCapture(spark)
    if (!needsTiming && phaseTimeline.isEmpty) return body
    val startedEpochMs    = System.currentTimeMillis()
    val startedNanos      = System.nanoTime()
    var result: Option[A] = None
    try {
      val value = phaseTimeline.fold(body)(_.time(stepName, detail)(body))
      result = Some(value)
      value
    } finally {
      val durationNanos = System.nanoTime() - startedNanos
      val succeeded     = result.isDefined
      val extra =
        result.flatMap(value => scala.util.Try(outcome(value)).toOption).filter(_.nonEmpty).fold("")(";" + _)
      val observedDetail =
        s"clock_domain_id=${RefreshProfile.clockDomainId};start_epoch_ms=$startedEpochMs;" +
          s"start_monotonic_ns=$startedNanos;duration_ns=$durationNanos;status=${if (succeeded) "success" else "failed"}" +
          (if (detail.isEmpty) "" else s";$detail") + extra
      appendStepInternal(stepName, observedDetail, durationNanos / 1000000L, succeeded)
    }
  }

  def appendObservedSkip(stepName: String, detail: String): Unit = {
    val needsTiming = active || OpenIvmMetrics.enabled || OpenIvmInsightsBroker.hasActiveCapture(spark)
    if (needsTiming) {
      val epochMs = System.currentTimeMillis()
      val nanos   = System.nanoTime()
      appendStepInternal(
        stepName,
        s"clock_domain_id=${RefreshProfile.clockDomainId};start_epoch_ms=$epochMs;" +
          s"start_monotonic_ns=$nanos;duration_ns=0;status=skipped;$detail",
        0L,
        succeeded = true
      )
    }
  }

  /** Append a row with an explicitly-measured duration. Use for marker-style
    * events (e.g. `total_refresh` at end of lifecycle) or where the duration
    * is computed by an outer scope (e.g. lock-acquisition time measured
    * outside the lock body).
    */
  /** Persist one step row now, ahead of the buffered rows, so state the command publishes before
    * its profile is flushed already contains it. Like the buffered rows, a write that fails, for
    * example while another application writes the profile, only logs a warning.
    */
  private[commands] def recordNow(stepName: String, detail: String): Unit =
    if (evidence)
      try
        RefreshProfileCatalog.record(
          spark,
          Seq(
            RefreshProfileRow(
              refreshId,
              viewName,
              new Timestamp(System.currentTimeMillis()),
              stepOrder.getAndIncrement(),
              stepName,
              0L,
              detail
            )
          )
        )
      catch { case NonFatal(error) => RefreshPerfBridge.logProfileFailure(refreshId, viewName, error) }

  def appendStep(stepName: String, detail: String, durationMs: Long): Unit = {
    appendStepInternal(stepName, detail, durationMs, succeeded = true)
  }

  /** The details of the steps named `stepName` this profile has buffered so far, in order. Without
    * profiling, only the steps the refresh evidence carries are kept.
    */
  private[commands] def details(stepName: String): Seq[String] =
    if (active) buffer.filter(_.stepName == stepName).map(_.detail).toSeq
    else carried.collect { case (name, detail) if name == stepName => detail }.toSeq

  private def appendStepInternal(
      stepName: String,
      detail: String,
      durationMs: Long,
      succeeded: Boolean
  ): Unit = {
    executionSpan.recordProfileStep(stepName, detail, durationMs)
    OpenIvmMetrics.recordLifecyclePhase(
      if (mode == RefreshProfile.Mode.Create) "create" else "refresh",
      stepName,
      durationMs * 1000000L
    )
    emitStepInsight(stepName, detail, durationMs, succeeded)
    if (!active) {
      if (evidence && RefreshEvidence.CarriedSteps(stepName)) carried += stepName -> detail
      return
    }
    buffer += RefreshProfileRow(
      refreshId = refreshId,
      viewName = viewName,
      profileTimestamp = new Timestamp(System.currentTimeMillis()),
      stepOrder = stepOrder.getAndIncrement(),
      stepName = stepName,
      durationMs = durationMs,
      detail = detail
    )
  }

  /** Record one wall-clock span suitable for a trace/Gantt view. */
  def completeSpan(outcome: String, threadName: String): Unit = synchronized {
    if (spanCompleted) return
    val endEpochMs = System.currentTimeMillis()
    val endNanos   = System.nanoTime()
    val durationMs = (endNanos - spanStartNanos) / 1000000L
    if (active) {
      appendStep(
        "query_span",
        s"start_epoch_ms=$spanStartEpochMs;end_epoch_ms=$endEpochMs;thread=$threadName;outcome=$outcome",
        durationMs
      )
    }
    if (mode == RefreshProfile.Mode.Create) executionSpan.complete(outcome, threadName)
    spanOutcome = outcome
    spanEndNanos = endNanos
    spanCompleted = true
  }

  /** Persist the current rows without ending the enclosing command's telemetry.
    * REFRESH still has cleanup and a durable backup after its query span ends.
    */
  def persist(): Unit = {
    completeSpan("failed_before_end", Thread.currentThread().getName)
    if (active) {
      rocksdbTelemetry.toSeq.flatMap(_.finish()).foreach { summary =>
        appendStep(
          stepName = "rocksdb_operation",
          detail = Seq(
            s"db_scope=${summary.dbScope}",
            s"operation=${summary.operation}",
            s"multi_process=${summary.multiProcess}",
            s"operation_count=${summary.operationCount}",
            s"failed_count=${summary.failedCount}",
            s"total_ns=${summary.totalNanos}",
            s"jvm_lock_wait_ns=${summary.jvmLockWaitNanos}",
            s"max_jvm_lock_wait_ns=${summary.maxJvmLockWaitNanos}",
            s"jvm_lock_held_ns=${summary.jvmLockHeldNanos}",
            s"external_lock_wait_ns=${summary.externalLockWaitNanos}",
            s"max_external_lock_wait_ns=${summary.maxExternalLockWaitNanos}",
            s"native_open_ns=${summary.nativeOpenNanos}",
            s"native_close_ns=${summary.nativeCloseNanos}",
            s"body_ns=${summary.bodyNanos}"
          ).mkString(";"),
          durationMs = summary.totalNanos / 1000000L
        )
      }
      if (buffer.nonEmpty) {
        val rows = buffer.toVector
        buffer.clear()
        try RefreshProfileCatalog.recordPhases(spark, rows)
        catch {
          case t: Throwable =>
            // Telemetry must never fail the refresh — log the error and move on.
            RefreshPerfBridge.logProfileFailure(refreshId, viewName, t)
        }
      }
    }
  }

  /** End the whole command, including work after the historical query span.
    * The final diagnostic write and telemetry publication are outside command_span.
    */
  def flush(
      outcomeOverride: Option[String] = None,
      deferExecutionSpanEmission: Boolean = false
  ): Unit = {
    if (finished) return
    finished = true
    val threadName = Thread.currentThread().getName
    completeSpan("failed_before_end", threadName)
    val outcome  = outcomeOverride.getOrElse(spanOutcome)
    val endNanos = System.nanoTime()
    if (mode == RefreshProfile.Mode.Refresh) {
      appendStep("after_query_span", s"outcome=$outcome", (endNanos - spanEndNanos) / 1000000L)
      appendStep(
        "command_span",
        s"start_epoch_ms=${executionSpan.startedAtEpochMs};end_epoch_ms=${System.currentTimeMillis()};" +
          s"thread=$threadName;outcome=$outcome",
        (endNanos - executionSpan.startedAtNanos) / 1000000L
      )
    }
    try persist()
    finally {
      executionSpan.complete(outcome, threadName)
      if (deferExecutionSpanEmission) RefreshProfile.clearActive(this, clearExecutionSpan = false)
      else
        try executionSpan.emitIfNeeded("failed_before_end", threadName)
        finally RefreshProfile.clearActive(this)
    }
  }

  private def operationName: String =
    mode match {
      case RefreshProfile.Mode.Create  => OpenIvmInsightsContract.Operation.Create
      case RefreshProfile.Mode.Refresh => OpenIvmInsightsContract.Operation.Refresh
    }

  private def emitStepInsight(
      stepName: String,
      detail: String,
      durationMs: Long,
      succeeded: Boolean
  ): Unit = {
    if (spark == null || !OpenIvmInsightsBroker.hasActiveCapture(spark)) return
    OpenIvmInsightsBroker.emit(spark) {
      val (safeDetail, redacted) = OpenIvmInsightsBroker.safeDiagnosticDetail(detail)
      OpenIvmInsightsContract.EventDraft(
        operation = operationName,
        stage = stepName,
        eventType =
          if (succeeded) OpenIvmInsightsContract.EventType.LifecycleStepCompleted
          else OpenIvmInsightsContract.EventType.LifecycleStepFailed,
        level =
          if (succeeded) OpenIvmInsightsContract.Level.Info
          else OpenIvmInsightsContract.Level.Error,
        code =
          if (succeeded) OpenIvmInsightsContract.Code.LifecycleStepCompleted
          else OpenIvmInsightsContract.Code.LifecycleStepFailed,
        message =
          if (succeeded) s"Completed OpenIVM lifecycle step '$stepName'."
          else s"OpenIVM lifecycle step '$stepName' failed.",
        operationId = Some(refreshId),
        materializedView = Some(viewName),
        status = Some(if (succeeded) "completed" else "failed"),
        durationMs = Some(durationMs),
        detailsJson = Some(
          OpenIvmInsightJson.obj(
            "refresh_id"            -> refreshId,
            "request_id"            -> OpenIvmInsightsBroker.currentRequestId(spark),
            "step_name"             -> stepName,
            "detail"                -> safeDetail,
            "detail_redacted"       -> redacted,
            "query_logging_enabled" -> FeatureGate.queryLogEnabled(spark)
          )
        ),
        terminal = Some(false)
      )
    }
    ()
  }
}

object RefreshProfile {

  private[commands] final case class ObservedPhase(
      name: String,
      startEpochMs: Long,
      startNs: Long,
      endNs: Long,
      succeeded: Boolean
  )

  private val current                 = new ThreadLocal[RefreshProfile]()
  private[commands] val clockDomainId = MonotonicClockDomain.id

  private[commands] def clearActive(profile: RefreshProfile, clearExecutionSpan: Boolean = true): Unit = {
    if (current.get() eq profile) {
      profile.clearTraceContext()
      current.remove()
    }
    if (clearExecutionSpan) OpenIvmExecutionSpan.clearCurrent(profile.executionSpan)
  }

  def flushActive(outcomeOverride: Option[String] = None): Unit =
    Option(current.get()).foreach(_.flush(outcomeOverride))

  def timeActiveStep[A](stepName: String)(body: => A): A =
    Option(current.get()) match {
      case Some(profile) => profile.timeStep(stepName)(body)
      case None          => body
    }

  def timeObservedActiveStep[A](stepName: String)(body: => A): A =
    Option(current.get()) match {
      case Some(profile) => profile.timeObservedStep(stepName)(body)
      case None          => body
    }

  /** Records a step of the active refresh's profile, if a refresh is active on this thread. */
  private[commands] def appendActiveStep(stepName: String, detail: String, durationMs: Long = 0L): Unit =
    Option(current.get()).foreach(_.appendStep(stepName, detail, durationMs))

  private[commands] def observeStateSync[A](body: => A): A =
    Option(current.get()).filter(_.observesPhases) match {
      case Some(profile) => OpenIvmStateSync.withPhaseObserver(profile.recordObservedInterval)(body)
      case None          => body
    }

  private[commands] def recordActiveStateBarrier(
      requestedEpochMs: Long,
      requestedNs: Long,
      acquiredEpochMs: Long,
      acquiredNs: Long,
      releasedNs: Long,
      succeeded: Boolean
  ): Unit =
    Option(current.get()).foreach(
      _.recordStateBarrier(requestedEpochMs, requestedNs, acquiredEpochMs, acquiredNs, releasedNs, succeeded)
    )

  /** Lifecycle mode — drives the `refresh_id` shape so the chart's
    * `_create_mv_` substring discriminator routes CREATE-phase rows to the
    * `create_mv_total` panel.
    */
  sealed trait Mode
  object Mode {
    case object Refresh extends Mode
    case object Create  extends Mode
  }

  /** Construct a profile collector for `viewName` (fully-qualified db.table
    * form). When the gate is OFF it omits profile rows but retains slow proof
    * and publication warnings — callers do not need to check the gate.
    * With the query log enabled, it still records the refresh evidence.
    */
  def start(spark: SparkSession, viewName: String, mode: Mode): RefreshProfile = {
    val active   = FeatureGate.profileRefreshEnabled(spark)
    val evidence = active || FeatureGate.queryLogEnabled(spark)
    val suffix = mode match {
      case Mode.Refresh => s"_${System.nanoTime()}"
      case Mode.Create  => s"_create_mv_${System.nanoTime()}"
    }
    val refreshId = viewName + suffix
    val operation = mode match {
      case Mode.Create  => OpenIvmInsightsContract.Operation.Create
      case Mode.Refresh => OpenIvmInsightsContract.Operation.Refresh
    }
    OpenIvmInsightsBroker.emit(spark) {
      OpenIvmInsightsContract.EventDraft(
        operation = operation,
        stage = "operation",
        eventType = OpenIvmInsightsContract.EventType.OperationStarted,
        level = OpenIvmInsightsContract.Level.Info,
        code = OpenIvmInsightsContract.Code.OperationStarted,
        message = s"OpenIVM $operation operation started.",
        operationId = Some(refreshId),
        materializedView = Some(viewName),
        status = Some("running"),
        detailsJson = Some(
          OpenIvmInsightJson.obj(
            "refresh_id"            -> refreshId,
            "request_id"            -> OpenIvmInsightsBroker.currentRequestId(spark),
            "query_logging_enabled" -> FeatureGate.queryLogEnabled(spark)
          )
        ),
        terminal = Some(false)
      )
    }
    if (active)
      try RefreshProfileCatalog.ensureTables(spark)
      catch { case NonFatal(error) => RefreshPerfBridge.logProfileFailure(refreshId, viewName, error) }
    val rocksdbTelemetry = if (active) Some(OpenIvmRocksDBTelemetry.start()) else None
    val executionSpan = OpenIvmExecutionSpan.start(
      spark,
      viewName,
      mode match {
        case Mode.Create  => "create"
        case Mode.Refresh => "refresh"
      }
    )
    val profile = new RefreshProfile(
      spark,
      refreshId,
      viewName,
      mode,
      active,
      evidence,
      rocksdbTelemetry,
      System.currentTimeMillis(),
      System.nanoTime(),
      executionSpan
    )
    profile.activateTraceContext()
    current.set(profile)
    profile
  }

  /** Inactive instance for code paths that never opt into profiling. */
  val NoOp: RefreshProfile =
    new RefreshProfile(
      null,
      "",
      "",
      Mode.Refresh,
      active = false,
      evidence = false,
      rocksdbTelemetry = None,
      0L,
      0L,
      OpenIvmExecutionSpan.NoOp
    )
}

/** Side-channel for `RefreshProfile` to emit its own failure diagnostics
  * via the existing perf log without circular package dependencies.
  */
private[commands] object RefreshPerfBridge extends org.apache.spark.internal.Logging {
  def logProfileFailure(refreshId: String, view: String, t: Throwable): Unit =
    logWarning(
      s"[openivm-perf] refresh_id='$refreshId' view='$view' phase='profile_flush_failed' " +
        s"error='${t.getClass.getSimpleName}: ${Option(t.getMessage).getOrElse("")}'"
    )
}
