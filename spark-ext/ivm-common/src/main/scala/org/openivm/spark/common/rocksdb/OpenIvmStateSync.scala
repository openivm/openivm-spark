package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{
  FeatureGate,
  MvMetadata,
  RefreshProfileCatalog,
  OpenIvmStatePaths,
  StatementSnapshots,
  RefreshSqlLogAsyncFlusher,
  RocksDbMvCatalogBackend
}
import org.openivm.spark.telemetry.{BoundedTelemetryRuntime, OpenIvmExecutionSpan}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.slf4j.LoggerFactory

import java.io.{File, FileNotFoundException}
import java.nio.file.Files
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{
  CompletableFuture,
  ConcurrentHashMap,
  ConcurrentLinkedQueue,
  Executors,
  ScheduledFuture,
  ScheduledThreadPoolExecutor,
  TimeUnit
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.ReentrantLock
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/**
 * Mirrors the local RocksDB state tree (`<statePath>/_openivm`) to and from a
 * Hadoop-FS URI (OneLake `abfss://…` on Microsoft Fabric) so OpenIVM's IVM state
 * survives an ephemeral / recycled cloud Spark session.
 *
 * Gated entirely by [[FeatureGate.StateSyncUriKey]]: when the key is unset (every
 * local / HDFS deployment) all methods are no-ops and the on-disk behaviour is
 * unchanged. When set:
 *
 *   - [[maybeRestore]] runs once per Spark application, before any RocksDB opens,
 *     and restores an empty tree or checks a nonempty tree against the committed
 *     stores without overwriting newer local changes.
 *   - [[backupNow]] synchronously publishes a complete immutable generation.
 *     Concurrent requests share a pass only if they arrived before its request
 *     barrier. Failed or interrupted uploads never overwrite earlier snapshots.
 *   - [[backupAsync]] coalesces background requests through the same serialized
 *     generation publisher. Legacy flat-layout snapshots remain readable.
 */
private[rocksdb] final case class StateSyncPhaseStart(
    operation: String,
    workClass: String,
    startNanos: Long,
    startUtc: String
)

object OpenIvmStateSync {
  private val log = LoggerFactory.getLogger(getClass)

  private[rocksdb] final case class BackupStateSnapshot(running: Boolean, requested: Boolean)

  private final case class BackupRequest(
      requestId: String,
      parent: OpenIvmExecutionSpan.StateSyncParentContext,
      span: Option[OpenIvmExecutionSpan],
      requestedAtNanos: Long,
      requestedAtUtc: String,
      mode: String,
      captureTelemetry: Boolean,
      receiptWriter: Option[OpenIvmExecutionSpan.StateSyncReceiptWriter],
      // False for a publication no command waits for: it may use the application's writer lease, never take one.
      acquiresWriter: Boolean = true
  )

  private final case class AsyncRequest(request: BackupRequest, afterPublish: () => Unit)
  private final case class AsyncOwner(key: String, spark: SparkSession, uri: String) {
    def appId: String = spark.sparkContext.applicationId
  }
  private final case class SynchronousRequest(request: BackupRequest, completion: CompletableFuture[Unit])
  private final class GuardedBinding(val root: String, val store: GuardedSnapshotDecisions.ArchiveStore) {
    val backup                                              = new BackupState
    val restore                                             = new AtomicReference[CompletableFuture[Unit]]()
    var latest: Option[GuardedSnapshotDecisions.Generation] = None
  }

  private val guardedBindings = new java.util.WeakHashMap[SparkContext, GuardedBinding]()

  private[rocksdb] final case class StateSyncRequestReceipt(
      requestId: String,
      requestedMutationGeneration: Long,
      capturedMutationGeneration: Option[Long],
      publicationGeneration: Option[String],
      published: Boolean,
      reused: Boolean,
      coverageProven: Boolean,
      acknowledged: Boolean,
      outcome: String,
      archiveSha256: Option[String] = None,
      archiveBytes: Option[Long] = None
  )

  private final case class SnapshotPublication(
      generation: String,
      capturedMutationGeneration: Option[Long],
      archiveSha256: String,
      archiveBytes: Long,
      trusted: Boolean,
      objectDestination: Option[String]
  )

  private final case class SynchronousCandidateRequest(
      requestId: String,
      request: BackupRequest,
      requestedMutationGeneration: Long,
      coverageEligible: Boolean,
      completion: CompletableFuture[CandidateCompletion],
      receiptRecorded: CompletableFuture[Unit]
  ) {
    // Accessed only under synchronousMonitor; delivery happens on the requesting thread.
    var admission    = Option.empty[CandidateAdmission]
    var evidence     = Vector.empty[OpenIvmExecutionSpan.StateSyncRequestEvidence]
    var publications = Vector.empty[OpenIvmExecutionSpan.StateSyncPublicationEvidence]
  }

  private final case class CandidateAdmission(publicationId: String, atNanos: Long, coalesced: Boolean)

  private final case class CandidateCompletion(receipt: StateSyncRequestReceipt, failure: Option[Throwable] = None)

  private final case class PublishedCoverage(
      publicationId: String,
      generation: String,
      sinkTopology: Long,
      capturedMutationGeneration: Long,
      archiveSha256: String,
      archiveBytes: Long,
      objectDestination: Option[String]
  )

  private final case class CandidatePassResult(
      publication: Option[SnapshotPublication],
      noState: Boolean
  )

  private final class LegacyDrop(val localRoot: String)

  private val phaseObserver = new ThreadLocal[(String, Long, Long, Long, Boolean) => Unit]()

  private[openivm] def withPhaseObserver[A](observer: (String, Long, Long, Long, Boolean) => Unit)(body: => A): A = {
    val previous = phaseObserver.get()
    phaseObserver.set(observer)
    try body
    finally if (previous == null) phaseObserver.remove() else phaseObserver.set(previous)
  }

  private def reportPhase(name: String, epoch: Long, start: Long, end: Long, succeeded: Boolean): Unit =
    Option(phaseObserver.get()).foreach { observer =>
      try observer(name, epoch, start, end, succeeded)
      catch { case NonFatal(error) => log.warn(s"openivm state-sync: optional phase observation failed: $error") }
    }

  private def observePhase[A](name: String)(body: => A): A =
    if (phaseObserver.get() == null) body
    else {
      val epoch     = System.currentTimeMillis()
      val start     = System.nanoTime()
      var succeeded = false
      try {
        val value = body
        succeeded = true
        value
      } finally reportPhase(name, epoch, start, System.nanoTime(), succeeded)
    }

  private final class BackupState(val passLock: ReentrantLock = new ReentrantLock(true)) {
    var committedCut               = Option.empty[CommittedCut]
    val receipts                   = new OpenIvmSnapshotObjects.Receipts
    val requested                  = new AtomicBoolean(false)
    val running                    = new AtomicBoolean(false)
    val pendingDrop                = new AtomicReference[Object]()
    val dropCleanups               = ConcurrentHashMap.newKeySet[() => Unit]()
    private val requests           = new ConcurrentLinkedQueue[AsyncRequest]()
    private val retryMonitor       = new Object
    private val retained           = new java.util.ArrayDeque[AsyncRequest]()
    private var retryWakeups       = 0L
    @volatile private var drainEnd = Option.empty[Long]
    @volatile var stopped          = false
    // The last pass was refused by the writer lease; retrying in a loop cannot win it back.
    @volatile var writerRefused     = false
    @volatile var owner             = Option.empty[AsyncOwner]
    private val synchronousMonitor  = new Object
    private val synchronousRequests = scala.collection.mutable.ArrayBuffer.empty[SynchronousRequest]
    private val candidateRequests   = scala.collection.mutable.ArrayBuffer.empty[SynchronousCandidateRequest]
    private var synchronousRunning  = false
    private var candidateRunning    = false
    private var submittedRequests   = 0L
    private var publishedCoverage   = Option.empty[PublishedCoverage]

    def synchronousRequestCount: Long = synchronousMonitor.synchronized(submittedRequests)

    def candidateIdle: Boolean = synchronousMonitor.synchronized(candidateRequests.isEmpty && !candidateRunning)

    def invalidatePublishedCoverage(): Unit = synchronousMonitor.synchronized { publishedCoverage = None }

    def submitCandidate(request: SynchronousCandidateRequest): Unit = synchronousMonitor.synchronized {
      submittedRequests += 1L
      if (!request.coverageEligible) publishedCoverage = None
      candidateRequests += request
      synchronousMonitor.notifyAll()
    }

    def backupSynchronous(request: BackupRequest)(pass: Seq[BackupRequest] => Unit): Unit = {
      val completion = new CompletableFuture[Unit]()
      val submitted  = SynchronousRequest(request, completion)
      synchronousMonitor.synchronized {
        submittedRequests += 1L
        synchronousRequests += submitted
      }
      try {
        while (!completion.isDone) {
          val batch = synchronousMonitor.synchronized {
            if (completion.isDone) Vector.empty[SynchronousRequest]
            else if (!synchronousRunning) {
              synchronousRunning = true
              val captured = synchronousRequests.toVector
              synchronousRequests.clear()
              captured
            } else {
              synchronousMonitor.wait()
              Vector.empty[SynchronousRequest]
            }
          }
          if (batch.nonEmpty) {
            var failure: Throwable = null
            try pass(batch.map(_.request))
            catch { case error: Throwable => failure = error }
            finally
              synchronousMonitor.synchronized {
                batch.foreach { waiting =>
                  if (failure == null) waiting.completion.complete(())
                  else waiting.completion.completeExceptionally(failure)
                }
                synchronousRunning = false
                synchronousMonitor.notifyAll()
              }
          }
        }
        try completion.get()
        catch { case error: java.util.concurrent.ExecutionException => throw error.getCause }
      } catch {
        case interrupted: InterruptedException =>
          synchronousMonitor.synchronized {
            synchronousRequests -= submitted
          }
          Thread.currentThread().interrupt()
          throw interrupted
      }
    }

    def awaitCandidate(
        request: SynchronousCandidateRequest,
        uri: String,
        root: java.nio.file.Path,
        pass: BackupPassTrace => CandidatePassResult,
        recordReceipt: StateSyncRequestReceipt => Unit
    ): Unit = {
      def finish(
          req: SynchronousCandidateRequest,
          result: CandidateCompletion,
          trace: Option[BackupPassTrace] = None,
          coveredBy: Option[PublishedCoverage] = None
      ): Unit = if (!req.completion.isDone) {
        observeCandidate(req, result.receipt, result.failure, trace, coveredBy)
        req.completion.complete(result)
        try recordReceipt(result.receipt)
        finally req.receiptRecorded.complete(())
      }

      def deliver(): Unit = if (request.request.captureTelemetry) {
        val (evidence, publications) = synchronousMonitor.synchronized((request.evidence, request.publications))
        emitBackupEvidenceBestEffort {
          val backup = request.request
          backup.span.filter(_.stateSyncEvidenceEnabled) match {
            case Some(span) => span.recordStateSyncEvidence(evidence, publications)
            case None =>
              if (publications.isEmpty) OpenIvmExecutionSpan.emitRunStateSyncRequests(evidence, backup.receiptWriter)
              else {
                publications.foreach { publication =>
                  OpenIvmExecutionSpan.emitRunStateSyncPublication(
                    evidence.filter(_.publicationId == publication.publicationId),
                    publication,
                    backup.receiptWriter
                  )
                }
                val ids = publications.iterator.map(_.publicationId).toSet
                OpenIvmExecutionSpan.emitRunStateSyncRequests(
                  evidence.filterNot(item => ids.contains(item.publicationId)),
                  backup.receiptWriter
                )
              }
          }
        }
      }

      var completed: CandidateCompletion = null
      try {
        while (!request.completion.isDone) {
          val destination = destinationLock(uri)
          observePhase("state_sync_destination_wait")(destination.lockInterruptibly())
          var unclaimedPublication = Option.empty[() => Unit]
          try {
            var batch = Vector.empty[SynchronousCandidateRequest]
            // Fence the cached ACK against worker registration, without holding the fence during capture/I/O.
            val passSinkTopology = BoundedTelemetryRuntime.withSinkTopology { topology =>
              OpenIvmStateBarrier.observeRuntimeTelemetrySinks(root)
              synchronousMonitor.synchronized {
                candidateRequests --= candidateRequests.filter(_.completion.isDone)
                if (!request.completion.isDone && !candidateRunning) {
                  if (!sharedStateSyncUris.containsKey(uri) && !OpenIvmStateBarrier.hasUntrackedSink(root)) {
                    publishedCoverage = publishedCoverage.filter { coverage =>
                      coverage.sinkTopology == topology && coverage.objectDestination.forall { destination =>
                        listingCurrent(destination, collectionTime()) &&
                        confirmedGeneration(root, uri).exists(c => c.trusted && c.generation == coverage.generation)
                      }
                    }
                    publishedCoverage.foreach { coverage =>
                      val reusable = candidateRequests
                        .filter(req =>
                          req.coverageEligible && req.requestedMutationGeneration <= coverage.capturedMutationGeneration
                        )
                        .toVector
                      candidateRequests --= reusable
                      reusable.foreach { req =>
                        finish(
                          req,
                          CandidateCompletion(
                            StateSyncRequestReceipt(
                              req.requestId,
                              req.requestedMutationGeneration,
                              Some(coverage.capturedMutationGeneration),
                              Some(coverage.generation),
                              published = false,
                              reused = true,
                              coverageProven = true,
                              acknowledged = true,
                              outcome = "reused_committed_coverage",
                              archiveSha256 = Some(coverage.archiveSha256),
                              archiveBytes = Some(coverage.archiveBytes)
                            )
                          ),
                          coveredBy = Some(coverage)
                        )
                      }
                    }
                  } else publishedCoverage = None
                  if (!request.completion.isDone && candidateRequests.nonEmpty) {
                    candidateRunning = true
                    batch = candidateRequests.toVector
                    candidateRequests.clear()
                  }
                }
              }
              topology
            }

            if (batch.nonEmpty) {
              val trace     = new BackupPassTrace(batch.map(_.request), "synchronous", UUID.randomUUID().toString)
              val admission = CandidateAdmission(trace.publicationId, System.nanoTime(), batch.size > 1)
              synchronousMonitor.synchronized { batch.foreach(_.admission = Some(admission)) }
              var result: CandidatePassResult = null
              var failure: Throwable          = null
              try {
                result = observePhase("state_sync_publication")(pass(trace))
                val hook = afterCandidatePublicationHookForTesting
                if (result.publication.nonEmpty && hook != null) {
                  try hook()
                  catch {
                    case _: InterruptedException => Thread.currentThread().interrupt()
                  }
                }
              } catch { case error: Throwable => failure = error }
              val stableSinkTopology = BoundedTelemetryRuntime.withSinkTopology { topology =>
                OpenIvmStateBarrier.observeRuntimeTelemetrySinks(root)
                topology == passSinkTopology && !OpenIvmStateBarrier.hasUntrackedSink(root)
              }
              synchronousMonitor.synchronized {
                try {
                  if (trace.enabled) {
                    val publication = trace.publicationEvidence(
                      if (failure != null) spanStatus(failure)
                      else if (result.noState) "no_local_state"
                      else if (result.publication.isEmpty) "failed"
                      else "success",
                      System.nanoTime(),
                      Some(batch.map(_.requestedMutationGeneration).max)
                    )
                    val traced = batch.filter(req => req.request.captureTelemetry && !req.completion.isDone)
                    val leader = traced
                      .find(_.request.span.exists(_.stateSyncPublicationSinkConfigured))
                      .orElse(traced.find(_.request.receiptWriter.nonEmpty))
                      .orElse(traced.headOption)
                    leader match {
                      case Some(req) => req.publications :+= publication
                      case None =>
                        val writer = batch.iterator.flatMap(_.request.receiptWriter).take(1).toList.headOption
                        unclaimedPublication =
                          Some(() => OpenIvmExecutionSpan.emitRunStateSyncPublication(Seq.empty, publication, writer))
                    }
                  }
                  if (failure != null) {
                    publishedCoverage = None
                    batch.foreach { req =>
                      finish(
                        req,
                        CandidateCompletion(
                          StateSyncRequestReceipt(
                            req.requestId,
                            req.requestedMutationGeneration,
                            trace.capturedMutationGeneration,
                            trace.committedGeneration,
                            published = trace.wasPublished,
                            reused = false,
                            coverageProven = false,
                            acknowledged = false,
                            outcome = "publication_failed"
                          ),
                          Some(failure)
                        ),
                        trace = Some(trace)
                      )
                    }
                  } else if (result.noState) {
                    publishedCoverage = None
                    batch.foreach { req =>
                      finish(
                        req,
                        CandidateCompletion(
                          StateSyncRequestReceipt(
                            req.requestId,
                            req.requestedMutationGeneration,
                            None,
                            None,
                            published = false,
                            reused = false,
                            coverageProven = false,
                            acknowledged = true,
                            outcome = "no_local_state"
                          )
                        ),
                        trace = Some(trace)
                      )
                    }
                  } else if (result.publication.isEmpty) {
                    publishedCoverage = None
                    val error = new java.io.IOException(
                      "openivm state-sync: synchronous pass produced no committed publication"
                    )
                    batch.foreach { req =>
                      finish(
                        req,
                        CandidateCompletion(
                          StateSyncRequestReceipt(
                            req.requestId,
                            req.requestedMutationGeneration,
                            None,
                            None,
                            published = false,
                            reused = false,
                            coverageProven = false,
                            acknowledged = false,
                            outcome = "publication_missing"
                          ),
                          Some(error)
                        ),
                        trace = Some(trace)
                      )
                    }
                  } else {
                    val publication = result.publication.get
                    val captured    = publication.capturedMutationGeneration
                    val shared      = sharedStateSyncUris.containsKey(uri)
                    val eligible = !shared && stableSinkTopology &&
                      batch.forall(_.coverageEligible) && captured.isDefined
                    publishedCoverage =
                      if (eligible)
                        Some(
                          PublishedCoverage(
                            trace.publicationId,
                            publication.generation,
                            passSinkTopology,
                            captured.get,
                            publication.archiveSha256,
                            publication.archiveBytes,
                            publication.objectDestination
                          )
                        )
                      else None
                    batch.foreach { req =>
                      val proof = !shared && stableSinkTopology && req.coverageEligible &&
                        captured.exists(_ >= req.requestedMutationGeneration)
                      if (shared || !stableSinkTopology || !req.coverageEligible || proof) {
                        finish(
                          req,
                          CandidateCompletion(
                            StateSyncRequestReceipt(
                              req.requestId,
                              req.requestedMutationGeneration,
                              captured,
                              Some(publication.generation),
                              published = true,
                              reused = false,
                              coverageProven = proof,
                              acknowledged = true,
                              outcome = if (proof) "published_covered_generation" else "published_fresh_fallback",
                              archiveSha256 = Some(publication.archiveSha256),
                              archiveBytes = Some(publication.archiveBytes)
                            )
                          ),
                          trace = Some(trace)
                        )
                      } else if (!req.completion.isDone) {
                        val receipt = StateSyncRequestReceipt(
                          req.requestId,
                          req.requestedMutationGeneration,
                          captured,
                          Some(publication.generation),
                          published = true,
                          reused = false,
                          coverageProven = false,
                          acknowledged = false,
                          outcome = "later_generation_requires_new_publication",
                          archiveSha256 = Some(publication.archiveSha256),
                          archiveBytes = Some(publication.archiveBytes)
                        )
                        observeCandidate(req, receipt, None, Some(trace), None)
                        recordReceipt(receipt)
                        req.admission = None
                        candidateRequests += req
                      }
                    }
                  }
                } finally {
                  candidateRunning = false
                  synchronousMonitor.notifyAll()
                }
              }
            }
          } finally destination.unlock()
          unclaimedPublication.foreach(emit => emitBackupEvidenceBestEffort(emit()))
        }
        try completed = request.completion.get()
        catch { case error: java.util.concurrent.ExecutionException => throw error.getCause }
      } catch {
        case interrupted: InterruptedException =>
          val cancelled = synchronousMonitor.synchronized {
            candidateRequests -= request
            if (!request.completion.completeExceptionally(interrupted)) false
            else {
              val receipt = StateSyncRequestReceipt(
                request.requestId,
                request.requestedMutationGeneration,
                None,
                None,
                published = false,
                reused = false,
                coverageProven = false,
                acknowledged = false,
                outcome = "waiter_cancelled"
              )
              observeCandidate(request, receipt, Some(interrupted), None, None)
              recordReceipt(receipt)
              true
            }
          }
          Thread.currentThread().interrupt()
          if (cancelled || request.completion.isCompletedExceptionally) {
            deliver()
            throw interrupted
          }
          completed = request.completion.join()
      }
      request.receiptRecorded.join()
      deliver()
      completed.failure.foreach(error => throw error)
    }

    def capture(request: BackupRequest, afterPublish: () => Unit): Unit =
      requests.add(AsyncRequest(request, afterPublish))

    /** Requests of a failed pass come first, then newer requests in arrival order. */
    def drainRequests(): Seq[AsyncRequest] = retryMonitor.synchronized {
      val drained = scala.collection.mutable.ArrayBuffer.empty[AsyncRequest]
      drained ++= retained.asScala
      retained.clear()
      var request = requests.poll()
      while (request != null) {
        drained += request
        request = requests.poll()
      }
      drained.toSeq
    }

    /** Keep a failed pass's requests: any later successful pass captures their committed state. */
    def retain(failed: Seq[AsyncRequest]): Unit = retryMonitor.synchronized {
      failed.reverseIterator.foreach(retained.addFirst)
    }

    def pendingRequestCount: Int = retryMonitor.synchronized(retained.size) + requests.size

    def publicationPending: Boolean = running.get() || requested.get() || pendingRequestCount > 0

    def draining: Boolean = drainEnd.exists(_ - System.nanoTime() > 0L)

    def beginDrain(deadlineNanos: Long): Unit = retryMonitor.synchronized {
      drainEnd = Some(deadlineNanos)
      wakeRetry()
    }

    def endDrain(): Unit = drainEnd = None

    def stop(): Unit = retryMonitor.synchronized {
      stopped = true
      owner = None
      wakeRetry()
      if (passLock.tryLock())
        try discardCommittedCut()
        finally passLock.unlock()
    }

    def discardCommittedCut(): Unit = {
      val previous = committedCut
      committedCut = None
      previous.flatMap(_.directory).foreach(deleteStagedTree)
    }

    def retryGeneration: Long = retryMonitor.synchronized(retryWakeups)

    /** Back off before a retry; a drain or stop since `generation` was read ends the wait early. */
    def awaitRetry(delayMs: Long, generation: Long): Unit = retryMonitor.synchronized {
      val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs)
      var left     = deadline - System.nanoTime()
      while (left > 0L && generation == retryWakeups && !stopped) {
        TimeUnit.NANOSECONDS.timedWait(retryMonitor, left)
        left = deadline - System.nanoTime()
      }
    }

    private def wakeRetry(): Unit = {
      retryWakeups += 1L
      retryMonitor.notifyAll()
    }
  }

  private val MaxPrunedPerPublish            = 25
  private val MaxRestoreManifestReselections = 3

  private val restoreStates  = new ConcurrentHashMap[String, CompletableFuture[Unit]]()
  private val refreshOnRetry = ConcurrentHashMap.newKeySet[String]()
  private val dirtyRestores  = ConcurrentHashMap.newKeySet[String]()
  private val backupStates   = new ConcurrentHashMap[String, BackupState]()
  private val legacyDrops    = new ConcurrentHashMap[BackupState, LegacyDrop]()
  @volatile private var backupPassHookForTesting: (String, SparkSession, String) => Unit       = null
  @volatile private var stateSyncKeyHookForTesting: (SparkSession, String) => String           = null
  @volatile private var stateSyncUriHookForTesting: SparkSession => Option[String]             = null
  @volatile private[rocksdb] var beforeRestoreValidationForTesting: java.nio.file.Path => Unit = null
  @volatile private var beforeLocalFileCopyHookForTesting: File => Unit                        = null
  @volatile private var beforeCaptureHookForTesting: () => Unit                                = null
  @volatile private var afterCandidatePublicationHookForTesting: () => Unit                    = null
  @volatile private var copyLocalFileHookForTesting: (FileSystem, File, Path) => Unit          = null
  @volatile private var beforeSnapshotCommitHookForTesting: () => Unit                         = null
  @volatile private var afterSnapshotCommitHookForTesting: () => Unit                          = null
  @volatile private var beforeWriterAcquireHookForTesting: () => Unit                          = null

  private final class BackupPassTrace(
      val requests: Seq[BackupRequest],
      mode: String,
      val publicationId: String
  ) {
    val enabled: Boolean       = requests.exists(_.captureTelemetry)
    private val startedAtNanos = if (enabled) System.nanoTime() else 0L
    private val startedAtUtc   = if (enabled) Instant.now().toString else ""
    private val phases         = scala.collection.mutable.ArrayBuffer.empty[OpenIvmExecutionSpan.StateSyncPhaseEvidence]
    private var admittedAtNanos    = Option.empty[Long]
    private var captured           = false
    private var published          = false
    private var capturedGeneration = Option.empty[Long]

    def wasCaptured: Boolean                     = captured
    def wasPublished: Boolean                    = published
    def capturedMutationGeneration: Option[Long] = capturedGeneration
    def committedGeneration: Option[String]      = if (published) snapshotGeneration else None
    def admittedAt: Option[Long]                 = admittedAtNanos
    private var snapshotGeneration               = Option.empty[String]
    private var capturedDatabaseCount            = Option.empty[Long]
    private var capturedFileCount                = Option.empty[Long]
    private var capturedBytes                    = Option.empty[Long]
    private var archiveBytes                     = Option.empty[Long]
    private var uploadedBytes                    = Option.empty[Long]
    private var objectReadBackBytes              = Option.empty[Long]
    private var objectStatusCalls                = Option.empty[Long]
    private var objectIoNanos                    = Option.empty[Long]
    private var snapshotVersion                  = Option.empty[Long]
    private var uploadedObjects                  = Option.empty[Long]
    private var reusedBytes                      = Option.empty[Long]
    private var reusedObjects                    = Option.empty[Long]
    private var prunedPaths                      = Option.empty[Long]
    private var deletedObjects                   = Option.empty[Long]
    private var objectCensus                     = Option.empty[ObjectCensus]

    def markAdmitted(atNanos: Long): Unit = if (enabled) admittedAtNanos = Some(atNanos)

    def setSnapshotGeneration(generation: String): Unit = snapshotGeneration = Some(generation)

    def beginPhase(operation: String, workClass: String): StateSyncPhaseStart =
      if (enabled || phaseObserver.get() != null)
        StateSyncPhaseStart(operation, workClass, System.nanoTime(), Instant.now().toString)
      else StateSyncPhaseStart(operation, workClass, 0L, "")

    def endPhase(
        started: StateSyncPhaseStart,
        status: String,
        counts: Map[String, Long] = Map.empty,
        error: Option[Throwable] = None
    ): Unit = {
      if (!enabled && phaseObserver.get() == null) return
      val endedAt = System.nanoTime()
      if (phaseObserver.get() != null && started.startNanos != 0L)
        reportPhase(
          started.operation,
          Instant.parse(started.startUtc).toEpochMilli,
          started.startNanos,
          endedAt,
          status == "success"
        )
      if (enabled)
        phases += OpenIvmExecutionSpan.StateSyncPhaseEvidence(
          started.operation,
          status,
          started.workClass,
          started.startNanos,
          elapsedNanos(started.startNanos, endedAt),
          started.startUtc,
          counts,
          error.map(_.getClass.getSimpleName.take(128))
        )
    }

    def measure[A](operation: String, workClass: String)(body: => A): A = {
      if (!enabled && phaseObserver.get() == null) return body
      val started = beginPhase(operation, workClass)
      try {
        val result = body
        endPhase(started, "success")
        result
      } catch {
        case error: Throwable =>
          endPhase(started, spanStatus(error), error = Some(error))
          throw error
      }
    }

    def markCaptured(databaseCount: Int, generation: Option[Long]): Unit = {
      captured = true
      capturedGeneration = generation
      if (enabled) capturedDatabaseCount = Some(databaseCount.toLong)
    }

    def markCapturedInventory(fileCount: Int, bytes: Option[Long]): Unit = if (enabled) {
      capturedFileCount = Some(fileCount.toLong)
      capturedBytes = bytes
    }

    def markArchive(bytes: Long, objects: Option[OpenIvmSnapshotObjects.Writer]): Unit = if (enabled) {
      archiveBytes = Some(bytes)
      objectReadBackBytes = objects.map(_.readBackBytes)
      objectStatusCalls = objects.map(_.objectStatusCalls)
      objectIoNanos = objects.map(_.objectIoNanos)
      snapshotVersion = Some(if (objects.isDefined) 3L else 2L)
      uploadedObjects = objects.map(_.uploadedObjects)
      reusedObjects = objects.map(_.reusedObjects)
      reusedBytes = objects.map(_.reusedBytes)
    }

    def markUploaded(bytes: Long): Unit = if (enabled) uploadedBytes = Some(bytes)

    def markPublished(): Unit = published = true

    def markPruned(pruned: PruneResult): Unit = if (enabled) {
      prunedPaths = Some(pruned.deletedPaths)
      deletedObjects = Some(pruned.deletedObjects)
      objectCensus = pruned.census
    }

    def finish(status: String, endNanos: Long, error: Option[Throwable]): Unit = {
      if (!enabled) return
      val admittedAt      = admittedAtNanos.getOrElse(endNanos)
      val trackedRequests = requests.filter(_.captureTelemetry)
      val requestEvidence = trackedRequests.map { request =>
        val queueStatus = if (admittedAtNanos.nonEmpty) "success" else spanStatus(error.orNull)
        OpenIvmExecutionSpan.StateSyncRequestEvidence(
          requestId = request.requestId,
          parentRequestId = request.parent.requestId,
          parentOperationId = request.parent.operationId,
          publicationId = publicationId,
          effectiveMode = request.mode,
          scope = if (request.parent.modelUniqueId.nonEmpty) "model" else "run",
          queueWaitNs = elapsedNanos(request.requestedAtNanos, admittedAt),
          status = queueStatus,
          requested = true,
          captured = wasCaptured,
          published = wasPublished,
          snapshotGenerationId = committedGeneration,
          acknowledgedSnapshotGenerationId =
            if (request.mode == "synchronous" && status == "success" && wasPublished) committedGeneration else None,
          requestStartMonotonicNs = request.requestedAtNanos,
          requestStartUtc = request.requestedAtUtc,
          capturedMutationGeneration = capturedMutationGeneration,
          publishedMutationGeneration = if (wasPublished) capturedMutationGeneration else None,
          coalesced = requests.size > 1
        )
      }
      emitEvidence(trackedRequests, requestEvidence, publicationEvidence(status, endNanos, None))
    }

    def publicationEvidence(
        status: String,
        endNanos: Long,
        requestedMutationGeneration: Option[Long]
    ): OpenIvmExecutionSpan.StateSyncPublicationEvidence = {
      val trackedRequests = requests.filter(_.captureTelemetry)
      val counts = Map(
        "requested_requests"     -> Some(requests.size.toLong),
        "captured_requests"      -> Some(if (wasCaptured) requests.size.toLong else 0L),
        "published_requests"     -> Some(if (wasPublished) requests.size.toLong else 0L),
        "captured_databases"     -> capturedDatabaseCount,
        "captured_files"         -> capturedFileCount,
        "captured_bytes"         -> capturedBytes,
        "object_read_back_bytes" -> objectReadBackBytes,
        "object_status_calls"    -> objectStatusCalls,
        "object_io_nanos"        -> objectIoNanos,
        "snapshot_version"       -> snapshotVersion,
        "v2_max_bytes"           -> Some(OpenIvmSnapshotArchive.v2MaxBytes),
        "v2_max_files"           -> Some(OpenIvmSnapshotArchive.v2MaxEntries.toLong),
        "uploaded_objects"       -> uploadedObjects,
        "reused_objects"         -> reusedObjects,
        "reused_bytes"           -> reusedBytes,
        "archive_bytes"          -> archiveBytes,
        "uploaded_bytes"         -> uploadedBytes,
        "pruned_paths"           -> prunedPaths,
        "deleted_objects"        -> deletedObjects
      ) ++ objectCensus.toSeq.flatMap(censusCounts(_).map { case (key, value) => key -> Some(value) })
      OpenIvmExecutionSpan.StateSyncPublicationEvidence(
        publicationId = publicationId,
        effectiveMode = mode,
        status = status,
        startMonotonicNs = startedAtNanos,
        durationNs = elapsedNanos(startedAtNanos, endNanos),
        startUtc = startedAtUtc,
        phases = phases.toVector,
        counts = counts,
        requestedRequests = requests.size,
        capturedRequests = if (wasCaptured) requests.size else 0,
        publishedRequests = if (wasPublished) requests.size else 0,
        captured = wasCaptured,
        published = wasPublished,
        snapshotGenerationId = committedGeneration,
        requestIds = trackedRequests.map(_.requestId).take(OpenIvmExecutionSpan.MaxStateSyncRequests),
        parentRequestIds =
          trackedRequests.flatMap(_.parent.requestId).distinct.take(OpenIvmExecutionSpan.MaxStateSyncRequests),
        droppedRequestIds = math.max(0, trackedRequests.size - OpenIvmExecutionSpan.MaxStateSyncRequests).toLong,
        droppedParentRequestIds = math
          .max(
            0,
            trackedRequests.flatMap(_.parent.requestId).distinct.size - OpenIvmExecutionSpan.MaxStateSyncRequests
          )
          .toLong,
        // A pass's requested generation is the highest requested generation in its admitted batch.
        requestedMutationGeneration = requestedMutationGeneration,
        capturedMutationGeneration = capturedMutationGeneration,
        publishedMutationGeneration = if (wasPublished) capturedMutationGeneration else None
      )
    }

    private def emitEvidence(
        trackedRequests: Seq[BackupRequest],
        requestEvidence: Seq[OpenIvmExecutionSpan.StateSyncRequestEvidence],
        publication: OpenIvmExecutionSpan.StateSyncPublicationEvidence
    ): Unit = {
      val parented = trackedRequests.zip(requestEvidence).flatMap { case (request, evidence) =>
        request.span.filter(_.stateSyncEvidenceEnabled).map(_ -> evidence)
      }
      val parentedRequests     = parented.map(_._2.requestId).toSet
      val unparented           = requestEvidence.filterNot(request => parentedRequests.contains(request.requestId))
      val unparentedRequestIds = unparented.iterator.map(_.requestId).toSet
      val unparentedReceiptWriter = trackedRequests
        .filter(request => unparentedRequestIds.contains(request.requestId))
        .iterator
        .flatMap(_.receiptWriter)
        .take(1)
        .toList
        .headOption
      val sinkBackedLeader    = parented.find(_._1.stateSyncPublicationSinkConfigured).map(_._1)
      val publishToRunReceipt = parented.nonEmpty && sinkBackedLeader.isEmpty && unparentedReceiptWriter.nonEmpty
      val leader = sinkBackedLeader
        .orElse(if (publishToRunReceipt) None else parented.headOption.map(_._1))
      if (parented.isEmpty)
        OpenIvmExecutionSpan.emitRunStateSyncPublication(
          requestEvidence,
          publication,
          trackedRequests.iterator.flatMap(_.receiptWriter).take(1).toList.headOption
        )
      else {
        parented.groupBy(_._1).foreach { case (parent, values) =>
          parent.recordStateSyncEvidence(
            values.map(_._2),
            if (leader.contains(parent)) Seq(publication) else Seq.empty
          )
        }
        if (publishToRunReceipt)
          OpenIvmExecutionSpan.emitRunStateSyncPublication(requestEvidence, publication, unparentedReceiptWriter)
        else if (unparented.nonEmpty)
          OpenIvmExecutionSpan.emitRunStateSyncRequests(unparented, unparentedReceiptWriter)
      }
    }
  }

  private def emitBackupEvidenceBestEffort(body: => Unit): Unit = {
    // A cancelled waiter or a post-commit interruption still gets a receipt.
    val interrupted = Thread.interrupted()
    try body
    catch {
      case _: InterruptedException => Thread.currentThread().interrupt()
      case NonFatal(error)         => log.warn(s"openivm state-sync: optional telemetry emission failed: $error")
    } finally if (interrupted) Thread.currentThread().interrupt()
  }

  private def observeCandidate(
      candidate: SynchronousCandidateRequest,
      receipt: StateSyncRequestReceipt,
      failure: Option[Throwable],
      trace: Option[BackupPassTrace],
      coveredBy: Option[PublishedCoverage]
  ): Unit = {
    val request = candidate.request
    if (!request.captureTelemetry) return
    val admission = candidate.admission
    val now       = System.nanoTime()
    candidate.evidence :+= OpenIvmExecutionSpan.StateSyncRequestEvidence(
      requestId = request.requestId,
      parentRequestId = request.parent.requestId,
      parentOperationId = request.parent.operationId,
      publicationId = admission.map(_.publicationId).orElse(coveredBy.map(_.publicationId)).getOrElse(""),
      effectiveMode = request.mode,
      scope = if (request.parent.modelUniqueId.nonEmpty) "model" else "run",
      queueWaitNs = elapsedNanos(
        request.requestedAtNanos,
        trace.flatMap(_.admittedAt).orElse(admission.map(_.atNanos)).getOrElse(now)
      ),
      status = failure.fold("success")(spanStatus),
      requested = true,
      captured = trace.exists(_.wasCaptured),
      published = receipt.published,
      snapshotGenerationId = receipt.publicationGeneration,
      acknowledgedSnapshotGenerationId = receipt.publicationGeneration.filter(_ => receipt.acknowledged),
      requestStartMonotonicNs = request.requestedAtNanos,
      requestStartUtc = request.requestedAtUtc,
      requestedMutationGeneration = Some(receipt.requestedMutationGeneration),
      capturedMutationGeneration = trace.flatMap(_.capturedMutationGeneration),
      publishedMutationGeneration = coveredBy
        .map(_.capturedMutationGeneration)
        .orElse(trace.filter(_.wasPublished).flatMap(_.capturedMutationGeneration)),
      reused = receipt.reused,
      coalesced = admission.exists(_.coalesced),
      coverageProven = receipt.coverageProven,
      outcome = Some(receipt.outcome)
    )
  }

  private def elapsedNanos(startNanos: Long, endNanos: Long): Long = {
    val elapsed = endNanos - startNanos
    require(elapsed >= 0L, "state-sync duration must be non-negative")
    elapsed
  }

  private def spanStatus(error: Throwable): String =
    if (error == null) "failed"
    else if (error.isInstanceOf[InterruptedException] || error.isInstanceOf[java.io.InterruptedIOException]) "cancelled"
    else "failed"

  private def newBackupRequest(spark: SparkSession, mode: String, acquiresWriter: Boolean = true): BackupRequest = {
    val span             = OpenIvmExecutionSpan.captureCurrent()
    val captureTelemetry = OpenIvmExecutionSpan.stateSyncCaptureEnabled(spark, span)
    val emptyParent = OpenIvmExecutionSpan.StateSyncParentContext(
      None,
      None,
      None,
      None,
      None,
      None,
      None
    )
    val parent =
      if (!captureTelemetry) emptyParent
      else
        try OpenIvmExecutionSpan.captureStateSyncParent(spark, span)
        catch {
          case NonFatal(error) =>
            log.warn(s"openivm state-sync: optional telemetry context capture failed: $error")
            emptyParent
        }
    BackupRequest(
      requestId = if (captureTelemetry) UUID.randomUUID().toString else "",
      parent = parent,
      span = span,
      requestedAtNanos = if (captureTelemetry) System.nanoTime() else 0L,
      requestedAtUtc = if (captureTelemetry) Instant.now().toString else "",
      mode = mode,
      captureTelemetry = captureTelemetry,
      receiptWriter = if (captureTelemetry) OpenIvmExecutionSpan.captureStateSyncReceiptWriter(spark, span) else None,
      acquiresWriter = acquiresWriter
    )
  }

  private val destinationLocks = new ConcurrentHashMap[String, ReentrantLock]()
  private def destinationLock(uri: String): ReentrantLock =
    destinationLocks.computeIfAbsent(uri, _ => new ReentrantLock(true))
  private val stateSyncRootsByUri = new ConcurrentHashMap[String, ConcurrentHashMap[String, java.lang.Boolean]]()
  private val sharedStateSyncUris = new ConcurrentHashMap[String, java.lang.Boolean]()
  @volatile private var stateSyncRequestReceiptHookForTesting: StateSyncRequestReceipt => Unit = null
  private val backupExecutor = Executors.newCachedThreadPool { r =>
    val t = new Thread(r, "openivm-state-sync")
    t.setDaemon(true)
    t
  }

  private def localRoot(spark: SparkSession): File =
    OpenIvmStateBarrier.root(spark).toFile

  private def hasLocalStateFiles(root: File): Boolean = {
    if (!root.exists()) return false
    val paths = Files.walk(root.toPath)
    try {
      val iterator = paths.iterator()
      var found    = false
      while (iterator.hasNext && !found) {
        found = Files.isRegularFile(iterator.next())
      }
      found
    } finally paths.close()
  }

  private def canonicalLocalRoot(spark: SparkSession): String =
    try localRoot(spark).getCanonicalFile.getAbsolutePath
    catch {
      case NonFatal(_) => localRoot(spark).getAbsolutePath
    }

  private def stateSyncKey(spark: SparkSession, uri: String): String =
    s"${canonicalLocalRoot(spark)}|$uri"

  private def effectiveStateSyncKey(spark: SparkSession, uri: String): String = {
    val hook = stateSyncKeyHookForTesting
    if (hook == null) stateSyncKey(spark, uri) else hook(spark, uri)
  }

  private def configuredStateSyncUri(spark: SparkSession): Option[String] = {
    val hook = stateSyncUriHookForTesting
    if (hook == null) FeatureGate.stateSyncUri(spark) else hook(spark)
  }

  private def stateSyncUri(spark: SparkSession): Option[String] =
    configuredStateSyncUri(spark).map(qualifyStateSyncUri(spark, _))

  private def qualifyStateSyncUri(spark: SparkSession, value: String): String = {
    val path = new Path(value)
    if (backupPassHookForTesting != null) path.toString
    else {
      val fs        = path.getFileSystem(spark.sessionState.newHadoopConf())
      val qualified = fs.makeQualified(path).toUri.normalize()
      // File.toURI appends a trailing slash only after the directory exists. Build the
      // identity from the canonical path so mkdirs cannot split locks or cached coverage.
      if ("file".equalsIgnoreCase(qualified.getScheme))
        new Path("file", null, new File(qualified).getCanonicalPath).toString
      else new Path(qualified).toString
    }
  }

  private[openivm] final case class PublicationBinding(
      context: SparkContext,
      localRoot: String,
      destination: Option[String],
      guarded: Boolean
  )

  private[openivm] def publicationBinding(spark: SparkSession): PublicationBinding =
    guardedBinding(spark) match {
      case Some(binding) =>
        PublicationBinding(spark.sparkContext, binding.root, Some(binding.store.canonicalRoot), guarded = true)
      case None =>
        PublicationBinding(spark.sparkContext, canonicalLocalRoot(spark), stateSyncUri(spark), guarded = false)
    }

  private def verifyPublicationBinding(
      actual: PublicationBinding,
      expected: PublicationBinding
  ): Unit =
    if (expected != actual)
      throw new java.io.IOException("state-sync publication binding changed; refusing publication")

  private[rocksdb] def guardedUri(spark: SparkSession): Option[String] =
    SparkSessionAccess.contextConfOption(spark, FeatureGate.GuardedStateSyncUriKey)

  private[openivm] def guardedSqlEnabled(spark: SparkSession): Boolean = guardedUri(spark).isDefined

  private def checkGuardedSettings(spark: SparkSession): Unit = {
    if (FeatureGate.stateSyncIncrementalEnabled(spark))
      throw new java.io.IOException(
        "guarded SQL state sync requires V2 archives and does not support incremental snapshots"
      )
    if (
      spark.sparkContext.isStopped || configuredStateSyncUri(spark).nonEmpty ||
      spark.conf.getOption(FeatureGate.StateSyncUriKey).exists(_.trim.nonEmpty) ||
      FeatureGate.stateSyncAsyncEnabled(spark) || FeatureGate.gcEnabled(spark)
    )
      throw new java.io.IOException(
        "guarded SQL state sync requires an active Spark application, no legacy URI, synchronous state sync, and legacy GC disabled"
      )
  }

  private[rocksdb] def attachGuarded(
      spark: SparkSession,
      store: GuardedSnapshotDecisions.ArchiveStore
  ): Unit = {
    checkGuardedSettings(spark)
    if (!guardedUri(spark).contains(store.canonicalRoot))
      throw new java.io.IOException("guarded SQL checkpoint root does not match the startup configuration")
    val binding = new GuardedBinding(canonicalLocalRoot(spark), store)
    guardedBindings.synchronized {
      if (guardedBindings.containsKey(spark.sparkContext))
        throw new java.io.IOException("guarded SQL checkpoint transport is already attached")
      guardedBindings.put(spark.sparkContext, binding)
    }
  }

  private def guardedBinding(spark: SparkSession): Option[GuardedBinding] = guardedUri(spark).map { uri =>
    checkGuardedSettings(spark)
    val binding = guardedBindings
      .synchronized(Option(guardedBindings.get(spark.sparkContext)))
      .getOrElse(throw new java.io.IOException("guarded SQL checkpoint transport was not attached at startup"))
    if (binding.store.canonicalRoot != uri || binding.root != canonicalLocalRoot(spark))
      throw new java.io.IOException("guarded SQL checkpoint binding changed")
    binding
  }

  /** Concurrent callers share one restore attempt. A failed attempt is cleared before its callers
    * fail, so the next call retries; a successful one serves the rest of the application. */
  private def restoreGuardedOnce(spark: SparkSession, binding: GuardedBinding): Unit = {
    val attempt = new CompletableFuture[Unit]()
    var prior   = binding.restore.get()
    while (prior == null && !binding.restore.compareAndSet(null, attempt)) prior = binding.restore.get()
    if (prior != null) {
      try prior.get()
      catch { case error: java.util.concurrent.ExecutionException => throw error.getCause }
    } else {
      try {
        binding.latest = restoreGuarded(spark, binding.store)
        attempt.complete(())
      } catch {
        case error: Throwable =>
          binding.restore.compareAndSet(attempt, null)
          attempt.completeExceptionally(error)
          throw error
      }
    }
  }

  private def recordStateSyncReceipt(receipt: StateSyncRequestReceipt): Unit = {
    log.info(
      s"openivm state-sync: sync_request request_id=${receipt.requestId} " +
        s"requested_generation=${receipt.requestedMutationGeneration} " +
        s"captured_generation=${receipt.capturedMutationGeneration.getOrElse("none")} " +
        s"publication_generation=${receipt.publicationGeneration.getOrElse("none")} " +
        s"published=${receipt.published} reused=${receipt.reused} " +
        s"archive_sha256=${receipt.archiveSha256.getOrElse("none")} " +
        s"archive_bytes=${receipt.archiveBytes.getOrElse(0L)} " +
        s"coverage_proven=${receipt.coverageProven} acknowledged=${receipt.acknowledged} " +
        s"outcome=${receipt.outcome}"
    )
    val hook = stateSyncRequestReceiptHookForTesting
    if (hook != null)
      try hook(receipt)
      catch { case NonFatal(error) => log.warn(s"openivm state-sync: receipt hook failed: $error") }
  }

  private def registerRootForUri(uri: String, localRoot: String): Boolean = {
    val roots = stateSyncRootsByUri.computeIfAbsent(uri, _ => new ConcurrentHashMap[String, java.lang.Boolean]())
    roots.putIfAbsent(localRoot, java.lang.Boolean.TRUE)
    if (roots.size() > 1 && sharedStateSyncUris.putIfAbsent(uri, java.lang.Boolean.TRUE) == null) {
      val states = backupStates.entrySet().iterator()
      while (states.hasNext) {
        val entry = states.next()
        if (entry.getKey.endsWith(s"|$uri")) entry.getValue.invalidatePublishedCoverage()
      }
    }
    sharedStateSyncUris.containsKey(uri)
  }

  /** One application's writer lease on one state-sync root, for one local state root. */
  private final class WriterBinding(val applicationId: String, val lease: StateSyncWriterLease) {
    @volatile var renewal: ScheduledFuture[_] = null
  }

  // Keyed by application, qualified state-sync URI and local state root.
  private val writerBindings = new ConcurrentHashMap[String, WriterBinding]()
  // The same bindings keyed by the configured URI, so a held lease is confirmed without resolving the URI.
  private val writerBindingAliases = new ConcurrentHashMap[String, WriterBinding]()
  // The generation each local state root last restored from or published to each qualified state-sync URI.
  private final case class Lineage(generation: Option[String], incremental: Boolean)
  private val destinationLineage = new ConcurrentHashMap[String, Lineage]()
  // The local roots, by URI, whose lineage is an upload restore adopted without a commit, as an interrupted first
  // publication: no other commit may follow it.
  private val adoptedUploads                                   = ConcurrentHashMap.newKeySet[String]()
  @volatile private var writerLeaseClockForTesting: () => Long = null
  private val WriterMarker                                     = "writer"

  private lazy val writerLeaseRenewal = {
    val executor = new ScheduledThreadPoolExecutor(
      1,
      new java.util.concurrent.ThreadFactory {
        override def newThread(r: Runnable): Thread = {
          val thread = new Thread(r, "openivm-state-sync-writer-lease")
          thread.setDaemon(true)
          thread
        }
      }
    )
    executor.setRemoveOnCancelPolicy(true)
    executor
  }

  private def lineageKey(root: java.nio.file.Path, uri: String): String = s"$root|$uri"

  /** The newest generation `root` restored from or published to `uri`; None while unknown. */
  private def lineage(root: java.nio.file.Path, uri: String): Option[Option[String]] =
    Option(destinationLineage.get(lineageKey(root, uri))).map(_.generation)

  /** Whether `root` restored from `uri` an upload that was never committed, as an interrupted first publication. */
  private def adoptedUpload(root: java.nio.file.Path, uri: String): Boolean =
    adoptedUploads.contains(lineageKey(root, uri))

  /** New retained layouts must never become visible to a reader that only understands V2. */
  private[common] def incrementalSnapshotCommitted(spark: SparkSession): Boolean =
    stateSyncUri(spark).exists(uri => incrementalSnapshotCommitted(spark, uri))

  private def incrementalSnapshotCommitted(spark: SparkSession, uri: String): Boolean =
    Option(destinationLineage.get(lineageKey(OpenIvmStateBarrier.root(spark), uri))).exists(_.incremental)

  /** What shows a later capture that a store did not change: with the store open, its RocksDB identity, sequence
    * number and transaction manifests (`logical`); with it closed, its files as they are on disk (`closed`).
    */
  private final case class StoreState(logical: Option[String], closed: Option[String])

  /** A store of a confirmed generation: the RocksDB identity of the instance captured, and its state since. */
  private final case class StoreRecord(
      identity: Option[String],
      state: Option[StoreState],
      metadata: Option[Option[MvMetadata]] = None
  )

  private final case class CommittedCut(
      generation: String,
      mutationGeneration: Long,
      stores: Map[String, StoreRecord],
      directory: Option[File]
  )

  /** A V3 generation this application committed or restored for one local root and destination: its inventory, and
    * its stores. It names the objects the next publication may reuse, the files of stores unchanged since, and the
    * table files a changed store still has. Once collection finds one of its objects missing or damaged it is no longer
    * `trusted`: the next publication captures every store and checks each object of it that it keeps.
    */
  private final case class Confirmed(
      applicationId: String,
      generation: String,
      inventory: OpenIvmIncrementalSnapshot.Inventory,
      stores: Map[String, StoreRecord],
      tables: Map[String, String] = Map.empty,
      trusted: Boolean = true
  )

  private val confirmedGenerations = new ConcurrentHashMap[String, Confirmed]()
  private val TableFileName        = """[0-9]+\.sst""".r

  /** The confirmed generation `root` descends from at `uri`, if this application committed or restored it. */
  private def confirmedGeneration(root: java.nio.file.Path, uri: String): Option[Confirmed] =
    Option(confirmedGenerations.get(lineageKey(root, uri))).filter(c =>
      lineage(root, uri).flatten.contains(c.generation)
    )

  // Another process can change a store without this JVM seeing it.
  private def storeReuseEnabled(spark: SparkSession): Boolean =
    FeatureGate.stateSyncConfirmedReuseEnabled(spark) && !OpenIvmRocksDBConf.fromSpark(spark).multiProcess

  /** The store among `stores` that the file `name` belongs to, if any. */
  private def ownerOf(name: String, stores: collection.Set[String]): Option[String] = {
    val parts = name.split("/")
    parts.indices.iterator
      .filter(index => parts(index) == "rocksdb" && index < parts.length - 1)
      .map(index => parts.take(index + 1).mkString("/"))
      .find(stores.contains)
  }

  /** The identity RocksDB recorded when it created the store at `db`, if it has one. */
  private def storeIdentity(db: java.nio.file.Path): Option[String] = {
    val file = db.resolve("IDENTITY")
    if (!Files.isRegularFile(file, java.nio.file.LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 256) None
    else Some(new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim).filter(_.nonEmpty)
  }

  /** The on-disk identity of a file: its file key, modification time and size. A checkpoint links a live table file,
    * so the copy has the live file's identity; a replaced or rewritten file has another. None without a file key.
    */
  private def fileSignature(file: java.nio.file.Path): Option[String] =
    try {
      val attrs = Files.readAttributes(
        file,
        classOf[java.nio.file.attribute.BasicFileAttributes],
        java.nio.file.LinkOption.NOFOLLOW_LINKS
      )
      Option(attrs.fileKey())
        .filter(_ => attrs.isRegularFile)
        .map(key => s"$key:${attrs.lastModifiedTime().to(TimeUnit.NANOSECONDS)}:${attrs.size()}")
    } catch { case _: java.io.IOException => None }

  /** Whether `name` is a table file of one of `stores`. */
  private def tableOf(name: String, stores: collection.Set[String]): Boolean =
    ownerOf(name, stores).exists(owner => TableFileName.pattern.matcher(name.substring(owner.length + 1)).matches())

  private def closedStoreState(db: java.nio.file.Path): Option[String] =
    directorySignature(db, name => !isTransientRocksDbFile(name) && name != "openivm-jvm.lock", withTimes = true)

  private def logicalStoreState(
      db: java.nio.file.Path,
      manifests: java.nio.file.Path,
      sequence: Long,
      families: Set[String]
  ): Option[String] =
    for {
      identity    <- storeIdentity(db)
      incarnation <- fileSignature(db.resolve("IDENTITY"))
      listing     <- directorySignature(manifests, _.startsWith("MANIFEST-"), withTimes = true)
    } yield s"$identity:$incarnation:$sequence:${families.toSeq.sorted.mkString(",")}:$listing"

  /** Whether the store at `db` is unchanged since the capture that recorded `state`. A write advances an open
    * store's sequence number, a column family added or dropped changes its families, and opening or writing a closed
    * one rewrites its files, so each shows any change. A flush or compaction alone keeps the same rows, and so the
    * same captured files. Anything uncertain counts as a change.
    */
  private def storeUnchanged(db: java.nio.file.Path, state: StoreState): Boolean =
    OpenIvmRocksDBRegistry.openState(db.toString) match {
      case Some((sequence, families)) =>
        state.logical.exists(expected =>
          logicalStoreState(db, db.resolve("openivm-manifests"), sequence, families).contains(expected)
        )
      case None => state.closed.exists(expected => closedStoreState(db).contains(expected))
    }

  /** The state just after capture, read while the capture barrier still holds. The IDENTITY file signature also
    * distinguishes a copied store when neither incarnation has transaction manifests.
    */
  private def capturedState(db: java.nio.file.Path, outcome: OpenIvmCheckpointReuse.Capture): StoreState =
    StoreState(
      outcome.sequence.flatMap(logicalStoreState(db, db.resolve("openivm-manifests"), _, outcome.families)),
      if (OpenIvmRocksDBRegistry.openState(db.toString).isEmpty) closedStoreState(db) else None
    )

  /** A summary of the regular files below `dir` whose names `include` selects: their paths and sizes and, with
    * `withTimes`, their modification times and file identities. Equal summaries mean no selected file was added,
    * removed, replaced or resized, or with `withTimes` touched. None when the directory cannot be summarized safely.
    */
  private def directorySignature(
      dir: java.nio.file.Path,
      include: String => Boolean,
      withTimes: Boolean
  ): Option[String] =
    if (!Files.exists(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS)) Some("absent")
    else if (!Files.isDirectory(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS)) None
    else
      try {
        val lines  = scala.collection.mutable.ArrayBuffer.empty[String]
        val stream = Files.walk(dir)
        var safe   = true
        try
          stream.iterator().asScala.foreach { path =>
            val attrs = Files.readAttributes(
              path,
              classOf[java.nio.file.attribute.BasicFileAttributes],
              java.nio.file.LinkOption.NOFOLLOW_LINKS
            )
            if (attrs.isRegularFile) {
              if (include(path.getFileName.toString)) {
                val relative = dir.relativize(path).iterator().asScala.mkString("/")
                if (withTimes && attrs.fileKey() == null) safe = false
                lines += (
                  if (!withTimes) s"$relative\t${attrs.size()}"
                  else
                    s"$relative\t${attrs.size()}\t${attrs.lastModifiedTime().to(TimeUnit.NANOSECONDS)}\t${attrs.fileKey()}"
                )
              }
            } else if (!attrs.isDirectory) safe = false
          }
        finally stream.close()
        if (safe) Some(OpenIvmSnapshotObjects.sha256(lines.sorted.mkString("\n").getBytes(StandardCharsets.UTF_8)))
        else None
      } catch {
        case _: java.io.IOException | _: java.io.UncheckedIOException => None
      }

  // A test that replaces the whole publication has no real destination to fence.
  private def writerLeaseApplies(spark: SparkSession): Boolean =
    backupPassHookForTesting == null && !guardedSqlEnabled(spark) && FeatureGate.stateSyncWriterLeaseEnabled(spark)

  private def writerAlias(spark: SparkSession, configured: String, root: java.nio.file.Path): String =
    s"${spark.sparkContext.applicationId}|$configured|$root"

  /** Fails fast, before a command changes anything, while another application holds the root's writer lease or after
    * another application published a generation this one did not restore. It takes no lease: the command's first
    * change or publication does, so a command that changes nothing never holds one. Restore stays lock-free.
    */
  private[openivm] def checkWriter(spark: SparkSession): Unit =
    if (writerLeaseApplies(spark)) configuredStateSyncUri(spark).foreach { configured =>
      maybeRestore(spark)
      val root  = OpenIvmStateBarrier.root(spark)
      val known = writerBindingAliases.get(writerAlias(spark, configured, root))
      if (known == null || !known.lease.usable) {
        val uri   = qualifyStateSyncUri(spark, configured)
        val lease = writerBindingFor(spark, uri, root).lease
        lease.synchronized {
          // A lost driver's lease is waited for; another thread of this application may take it meanwhile.
          if (!lease.held) lease.requireAvailable(FeatureGate.stateSyncWriterLeaseWaitMs(spark))
          if (!lease.held) {
            val namespace = new Path(uri)
            val fs        = namespace.getFileSystem(spark.sessionState.newHadoopConf())
            val committed = committedGenerations(fs, namespace)
            try
              requireWriterLineage(
                fs,
                namespace,
                uri,
                lease,
                lineage(root, uri),
                committed,
                writing = false,
                adoptedUpload(root, uri)
              )
            catch {
              case refused: StateSyncWriterException if refused.errorClass == StateSyncWriterException.StaleState =>
                invalidateRestoreAfterStaleRetry(spark)
                throw refused
            }
          }
        }
      }
    }

  /** Takes or confirms the application's writer lease before a change made outside a barrier mutation. */
  private[openivm] def requireWriter(spark: SparkSession): Unit =
    if (writerLeaseApplies(spark) && configuredStateSyncUri(spark).nonEmpty) {
      maybeRestore(spark)
      requireWriter(spark, OpenIvmStateBarrier.root(spark))
    }

  /** Takes or confirms the writer lease of the local state root `root`, after its restore. */
  private[rocksdb] def requireWriter(spark: SparkSession, root: java.nio.file.Path): Unit =
    if (writerLeaseApplies(spark)) configuredStateSyncUri(spark).foreach { configured =>
      val alias = writerAlias(spark, configured, root)
      val known = writerBindingAliases.get(alias)
      if (known == null || !known.lease.usable)
        writerBindingAliases.put(alias, writerBinding(spark, qualifyStateSyncUri(spark, configured), root))
    }

  private def writerLeaseFor(spark: SparkSession, uri: String, acquire: Boolean = true): Option[StateSyncWriterLease] =
    if (!writerLeaseApplies(spark)) None
    else Some(writerBinding(spark, uri, OpenIvmStateBarrier.root(spark), publishing = true, acquire).lease)

  /** Whether the application holds the newest writer lease record of its root at `uri`, read without acting on a newer
    * one, so another application's lease leaves this one as it is; or whether it publishes there without a lease.
    */
  private def holdsWriterLease(spark: SparkSession, uri: String): Boolean =
    !writerLeaseApplies(spark) ||
      Option(writerBindings.get(s"${spark.sparkContext.applicationId}|$uri|${OpenIvmStateBarrier.root(spark)}"))
        .map(_.lease)
        .exists(lease =>
          lease.held && lease.newestRecord().exists(record => record.held && record.tenure == lease.tenure)
        )

  private def writerBindingFor(spark: SparkSession, uri: String, root: java.nio.file.Path): WriterBinding = {
    val applicationId = spark.sparkContext.applicationId
    writerBindings.computeIfAbsent(
      s"$applicationId|$uri|$root",
      _ => new WriterBinding(applicationId, newWriterLease(spark, uri, root))
    )
  }

  /** A publication first confirms its record: one that another application took over is refused, while one whose
    * own records were replaced, for example by restoring an older copy of the root, is taken again unless `acquire` is
    * false, which refuses it too.
    */
  private def writerBinding(
      spark: SparkSession,
      uri: String,
      root: java.nio.file.Path,
      publishing: Boolean = false,
      acquire: Boolean = true
  ): WriterBinding = {
    val binding = writerBindingFor(spark, uri, root)
    val lease   = binding.lease
    lease.synchronized {
      if (publishing) {
        lease.confirm()
        lease.takenOver("Its state was not published.").foreach(refused => throw refused)
      } else if (!lease.usable && !lease.held) {
        // A command, unlike a publication, waits for a lost driver's lease; another thread may take it meanwhile.
        lease.requireAvailable(FeatureGate.stateSyncWriterLeaseWaitMs(spark))
      }
      if (!lease.usable) {
        if (lease.held) lease.renew()
        else if (!acquire)
          throw StateSyncWriterException.leaseLost(
            lease.root,
            lease.tenure,
            "it was released or lost before a publication that takes no lease",
            None,
            "Its state was not published."
          )
        else {
          val namespace = new Path(uri)
          val fs        = namespace.getFileSystem(spark.sessionState.newHadoopConf())
          lease.requireAvailable()
          val committed = committedGenerations(fs, namespace)
          try
            requireWriterLineage(
              fs,
              namespace,
              uri,
              lease,
              lineage(root, uri),
              committed,
              writing = false,
              adoptedUpload(root, uri)
            )
          catch {
            case refused: StateSyncWriterException if refused.errorClass == StateSyncWriterException.StaleState =>
              invalidateRestoreAfterStaleRetry(spark)
              throw refused
          }
          val acquireHook = beforeWriterAcquireHookForTesting
          if (acquireHook != null) acquireHook()
          lease.acquire(committed.sorted.lastOption)
          // The holder whose lease this one replaced may have renewed it and committed since that check: a generation
          // committed before this tenure began must never be taken for a late one.
          try
            requireWriterLineage(
              fs,
              namespace,
              uri,
              lease,
              lineage(root, uri),
              committedGenerations(fs, namespace),
              writing = false,
              adoptedUpload(root, uri)
            )
          catch {
            case failure: Throwable =>
              lease.release()
              failure match {
                case refused: StateSyncWriterException if refused.errorClass == StateSyncWriterException.StaleState =>
                  invalidateRestoreAfterStaleRetry(spark)
                case _ => ()
              }
              throw failure
          }
          OpenIvmRocksDBRegistry.installSessionEndHooks(spark)
          scheduleRenewal(binding)
        }
      }
    }
    markRestoreDirty(spark)
    binding
  }

  private def newWriterLease(spark: SparkSession, uri: String, root: java.nio.file.Path): StateSyncWriterLease = {
    val namespace = new Path(uri)
    val store =
      StateSyncWriterLease.storeFor(namespace.getFileSystem(spark.sessionState.newHadoopConf()), namespace, uri)
    val context = spark.sparkContext
    val owner = StateSyncWriterLease.owner(
      context.applicationId,
      context.appName,
      SparkSessionAccess.contextConfOption(spark, "spark.driver.host").getOrElse("unknown"),
      root.toString
    )
    val clock = () => {
      val hook = writerLeaseClockForTesting
      if (hook == null) System.currentTimeMillis() else hook()
    }
    new StateSyncWriterLease(uri, store, owner, FeatureGate.stateSyncWriterLeaseTtlMs(spark), clock)
  }

  private def scheduleRenewal(binding: WriterBinding): Unit = {
    Option(binding.renewal).foreach(_.cancel(false))
    val every = binding.lease.marginMs
    binding.renewal =
      writerLeaseRenewal.scheduleWithFixedDelay(() => renewWriterLease(binding), every, every, TimeUnit.MILLISECONDS)
  }

  private def renewWriterLease(binding: WriterBinding): Unit =
    try binding.lease.renew()
    catch {
      case _: StateSyncWriterException =>
        binding.lease.reportLoss()
        Option(binding.renewal).foreach(_.cancel(false))
      case NonFatal(error) =>
        log.warn(s"openivm state-sync: cannot renew the writer lease of ${binding.lease.root}; retrying: $error")
    }

  /** Releases the writer leases of one application, or of all when `applicationId` is empty, after their final
    * publications. A lease that cannot be released expires.
    */
  private[rocksdb] def releaseWriterLeases(applicationId: Option[String]): Unit = {
    confirmedGenerations.entrySet().asScala.foreach { entry =>
      if (applicationId.forall(_ == entry.getValue.applicationId))
        confirmedGenerations.remove(entry.getKey, entry.getValue)
    }
    writerBindings.entrySet().asScala.toVector.foreach { entry =>
      val binding = entry.getValue
      if (applicationId.forall(_ == binding.applicationId) && writerBindings.remove(entry.getKey, binding)) {
        Option(binding.renewal).foreach(_.cancel(false))
        binding.lease.release()
      }
    }
    writerBindingAliases.entrySet().asScala.toVector.foreach { entry =>
      if (applicationId.forall(_ == entry.getValue.applicationId))
        writerBindingAliases.remove(entry.getKey, entry.getValue)
    }
  }

  private def commitDirectory(namespaceRoot: Path): Path =
    new Path(new Path(namespaceRoot, ".openivm-state-sync"), "commits")

  private def committedGenerations(fs: FileSystem, namespaceRoot: Path): Vector[String] =
    try
      fs.listStatus(commitDirectory(namespaceRoot))
        .iterator
        .filter(status => status.isFile && status.getPath.getName.endsWith(".commit"))
        .map(_.getPath.getName.stripSuffix(".commit"))
        .toVector
    catch { case _: FileNotFoundException => Vector.empty }

  private val GenerationName = """[0-9]{19}-[0-9a-f-]{36}""".r

  /** The generations whose publication began: one creates its snapshot directory before anything else. */
  private def startedGenerations(fs: FileSystem, controlRoot: Path): Vector[String] =
    try
      fs.listStatus(new Path(controlRoot, "snapshots"))
        .iterator
        .map(_.getPath.getName)
        .filter(name => GenerationName.pattern.matcher(name).matches())
        .toVector
    catch { case _: FileNotFoundException => Vector.empty }

  /** Refuses to write from state older than the root's newest generation. While writing, a newer generation is
    * tolerated only when an earlier tenure committed it after losing the lease: it sorts below every generation
    * this tenure publishes. After restore adopted an upload that was never committed, every other commit is newer.
    */
  private def requireWriterLineage(
      fs: FileSystem,
      namespaceRoot: Path,
      uri: String,
      lease: StateSyncWriterLease,
      lineage: Option[Option[String]],
      committed: Vector[String],
      writing: Boolean,
      adopted: Boolean
  ): Unit = {
    val restored = lineage.flatten
    val newer    = committed.filter(name => restored.forall(name > _) || (adopted && !restored.contains(name))).sorted
    if (newer.nonEmpty) {
      // An upload restore adopted is provisional: any commit, even a late one, is newer.
      val late = writing && !adopted && lineage.isDefined &&
        newer.forall(generation => writerTenure(fs, namespaceRoot, generation).exists(_ < lease.tenure))
      if (!late) throw StateSyncWriterException.staleState(uri, newer.last, restored)
      log.warn(
        s"openivm state-sync: ignoring generation(s) ${newer.mkString(", ")} at $uri, committed after their writer " +
          s"lost the lease; this application holds token ${lease.tenure}"
      )
    }
  }

  private def writerTenure(fs: FileSystem, namespaceRoot: Path, generation: String): Option[Long] = {
    val snapshots = new Path(new Path(namespaceRoot, ".openivm-state-sync"), "snapshots")
    try {
      val input = fs.open(new Path(new Path(snapshots, generation), WriterMarker))
      try StateSyncWriterLease.markerTenure(input.readNBytes(StateSyncWriterLease.MaxRecordBytes))
      finally input.close()
    } catch { case _: FileNotFoundException => None }
  }

  private def writeWriterMarker(fs: FileSystem, snapshot: Path, lease: StateSyncWriterLease): Unit = {
    val output = fs.create(new Path(snapshot, WriterMarker), true)
    try output.write(StateSyncWriterLease.markerBytes(lease))
    finally output.close()
  }

  private def recordLineage(
      root: java.nio.file.Path,
      uri: String,
      generation: Option[String],
      incremental: Boolean = false
  ): Unit = {
    adoptedUploads.remove(lineageKey(root, uri))
    destinationLineage.put(lineageKey(root, uri), Lineage(generation, incremental))
    ()
  }

  // A test that replaces the whole publication may name a destination that cannot be resolved.
  private def recordRestoredLineage(
      spark: SparkSession,
      uri: String,
      generation: Option[String],
      incremental: Boolean = false
  ): Unit =
    if (backupPassHookForTesting == null)
      recordLineage(OpenIvmStateBarrier.root(spark), qualifyStateSyncUri(spark, uri), generation, incremental)

  /** Marks the lineage restore just recorded as an upload that was never committed. */
  private def adoptUpload(spark: SparkSession, uri: String): Unit =
    if (backupPassHookForTesting == null)
      adoptedUploads.add(lineageKey(OpenIvmStateBarrier.root(spark), qualifyStateSyncUri(spark, uri)))

  /** A state stopped at its application's end is replaced; the replacement keeps its pass lock, its pending DROP
    * and that DROP's cleanups.
    */
  private def backupStateFor(key: String): BackupState = {
    var state = backupStates.get(key)
    while (state == null || state.stopped) {
      val current = state
      val fresh   = if (current == null) new BackupState else new BackupState(current.passLock)
      val installed =
        if (current == null) backupStates.putIfAbsent(key, fresh) == null
        else backupStates.replace(key, current, fresh)
      if (installed && current != null) {
        Option(legacyDrops.remove(current)).foreach(legacyDrops.put(fresh, _))
        fresh.dropCleanups.addAll(current.dropCleanups)
      }
      state = if (installed) fresh else backupStates.get(key)
    }
    state
  }

  private def restoreStateKey(spark: SparkSession, uri: String): String =
    s"${spark.sparkContext.applicationId}|${effectiveStateSyncKey(spark, uri)}"

  private def invalidateRestoreAfterStaleRetry(spark: SparkSession): Unit =
    configuredStateSyncUri(spark).foreach { uri =>
      val key = restoreStateKey(spark, uri)
      if (!dirtyRestores.contains(key)) {
        val prior = restoreStates.get(key)
        if (
          prior != null && prior.isDone && !prior.isCompletedExceptionally &&
          restoreStates.remove(key, prior)
        ) refreshOnRetry.add(key)
      }
    }

  private def markRestoreDirty(spark: SparkSession): Unit =
    configuredStateSyncUri(spark).foreach(uri => dirtyRestores.add(restoreStateKey(spark, uri)))

  /** Replaces only a clean application's stale local restore. The old tree is retained until the newest committed
    * snapshot has been installed, so a failed download leaves the previous local state available for another retry.
    */
  private def restoreLatestForRetry(spark: SparkSession, uri: String): Unit = {
    val local     = localRoot(spark)
    val localPath = local.toPath
    val parent    = Files.createDirectories(localPath.getParent)
    val exists    = Files.exists(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS)
    if (exists && !Files.isDirectory(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS))
      throw new java.io.IOException(s"openivm state-sync: local state root is not a directory: $localPath")

    OpenIvmRocksDBRegistry.closeAllForSparkContext(spark.sparkContext.applicationId)
    OpenIvmRocksDBRegistry.installSessionEndHooks(spark)
    val backup =
      if (exists) {
        val path = Files.createTempFile(parent, ".openivm-state-retry-", ".tmp")
        Files.delete(path)
        Files.move(localPath, path, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
        Some(path)
      } else None

    var restored = false
    try {
      restoreNow(spark, uri)
      restored = true
    } catch {
      case error: Throwable =>
        if (Files.exists(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS)) deleteStagedTree(local)
        backup.foreach(path => Files.move(path, localPath, java.nio.file.StandardCopyOption.ATOMIC_MOVE))
        throw error
    } finally {
      if (restored) backup.foreach(path => deleteStagedTree(path.toFile))
    }
  }

  /** Download the remote state tree into the local `_openivm` dir on the first
    * call per Spark application. A failed restore fails the callers sharing it, and the next call retries it. */
  def maybeRestore(spark: SparkSession): Unit = {
    guardedBinding(spark) match {
      case Some(binding) =>
        restoreGuardedOnce(spark, binding)
        return
      case None => ()
    }
    val uri = configuredStateSyncUri(spark)
      .getOrElse(
        return
      )
    OpenIvmStateBarrier.register(spark)
    val key    = restoreStateKey(spark, uri)
    val waiter = new CompletableFuture[Unit]()
    val prior  = restoreStates.putIfAbsent(key, waiter)
    if (prior != null) {
      try prior.join()
      catch { case error: java.util.concurrent.CompletionException => throw error.getCause }
      return
    }
    val refresh = refreshOnRetry.remove(key)

    try {
      OpenIvmStateBarrier.withCapture(spark) {
        if (refresh) restoreLatestForRetry(spark, uri)
        else restoreNow(spark, uri)
        dirtyRestores.remove(key)
      }
      waiter.complete(())
    } catch {
      case error: Throwable =>
        if (refresh) refreshOnRetry.add(key)
        restoreStates.remove(key, waiter)
        waiter.completeExceptionally(error)
        throw error
    }
  }

  /** Coalesced, non-blocking incremental backup of the local `_openivm` tree to
    * the remote URI. If a backup is already queued this call is folded into that
    * in-flight work and forces one more pass afterwards. */
  def backupAsync(spark: SparkSession): Unit = backupAsync(spark, () => ())

  /** Resolve the destination before any destructive work. Record the deletion at catalog
    * removal under the state barrier, then publish outside the lifecycle locks.
    */
  private[openivm] def prepareDropBackup(spark: SparkSession): (() => Unit, () => Unit) = {
    val (record, publish) = prepareCascadeBackup(spark)
    (() => record(None), publish)
  }

  /** Attach cleanup only to the final root removal. A retry or another command's
    * snapshot can publish that removal even if the original backup fails.
    */
  private[openivm] def prepareCascadeBackup(spark: SparkSession): (Option[() => Unit] => Unit, () => Unit) =
    guardedBinding(spark) match {
      case Some(binding) =>
        (
          cleanup => {
            binding.backup.pendingDrop.set(new Object)
            cleanup.foreach(binding.backup.dropCleanups.add)
          },
          () => publishGuardedDrop(spark, binding)
        )
      case None =>
        configuredStateSyncUri(spark) match {
          case Some(configured) =>
            val uri     = qualifyStateSyncUri(spark, configured)
            val binding = PublicationBinding(spark.sparkContext, canonicalLocalRoot(spark), Some(uri), guarded = false)
            val state   = backupStateFor(effectiveStateSyncKey(spark, uri))
            (
              cleanup => {
                legacyDrops.put(state, new LegacyDrop(binding.localRoot))
                cleanup.foreach(state.dropCleanups.add)
              },
              () => publishLegacyDrop(spark, state, binding)
            )
          case None => (cleanup => cleanup.foreach(_()), () => ())
        }
    }

  private[openivm] def retryDropBackup(spark: SparkSession): () => Unit =
    guardedBinding(spark) match {
      case Some(binding) => () => publishGuardedDrop(spark, binding)
      case None          => () => retryLegacyDrop(spark)
    }

  private def publishGuardedDrop(spark: SparkSession, binding: GuardedBinding): Unit =
    if (binding.backup.pendingDrop.get() != null) backupNow(spark)

  private def retryLegacyDrop(spark: SparkSession): Unit =
    if (!legacyDrops.isEmpty)
      configuredStateSyncUri(spark).foreach { configured =>
        val root = canonicalLocalRoot(spark)
        // Only resolve the configured path if this local root has a DROP that could need retrying.
        if (legacyDrops.values().iterator().asScala.exists(_.localRoot == root)) {
          val uri      = qualifyStateSyncUri(spark, configured)
          val expected = PublicationBinding(spark.sparkContext, root, Some(uri), guarded = false)
          Option(backupStates.get(effectiveStateSyncKey(spark, uri))).foreach(publishLegacyDrop(spark, _, expected))
        }
      }

  private def pendingLegacyDrop(state: BackupState, root: String): Option[LegacyDrop] =
    Option(legacyDrops.get(state)).filter(_.localRoot == root)

  private def publishLegacyDrop(spark: SparkSession, state: BackupState, expected: PublicationBinding): Unit =
    if (pendingLegacyDrop(state, expected.localRoot).nonEmpty) {
      if (FeatureGate.stateSyncAsyncEnabled(spark)) backupAsync(spark, () => (), Some(expected))
      else backupNowImpl(spark, Some(expected))
    }

  /** Select the command's backup policy, then run cleanup only after publication succeeds. */
  def backupForCommand(spark: SparkSession, afterPublish: () => Unit = () => ()): Unit = {
    publishEvidenceAtSessionEnd(spark)
    if (FeatureGate.stateSyncAsyncEnabled(spark)) backupAsync(spark, afterPublish)
    else {
      evidenceTailActivity.put(evidenceTailKey(spark), System.nanoTime())
      backupNow(spark)
      scheduleEvidenceTail(spark)
      afterPublish()
    }
  }

  // When a synchronous command last published or ended on each local root of each application, which of those wait for
  // a scheduled publication of their refresh evidence, and the applications whose end began ("*" for the JVM's).
  private val evidenceTailActivity  = new ConcurrentHashMap[String, java.lang.Long]()
  private val evidenceTailScheduled = ConcurrentHashMap.newKeySet[String]()
  private val evidenceTailsEnded    = ConcurrentHashMap.newKeySet[String]()
  // Held by an idle publication of refresh evidence and by the session-end drain's, so neither runs during the other.
  private val evidenceTailLock = new ReentrantLock()
  private lazy val evidenceTailTimer = {
    val executor = new ScheduledThreadPoolExecutor(
      1,
      new java.util.concurrent.ThreadFactory {
        // Not the properties of the command that happened to start it, such as its request ID.
        override def newThread(r: Runnable): Thread = {
          val thread = new Thread(null, r, "openivm-state-sync-evidence-tail", 0L, false)
          thread.setDaemon(true)
          thread
        }
      }
    )
    executor.setRemoveOnCancelPolicy(true)
    executor
  }

  private def evidenceTailKey(spark: SparkSession): String =
    s"${canonicalLocalRoot(spark)}|${spark.sparkContext.applicationId}"

  /** A synchronous command whose request a committed generation covers publishes none of the refresh evidence it
    * recorded (#502), and without a later command only the application's end would (#595). So once the root goes
    * [[FeatureGate.StateSyncEvidenceTailDelayKey]] without a command, a publication captures that evidence, and a
    * driver stopped without its application's end loses at most its last few seconds of it.
    */
  private def scheduleEvidenceTail(spark: SparkSession): Unit = {
    val delayMs = FeatureGate.stateSyncEvidenceTailDelayMs(spark)
    val key     = evidenceTailKey(spark)
    evidenceTailActivity.put(key, System.nanoTime())
    if (delayMs >= 0L && OpenIvmStateBarrier.unpublishedEvidence(spark))
      scheduleEvidenceTail(key, spark, delayMs, delayMs)
  }

  private def scheduleEvidenceTail(key: String, spark: SparkSession, delayMs: Long, inMs: Long): Unit =
    if (evidenceTailScheduled.add(key)) {
      evidenceTailTimer.schedule((() => flushEvidenceTail(key, spark, delayMs)): Runnable, inMs, TimeUnit.MILLISECONDS)
      ()
    }

  private def flushEvidenceTail(key: String, spark: SparkSession, delayMs: Long): Unit = {
    evidenceTailScheduled.remove(key)
    // The session-end drain holds this while it publishes what is left, and this then has nothing to do.
    if (evidenceTailLock.tryLock())
      try {
        val ended = evidenceTailsEnded.contains("*") || evidenceTailsEnded.contains(spark.sparkContext.applicationId)
        if (!ended && !spark.sparkContext.isStopped && OpenIvmStateBarrier.unpublishedEvidence(spark)) {
          val last    = evidenceTailActivity.get(key)
          val quietMs = if (last == null) delayMs else TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - last.longValue)
          // A running command publishes the evidence or schedules this again when it ends, and a capture now would
          // wait for it, holding back every command admitted after the capture.
          def busy: Boolean =
            OpenIvmMetrics.RefreshInflight.get() > 0 || OpenIvmMetrics.CreateInflight.get() > 0 ||
              !OpenIvmStateBarrier.idle(spark)
          if (busy || quietMs < delayMs)
            scheduleEvidenceTail(key, spark, delayMs, if (quietMs < delayMs) delayMs - quietMs else delayMs max 100L)
          else
            stateSyncUri(spark).foreach { uri =>
              try
                if (!holdsWriterLease(spark, uri))
                  log.info(
                    s"openivm state-sync: the application does not hold the newest writer lease of $key, so the " +
                      "refresh evidence of its last commands waits for the next command or the application's end"
                  )
                else {
                  // The query log's rows for those commands go with their evidence when it writes them in time.
                  RefreshSqlLogAsyncFlusher.awaitQuiescence(delayMs max 100L)
                  if (busy) scheduleEvidenceTail(key, spark, delayMs, delayMs max 100L)
                  else {
                    // No durable change waits, so a covered request would otherwise answer without publishing.
                    backupStateFor(effectiveStateSyncKey(spark, uri)).invalidatePublishedCoverage()
                    backupNowImpl(spark, None, acquiresWriter = false)
                    log.info(s"openivm state-sync: published the refresh evidence of the last commands on $key")
                    // A publication that committed meanwhile covers this one, but perhaps not the newest evidence.
                    if (OpenIvmStateBarrier.unpublishedEvidence(spark))
                      scheduleEvidenceTail(key, spark, delayMs, delayMs max 100L)
                  }
                }
              catch {
                case NonFatal(error) =>
                  // Without the lease, or after a failure, the next command or the application's end publishes it.
                  log.warn(s"openivm state-sync: the refresh evidence on $key stays unpublished for now: $error")
              }
            }
        }
      } finally evidenceTailLock.unlock()
  }

  // The session that publishes each local root's unpublished refresh evidence at session end, by root.
  private final case class EvidenceTail(appId: String, spark: SparkSession)
  private val evidenceTails        = new ConcurrentHashMap[String, EvidenceTail]()
  private val lastPublicationNanos = new ConcurrentHashMap[String, java.lang.Long]()
  // How long this driver took to download, verify and extract each local root's published archive.
  private val lastRestoreNanos  = new ConcurrentHashMap[String, java.lang.Long]()
  private val QueryLogQuiesceMs = 30000L

  // A command whose other writes change nothing publishes none of its own (#502), so the refresh evidence it records
  // waits for a later publication: another command's, the one a root without commands schedules, or the session end's.
  private def publishEvidenceAtSessionEnd(spark: SparkSession): Unit =
    if (
      stateSyncUri(spark).nonEmpty && (FeatureGate.queryLogEnabled(spark) || FeatureGate.profileRefreshEnabled(spark))
    ) {
      evidenceTails.put(canonicalLocalRoot(spark), EvidenceTail(spark.sparkContext.applicationId, spark))
      OpenIvmRocksDBRegistry.installSessionEndHooks(spark)
    }

  /** Publishes, once, the refresh evidence that the commands of `appId`, or of every application, left to a later
    * publication that never came, with the query log's pending rows. The root's last publication, or else this
    * driver's restore of its archive, estimates how long that takes. A root whose estimate exceeds what the drain has
    * left, or that has none, keeps it unpublished, as a failure does. So does one whose query log does not write its
    * pending rows within what the drain has left beyond the estimate.
    */
  private def publishEvidenceTails(appId: Option[String], deadline: Long): Unit =
    evidenceTails.asScala.toVector.foreach { case (root, tail) =>
      if (appId.forall(_ == tail.appId) && evidenceTails.remove(root, tail))
        try
          if (OpenIvmStateBarrier.unpublishedEvidence(tail.spark)) {
            val estimate = Option(lastPublicationNanos.get(root))
              .map(nanos => "last publication" -> nanos)
              .orElse(Option(lastRestoreNanos.get(root)).map(nanos => "restore" -> nanos))
              .map { case (basis, nanos) => basis -> TimeUnit.NANOSECONDS.toMillis(nanos) }
            // The time the drain has left beyond the estimate, or why it leaves none.
            def slack(): Either[String, Long] = {
              val remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
              estimate match {
                case Some((_, ms)) if ms < remainingMs => Right(remainingMs - ms)
                case _ =>
                  Left(
                    estimate.fold("no publication or restore of it estimates a publication's duration") {
                      case (basis, ms) => s"its $basis took $ms ms"
                    } + s", and $remainingMs ms of ${FeatureGate.StateSyncDrainTimeoutKey} remain"
                  )
              }
            }
            val ready = slack().flatMap { slackMs =>
              val waitMs = math.min(slackMs, QueryLogQuiesceMs)
              if (RefreshSqlLogAsyncFlusher.awaitQuiescence(waitMs)) slack()
              else Left(s"the query log did not write its pending rows within $waitMs ms")
            }
            ready match {
              case Left(reason) =>
                log.warn(
                  s"openivm state-sync: the refresh evidence of the last commands on $root stays unpublished: $reason"
                )
              case Right(_) =>
                // No durable change waits, so a covered acknowledgment would otherwise answer without publishing.
                stateSyncUri(tail.spark).foreach { uri =>
                  backupStateFor(effectiveStateSyncKey(tail.spark, uri)).invalidatePublishedCoverage()
                }
                backupNow(tail.spark)
            }
          }
        catch {
          case NonFatal(error) =>
            log.warn(
              s"openivm state-sync: the refresh evidence of the last commands on $root stays unpublished: $error"
            )
        }
    }

  private def backupAsync(
      spark: SparkSession,
      afterPublish: () => Unit,
      expected: Option[PublicationBinding] = None
  ): Unit = {
    if (guardedSqlEnabled(spark))
      throw new java.io.IOException("guarded SQL checkpoint publication cannot be asynchronous")
    val selectedUri = stateSyncUri(spark)
    expected.foreach { required =>
      verifyPublicationBinding(
        PublicationBinding(spark.sparkContext, canonicalLocalRoot(spark), selectedUri, guarded = false),
        required
      )
    }
    val uri = selectedUri
      .getOrElse {
        afterPublish()
        return
      }
    val key = effectiveStateSyncKey(spark, uri)
    registerRootForUri(uri, canonicalLocalRoot(spark))
    OpenIvmRocksDBRegistry.installSessionEndHooks(spark)
    val state   = backupStateFor(key)
    val request = newBackupRequest(spark, "asynchronous")
    if (FeatureGate.stateSyncCheckpointEnabled(spark)) {
      val root = OpenIvmStateBarrier.root(spark)
      OpenIvmStateBarrier.observeTelemetrySinks(spark, root)
      if (!request.span.forall(_.stateSyncSinksDisjoint(root))) OpenIvmStateBarrier.markUntrackedSink(root)
    }
    state.owner = Some(AsyncOwner(key, spark, uri))
    state.capture(request, afterPublish)
    state.requested.set(true)
    scheduleBackupIfNeeded(state, spark, uri)
  }

  private def scheduleBackupIfNeeded(state: BackupState, spark: SparkSession, uri: String): Unit =
    if (state.running.compareAndSet(false, true)) {
      val key = effectiveStateSyncKey(spark, uri)
      backupExecutor.execute(() => runBackupLoop(key, state, spark, uri))
    }

  private def resumeParkedBackup(state: BackupState): Unit =
    state.owner.foreach { owner =>
      if (!state.stopped && state.pendingRequestCount > 0 && state.running.compareAndSet(false, true))
        backupExecutor.execute(() => runBackupLoop(owner.key, state, owner.spark, owner.uri))
    }

  private def retryBackoffMs(spark: SparkSession, failures: Int): Long = {
    val initial = math.max(1L, FeatureGate.stateSyncAsyncRetryBackoffMs(spark))
    val cap     = math.max(initial, FeatureGate.stateSyncAsyncRetryMaxBackoffMs(spark))
    val shift   = math.min(failures - 1, 30)
    if (initial > (cap >> shift)) cap else initial << shift
  }

  private def runBackupLoop(key: String, state: BackupState, spark: SparkSession, uri: String): Unit =
    try {
      var continue = true
      var failures = 0
      while (continue && !state.stopped) {
        // Read before the pass, so a drain that begins while it fails cuts the backoff short.
        val generation = state.retryGeneration
        state.requested.set(false)
        // Capture before the snapshot: a later request must not clean up files
        // until a pass that covers its committed state has succeeded.
        val requests = state.drainRequests()
        val started  = System.nanoTime()
        var failure  = Option.empty[Throwable]
        try runBackupPass(key, spark, uri, requests.map(_.request), "asynchronous")
        catch { case error: Throwable => failure = Some(error) }
        finally {
          val durationMs = (System.nanoTime() - started) / 1000000L
          requests.foreach(_.request.span.foreach(_.recordRocksDbBackup(durationMs)))
          log.info(
            s"openivm state-sync: async backup duration_ms=$durationMs succeeded=${failure.isEmpty} " +
              s"requests=${requests.size}"
          )
        }
        failure match {
          case None =>
            failures = 0
            state.writerRefused = false
            requests.foreach { request =>
              try request.afterPublish()
              catch { case NonFatal(e) => log.warn(s"openivm state-sync: post-backup cleanup failed: $e") }
            }
            continue = state.requested.get()
          case Some(refused: StateSyncWriterException) =>
            // Backing off cannot win the writer lease back; the next request or the session-end drain tries again.
            state.retain(requests)
            state.writerRefused = true
            log.error(
              s"openivm state-sync: ${state.pendingRequestCount} asynchronous publication request(s) stay " +
                s"unpublished: ${refused.getMessage}"
            )
            continue = false
          case Some(error) =>
            state.retain(requests)
            if (!NonFatal(error)) throw error
            failures += 1
            if (failures >= FeatureGate.stateSyncAsyncRetryMaxAttempts(spark) && !state.draining) {
              log.error(
                s"openivm state-sync: asynchronous publication failed $failures consecutive times; " +
                  s"${state.pendingRequestCount} request(s) stay unpublished until the next asynchronous " +
                  s"request or the session-end drain: $error"
              )
              continue = false
            } else {
              val delayMs = retryBackoffMs(spark, failures)
              log.warn(
                s"openivm state-sync: asynchronous publication failed (attempt $failures); " +
                  s"retrying in $delayMs ms: $error"
              )
              state.awaitRetry(delayMs, generation)
            }
        }
      }
    } finally {
      state.running.set(false)
      if (!state.stopped && state.requested.get() && state.running.compareAndSet(false, true)) {
        backupExecutor.execute(() => runBackupLoop(key, state, spark, uri))
      }
    }

  /** Publish every pending asynchronous request of one application, or of all when `appId` is empty,
    * before RocksDB closes. Failed passes are retried with backoff until the deadline. Afterwards the
    * states stop; requests still unpublished are reported, and the next driver restores the last
    * published generation and recovers from it.
    */
  private[rocksdb] def drainAtSessionEnd(appId: Option[String], timeoutMs: Long): Boolean = {
    evidenceTailsEnded.add(appId.getOrElse("*"))
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(math.max(0L, timeoutMs))
    val targets = backupStates
      .values()
      .asScala
      .filter(state => !state.stopped && appId.forall(id => state.owner.exists(_.appId == id)))
      .toVector
    var unfinished = targets
    try {
      targets.foreach { state =>
        state.writerRefused = false
        state.beginDrain(deadline)
      }
      while (unfinished.nonEmpty && deadline - System.nanoTime() > 0L) {
        unfinished.foreach(resumeParkedBackup)
        Thread.sleep(DrainPollMs)
        // A pass the writer lease refuses again will not succeed by the deadline either.
        unfinished = unfinished.filter(state => state.publicationPending && !state.writerRefused)
      }
      unfinished = targets.filter(_.publicationPending)
      // An idle publication of refresh evidence in flight finishes first, so that evidence is published only once.
      val tailLocked =
        try evidenceTailLock.tryLock(math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)
        catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            false
        }
      if (tailLocked)
        try publishEvidenceTails(appId, deadline)
        finally evidenceTailLock.unlock()
      else
        log.warn(
          "openivm state-sync: an idle publication of refresh evidence outlasted " +
            s"${FeatureGate.StateSyncDrainTimeoutKey}; the application's end publishes no more of it"
        )
    } finally {
      targets.foreach { state =>
        state.endDrain()
        state.stop()
      }
      if (unfinished.nonEmpty)
        log.error(
          s"openivm state-sync: ${unfinished.map(_.pendingRequestCount).sum} asynchronous publication request(s) " +
            s"of ${unfinished.size} destination(s) were not published within $timeoutMs ms " +
            s"(${FeatureGate.StateSyncDrainTimeoutKey}); the next driver restores the last published generation"
        )
    }
    unfinished.isEmpty
  }

  private val DrainPollMs = 20L

  /** Synchronously publish a snapshot covering this request's committed state. */
  def backupNow(spark: SparkSession): Unit = backupNowImpl(spark, None)

  /** Publishes the state the calling command has written so far, before the command writes what a driver that restores
    * the published state could not undo without it, such as a rebuild whose journal names the version it restores
    * (#494). The command's writes so far end their barrier epoch, and its later ones start another. A command nested in
    * a scope that holds the barrier otherwise cannot publish before that scope ends, and returns false, publishing as
    * before. A publication that does not complete within `timeoutMs` fails the command before that write; it may still
    * complete later, publishing a state the command's own recovery undoes.
    */
  def publishWithinCommand(spark: SparkSession, timeoutMs: Long): Boolean =
    if (!(guardedSqlEnabled(spark) || stateSyncUri(spark).nonEmpty)) false
    else if (!OpenIvmStateBarrier.endAdmittedEpoch(spark)) {
      log.warn("openivm state-sync: a command nested in a state mutation publishes its state when that mutation ends")
      false
    } else {
      val published = new CompletableFuture[Unit]()
      // Another thread captures the root, so a wait for writers that hold it is bounded.
      val publisher = new Thread(
        new Runnable {
          override def run(): Unit =
            try {
              backupNow(spark)
              published.complete(())
            } catch { case error: Throwable => published.completeExceptionally(error) }
        },
        "openivm-state-publication"
      )
      publisher.setDaemon(true)
      publisher.start()
      try published.get(timeoutMs, TimeUnit.MILLISECONDS)
      catch {
        case _: java.util.concurrent.TimeoutException =>
          throw new java.io.IOException(
            s"OpenIVM state was not published within $timeoutMs ms while other writers held it; nothing was written"
          )
        case failed: java.util.concurrent.ExecutionException => throw failed.getCause
      }
      true
    }

  private[openivm] def backupNowBound(spark: SparkSession, binding: PublicationBinding): Unit =
    backupNowImpl(spark, Some(binding))

  private def backupNowImpl(
      spark: SparkSession,
      expected: Option[PublicationBinding],
      acquiresWriter: Boolean = true
  ): Unit = {
    guardedBinding(spark) match {
      case Some(binding) =>
        expected.foreach { required =>
          verifyPublicationBinding(
            PublicationBinding(spark.sparkContext, binding.root, Some(binding.store.canonicalRoot), guarded = true),
            required
          )
        }
        restoreGuardedOnce(spark, binding)
        val span    = OpenIvmExecutionSpan.captureCurrent()
        val started = System.nanoTime()
        try
          binding.backup.backupSynchronous(newBackupRequest(spark, "synchronous")) { requests =>
            val previous = new GuardedSnapshotDecisions(binding.store).latestPublished().map(_.generation)
            if (previous != binding.latest)
              throw new java.io.IOException(
                "guarded SQL checkpoint was published by another writer; fresh restore required"
              )
            val previousStamp = previous.map(_.value.take(19).toLong).getOrElse(0L)
            val stamp         = math.max(System.currentTimeMillis(), Math.addExact(previousStamp, 1L))
            val generation    = GuardedSnapshotDecisions.Generation(f"$stamp%019d-${UUID.randomUUID()}")
            val trace         = new BackupPassTrace(requests, "synchronous", UUID.randomUUID().toString)
            trace.markAdmitted(System.nanoTime())
            trace.setSnapshotGeneration(generation.value)
            var failure = Option.empty[Throwable]
            try {
              publishGuardedWithTrace(spark, generation, binding.store, trace, Some(binding.backup))
              binding.latest = Some(generation)
            } catch {
              case error: Throwable =>
                failure = Some(error)
                throw error
            } finally {
              try trace.finish(failure.fold("success")(_ => spanStatus(failure.get)), System.nanoTime(), failure)
              catch {
                case NonFatal(error) => log.warn(s"openivm state-sync: optional telemetry emission failed: $error")
              }
            }
          }
        finally span.foreach(_.recordRocksDbBackup((System.nanoTime() - started) / 1000000L))
        return
      case None => ()
    }
    val selectedUri = stateSyncUri(spark)
    expected.foreach { required =>
      verifyPublicationBinding(
        PublicationBinding(spark.sparkContext, canonicalLocalRoot(spark), selectedUri, guarded = false),
        required
      )
    }
    val uri = selectedUri.getOrElse(
      return
    )
    val key               = effectiveStateSyncKey(spark, uri)
    val sharedDestination = registerRootForUri(uri, canonicalLocalRoot(spark))
    val request           = newBackupRequest(spark, "synchronous", acquiresWriter)
    val started           = System.nanoTime()
    try {
      val state = backupStateFor(key)
      if (!FeatureGate.stateSyncCheckpointEnabled(spark)) {
        state.backupSynchronous(request) { requests =>
          runBackupPass(key, spark, uri, requests, "synchronous")
        }
      } else {
        val requestId = Option(spark.sparkContext.getLocalProperty("openivm.request_id"))
          .filter(_.nonEmpty)
          .getOrElse(UUID.randomUUID().toString)
        val root = OpenIvmStateBarrier.root(spark)
        if (!request.span.forall(_.stateSyncSinksDisjoint(root))) OpenIvmStateBarrier.markUntrackedSink(root)
        val coverageEligible = OpenIvmStateBarrier.mutationCoverageEnabled(spark) && !sharedDestination
        var candidate: SynchronousCandidateRequest = null
        observePhase("state_sync_request_generation") {
          OpenIvmStateBarrier.withCurrentMutationGeneration(spark) { requestedGeneration =>
            candidate = SynchronousCandidateRequest(
              requestId,
              request,
              requestedGeneration,
              coverageEligible,
              new CompletableFuture[CandidateCompletion](),
              new CompletableFuture[Unit]()
            )
            state.submitCandidate(candidate)
          }
        }
        state.awaitCandidate(
          candidate,
          uri,
          root,
          trace => runCandidateBackupPass(key, spark, uri, trace),
          recordStateSyncReceipt
        )
      }
    } finally {
      val durationMs = (System.nanoTime() - started) / 1000000L
      request.span.foreach(_.recordRocksDbBackup(durationMs))
    }
  }

  private def runBackupPass(
      key: String,
      spark: SparkSession,
      uri: String,
      requests: Seq[BackupRequest],
      mode: String
  ): Unit = {
    val operationId       = if (requests.exists(_.captureTelemetry)) UUID.randomUUID().toString else ""
    val trace             = new BackupPassTrace(requests, mode, operationId)
    val destination       = destinationLock(uri)
    val state             = backupStateFor(key)
    val lock              = state.passLock
    var destinationLocked = false
    var locked            = false
    var failure           = Option.empty[Throwable]
    try {
      destination.lockInterruptibly()
      destinationLocked = true
      state.invalidatePublishedCoverage()
      lock.lockInterruptibly()
      locked = true
      trace.markAdmitted(System.nanoTime())
      val hook = backupPassHookForTesting
      if (hook == null) backupNowInternal(spark, uri, trace, state)
      else hook(key, spark, uri)
    } catch {
      case error: Throwable =>
        failure = Some(error)
        throw error
    } finally {
      val ended = if (trace.enabled) System.nanoTime() else 0L
      if (locked) lock.unlock()
      if (destinationLocked) destination.unlock()
      try trace.finish(failure.fold("success")(_ => spanStatus(failure.get)), ended, failure)
      catch {
        case NonFatal(telemetryError) =>
          log.warn(s"openivm state-sync: optional telemetry emission failed: $telemetryError")
      }
    }
  }

  private def runCandidateBackupPass(
      key: String,
      spark: SparkSession,
      uri: String,
      trace: BackupPassTrace
  ): CandidatePassResult = {
    val state = backupStateFor(key)
    val lock  = state.passLock
    lock.lockInterruptibly()
    try {
      trace.markAdmitted(System.nanoTime())
      val hook = backupPassHookForTesting
      if (hook != null) {
        hook(key, spark, uri)
        // A pass replaced for testing publishes nothing and proves no coverage: it is acknowledged as one with no
        // state, as an uncovered synchronous pass always was.
        CandidatePassResult(None, noState = true)
      } else {
        val publication = backupNowInternal(spark, uri, trace, state)
        CandidatePassResult(publication, noState = publication.isEmpty && !localRoot(spark).exists())
      }
    } finally lock.unlock()
  }

  private val StoreFile = """((?:.*/)?rocksdb)/(?:openivm-manifests/)?([^/]+)""".r

  /** Read only MV registrations from an immutable, committed publication. Never bind the reader's application
    * to the producer's state or open a store in the reader's live state tree.
    */
  private[spark] def publishedMvCatalog(spark: SparkSession, uri: String): Seq[MvMetadata] = {
    val root = new Path(uri)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    latestCommit(fs, root).filter(_.archive.nonEmpty).toSeq.flatMap { commit =>
      StatementSnapshots.once(("publishedMvCatalog", fs.makeQualified(commit.root).toString, commit.archive)) {
        val staged = Files.createTempDirectory("openivm-parent-catalog-")
        try {
          val stores = scala.collection.mutable.Set.empty[String]
          readSnapshot(
            fs,
            root,
            staged.toFile,
            Some(commit),
            localState = false,
            full = false,
            collectInventory = false,
            _ => ()
          ) {
            case StoreFile(store, _) if store.startsWith("mvs/") =>
              stores += store
              true
            case _ => false
          }
          stores.toVector.sorted.flatMap { store =>
            StateSyncWriterException.readStore(uri, store, Some(commit.root.getName)) {
              OpenIvmRocksDB.sealRestoredStore(staged, store, Some(commit.root.getName))
              OpenIvmRocksDB.readCommitted(staged.resolve(store).toString, RocksDbMvCatalogBackend.MetadataFamilies)(
                RocksDbMvCatalogBackend.readMetadataFrom
              ) match {
                case OpenIvmRocksDB.CommittedRead.Read(meta) => meta
                case _ =>
                  throw new java.io.IOException(s"Cannot read committed MV registration '$store' in ${commit.root}")
              }
            }
          }
        } finally deleteStagedTree(staged.toFile)
      }
    }
  }

  /** A bad profile loses diagnostic history, not the recovery cut. Only move private, unpublished restore bytes. */
  private def validateRestoredStore(staged: File, store: String): Boolean = {
    val path = staged.toPath.resolve(store)
    try {
      val hook = beforeRestoreValidationForTesting
      if (hook != null) hook(path)
      OpenIvmRocksDB.validateRestoredStore(path)
      true
    } catch {
      case error: java.io.IOException
          if store == "refresh_profile/rocksdb" && !Thread.currentThread().isInterrupted &&
            !error.isInstanceOf[java.io.InterruptedIOException] &&
            StateSyncWriterException.nativeFormat(error).isEmpty =>
        val quarantine = Files.createTempDirectory(staged.getParentFile.toPath, ".openivm-profile-quarantine-")
        Files.move(path, quarantine.resolve("rocksdb"), java.nio.file.StandardCopyOption.ATOMIC_MOVE)
        log.warn(
          s"OpenIVM quarantined unreadable refresh profile at $quarantine. Prior diagnostic evidence is " +
            "unavailable; new commands will rebuild the profile.",
          error
        )
        false
    }
  }

  private def restoreNow(spark: SparkSession, uri: String): Unit = {
    val remoteRoot   = new Path(uri)
    val fs           = remoteRoot.getFileSystem(spark.sessionState.newHadoopConf())
    var reselections = 0
    var restored     = false
    while (!restored) {
      try {
        restoreNowOnce(spark, uri)
        restored = true
      } catch {
        case missing: OpenIvmIncrementalSnapshot.MissingManifest =>
          if (committedGenerations(fs, remoteRoot).contains(missing.generation))
            throw new java.io.IOException(
              s"openivm state-sync: committed generation ${missing.generation} is missing its V3 manifest at " +
                s"${missing.manifest}; refusing to restore",
              missing
            )

          val newest = latestCommit(fs, remoteRoot)
            .map(_.root.getName)
            .orElse(pendingSnapshot(fs, remoteRoot).map(_.root.getName))
          reselections += 1
          if (newest.isEmpty || reselections > MaxRestoreManifestReselections)
            throw StateSyncWriterException.prunedManifest(uri, missing.generation, newest)

          log.info(
            s"openivm state-sync: selected V3 generation ${missing.generation} was pruned before its manifest opened; " +
              s"reselecting ${newest.get}"
          )
      }
    }
  }

  private def restoreNowOnce(spark: SparkSession, uri: String): Unit = {
    val local      = localRoot(spark)
    val hconf      = spark.sessionState.newHadoopConf()
    val remoteRoot = new Path(uri)
    val fs         = remoteRoot.getFileSystem(hconf)
    if (!fs.exists(remoteRoot)) {
      OpenIvmStateBarrier.verifiedPublication(spark, None)
      recordRestoredLineage(spark, uri, None)
      log.info(s"openivm state-sync: no remote state at $uri, starting fresh")
      return
    }

    val committed = latestCommit(fs, remoteRoot)
    val files     = if (Files.notExists(local.toPath)) Seq.empty else listLocalFiles(local, skipLocalPhases = true)
    // A commit directory with no commit, no legacy files and no local state is what a driver lost
    // during the first publication leaves. Adopt that generation only if its archive was fully
    // uploaded and recorded; a partial upload was never published and is ignored, as beside a commit.
    // A writer lease alone publishes nothing.
    val firstPublication = committed.isEmpty && files.isEmpty &&
      fs.exists(commitDirectory(remoteRoot)) && !hasLegacyFiles(fs, remoteRoot)
    val unpublished     = if (firstPublication) pendingSnapshot(fs, remoteRoot) else None
    val restorable      = committed.orElse(unpublished)
    val generation      = restorable.map(_.root.getName)
    val stores          = scala.collection.mutable.Set.empty[String]
    val resealed        = scala.collection.mutable.Set.empty[String]
    var restored        = Option.empty[OpenIvmIncrementalSnapshot.Inventory]
    var restoredRecords = Option.empty[Map[String, StoreRecord]]
    var restoreComplete = true
    var restoredFresh   = false
    def read(destination: File, full: Boolean, localState: Boolean): Boolean =
      readSnapshot(
        fs,
        remoteRoot,
        destination,
        restorable,
        localState,
        full,
        FeatureGate.stateSyncConfirmedReuseEnabled(spark),
        inventory => restored = Some(inventory)
      ) {
        case StoreFile(store, name) =>
          stores += store
          full || name == "CURRENT" || name.startsWith("MANIFEST-")
        case _ => full
      }

    if (files.isEmpty) {
      restoredFresh = true
      if (firstPublication && unpublished.isEmpty) {
        log.warn(s"openivm state-sync: ignoring an incomplete first publication at $uri; starting with empty state")
        Files.createDirectories(local.toPath)
      } else {
        val started = System.nanoTime()
        try
          installSnapshot(local) { staged =>
            read(staged, full = true, localState = false)
            stores.toVector.sorted.foreach { store =>
              OpenIvmSnapshotArchive.checkInterrupted()
              try {
                StateSyncWriterException.readStore(uri, store, generation) {
                  if (!validateRestoredStore(staged, store)) {
                    stores -= store
                    restoreComplete = false
                    // Never carry forward a quarantined store's objects from a confirmed V3 inventory.
                    restored = None
                  } else if (
                    OpenIvmRocksDB.sealRestoredStore(staged.toPath, store, generation, pending = unpublished.isDefined)
                  )
                    resealed += store
                }
              } catch {
                // A published store that cannot be sealed stays unsealed on every restore: refuse typed.
                case error: java.io.IOException
                    if unpublished.isEmpty && !error.isInstanceOf[java.io.InterruptedIOException] &&
                      !error.isInstanceOf[StateSyncWriterException] =>
                  throw StateSyncWriterException.unprovenStore(uri, store, generation, error)
              }
            }
          }
        catch {
          case refused: StateSyncWriterException => throw refused
          case error: java.io.IOException
              if unpublished.isDefined && !error.isInstanceOf[java.io.InterruptedIOException] =>
            throw unverifiablePending(remoteRoot, generation.get, error.getMessage, error)
        }
        if (restorable.nonEmpty) lastRestoreNanos.put(canonicalLocalRoot(spark), System.nanoTime() - started)
        val records = stores.iterator.map { store =>
          val db = local.toPath.resolve(store)
          store -> StoreRecord(
            storeIdentity(db),
            if (resealed(store)) None else Some(StoreState(None, closedStoreState(db)))
          )
        }.toMap
        restoredRecords = Some(records)
        // The first publication reuses what restore verified: objects without a status call or a read-back, and
        // stores restore did not have to seal without capturing them, until they change.
        for (inventory <- restored; restoredGeneration <- generation if backupPassHookForTesting == null) {
          // Restore wrote each table file from verified bytes; RocksDB never rewrites one in place.
          val tables = inventory.files.keysIterator
            .filter(tableOf(_, records.keySet))
            .flatMap { name =>
              fileSignature(local.toPath.resolve(name)).map(name -> _)
            }
            .toMap
          confirmedGenerations.put(
            lineageKey(OpenIvmStateBarrier.root(spark), qualifyStateSyncUri(spark, uri)),
            Confirmed(spark.sparkContext.applicationId, restoredGeneration, inventory, records, tables)
          )
        }
      }
    } else {
      val live = files.iterator
        .map(f => local.toPath.relativize(f.toPath).toString.replace(File.separatorChar, '/'))
        .collect { case StoreFile(store, _) => store }
        .toSet
      // Check both inventories. A local-only store can be an unpublished addition or
      // a registration deleted by a later generation; its native head distinguishes them.
      val proof = Files.createTempDirectory(local.getParentFile.toPath, ".openivm-state-check-")
      try {
        val hasBaseline     = read(proof.toFile, full = false, localState = live.nonEmpty)
        val (views, others) = (live ++ stores).partition(_.startsWith("mvs/"))
        val required        = scala.collection.mutable.Map.empty[String, Set[String]]
        def missingEdge(): Nothing =
          throw new java.io.IOException("openivm state-sync: incomplete local state for an MV dependency")
        // Edges precede the registration. Extra entries from an interrupted CREATE are
        // harmless, but every registered view must be reachable through every source.
        try {
          (views.iterator ++ others.iterator).foreach { store =>
            OpenIvmSnapshotArchive.checkInterrupted()
            StateSyncWriterException.readStore(uri, store, generation) {
              OpenIvmRocksDB.verifyLocalStore(
                if (stores(store)) Some(proof.resolve(store)) else None,
                local.toPath,
                store,
                generation,
                hasBaseline,
                recoverCopy(new File(local, store), proof)
              ) { read =>
                if (views(store))
                  RocksDbMvCatalogBackend.registration(read).foreach { case (name, sources) =>
                    sources.foreach { source =>
                      val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
                      required(path) = required.getOrElse(path, Set.empty[String]) + name
                    }
                  }
                else
                  required.remove(new File(local, store).getPath).foreach { names =>
                    if (!names.forall(name => RocksDbMvCatalogBackend.hasDependent(read, name))) missingEdge()
                  }
              }
            }
          }
          if (required.nonEmpty) missingEdge()
        } catch {
          case refused: StateSyncWriterException => throw refused
          // Only a fresh restore reconciles this local state with the root, so the refusal names that remedy.
          case error: java.io.IOException if !error.isInstanceOf[java.io.InterruptedIOException] =>
            throw StateSyncWriterException.staleLocalState(uri, local.getPath, generation, error)
        }
      } finally deleteStagedTree(proof.toFile)
    }
    OpenIvmStateBarrier.verifiedPublication(spark, generation)
    val incremental = committed.flatMap(_.archive).exists(_.incremental)
    recordRestoredLineage(spark, uri, generation, incremental)
    if (restoredFresh && backupPassHookForTesting == null)
      installRestoredCut(
        spark,
        uri,
        committed.map(_.root.getName),
        incremental,
        restoreComplete && (!incremental || restored.isDefined),
        restoredRecords.getOrElse(Map.empty)
      )
    if (committed.isEmpty && unpublished.isDefined) adoptUpload(spark, uri)
  }

  private def installRestoredCut(
      spark: SparkSession,
      uri: String,
      generation: Option[String],
      incremental: Boolean,
      complete: Boolean,
      stores: Map[String, StoreRecord]
  ): Unit = {
    val qualifiedUri = qualifyStateSyncUri(spark, uri)
    val backup       = backupStateFor(effectiveStateSyncKey(spark, qualifiedUri))
    val previous     = backup.committedCut
    val next =
      if (!OpenIvmStateBarrier.publicationCutsEnabled(spark) || !complete) None
      else
        generation.flatMap { name =>
          val mutationGeneration = OpenIvmStateBarrier.currentMutationGeneration(spark)
          if (
            incremental && confirmedGeneration(OpenIvmStateBarrier.root(spark), qualifiedUri)
              .exists(_.generation == name)
          )
            Some(CommittedCut(name, mutationGeneration, stores, None))
          else if (!incremental)
            try Some(CommittedCut(name, mutationGeneration, stores, Some(retainRestoredCut(localRoot(spark)))))
            catch {
              case error: java.io.IOException if !error.isInstanceOf[java.io.InterruptedIOException] =>
                log.warn(
                  s"openivm state-sync: cannot retain restored V2 cut $name; first publication will take the full barrier",
                  error
                )
                None
            }
          else None
        }
    backup.committedCut = next
    next.foreach(cut => OpenIvmStateBarrier.committedCut(spark, cut.mutationGeneration))
    previous
      .flatMap(_.directory)
      .filterNot(directory => next.exists(_.directory.contains(directory)))
      .foreach(deleteStagedTree)
    next.foreach(cut => log.info(s"openivm state-sync: restored committed cut generation=${cut.generation}"))
  }

  private def retainRestoredCut(local: File): File = {
    val cut = Files.createTempDirectory(local.getParentFile.toPath, ".openivm-state-cut-").toFile
    try {
      backupFiles(local).foreach { file =>
        val target = cut.toPath.resolve(local.toPath.relativize(file.toPath))
        Files.createDirectories(target.getParent)
        Files.copy(file.toPath, target)
      }
      cut
    } catch {
      case error: Throwable =>
        deleteStagedTree(cut)
        throw error
    }
  }

  // Reuse normal undo/commit recovery only for dirty stores and only on private bytes.
  private def recoverCopy(live: File, scratch: java.nio.file.Path): java.nio.file.Path = {
    val copy = Files.createTempDirectory(scratch, "recovery-")
    backupFiles(live).foreach { file =>
      OpenIvmSnapshotArchive.checkInterrupted()
      val target = copy.resolve(live.toPath.relativize(file.toPath))
      Files.createDirectories(target.getParent)
      Files.copy(file.toPath, target)
    }
    val db = new OpenIvmRocksDB(copy.toString, OpenIvmRocksDBConf.default, Seq.empty)
    try db.load()
    finally db.close()
    copy
  }

  private def readSnapshot(
      fs: FileSystem,
      remoteRoot: Path,
      local: File,
      committed: Option[CommittedSnapshot],
      localState: Boolean,
      full: Boolean,
      collectInventory: Boolean,
      onInventory: OpenIvmIncrementalSnapshot.Inventory => Unit
  )(include: String => Boolean): Boolean = {
    val snapshotRoot = committed.map(_.root).getOrElse(remoteRoot)
    committed.flatMap(_.archive).foreach { info =>
      if (info.incremental)
        OpenIvmIncrementalSnapshot
          .extractInventory(
            fs,
            new Path(remoteRoot, ".openivm-state-sync"),
            snapshotRoot,
            info.digest,
            local,
            full,
            collect = full && collectInventory
          )(include)
          .foreach(onInventory)
      else {
        val remote = new Path(snapshotRoot, "snapshot.zip")
        if (fs.getFileStatus(remote).getLen != info.bytes)
          throw new java.io.IOException("openivm state-sync: archive length mismatch")
        extractPackedArchive(info.bytes -> info.digest, local, include)(archive =>
          fs.copyToLocalFile(false, remote, new Path(archive.getAbsolutePath), true)
        )
      }
      return true
    }
    Files.createDirectories(local.toPath)
    var restored = 0
    val it       = fs.listFiles(snapshotRoot, /* recursive = */ true)
    while (it.hasNext) {
      val remotePath = it.next().getPath
      val rel        = relativize(snapshotRoot, remotePath)
      if (!rel.startsWith(".openivm-state-sync/")) {
        if (include(rel)) {
          val dst = new File(local, rel)
          Files.createDirectories(dst.getParentFile.toPath)
          // Use the raw local filesystem to avoid Hadoop .crc sidecars in RocksDB.
          fs.copyToLocalFile(false, remotePath, new Path(dst.getAbsolutePath), true)
        }
        restored += 1
      }
    }
    val hasBaseline = committed.nonEmpty || restored > 0
    if (!hasBaseline && !localState && fs.exists(commitDirectory(remoteRoot)))
      throw new java.io.IOException(s"openivm state-sync: no committed snapshot or legacy state at $remoteRoot")
    log.info(s"openivm state-sync: read snapshot with $restored files from $remoteRoot")
    hasBaseline
  }

  private final case class CapturedState(databaseCount: Int, mutationGeneration: Option[Long])
  private final case class PackedArchive(
      checksum: String,
      archiveBytes: Long,
      mutationGeneration: Option[Long],
      evidenceGeneration: Long,
      inventory: OpenIvmSnapshotArchive.Inventory,
      objects: Option[OpenIvmSnapshotObjects.Writer],
      contents: Option[OpenIvmIncrementalSnapshot.Inventory] = None,
      stores: Map[String, StoreRecord] = Map.empty,
      tables: Map[String, String] = Map.empty
  )

  /** What an object listing found: every V3 object, and those no retained generation and no newer snapshot references,
    * with their bytes.
    */
  private[rocksdb] final case class ObjectCensus(
      objects: Long,
      bytes: Long,
      unreferencedObjects: Long,
      unreferencedBytes: Long
  )
  private[rocksdb] final case class PruneResult(
      deletedPaths: Long,
      failure: Option[Throwable],
      deletedObjects: Long = 0L,
      census: Option[ObjectCensus] = None
  )

  /** Publishes the local state at `uri`. When collection finds that the V3 generation just committed references a
    * missing or damaged object, it stops trusting that generation, which then cannot restore. Publish once more,
    * checking each object of that generation it keeps and uploading afresh what is missing or damaged, before anything
    * acknowledges the requests; if that generation is lost too, fail them.
    */
  private def backupNowInternal(
      spark: SparkSession,
      uri: String,
      trace: BackupPassTrace,
      state: BackupState
  ): Option[SnapshotPublication] =
    publishOnce(spark, uri, trace, state).map { publication =>
      if (publication.trusted) publication
      else {
        log.warn(
          s"openivm state-sync: generation ${publication.generation} at $uri references missing or damaged objects;" +
            " publishing it again in full"
        )
        publishOnce(spark, uri, trace, state)
          .filter(_.trusted)
          .getOrElse(
            throw new java.io.IOException(
              s"openivm state-sync: objects the generation published at $uri references went missing again; " +
                "no request was acknowledged"
            )
          )
      }
    }

  private def publishOnce(
      spark: SparkSession,
      uri: String,
      trace: BackupPassTrace,
      state: BackupState
  ): Option[SnapshotPublication] = {
    val local = localRoot(spark)
    if (!local.exists()) return None
    maybeRestore(spark)
    val writer = writerLeaseFor(spark, uri, acquire = trace.requests.isEmpty || trace.requests.exists(_.acquiresWriter))
    // The tenure that names this generation, taken before anything is listed: only it may commit the generation.
    val publishStarted = System.nanoTime()
    val namedUnder     = writer.map(_.tenure)

    val hconf         = spark.sessionState.newHadoopConf()
    val namespaceRoot = new Path(uri)
    val fs            = namespaceRoot.getFileSystem(hconf)
    val controlRoot   = new Path(namespaceRoot, ".openivm-state-sync")
    val commitRoot    = new Path(controlRoot, "commits")
    if (!fs.mkdirs(commitRoot))
      throw new java.io.IOException(s"openivm state-sync: cannot create commit directory $commitRoot")
    val committed   = committedGenerations(fs, namespaceRoot)
    val destination = controlRoot.toString
    if (Option(collectionTenures.put(destination, namedUnder)).exists(_ != namedUnder)) {
      collectionMarks.remove(destination)
      collectionInherited.remove(destination)
      collectionAnchors.remove(destination)
      objectListings.remove(destination)
    }
    writer.foreach { lease =>
      val root = OpenIvmStateBarrier.root(spark)
      requireWriterLineage(
        fs,
        namespaceRoot,
        uri,
        lease,
        lineage(root, uri),
        committed,
        writing = true,
        adoptedUpload(root, uri)
      )
    }
    // A generation sorts above every generation whose publication began before it, committed or not, so neither a commit
    // that lands after its writer lost the lease nor an upload a reader adopts can sort above this tenure's.
    val begun      = committed ++ startedGenerations(fs, controlRoot)
    val previous   = begun.iterator.map(_.takeWhile(_ != '-').toLong).foldLeft(0L)(math.max)
    val stamp      = math.max(System.currentTimeMillis(), previous + 1L)
    val generation = f"$stamp%019d-${UUID.randomUUID()}"
    val remoteRoot = new Path(new Path(controlRoot, "snapshots"), generation)
    if (!fs.mkdirs(remoteRoot))
      throw new java.io.IOException(s"openivm state-sync: cannot create snapshot $remoteRoot")
    trace.setSnapshotGeneration(generation)
    var publication = Option.empty[SnapshotPublication]
    // A generation that is no longer committed here, as after the destination was put back to an older copy or
    // retention removed it, cannot vouch for its objects.
    val base = confirmedGeneration(OpenIvmStateBarrier.root(spark), uri).filter(c => committed.contains(c.generation))
    // The generation this root descends from is retained, so unless collection found otherwise, every object it
    // references exists and stays.
    val confirmed = base.filter(c => c.trusted && FeatureGate.stateSyncConfirmedReuseEnabled(spark))
    // New objects go into a namespace named after this generation, which no delete planned earlier can name.
    val objects =
      new OpenIvmSnapshotObjects.Writer(
        fs,
        controlRoot,
        Some(generation),
        state.receipts,
        base.fold(Iterable.empty[OpenIvmSnapshotObjects.Ref])(_.inventory.objects),
        trusted = confirmed.isDefined
      )
    // A root that uses V3 keeps it, unless this application was started to take it back to V2.
    val incremental = FeatureGate.stateSyncIncrementalEnabled(spark) ||
      (incrementalSnapshotCommitted(spark, uri) && !FeatureGate.stateSyncIncrementalDisabled(spark))
    val priorCut = state.committedCut.filter(c =>
      committed.contains(c.generation) && lineage(OpenIvmStateBarrier.root(spark), uri).flatten.contains(c.generation)
    )
    withPackedSnapshot(spark, local, generation, trace, Some(state), Some(objects), incremental, confirmed, priorCut) {
      (archive, packed, onCommitted) =>
        try {
          publishSnapshot(
            spark,
            uri,
            fs,
            controlRoot,
            commitRoot,
            remoteRoot,
            generation,
            archive,
            packed,
            trace,
            onCommitted,
            writer,
            namedUnder,
            publishStarted
          )
          val trusted = packed.contents.isEmpty ||
            confirmedGeneration(OpenIvmStateBarrier.root(spark), uri).exists(c =>
              c.generation == generation && c.trusted
            )
          if (packed.contents.isDefined && trusted)
            OpenIvmStateBarrier.publishedEvidence(spark, packed.evidenceGeneration)
          publication = Some(
            SnapshotPublication(
              generation,
              packed.mutationGeneration,
              packed.checksum,
              packed.archiveBytes,
              trusted = trusted,
              objectDestination = packed.contents.map(_ => destination)
            )
          )
        } finally {
          // Collection needs all object references during the pass, even if none can be cached afterwards.
          if (packed.contents.exists(!_.cacheable)) {
            val key = lineageKey(OpenIvmStateBarrier.root(spark), uri)
            Option(confirmedGenerations.get(key))
              .filter(_.generation == generation)
              .foreach(c => confirmedGenerations.remove(key, c))
          }
        }
    }
    publication
  }

  private def withPackedSnapshot(
      spark: SparkSession,
      local: File,
      generation: String,
      trace: BackupPassTrace,
      backup: Option[BackupState],
      objects: Option[OpenIvmSnapshotObjects.Writer],
      incremental: Boolean,
      confirmed: Option[Confirmed] = None,
      priorCut: Option[CommittedCut] = None
  )(
      consume: (File, PackedArchive, () => Unit) => Unit
  ): Unit = {
    OpenIvmStateBarrier.register(spark)
    val archive            = new File(local.getParentFile, s".openivm-state-snapshot-$generation.zip")
    val capture            = Files.createTempDirectory(local.getParentFile.toPath, ".openivm-state-capture-").toFile
    val reuse              = objects.isDefined && FeatureGate.stateSyncCheckpointReuseEnabled(spark)
    val copyClosed         = objects.isDefined && FeatureGate.stateSyncClosedStoreCopyEnabled(spark)
    var outcomes           = Vector.empty[(String, OpenIvmCheckpointReuse.Capture)]
    var published          = false
    var coveredLegacyDrop  = Option.empty[(BackupState, LegacyDrop)]
    var coveredGuardedDrop = Option.empty[(BackupState, Object)]
    var coveredCleanups    = Vector.empty[() => Unit]
    var capturedMutationGeneration = Option.empty[Long]
    var capturedEvidence           = 0L
    var publicationStarted         = System.nanoTime()
    var requiresV3                 = incremental
    var stores                     = Map.empty[String, StoreRecord]
    var carriedFiles               = Map.empty[String, OpenIvmIncrementalSnapshot.Listed]
    var retainedCapture            = false
    var excluded                   = Set.empty[String]
    var reportedDenial             = Option.empty[(String, Set[String])]
    val priorMetadata = priorCut.toSeq
      .flatMap(_.stores.iterator.flatMap { case (store, record) =>
        record.metadata.map(store -> _)
      })
      .toMap
    def canExclude(): Boolean = {
      val decision =
        if (!OpenIvmStateBarrier.publicationCutsEnabled(spark)) Left("publication_cuts_disabled")
        else
          priorCut match {
            case None => Left("no_committed_cut")
            case Some(cut) =>
              val available = cut.directory.exists(_.isDirectory) ||
                (incremental && confirmed.exists(_.generation == cut.generation))
              if (!available) Left("committed_cut_unavailable")
              else
                OpenIvmStateBarrier.exclusionDecision(spark, cut.mutationGeneration, priorMetadata).map { paths =>
                  excluded = paths
                  paths
                }
          }
      decision match {
        case Right(_) => true
        case Left(reason) =>
          val waiting = OpenIvmStateBarrier.activeStores(spark)
          val denial  = reason -> waiting
          if (!reportedDenial.contains(denial)) {
            reportedDenial = Some(denial)
            log.info(
              s"openivm state-sync: cut=$generation exclusion_denied=$reason " +
                s"waiting_mutation_stores=${waiting.toSeq.sorted.mkString(",")}"
            )
          }
          false
      }
    }
    try {
      val captureHook = beforeCaptureHookForTesting
      if (captureHook != null) captureHook()
      val barrierStarted = trace.beginPhase("spark.backup.barrier_wait", "wait")
      val activeStores   = OpenIvmStateBarrier.activeStores(spark)
      if (activeStores.nonEmpty)
        log.info(
          s"openivm state-sync: cut=$generation active_mutation_stores=${activeStores.toSeq.sorted.mkString(",")}"
        )
      var barrierAcquired = false
      try {
        OpenIvmStateBarrier.withCapture(spark, publication = true, canExclude = () => canExclude()) {
          trace.endPhase(barrierStarted, "success")
          barrierAcquired = true
          // Its duration estimates a session-end publication's, which no writer delays.
          publicationStarted = System.nanoTime()
          capturedEvidence = OpenIvmStateBarrier.evidenceGeneration(spark)
          // Capture tickets with the tree, not at upload time. A newer removal must
          // remain pending even if this archive commits after that removal.
          backup.foreach { state =>
            coveredLegacyDrop = pendingLegacyDrop(state, local.getAbsolutePath).map(state -> _)
            coveredGuardedDrop = Option(state.pendingDrop.get()).map(state -> _)
            if (coveredLegacyDrop.nonEmpty || coveredGuardedDrop.nonEmpty)
              coveredCleanups = state.dropCleanups.asScala.toVector
          }
          val captured = trace.measure("spark.backup.capture", "durability") {
            OpenIvmSnapshotArchive.checkInterrupted()
            val localBase = local.toPath
            val files     = backupFiles(local)
            val databases = files
              .filter(file => file.getName == "CURRENT" && file.getParentFile.getName == "rocksdb")
              .map(_.getParentFile.toPath)
              .distinct
              .sortBy(_.toString)
            def statePath(db: java.nio.file.Path): String = localBase.relativize(db).iterator().asScala.mkString("/")
            val included                                  = databases.filterNot(db => excluded(statePath(db)))
            // With V3 certain, a store unchanged since the generation this root descends from keeps that
            // generation's files: it is neither checkpointed nor read.
            val tracked   = incremental && objects.isDefined && storeReuseEnabled(spark)
            val carryFrom = confirmed.filter(_ => tracked)
            val clean = carryFrom.fold(Set.empty[java.nio.file.Path]) { base =>
              included
                .filter(db => base.stores.get(statePath(db)).flatMap(_.state).exists(storeUnchanged(db, _)))
                .toSet
            }
            val dirty = included.filterNot(clean)
            val captures = trace.measure("spark.backup.capture.databases", "durability") {
              OpenIvmMetrics.time("state_sync.capture.databases") {
                OpenIvmStateBarrier.captureDatabases(
                  spark,
                  dirty.iterator.map { db =>
                    db.toFile.getCanonicalPath -> capture.toPath.resolve(localBase.relativize(db))
                  }.toVector,
                  reuse,
                  copyClosed
                )
              }
            }
            if (reuse) outcomes = dirty.map(_.toString).zip(captures).toVector
            carryFrom.foreach { base =>
              val owners = clean.map(statePath)
              stores = owners.iterator.map(owner => owner -> base.stores(owner)).toMap
              carriedFiles = base.inventory.files.filter { case (name, _) => ownerOf(name, owners).nonEmpty }
            }
            priorCut.filter(_ => excluded.nonEmpty).foreach { cut =>
              stores ++= cut.stores.filter { case (owner, _) => excluded(owner) }
              cut.directory match {
                case Some(directory) =>
                  backupFiles(directory).foreach { file =>
                    val relative = directory.toPath.relativize(file.toPath)
                    val name     = relative.iterator().asScala.mkString("/")
                    if (ownerOf(name, excluded).nonEmpty) {
                      val target = capture.toPath.resolve(relative)
                      Files.createDirectories(target.getParent)
                      Files.copy(file.toPath, target)
                    }
                  }
                case None =>
                  val base = confirmed
                    .filter(_.generation == cut.generation)
                    .getOrElse(
                      throw new java.io.IOException("openivm state-sync: excluded stores have no committed baseline")
                    )
                  carriedFiles ++= base.inventory.files.filter { case (name, _) => ownerOf(name, excluded).nonEmpty }
              }
            }
            // A checkpoint has no IDENTITY file, so the live store, unchanged under the barrier, supplies it.
            stores ++= dirty.iterator.zip(captures.iterator).map { case (db, outcome) =>
              statePath(db) -> StoreRecord(storeIdentity(db), if (tracked) Some(capturedState(db, outcome)) else None)
            }
            if (OpenIvmStateBarrier.publicationCutsEnabled(spark))
              included
                .filter(db =>
                  statePath(db).startsWith("mvs/") && (!clean(db) || stores(statePath(db)).metadata.isEmpty)
                )
                .foreach { db =>
                  val path = statePath(db)
                  stores += path -> stores(path).copy(
                    metadata = OpenIvmRocksDBRegistry.read(
                      spark,
                      db.toString,
                      RocksDbMvCatalogBackend.MetadataFamilies,
                      Some("mv-metadata")
                    )(RocksDbMvCatalogBackend.readMetadataFrom)
                  )
                }
            // The local root may have moved to another destination since adopting V3.
            // Inspect the actual cut so an older reader can never receive V3-only seals inside a V2 ZIP.
            if (captures.exists(_.requiresV3)) {
              if (objects.isEmpty)
                throw new java.io.IOException("guarded SQL state sync cannot publish V3 retained state")
              if (!requiresV3)
                log.warn(
                  "openivm state-sync: publishing V3, since " +
                    dirty.zip(captures).collect { case (db, c) if c.requiresV3 => statePath(db) }.mkString(", ") +
                    " holds V3-only retained state that a V2 archive cannot carry"
                )
              requiresV3 = true
            }
            val roots = databases.toSet
            def inDatabase(file: File): Boolean = {
              var path = file.toPath.getParent
              while (path != null && path != localBase && !roots.contains(path)) path = path.getParent
              path != null && roots.contains(path)
            }
            files
              .filterNot(inDatabase)
              .filterNot { file =>
                ownerOf(localBase.relativize(file.toPath).iterator().asScala.mkString("/"), excluded).nonEmpty
              }
              .foreach { file =>
                OpenIvmSnapshotArchive.checkInterrupted()
                val target = capture.toPath.resolve(localBase.relativize(file.toPath))
                Files.createDirectories(target.getParent)
                Files.copy(file.toPath, target)
              }
            CapturedState(
              dirty.size,
              if (FeatureGate.stateSyncCheckpointEnabled(spark))
                Some(OpenIvmStateBarrier.currentMutationGeneration(spark))
              else None
            )
          }
          capturedMutationGeneration = captured.mutationGeneration
          OpenIvmStateBarrier.capturedPublication(spark, generation)
          trace.markCaptured(captured.databaseCount, captured.mutationGeneration)
          if (excluded.nonEmpty)
            log.info(
              s"openivm state-sync: cut=$generation carried_inflight_stores=${excluded.toSeq.sorted.mkString(",")}"
            )
        }
      } catch {
        case error: Throwable =>
          if (!barrierAcquired) trace.endPhase(barrierStarted, spanStatus(error), error = Some(error))
          throw error
      }

      val packed = trace.measure("spark.backup.pack_hash", "durability") {
        val files     = backupFiles(capture)
        val inventory = OpenIvmSnapshotArchive.inventory(files)
        trace.markCapturedInventory(files.size, Some(inventory.bytes))
        if (inventory.nearV2 && !requiresV3) {
          val largest = files
            .groupBy { file =>
              capture.toPath.relativize(file.toPath).toString.replace(File.separatorChar, '/') match {
                case StoreFile(store, _) => store
                case _                   => "other"
              }
            }
            .iterator
            .map { case (name, group) => name -> group.iterator.map(_.length()).sum }
            .toVector
            .sortBy(-_._2)
            .take(3)
            .mkString(", ")
          log.warn(
            "openivm state-sync: captured " + inventory.bytes + "/" + OpenIvmSnapshotArchive.v2MaxBytes +
              " V2 bytes, " + inventory.files + "/" + OpenIvmSnapshotArchive.v2MaxEntries +
              " V2 files, largest stores (bytes) " + largest
          )
        }
        def beforeCopy(file: File): Unit = {
          val hook = beforeLocalFileCopyHookForTesting
          if (hook != null) hook(file)
        }
        def packIncremental(): PackedArchive = {
          val base = confirmed.filter(_ => storeReuseEnabled(spark))
          // A table file of a changed store, inline or stored, keeps its entry when it is the same file on disk, by
          // file key, modification time and size, as the one whose bytes publication or restore verified: a
          // checkpoint links the live file, and RocksDB never rewrites one. A recreated store or a copy has other
          // files. A known RocksDB identity that differs also refuses reuse. Without that evidence the file is read.
          def reuseTable(name: String, length: Long): Option[OpenIvmIncrementalSnapshot.Listed] =
            for {
              previous <- base
              owner    <- ownerOf(name, previous.stores.keySet)
              if TableFileName.pattern.matcher(name.substring(owner.length + 1)).matches()
              if previous.stores(owner).identity.forall(id => stores.get(owner).flatMap(_.identity).forall(_ == id))
              signature <- previous.tables.get(name)
              if fileSignature(capture.toPath.resolve(name)).contains(signature)
              listed <- previous.inventory.files.get(name)
              if listed.length == length
            } yield listed
          val (checksum, contents) = OpenIvmIncrementalSnapshot.packInventory(
            capture,
            files,
            archive,
            objects.get,
            beforeCopy,
            carriedFiles,
            reuseTable,
            remember = FeatureGate.stateSyncConfirmedReuseEnabled(spark)
          )
          val owners = stores.keySet
          val tables = contents.files.keysIterator
            .filter(tableOf(_, owners))
            .flatMap { name =>
              val signature =
                if (carriedFiles.contains(name)) confirmed.flatMap(_.tables.get(name))
                else fileSignature(capture.toPath.resolve(name))
              signature.map(name -> _)
            }
            .toMap
          PackedArchive(
            checksum,
            archive.length(),
            capturedMutationGeneration,
            capturedEvidence,
            inventory,
            objects,
            Some(contents),
            stores,
            tables
          )
        }
        // An application that started with incremental publication off asked for V2. Say why it still gets V3.
        def stillV3(reason: String): Unit =
          if (FeatureGate.stateSyncIncrementalDisabled(spark))
            log.warn(
              s"openivm state-sync: publishing V3, not the V2 that ${FeatureGate.StateSyncIncrementalEnabledKey}=false " +
                s"asks for, since $reason; a build without V3 cannot read this root"
            )
        val result =
          if (requiresV3) packIncremental()
          else if (objects.isDefined && inventory.exceedsV2) {
            stillV3(
              s"its ${inventory.bytes} bytes in ${inventory.files} files exceed the V2 limits of " +
                s"${OpenIvmSnapshotArchive.v2MaxBytes} bytes and ${OpenIvmSnapshotArchive.v2MaxEntries} files"
            )
            packIncremental()
          } else
            try {
              val checksum = OpenIvmSnapshotArchive.pack(capture, files, archive, beforeCopy, Some(inventory))
              PackedArchive(checksum, archive.length(), capturedMutationGeneration, capturedEvidence, inventory, None)
            } catch {
              // Even when the expanded inventory fits, incompressible bytes plus ZIP framing can cross the cap.
              case _: OpenIvmSnapshotArchive.ArchiveTooLarge if objects.isDefined =>
                stillV3("its V2 archive would exceed the V2 size limit")
                Files.deleteIfExists(archive.toPath)
                packIncremental()
            }
        trace.markArchive(result.archiveBytes, result.objects)
        result
      }
      val onCommitted = () => {
        published = true
        packed.mutationGeneration.foreach(OpenIvmStateBarrier.committedCut(spark, _))
        if (OpenIvmStateBarrier.publicationCutsEnabled(spark))
          for {
            state   <- backup.filterNot(_.stopped)
            covered <- packed.mutationGeneration
          } {
            val previous  = state.committedCut
            val directory = if (packed.contents.isEmpty) Some(capture) else None
            state.committedCut = Some(CommittedCut(generation, covered, stores, directory))
            retainedCapture = directory.nonEmpty
            previous.flatMap(_.directory).foreach(deleteStagedTree)
          }
        else backup.foreach(_.discardCommittedCut())
        // V3 collection can still invalidate this generation before publishOnce returns.
        if (packed.contents.isEmpty) OpenIvmStateBarrier.publishedEvidence(spark, packed.evidenceGeneration)
        lastPublicationNanos.put(canonicalLocalRoot(spark), System.nanoTime() - publicationStarted)
        coveredLegacyDrop.foreach { case (state, ticket) => legacyDrops.remove(state, ticket) }
        coveredGuardedDrop.foreach { case (state, ticket) => state.pendingDrop.compareAndSet(ticket, null) }
        backup.foreach { state =>
          coveredCleanups.foreach { cleanup =>
            try {
              cleanup()
              state.dropCleanups.remove(cleanup)
            } catch {
              case NonFatal(error) => log.warn("openivm state-sync: published DROP cleanup failed", error)
            }
          }
        }
        val afterCommitHook = afterSnapshotCommitHookForTesting
        if (afterCommitHook != null) afterCommitHook()
        if (reuse) outcomes.foreach { case (path, outcome) =>
          val digest = java.security.MessageDigest
            .getInstance("SHA-256")
            .digest(path.getBytes(StandardCharsets.UTF_8))
            .map(byte => f"${byte & 0xff}%02x")
            .mkString
          log.info(s"openivm state-sync: checkpoint generation=$generation store=$digest outcome=${outcome.outcome}")
        }
        if (reuse) outcomes.foreach(_._2.retain.foreach(_()))
      }
      consume(archive, packed, onCommitted)
    } finally {
      if (reuse && !published)
        log.warn(s"openivm state-sync: checkpoint generation=$generation outcome=failed_publication")
      try Files.deleteIfExists(archive.toPath)
      finally {
        backup.filter(_.stopped).foreach(_.discardCommittedCut())
        if (!retainedCapture || backup.exists(_.stopped)) deleteStagedTree(capture)
      }
    }
  }

  // A retried rename can lose the success response. Only the exact generation, length and
  // digest at the intended destination prove the decision. The post-commit fence still runs.
  private[rocksdb] def promoteCommit(fs: FileSystem, pending: Path, committed: Path, record: Array[Byte]): Unit =
    try {
      if (!fs.rename(pending, committed))
        throw new java.io.IOException(s"openivm state-sync: cannot publish snapshot commit $committed")
    } catch {
      case failure: java.io.IOException if !Thread.currentThread().isInterrupted =>
        val matches =
          try {
            val input = fs.open(committed)
            try java.util.Arrays.equals(input.readNBytes(record.length + 1), record)
            finally input.close()
          } catch {
            case error: java.io.IOException =>
              if (error ne failure) failure.addSuppressed(error)
              false
          }
        if (!matches) throw failure
    }

  private def publishSnapshot(
      spark: SparkSession,
      uri: String,
      fs: FileSystem,
      controlRoot: Path,
      commitRoot: Path,
      remoteRoot: Path,
      generation: String,
      archive: File,
      packed: PackedArchive,
      trace: BackupPassTrace,
      onCommitted: () => Unit,
      writer: Option[StateSyncWriterLease],
      namedUnder: Option[Long],
      publishStarted: Long
  ): Unit = {
    val incremental  = packed.objects.isDefined
    val archiveBytes = packed.archiveBytes
    val checksum     = packed.checksum
    val version      = if (incremental) "V3" else "V2"
    val remoteArchive =
      new Path(remoteRoot, if (incremental) OpenIvmIncrementalSnapshot.ManifestName else "snapshot.zip")
    val copyHook = copyLocalFileHookForTesting
    trace.measure("spark.backup.upload", "durability") {
      if (copyHook != null) copyHook(fs, archive, remoteArchive)
      else fs.copyFromLocalFile(false, true, new Path(archive.getAbsolutePath), remoteArchive)
      OpenIvmSnapshotArchive.checkInterrupted()
      val remoteBytes = fs.getFileStatus(remoteArchive).getLen
      if (remoteBytes != archiveBytes)
        throw new java.io.IOException("openivm state-sync: uploaded archive length mismatch")
      if (incremental)
        OpenIvmSnapshotObjects.verified(fs, remoteArchive, OpenIvmSnapshotObjects.Ref(remoteBytes.toInt, checksum))
      trace.markUploaded(remoteBytes + packed.objects.fold(0L)(_.uploadedBytes))
    }
    // Every publication carries the writer's fencing token beside its archive.
    writer.foreach(lease => writeWriterMarker(fs, remoteRoot, lease))
    val pendingCommit = new Path(commitRoot, s".$generation.pending")
    val committed     = new Path(commitRoot, s"$generation.commit")
    trace.measure("spark.backup.commit", "durability") {
      val record = s"OPENIVM_STATE_SNAPSHOT_$version\n$generation\n$archiveBytes\n$checksum\n"
        .getBytes(StandardCharsets.UTF_8)
      val output = fs.create(pendingCommit, false)
      try output.write(record)
      finally output.close()
      val commitHook = beforeSnapshotCommitHookForTesting
      if (commitHook != null) commitHook()
      OpenIvmSnapshotArchive.checkInterrupted()
      writer.foreach { lease =>
        try {
          lease.beforeCommit()
          // Only the tenure that named the generation may commit it: a writer that took the lease again since then may
          // follow a generation that another tenure named above this one.
          namedUnder.filter(_ != lease.tenure).foreach { named =>
            throw StateSyncWriterException.leaseLost(
              lease.root,
              named,
              s"it took the lease again, with token ${lease.tenure}, after it named generation $generation",
              None,
              "Nothing was published."
            )
          }
        } catch {
          case refused: StateSyncWriterException =>
            // Restore could otherwise adopt the recorded upload as an interrupted first publication.
            try fs.delete(pendingCommit, false)
            catch { case NonFatal(error) => log.warn(s"openivm state-sync: cannot delete $pendingCommit: $error") }
            throw refused
        }
      }
      promoteCommit(fs, pendingCommit, committed, record)
      recordLineage(OpenIvmStateBarrier.root(spark), uri, Some(generation), incremental)
      val key = lineageKey(OpenIvmStateBarrier.root(spark), uri)
      packed.contents match {
        case Some(contents) =>
          confirmedGenerations.put(
            key,
            Confirmed(spark.sparkContext.applicationId, generation, contents, packed.stores, packed.tables)
          )
        case None => confirmedGenerations.remove(key)
      }
      // A committed generation references these objects again, so an earlier finding that they were unreferenced no
      // longer counts: collection must see them unreferenced anew, and then wait the whole grace period.
      Option(collectionMarks.get(controlRoot.toString)).foreach { marks =>
        packed.objects.foreach(_.references.foreach(ref => marks.remove(ref.name)))
      }
      // No mark left names an object this generation references, so the marks stay proven across it.
      collectionAnchors.compute(
        controlRoot.toString,
        (_, anchor) => Option(anchor).getOrElse(CollectionAnchor.Empty).committed(generation)
      )
      OpenIvmStateBarrier.verifiedPublication(spark, Some(generation))
      trace.markPublished()
      writer.foreach(lease => namedUnder.fold(lease.afterCommit(generation))(lease.afterCommit(generation, _)))
      packed.objects.foreach(_.committed())
    }
    onCommitted()
    longestPublicationMs.accumulateAndGet(
      (System.nanoTime() - publishStarted) / 1000000L,
      (a: Long, b: Long) => math.max(a, b)
    )
    packed.objects.foreach { objects =>
      lastObjectsForTesting =
        Some(ObjectMetrics(objects.uploadedObjects, objects.objectStatusCalls, objects.readBackBytes))
    }
    val detail = packed.objects.fold("") { objects =>
      s" uploaded_objects=${objects.uploadedObjects} uploaded_object_bytes=${objects.uploadedBytes}" +
        s" reused_objects=${objects.reusedObjects} reused_bytes=${objects.reusedBytes}" +
        s" object_read_back_bytes=${objects.readBackBytes} object_status_calls=${objects.objectStatusCalls}" +
        s" object_io_nanos=${objects.objectIoNanos} carried_stores=${packed.stores.size}"
    }
    log.info(
      s"openivm state-sync: published $version snapshot $generation at $uri" +
        s" captured_files=${packed.inventory.files} captured_bytes=${packed.inventory.bytes}" +
        s" v2_max_files=${OpenIvmSnapshotArchive.v2MaxEntries} v2_max_bytes=${OpenIvmSnapshotArchive.v2MaxBytes}" +
        s" archive_bytes=$archiveBytes$detail"
    )
    val deletionSetting = FeatureGate.stateSyncObjectDeletionSetting(spark)
    // Only the writer lease fences a delete, so without one objects stay unless the operator sets deletion.
    val deleteObjects = deletionSetting.getOrElse(writer.isDefined)
    if (incremental && deletionSetting.isEmpty && writer.isEmpty && unfencedDestinations.add(controlRoot.toString))
      log.warn(
        s"openivm state-sync: keeping the V3 objects no generation references at $uri, since no writer lease " +
          s"fences their deletion; set ${FeatureGate.StateSyncObjectDeletionEnabledKey}=true if only one " +
          "application at a time writes this root"
      )
    val pruneStarted = trace.beginPhase("spark.backup.prune", "lifecycle")
    val pruned = pruneGenerations(
      fs,
      controlRoot,
      FeatureGate.stateSyncRetainGenerations(spark),
      writer,
      collectionGraceMs(spark),
      Some(lineageKey(OpenIvmStateBarrier.root(spark), uri)),
      deleteObjects
    )
    trace.markPruned(pruned)
    trace.endPhase(
      pruneStarted,
      if (pruned.failure.isDefined) "failed" else "success",
      counts = Map("deleted_paths" -> pruned.deletedPaths, "deleted_objects" -> pruned.deletedObjects) ++
        pruned.census.fold(Map.empty[String, Long])(censusCounts),
      error = pruned.failure
    )
  }

  private def censusCounts(census: ObjectCensus): Map[String, Long] = Map(
    "listed_objects"            -> census.objects,
    "listed_object_bytes"       -> census.bytes,
    "unreferenced_objects"      -> census.unreferencedObjects,
    "unreferenced_object_bytes" -> census.unreferencedBytes
  )

  // Explicit guarded entry points; there is no configured OneLake transport or legacy fallback.
  private[rocksdb] def publishGuarded(
      spark: SparkSession,
      generation: GuardedSnapshotDecisions.Generation,
      store: GuardedSnapshotDecisions.ArchiveStore
  ): Unit =
    publishGuardedWithTrace(spark, generation, store, new BackupPassTrace(Seq.empty, "synchronous", ""))

  private def publishGuardedWithTrace(
      spark: SparkSession,
      generation: GuardedSnapshotDecisions.Generation,
      store: GuardedSnapshotDecisions.ArchiveStore,
      trace: BackupPassTrace,
      backup: Option[BackupState] = None
  ): Unit = {
    store.verifyNamespace()
    val local = localRoot(spark)
    withPackedSnapshot(spark, local, generation.value, trace, backup, objects = None, incremental = false) {
      (archive, packed, onCommitted) =>
        val length = packed.archiveBytes
        val digest = packed.checksum
        val receipt = trace.measure("spark.backup.upload", "durability") {
          val uploaded = store.sealUpload(generation, archive, length, digest)
          trace.markUploaded(uploaded.bytes)
          uploaded
        }
        if (receipt.generation != generation || receipt.bytes != length || receipt.sha256 != digest)
          throw new java.io.IOException("openivm state-sync: guarded upload receipt does not match local archive")
        val commitHook = beforeSnapshotCommitHookForTesting
        if (commitHook != null) commitHook()
        OpenIvmSnapshotArchive.checkInterrupted()
        trace.measure("spark.backup.commit", "durability") {
          new GuardedSnapshotDecisions(store).publish(receipt)
          trace.markPublished()
        }
        onCommitted()
    }
  }

  private[rocksdb] def restoreGuarded(
      spark: SparkSession,
      store: GuardedSnapshotDecisions.ArchiveStore
  ): Option[GuardedSnapshotDecisions.Generation] =
    OpenIvmStateBarrier.withCapture(spark) {
      val selected = new GuardedSnapshotDecisions(store).latestPublished()
      val local    = localRoot(spark)
      if (hasLocalStateFiles(local))
        throw new java.io.IOException("openivm state-sync: guarded restore requires an empty local state root")
      selected.map { receipt =>
        installSnapshot(local) { staged =>
          extractPackedArchive(receipt.bytes -> receipt.sha256, staged)(archive =>
            store.copyExactArchive(receipt, archive)
          )
          listLocalFiles(staged).iterator
            .map(f => staged.toPath.relativize(f.toPath).iterator().asScala.mkString("/"))
            .collect { case StoreFile(db, _) => db }
            .toSet[String]
            .toVector
            .sorted
            .foreach { db =>
              OpenIvmSnapshotArchive.checkInterrupted()
              StateSyncWriterException.readStore(store.canonicalRoot, db, Some(receipt.generation.value)) {
                validateRestoredStore(staged, db)
              }
              ()
            }
        }
        receipt.generation
      }
    }

  /** Delete committed generations older than the newest `retain`, then snapshots and pending
    * commit markers older than every retained generation, which interrupted publishes left behind.
    * A generation is unpublished before its archive is deleted, so restore never selects it. At
    * most [[MaxPrunedPerPublish]] entries go per publish, so a large backlog never stalls one.
    * V3 objects go as [[collectObjects]] describes. With a writer lease, nothing is deleted before
    * the lease is confirmed.
    */
  private[rocksdb] def pruneGenerations(
      fs: FileSystem,
      controlRoot: Path,
      retain: Int,
      writer: Option[StateSyncWriterLease],
      graceMs: Long,
      confirmedKey: Option[String] = None,
      deleteObjects: Boolean = false
  ): PruneResult = {
    var deletedPaths = 0L
    try {
      val commitRoot    = new Path(controlRoot, "commits")
      val snapshotsRoot = new Path(controlRoot, "snapshots")
      val committed = fs
        .listStatus(commitRoot)
        .toSeq
        .filter(status => status.isFile && status.getPath.getName.endsWith(".commit"))
        .map(_.getPath.getName.stripSuffix(".commit"))
        .sorted
      val retained = committed.takeRight(retain)
      val expired  = committed.dropRight(retain).take(MaxPrunedPerPublish)
      if (expired.nonEmpty) writer.foreach(_.beforeDelete())
      expired.foreach { generation =>
        if (fs.delete(new Path(commitRoot, s"$generation.commit"), false)) deletedPaths += 1
        if (fs.delete(new Path(snapshotsRoot, generation), true)) deletedPaths += 1
      }
      val budget = MaxPrunedPerPublish - expired.size
      if (budget > 0) retained.headOption.foreach { oldestRetained =>
        val staleSnapshots = fs
          .listStatus(snapshotsRoot)
          .toSeq
          .filter(status => status.isDirectory && status.getPath.getName < oldestRetained)
          .map(_.getPath)
        val stalePending = fs
          .listStatus(commitRoot)
          .toSeq
          .filter { status =>
            val name = status.getPath.getName
            name.startsWith(".") && name.endsWith(".pending") && name.stripPrefix(".") < oldestRetained
          }
          .map(_.getPath)
        val stale = (staleSnapshots ++ stalePending).take(budget)
        if (stale.nonEmpty) writer.foreach(_.beforeDelete())
        stale.foreach { path =>
          if (fs.delete(path, true)) deletedPaths += 1
        }
      }
      val collected = collectObjects(fs, controlRoot, retained, retain, writer, graceMs, confirmedKey, deleteObjects)
      deletedPaths += collected.objects + collected.directories
      PruneResult(deletedPaths, None, collected.objects, collected.census)
    } catch {
      case NonFatal(error) =>
        log.warn(s"openivm state-sync: cannot prune old snapshot generations: $error")
        PruneResult(deletedPaths, Some(error))
    }
  }

  // The least time an object stays unreferenced before it is deleted: an application that began restoring a
  // generation while it was the newest can still read it.
  private val ObjectGraceMs = 30L * 60L * 1000L
  private val ClockSkewMs   = 5L * 60L * 1000L
  // How old a staged upload must be before it is deleted. An upload in flight is younger.
  private val StaleUploadMs = 24L * 60L * 60L * 1000L
  // How often a destination's objects are listed for those no generation references.
  private val ObjectListingMs                                   = 60L * 60L * 1000L
  private val MaxObjectDeletesPerPublish                        = 1024
  private val DeleteBatch                                       = 256
  private val DeleteParallelism                                 = 8
  @volatile private var objectGraceMsForTesting: Option[Long]   = None
  @volatile private var objectListingMsForTesting: Option[Long] = None
  @volatile private var maxObjectDeletesForTesting: Option[Int] = None
  @volatile private var collectionClockForTesting: () => Long   = null
  private val longestPublicationMs                              = new java.util.concurrent.atomic.AtomicLong(0L)
  private val objectListings                                    = new ConcurrentHashMap[String, java.lang.Long]()
  // Destinations whose V3 objects stay because no writer lease fences their deletion, once warned about.
  private val unfencedDestinations = ConcurrentHashMap.newKeySet[String]()
  // Objects found unreferenced, by destination, with when each was first found so.
  private val collectionTenures = new ConcurrentHashMap[String, Option[Long]]()
  private val collectionMarks   = new ConcurrentHashMap[String, ConcurrentHashMap[String, java.lang.Long]]()
  // The marks, by destination, taken from a collection record: another application's clock dated them.
  private val collectionInherited = new ConcurrentHashMap[String, java.util.Set[String]]()

  /** How far a destination's collection marks are proven: through `verified`, the newest committed generation when a
    * collection pass last read what every retained generation references, and through each generation this tenure
    * committed after it (`own`), whose commit dropped every mark naming an object it references. A generation another
    * writer committed above `verified` leaves them unproven past it (`foreign`) until a pass reads the references again.
    * `recorded` is the generation that the destination's collection record names.
    */
  private final case class CollectionAnchor(
      verified: Option[String],
      own: Set[String],
      foreign: Boolean,
      recorded: Option[String]
  ) {
    def committed(generation: String): CollectionAnchor = copy(own = own + generation)
  }
  private object CollectionAnchor {
    val Empty: CollectionAnchor = CollectionAnchor(None, Set.empty, foreign = false, None)
  }
  private val collectionAnchors = new ConcurrentHashMap[String, CollectionAnchor]()

  // A destination's collection record keeps its marks, proven through the generation it names, for the applications
  // that take the root over after this one, so an object's age does not restart with each writer (#730).
  private val CollectionRecordName     = "collection-marks"
  private val CollectionRecordFormat   = "OPENIVM_COLLECTION_MARKS_V1"
  private val MaxRecordedMarks         = 65536
  private val MaxCollectionRecordBytes = 16L * 1024L * 1024L

  /** Collection marks, by object name, proven through the committed generation `generation`. */
  private[rocksdb] final case class CollectionRecord(generation: String, marks: Map[String, Long])

  private[rocksdb] def writeCollectionRecord(fs: FileSystem, controlRoot: Path, record: CollectionRecord): Unit = {
    val body = new StringBuilder(CollectionRecordFormat)
    body.append('\n').append(record.generation).append('\n').append(record.marks.size).append('\n')
    record.marks.toVector.sortBy(_._1).foreach { case (name, since) =>
      body.append(name).append(' ').append(since).append('\n')
    }
    val bytes  = body.toString.getBytes(StandardCharsets.UTF_8)
    val output = fs.create(new Path(controlRoot, CollectionRecordName), true)
    try {
      output.write(bytes)
      output.write((OpenIvmSnapshotObjects.sha256(bytes) + "\n").getBytes(StandardCharsets.UTF_8))
    } finally output.close()
  }

  /** The destination's collection record, or `None` when it is missing, oversized, torn or altered: collection then
    * dates its marks from the retained generations alone.
    */
  private[rocksdb] def readCollectionRecord(fs: FileSystem, controlRoot: Path): Option[CollectionRecord] =
    try {
      val path   = new Path(controlRoot, CollectionRecordName)
      val length = fs.getFileStatus(path).getLen
      if (length > MaxCollectionRecordBytes) None
      else {
        val input = fs.open(path)
        val bytes =
          try input.readNBytes(length.toInt + 1)
          finally input.close()
        val text  = new String(bytes, StandardCharsets.UTF_8)
        val lines = text.split("\n", -1).toVector
        lines.lift(2).filter(_.matches("[0-9]{1,9}")).map(_.toInt).filter(n => lines.length == n + 5).flatMap { n =>
          val digest = lines(n + 3)
          val body   = text.substring(0, text.length - digest.length - 1)
          val marks = lines.slice(3, n + 3).flatMap { line =>
            line.split(' ') match {
              case Array(name, since)
                  if (StoredObject.pattern.matcher(name).matches() || StagedObject.pattern.matcher(name).matches()) &&
                    since.matches("[0-9]{1,18}") =>
                Some(name -> since.toLong)
              case _ => None
            }
          }
          val valid = lines.head == CollectionRecordFormat && GenerationName.pattern.matcher(lines(1)).matches() &&
            lines.last.isEmpty && marks.size == n &&
            digest == OpenIvmSnapshotObjects.sha256(body.getBytes(StandardCharsets.UTF_8))
          if (valid) Some(CollectionRecord(lines(1), marks.toMap)) else None
        }
      }
    } catch {
      case _: FileNotFoundException                    => None
      case interrupted: java.io.InterruptedIOException => throw interrupted
      case NonFatal(error) =>
        log.warn(s"openivm state-sync: ignoring the collection record at $controlRoot: $error")
        None
    }
  // An object's directory: its publication's namespace, or, in the shared namespace of builds before namespaces, the
  // first two characters of its digest.
  private val ObjectDirectory  = ("[0-9a-f]{2}|" + OpenIvmSnapshotObjects.Namespace.regex).r
  private val StoredObject     = ("(?:" + ObjectDirectory.regex + ")/[0-9a-f]{64}").r
  private val NamespacedObject = (OpenIvmSnapshotObjects.Namespace.regex + "/[0-9a-f]{64}").r
  private val StagedObject     = ("(?:" + ObjectDirectory.regex + """)/\.[0-9a-f-]{36}\.pending""").r

  private def collectionTime(): Long = {
    val clock = collectionClockForTesting
    if (clock == null) System.currentTimeMillis() else clock()
  }

  private def listingCurrent(destination: String, now: Long): Boolean = {
    val last = objectListings.get(destination)
    last != null && now >= last && now - last < objectListingMsForTesting.getOrElse(ObjectListingMs)
  }

  /** How long an object must stay unreferenced before it is deleted: at least [[ObjectGraceMs]], and long enough
    * for a writer whose lease ended to notice, for the longest publication seen here to finish, and for clocks to
    * disagree.
    */
  private def collectionGraceMs(spark: SparkSession): Long =
    objectGraceMsForTesting.getOrElse(
      math.max(ObjectGraceMs, FeatureGate.stateSyncWriterLeaseTtlMs(spark) + longestPublicationMs.get() + ClockSkewMs)
    )

  /** What one pass of [[collectObjects]] deleted, and what its listing, if one ran, found. */
  private final case class Collected(objects: Long, directories: Long, census: Option[ObjectCensus])

  /** Deletes the V3 objects that no retained generation and no newer snapshot references. Objects are found by
    * listing the destination at most once per [[ObjectListingMs]], and marked with a time since which no newest
    * generation can have referenced them. A marked object is deleted only once that time is `graceMs` past and it is
    * still unreferenced, at most [[MaxObjectDeletesPerPublish]] per publish, so a reader of a recently replaced
    * generation can finish. A publish with no listing due and no mark old enough reads nothing.
    *
    * No delete, however late it lands, removes an object that a later generation references, even when this writer
    * stalls after it confirms its lease and another application takes the root over. Each deleted name was listed
    * while this writer held the lease, and no retained generation referenced it then. A later publication writes new
    * objects only into a namespace named after its own generation, never under an existing name, and reuses only
    * objects of the generation it descends from. That generation was the newest when the listing ran, or descends from
    * it through publications that each kept only objects of the one before or wrote their own; every object it keeps
    * was thus referenced at the listing. The lease is still confirmed before each batch of deletes, so a writer that
    * knows it lost the root deletes nothing. A listing also removes the object directories it finds empty.
    *
    * With deletion enabled, the marks also go into the destination's collection record, with the generation they are
    * proven through, at each listing and before that generation leaves the `retain - 1` newest: a later application's
    * first publication retains it then. A listing takes a recorded mark when it is earlier than the one it would make
    * and the recorded generation is still retained. Every generation that was the newest since the record proved its
    * marks is then retained too, and the listing found the object unreferenced by each of them, so the object has
    * stayed unreferenced since that mark however often the writer changed (#730). Another application's clock dated
    * the mark, so such an object waits clock skew longer.
    */
  private def collectObjects(
      fs: FileSystem,
      controlRoot: Path,
      retained: Seq[String],
      retain: Int,
      writer: Option[StateSyncWriterLease],
      graceMs: Long,
      confirmedKey: Option[String],
      deleteObjects: Boolean
  ): Collected = {
    val objectsRoot = new Path(controlRoot, "objects-v3")
    val destination = controlRoot.toString
    val now         = collectionTime()
    val marks       = collectionMarks.computeIfAbsent(destination, _ => new ConcurrentHashMap[String, java.lang.Long]())
    val listing     = !listingCurrent(destination, now)
    // Without deletion enabled, only stale staged uploads go: no generation references them. An object of the shared
    // namespace stays, since a build before namespaces may still reuse it.
    def deletable(name: String): Boolean =
      StagedObject.pattern
        .matcher(name)
        .matches() || (deleteObjects && NamespacedObject.pattern.matcher(name).matches())
    val inherited = collectionInherited.computeIfAbsent(destination, _ => ConcurrentHashMap.newKeySet[String]())
    // A mark taken from a collection record waits clock skew longer: another application's clock dated it.
    def ripe(name: String, mark: Long): Boolean =
      mark < now && now - mark >= graceMs + (if (inherited.contains(name)) ClockSkewMs else 0L)
    val anchor = collectionAnchors.getOrDefault(destination, CollectionAnchor.Empty)
    val newest = retained.lastOption
    // Only another writer's generation above the proven one can reference a marked object.
    var foreign = anchor.foreign || retained.exists(g => anchor.verified.exists(g > _) && !anchor.own.contains(g))
    var proven  = if (foreign) anchor.verified else anchor.verified.map(v => newest.filter(_ > v).getOrElse(v))
    def remember(listed: Boolean): Unit = {
      var recorded = anchor.recorded
      proven.filter(g => deleteObjects && !marks.isEmpty && retained.contains(g)).foreach { generation =>
        if (listed || !recorded.exists(retained.takeRight(math.max(1, retain - 1)).contains))
          try {
            val kept = marks
              .entrySet()
              .asScala
              .iterator
              .map(entry => entry.getKey -> entry.getValue.longValue)
              .toVector
              .sortBy(_._2)
              .take(MaxRecordedMarks)
              .toMap
            writeCollectionRecord(fs, controlRoot, CollectionRecord(generation, kept))
            recorded = Some(generation)
          } catch {
            case interrupted: java.io.InterruptedIOException => throw interrupted
            case NonFatal(error) =>
              log.warn(s"openivm state-sync: cannot record the collection marks at $controlRoot: $error")
          }
      }
      val own = if (proven == newest) Set.empty[String] else anchor.own.filter(retained.contains)
      collectionAnchors.put(destination, CollectionAnchor(proven, own, foreign, recorded))
      ()
    }
    if (!listing && !marks.entrySet().asScala.exists(entry => ripe(entry.getKey, entry.getValue))) {
      remember(listed = false)
      return Collected(0L, 0L, None)
    }
    // Stop trusting the confirmed generation when `lost` holds for it, so the next publication checks each object of
    // it that it keeps, and uploads afresh what is missing or damaged.
    def distrust(reason: => String)(lost: Confirmed => Boolean): Unit =
      for {
        key       <- confirmedKey
        confirmed <- Option(confirmedGenerations.get(key))
        if confirmed.trusted && lost(confirmed)
        if confirmedGenerations.replace(key, confirmed, confirmed.copy(trusted = false))
      } log.warn(s"openivm state-sync: generation ${confirmed.generation} at $controlRoot $reason")
    if (!fs.exists(objectsRoot)) {
      distrust("references objects, but no object is left")(_.inventory.objects.nonEmpty)
      remember(listed = false)
      return Collected(0L, 0L, None)
    }
    val snapshotsRoot = new Path(controlRoot, "snapshots")
    val live          = scala.collection.mutable.HashSet.empty[String]
    val unreadable    = scala.collection.mutable.ArrayBuffer.empty[(String, java.io.IOException)]
    // A page that cannot be read leaves the live set unknown, so nothing is deleted.
    def keep(snapshot: Path, digest: String): Unit =
      try OpenIvmIncrementalSnapshot.references(fs, controlRoot, snapshot, digest)(ref => live += ref.name)
      catch {
        case error: java.io.IOException if !error.isInstanceOf[java.io.InterruptedIOException] =>
          unreadable += snapshot.getName -> error
      }
    val commitTimes = retained.flatMap { generation =>
      try {
        val commit = fs.getFileStatus(new Path(new Path(controlRoot, "commits"), s"$generation.commit"))
        readCommitRecord(fs, commit, generation)
          .filter(_.incremental)
          .foreach(proof => keep(new Path(snapshotsRoot, generation), proof.digest))
        Some(commit.getModificationTime)
      } catch {
        case error: java.io.IOException if !error.isInstanceOf[java.io.InterruptedIOException] =>
          unreadable += generation -> error
          None
      }
    }
    // No generation committed since the oldest retained one references an unreferenced object, so no newest
    // generation has referenced it since that commit, give or take clock skew. A commit record is renamed into place
    // just after it is written. The later of that and the object's own write also keeps a fresh upload of an
    // unfinished publication for a whole grace period. A new application thus collects at once what an earlier one
    // replaced long enough ago.
    def unusedSince(written: Long): java.lang.Long =
      math.min(now, math.max(commitTimes.headOption.getOrElse(now), written) + ClockSkewMs)
    // A newer snapshot, committed or not, may be a writer's publication in progress or a recorded first upload.
    fs.listStatus(snapshotsRoot)
      .iterator
      .map(_.getPath)
      .filter(snapshot => !retained.contains(snapshot.getName) && retained.headOption.forall(snapshot.getName > _))
      .foreach { snapshot =>
        val manifest = new Path(snapshot, OpenIvmIncrementalSnapshot.ManifestName)
        if (fs.exists(manifest)) {
          val input = fs.open(manifest)
          val bytes =
            try input.readNBytes(OpenIvmIncrementalSnapshot.RootBytes + 1)
            finally input.close()
          keep(snapshot, OpenIvmSnapshotObjects.sha256(bytes))
        }
      }
    // A page that cannot be read leaves the live set unknown: nothing is marked or deleted. A lost page of an older
    // generation leaves the confirmed one alone, whose own pages were all read, and the listing still checks its
    // objects.
    val blind = unreadable.headOption.map(_._2)
    blind.foreach { error =>
      distrust(s"references objects that cannot be read: $error")(confirmed =>
        unreadable.exists(_._1 == confirmed.generation)
      )
    }
    var census = Option.empty[ObjectCensus]
    val empty  = scala.collection.mutable.ArrayBuffer.empty[Path]
    if (listing) {
      val recorded =
        if (!deleteObjects || blind.nonEmpty) Map.empty[String, Long]
        else
          readCollectionRecord(fs, controlRoot)
            .filter(record => retained.contains(record.generation))
            .fold(Map.empty[String, Long])(_.marks)
      val unreferenced = scala.collection.mutable.HashSet.empty[String]
      val present      = scala.collection.mutable.HashMap.empty[String, Long]
      val occupied     = scala.collection.mutable.HashSet.empty[String]
      var unusedCount  = 0L
      var unusedBytes  = 0L
      val it           = fs.listFiles(objectsRoot, true)
      while (it.hasNext) {
        val status = it.next()
        val name   = relativize(objectsRoot, status.getPath)
        val stored = StoredObject.pattern.matcher(name).matches()
        occupied += name.takeWhile(_ != '/')
        if (stored) present.put(name, status.getLen)
        if (stored && !live.contains(name)) {
          unusedCount += 1
          unusedBytes += status.getLen
        }
        // Only what a later pass may delete is marked: an aged mark makes every publication run collection.
        if (blind.isEmpty && deletable(name)) {
          if (
            (stored && !live.contains(name)) ||
            (StagedObject.pattern.matcher(name).matches() && now - status.getModificationTime >= StaleUploadMs)
          ) {
            unreferenced += name
            val found   = unusedSince(status.getModificationTime)
            val earlier = recorded.get(name).filter(_ < found.longValue)
            if (marks.putIfAbsent(name, earlier.fold(found)(mark => java.lang.Long.valueOf(mark))) == null)
              earlier.foreach(_ => inherited.add(name))
          }
        }
      }
      // Reuse skips the status call for objects the confirmed generation names: only the collector deletes objects,
      // and never one a retained generation references. If something else removed or resized one, stop trusting that
      // generation.
      distrust("references objects that are missing or resized")(
        _.inventory.objects.exists(ref => !present.get(ref.name).contains(ref.length.toLong))
      )
      if (blind.isEmpty) {
        marks.keySet().retainAll(unreferenced.asJava)
        inherited.retainAll(marks.keySet())
        census = Some(ObjectCensus(present.size.toLong, present.valuesIterator.sum, unusedCount, unusedBytes))
        // Only a publication writes into its namespace, so a namespace found empty stays so, unless that publication,
        // which lost the lease, still uploads. Prefixes of the shared namespace stay.
        fs.listStatus(objectsRoot).foreach { status =>
          val name = status.getPath.getName
          if (status.isDirectory && OpenIvmSnapshotObjects.Namespace.pattern.matcher(name).matches() && !occupied(name))
            empty += status.getPath
        }
      }
    } else if (blind.isEmpty) marks.keySet().removeIf(name => live.contains(name))
    blind.foreach(error => throw error)
    if (listing) objectListings.put(destination, now)
    proven = newest.orElse(proven)
    foreign = false
    val due = marks
      .entrySet()
      .asScala
      .iterator
      .filter(entry => ripe(entry.getKey, entry.getValue) && !live.contains(entry.getKey))
      .map(_.getKey)
      .filter(deletable)
      .toVector
      .sorted
      .take(maxObjectDeletesForTesting.getOrElse(MaxObjectDeletesPerPublish))
    var deleted = 0L
    due.grouped(DeleteBatch).foreach { batch =>
      writer.foreach(_.beforeDelete())
      val pool = java.util.concurrent.Executors.newFixedThreadPool(math.min(DeleteParallelism, batch.size))
      val results = batch.map { name =>
        name -> pool.submit(new java.util.concurrent.Callable[Boolean] {
          override def call(): Boolean = fs.delete(new Path(objectsRoot, name), false)
        })
      }
      try
        results.foreach { case (name, result) =>
          if (result.get()) deleted += 1
          marks.remove(name)
        }
      finally {
        // Cancel what has not started and wait for every delete already sent, even on failure or interruption, so
        // none is still running when this publication returns.
        results.foreach(_._2.cancel(false))
        pool.shutdown()
        var interrupted = false
        while (!pool.isTerminated)
          try pool.awaitTermination(1L, java.util.concurrent.TimeUnit.SECONDS)
          catch { case _: InterruptedException => interrupted = true }
        if (interrupted) Thread.currentThread().interrupt()
      }
    }
    // An empty directory holds no object. A writer that still uploads into it creates it again.
    var removed = 0L
    if (empty.nonEmpty) {
      writer.foreach(_.beforeDelete())
      empty.take(MaxObjectDeletesPerPublish).foreach { directory =>
        try if (fs.delete(directory, false)) removed += 1
        catch { case error: java.io.IOException if !error.isInstanceOf[java.io.InterruptedIOException] => () }
      }
    }
    census.foreach { found =>
      log.info(
        s"openivm state-sync: $controlRoot holds ${found.objects} V3 objects of ${found.bytes} bytes, " +
          s"${found.unreferencedObjects} of them unreferenced, of ${found.unreferencedBytes} bytes"
      )
    }
    if (deleted > 0) log.info(s"openivm state-sync: collected $deleted unreferenced V3 objects at $controlRoot")
    remember(listing)
    Collected(deleted, removed, census)
  }

  private[rocksdb] def backupFiles(local: File): Seq[File] =
    listLocalFiles(local, skipLocalPhases = true)
      .filterNot(file => isTransientRocksDbFile(file.getName))
      .sortBy(_.getAbsolutePath)

  private[rocksdb] def isTransientRocksDbFile(name: String): Boolean =
    name.endsWith(".crc") ||
      name == "LOCK" ||
      name == "LOG" ||
      name.startsWith("LOG.old.") ||
      name.startsWith("OPTIONS-") ||
      name.endsWith(".dbtmp")

  private[openivm] def setBackupPassHookForTesting(hook: (String, SparkSession, String) => Unit): Unit =
    backupPassHookForTesting = hook

  private[rocksdb] def setStateSyncKeyHookForTesting(hook: (SparkSession, String) => String): Unit =
    stateSyncKeyHookForTesting = hook

  private[openivm] def setStateSyncUriHookForTesting(hook: SparkSession => Option[String]): Unit =
    stateSyncUriHookForTesting = hook

  private[rocksdb] def setBeforeLocalFileCopyHookForTesting(hook: File => Unit): Unit =
    beforeLocalFileCopyHookForTesting = hook

  private[rocksdb] def setBeforeCaptureHookForTesting(hook: () => Unit): Unit =
    beforeCaptureHookForTesting = hook

  private[rocksdb] def setAfterCandidatePublicationHookForTesting(hook: () => Unit): Unit =
    afterCandidatePublicationHookForTesting = hook

  private[rocksdb] def setBeforeSnapshotCommitHookForTesting(hook: () => Unit): Unit =
    beforeSnapshotCommitHookForTesting = hook

  private[rocksdb] def setAfterSnapshotCommitHookForTesting(hook: () => Unit): Unit =
    afterSnapshotCommitHookForTesting = hook

  /** Runs between an application's check of the root's newest generation and its takeover of the writer lease. */
  private[rocksdb] def setBeforeWriterAcquireHookForTesting(hook: () => Unit): Unit =
    beforeWriterAcquireHookForTesting = hook

  private[rocksdb] def setCopyLocalFileHookForTesting(hook: (FileSystem, File, Path) => Unit): Unit =
    copyLocalFileHookForTesting = hook

  private[rocksdb] def setWriterLeaseClockForTesting(clock: () => Long): Unit =
    writerLeaseClockForTesting = clock

  /** This application's writer lease on the configured root for its local state root, once taken. */
  private[rocksdb] def writerLeaseForTesting(spark: SparkSession): Option[StateSyncWriterLease] =
    writerBindingOf(spark).map(_.lease)

  /** The fencing token of the writer lease this application holds on its state-sync root: the number of its tenure,
    * which grows with every takeover, so a lower token belongs to a writer that can no longer publish there. None
    * when no writer lease applies (no state sync, the lease disabled, guarded SQL checkpoints) and before the
    * application's first change of OpenIVM state takes the lease.
    */
  private[openivm] def writerToken(spark: SparkSession): Option[Long] =
    if (!writerLeaseApplies(spark)) None
    else writerBindingOf(spark).map(_.lease).filter(_.held).map(_.tenure)

  /** A target proof failure is retryable only when the persisted lease no longer belongs to this writer's tenure. */
  private[openivm] def checkWriterAfterWriteFailure(spark: SparkSession): Unit =
    if (writerLeaseApplies(spark)) writerBindingOf(spark).foreach(_.lease.checkAfterWriteFailure())

  private def writerBindingOf(spark: SparkSession): Option[WriterBinding] =
    stateSyncUri(spark).flatMap { uri =>
      Option(writerBindings.get(s"${spark.sparkContext.applicationId}|$uri|${OpenIvmStateBarrier.root(spark)}"))
    }

  private[rocksdb] def setStateSyncRequestReceiptHookForTesting(
      hook: StateSyncRequestReceipt => Unit
  ): Unit = stateSyncRequestReceiptHookForTesting = hook

  private final case class SnapshotProof(bytes: Long, digest: String, incremental: Boolean)
  private final case class CommittedSnapshot(root: Path, archive: Option[SnapshotProof])

  private val PendingRecord = """\.([0-9]{19}-[0-9a-f-]{36})\.pending""".r

  // The first line of a completion record names the state format of its generation. Every change to what a
  // generation stores raises it, so a build refuses a newer format by name instead of reading it as damage.
  private val NewestStateFormat = 3
  private val FormatHeader      = """OPENIVM_STATE_SNAPSHOT_V([1-9][0-9]{0,8})""".r

  /** Reads a completion record, V1 (loose files), V2 (ZIP proof) or V3 (root manifest proof). */
  private def readCommitRecord(fs: FileSystem, status: FileStatus, generation: String): Option[SnapshotProof] = {
    val input = fs.open(status.getPath)
    val record =
      try {
        val bytes = new Array[Byte](math.min(status.getLen, 4096L).toInt)
        input.readFully(0L, bytes)
        new String(bytes, StandardCharsets.UTF_8)
      } finally input.close()
    record.takeWhile(_ != '\n') match {
      case FormatHeader(version) if version.toInt > NewestStateFormat =>
        val root = status.getPath.getParent.getParent.getParent.toString
        throw StateSyncWriterException.unsupportedFormat(root, generation, version.toInt, NewestStateFormat)
      case _ => ()
    }
    if (status.getLen > 4096) throw new java.io.IOException("openivm state-sync: oversized snapshot commit")
    if (!generation.matches("[0-9]{19}-[0-9a-f-]{36}"))
      throw new java.io.IOException(s"openivm state-sync: invalid snapshot commit ${status.getPath}")
    if (record == s"OPENIVM_STATE_SNAPSHOT_V1\n$generation\n") None
    else {
      val lines       = record.split("\\n", -1)
      val incremental = lines.headOption.contains("OPENIVM_STATE_SNAPSHOT_V3")
      if (
        lines.length != 5 || (!incremental && lines(0) != "OPENIVM_STATE_SNAPSHOT_V2") ||
        lines(1) != generation || !lines(2).matches("[0-9]{1,12}") ||
        !lines(3).matches("[0-9a-f]{64}") || lines(4).nonEmpty
      )
        throw new java.io.IOException(s"openivm state-sync: invalid snapshot commit ${status.getPath}")
      val length = lines(2).toLong
      if (length > OpenIvmSnapshotArchive.MaxBytes)
        throw new java.io.IOException("openivm state-sync: archive size limit exceeded")
      if (
        incremental && length != OpenIvmIncrementalSnapshot.RootBytes &&
        length != OpenIvmIncrementalSnapshot.LegacyRootBytes
      )
        throw new java.io.IOException("openivm state-sync: invalid V3 manifest length")
      Some(SnapshotProof(length, lines(3), incremental))
    }
  }

  private def latestCommit(fs: FileSystem, namespaceRoot: Path): Option[CommittedSnapshot] = {
    val controlRoot = new Path(namespaceRoot, ".openivm-state-sync")
    val commitRoot  = new Path(controlRoot, "commits")
    if (!fs.exists(commitRoot)) return None
    fs.listStatus(commitRoot)
      .toSeq
      .filter(status => status.isFile && status.getPath.getName.endsWith(".commit"))
      .sortBy(_.getPath.getName)
      .lastOption
      .map { commit =>
        val generation = commit.getPath.getName.stripSuffix(".commit")
        val archive    = readCommitRecord(fs, commit, generation)
        val snapshot   = new Path(new Path(controlRoot, "snapshots"), generation)
        if (!fs.exists(snapshot))
          throw new java.io.IOException(s"openivm state-sync: missing committed snapshot $snapshot")
        CommittedSnapshot(snapshot, archive)
      }
  }

  /** The newest generation whose archive was uploaded and recorded but never committed. Its record
    * is the commit record before the rename, so restore verifies it exactly like a commit. A record
    * that cannot be read or parsed leaves an acknowledged generation in doubt, so it fails closed.
    */
  private def pendingSnapshot(fs: FileSystem, namespaceRoot: Path): Option[CommittedSnapshot] = {
    val controlRoot = new Path(namespaceRoot, ".openivm-state-sync")
    val commitRoot  = new Path(controlRoot, "commits")
    if (!fs.exists(commitRoot)) return None
    fs.listStatus(commitRoot)
      .toSeq
      .filter(status => status.isFile && PendingRecord.pattern.matcher(status.getPath.getName).matches())
      .sortBy(_.getPath.getName)
      .lastOption
      .map { marker =>
        val generation = marker.getPath.getName.stripPrefix(".").stripSuffix(".pending")
        try {
          val archive = readCommitRecord(fs, marker, generation)
            .getOrElse(throw new java.io.IOException("openivm state-sync: pending record has no archive proof"))
          val snapshot = new Path(new Path(controlRoot, "snapshots"), generation)
          if (!fs.exists(snapshot))
            throw new java.io.IOException(s"openivm state-sync: missing snapshot $snapshot")
          CommittedSnapshot(snapshot, Some(archive))
        } catch {
          // A newer format is not damage: deleting that upload would discard a newer writer's first publication.
          case error: java.io.IOException
              if !error.isInstanceOf[java.io.InterruptedIOException] && !error.isInstanceOf[StateSyncWriterException] =>
            throw unverifiablePending(namespaceRoot, generation, error.getMessage, error)
        }
      }
  }

  private def unverifiablePending(root: Path, generation: String, reason: String, cause: Throwable) =
    new java.io.IOException(
      s"openivm state-sync: generation $generation at $root was uploaded but never committed and cannot be " +
        s"verified ($reason). Nothing was restored or changed. Repair it, or delete " +
        s"commits/.$generation.pending and snapshots/$generation under .openivm-state-sync to start empty.",
      cause
    )

  private def hasLegacyFiles(fs: FileSystem, remoteRoot: Path): Boolean = {
    val it = fs.listFiles(remoteRoot, /* recursive = */ true)
    while (it.hasNext)
      if (!relativize(remoteRoot, it.next().getPath).startsWith(".openivm-state-sync/")) return true
    false
  }

  private[rocksdb] def latestCommittedSnapshot(fs: FileSystem, root: Path): Option[Path] =
    latestCommit(fs, root).map(_.root)

  private def extractPackedArchive(
      info: (Long, String),
      staged: File,
      include: String => Boolean = _ => true
  )(download: File => Unit): Unit = {
    val archive = new File(staged.getParentFile, s"${staged.getName}.zip")
    try {
      download(archive)
      if (archive.length() != info._1 || OpenIvmSnapshotArchive.sha256(archive) != info._2)
        throw new java.io.IOException("openivm state-sync: archive checksum mismatch")
      OpenIvmSnapshotArchive.extract(archive, staged, include)
    } finally Files.deleteIfExists(archive.toPath)
  }

  private def installSnapshot(local: File)(prepare: File => Unit): Unit = {
    val parent = Files.createDirectories(local.getParentFile.toPath)
    val staged = Files.createTempDirectory(parent, ".openivm-state-restore-").toFile
    try {
      prepare(staged)
      OpenIvmSnapshotArchive.checkInterrupted()
      if (hasLocalStateFiles(local))
        throw new java.io.IOException("openivm state-sync: local state appeared during restore")
      removeEmptyDirectories(local)
      Files.move(staged.toPath, local.toPath, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
    } finally deleteStagedTree(staged)
  }

  private def removeEmptyDirectories(file: File): Unit =
    if (file.isDirectory) {
      Option(file.listFiles()).toSeq.flatten.foreach(removeEmptyDirectories)
      Files.delete(file.toPath)
    }

  private def deleteStagedTree(file: File): Unit =
    if (file.exists()) {
      if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.foreach(deleteStagedTree)
      Files.deleteIfExists(file.toPath)
    }

  private[rocksdb] def queuedPassCountForTesting(spark: SparkSession): Int =
    stateSyncUri(spark)
      .flatMap(uri => Option(backupStates.get(effectiveStateSyncKey(spark, uri))))
      .map(_.passLock.getQueueLength)
      .getOrElse(0)

  private[rocksdb] def destinationQueueLengthForTesting(spark: SparkSession): Int =
    stateSyncUri(spark).map(uri => destinationLock(uri).getQueueLength).getOrElse(0)

  private[rocksdb] def synchronousRequestCountForTesting(spark: SparkSession): Long =
    stateSyncUri(spark)
      .flatMap(uri => Option(backupStates.get(effectiveStateSyncKey(spark, uri))))
      .map(_.synchronousRequestCount)
      .getOrElse(0L)

  private[rocksdb] def backupStateSnapshotForTesting(spark: SparkSession): Option[BackupStateSnapshot] =
    stateSyncUri(spark)
      .flatMap(uri => Option(backupStates.get(effectiveStateSyncKey(spark, uri))))
      .map(state => BackupStateSnapshot(running = state.running.get(), requested = state.requested.get()))

  private[rocksdb] def allBackupStatesIdleForTesting: Boolean = {
    val it   = backupStates.values().iterator()
    var idle = true
    while (idle && it.hasNext) {
      val state = it.next()
      idle = !state.running.get() && !state.requested.get()
    }
    idle
  }

  private[rocksdb] def pendingPublicationCountForTesting: Int =
    backupStates.values().asScala.iterator.map(_.pendingRequestCount).sum

  private[rocksdb] def drainingForTesting: Boolean = backupStates.values().asScala.exists(_.draining)

  /** Model a lost driver: forget unpublished asynchronous requests without publishing or cleaning up. */
  private[rocksdb] def discardPendingPublicationsForTesting(): Unit =
    backupStates.values().asScala.foreach { state =>
      state.stop()
      state.drainRequests()
    }

  private[openivm] def resetForTesting(): Unit = {
    OpenIvmSnapshotArchive.setV2LimitsForTesting(None, None)
    backupStates.values().asScala.foreach(_.stop())
    releaseWriterLeases(None)
    destinationLineage.clear()
    adoptedUploads.clear()
    writerLeaseClockForTesting = null
    backupPassHookForTesting = null
    stateSyncKeyHookForTesting = null
    stateSyncUriHookForTesting = null
    beforeRestoreValidationForTesting = null
    OpenIvmIncrementalSnapshot.setBeforeRootOpenHookForTesting(null)
    beforeLocalFileCopyHookForTesting = null
    beforeCaptureHookForTesting = null
    afterCandidatePublicationHookForTesting = null
    copyLocalFileHookForTesting = null
    beforeSnapshotCommitHookForTesting = null
    afterSnapshotCommitHookForTesting = null
    beforeWriterAcquireHookForTesting = null
    OpenIvmExecutionSpan.resetStateSyncForTesting()
    stateSyncRequestReceiptHookForTesting = null
    restoreStates.clear()
    refreshOnRetry.clear()
    dirtyRestores.clear()
    backupStates.values().asScala.foreach(_.committedCut.flatMap(_.directory).foreach(deleteStagedTree))
    backupStates.clear()
    legacyDrops.clear()
    destinationLocks.clear()
    stateSyncRootsByUri.clear()
    sharedStateSyncUris.clear()
    evidenceTails.clear()
    evidenceTailActivity.clear()
    evidenceTailScheduled.clear()
    evidenceTailsEnded.clear()
    lastPublicationNanos.clear()
    lastRestoreNanos.clear()
    confirmedGenerations.clear()
    collectionTenures.clear()
    collectionMarks.clear()
    collectionInherited.clear()
    collectionAnchors.clear()
    objectListings.clear()
    unfencedDestinations.clear()
    longestPublicationMs.set(0L)
    objectGraceMsForTesting = None
    objectListingMsForTesting = None
    maxObjectDeletesForTesting = None
    collectionClockForTesting = null
    lastObjectsForTesting = None
    OpenIvmIncrementalSnapshot.forgetLinksForTesting()
  }

  private[rocksdb] final case class ObjectMetrics(uploadedObjects: Long, objectStatusCalls: Long, readBackBytes: Long)
  @volatile private var lastObjectsForTesting: Option[ObjectMetrics] = None

  private[rocksdb] def longestPublicationMsForTesting: Long = longestPublicationMs.get()

  private[rocksdb] def setObjectGraceMsForTesting(graceMs: Option[Long]): Unit = objectGraceMsForTesting = graceMs

  private[rocksdb] def setObjectListingMsForTesting(intervalMs: Option[Long]): Unit =
    objectListingMsForTesting = intervalMs

  private[rocksdb] def setMaxObjectDeletesForTesting(limit: Option[Int]): Unit = maxObjectDeletesForTesting = limit

  private[rocksdb] def setCollectionClockForTesting(clock: () => Long): Unit = collectionClockForTesting = clock

  private[rocksdb] def lastObjectsForTestingSnapshot: Option[ObjectMetrics] = lastObjectsForTesting

  private def relativize(root: Path, child: Path): String = {
    val r = root.toUri.getPath.stripSuffix("/")
    val c = child.toUri.getPath
    if (c.startsWith(r + "/")) c.substring(r.length + 1) else child.getName
  }

  private def listLocalFiles(dir: File, skipLocalPhases: Boolean = false): Seq[File] = {
    val phases = new File(dir, RefreshProfileCatalog.LocalPhases)
    val out    = scala.collection.mutable.ArrayBuffer.empty[File]
    def walk(f: File): Unit =
      if (Files.isSymbolicLink(f.toPath))
        throw new java.io.IOException("openivm state-sync: symbolic state path")
      else if (f.isDirectory) {
        val children = f.listFiles()
        if (children == null) throw new java.io.IOException("openivm state-sync: cannot enumerate state directory")
        children.foreach(child => if (!skipLocalPhases || child != phases) walk(child))
      } else out += f
    walk(dir)
    out.toSeq
  }
}
