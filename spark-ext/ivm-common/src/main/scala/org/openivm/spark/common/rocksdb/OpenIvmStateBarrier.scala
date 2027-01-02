package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, LocalFileSystem, Path, RawLocalFileSystem}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvMetadata, OpenIvmStatePaths}
import org.openivm.spark.telemetry.{BoundedTelemetryQueue, BoundedTelemetryRuntime}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import java.nio.file.{Files, NoSuchFileException, Path => NioPath, Paths}
import java.util.concurrent.{
  Callable,
  ConcurrentHashMap,
  ExecutionException,
  ExecutorCompletionService,
  Executors,
  TimeUnit
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import java.util.concurrent.locks.{LockSupport, ReentrantReadWriteLock}
import scala.util.control.NonFatal

private[openivm] object OpenIvmStateBarrier {
  private val telemetryLog = org.slf4j.LoggerFactory.getLogger(getClass)
  private final case class Lineage(published: Option[String], captured: Option[String] = None)

  /** One tracked mutation scope. It counts toward its root's durable generation only once it changes state that
    * recovery reads; a scope of a diagnostic store never does.
    */
  private final class MutationScope(val state: RootState, val diagnostic: Boolean) {
    // Guarded by the root's mutation monitor.
    var durable       = false
    var selective     = false
    val stores        = scala.collection.mutable.Set.empty[String]
    val reads         = scala.collection.mutable.Set.empty[String]
    val metadataReads = scala.collection.mutable.Set.empty[(String, Option[MvMetadata])]
  }

  private final class RootState(val path: NioPath) {
    val stagingGeneration            = new AtomicLong()
    val lock: ReentrantReadWriteLock = new ReentrantReadWriteLock(true)
    // Durable scopes that finished, plus durable writes made outside any scope.
    val mutationGeneration: AtomicLong = new AtomicLong(0L)
    // Writes to diagnostic stores. A publication captures them, but no request waits for them.
    val diagnosticGeneration: AtomicLong = new AtomicLong(0L)
    // Refresh evidence written to the refresh profile, and how much of it a committed publication captured.
    val evidenceGeneration: AtomicLong          = new AtomicLong(0L)
    val publishedEvidenceGeneration: AtomicLong = new AtomicLong(0L)
    @volatile var lineage                       = Option.empty[Lineage]
    @volatile var trackingEnabled               = false
    @volatile var cutsEnabled                   = false
    @volatile var untrackedSinkObserved         = false
    // Commands admitted under this root that have not finished.
    val admitted: AtomicInteger   = new AtomicInteger(0)
    private val mutationMonitor   = new Object
    private var activeDurable     = 0
    private val activeScopes      = scala.collection.mutable.Set.empty[MutationScope]
    private val completedStores   = scala.collection.mutable.Map.empty[String, Long]
    private val completedMetadata = scala.collection.mutable.Map.empty[(String, Option[MvMetadata]), Long]
    private var footprintFloor    = 0L
    val waitingCuts               = new AtomicInteger()

    def openScope(diagnostic: Boolean, durable: Boolean): MutationScope = {
      val scope = new MutationScope(this, diagnostic)
      if (durable) markDurable(scope)
      scope
    }

    def markDurable(scope: MutationScope, store: String = "*"): Unit = mutationMonitor.synchronized {
      if (!scope.diagnostic) scope.stores += store
      if (!scope.diagnostic && !scope.durable) {
        scope.durable = true
        activeDurable += 1
        activeScopes += scope
      }
    }

    def closeScope(scope: MutationScope): Unit = mutationMonitor.synchronized {
      if (scope.durable) {
        val generation = mutationGeneration.incrementAndGet()
        if (cutsEnabled) (scope.stores ++ scope.reads).foreach(store => completedStores(store) = generation)
        if (cutsEnabled) scope.metadataReads.foreach(read => completedMetadata(read) = generation)
        activeDurable -= 1
        activeScopes -= scope
      }
      mutationMonitor.notifyAll()
    }

    /** A capture whose generation reaches this value includes every durable write that finished before it was read
      * and every scope already durable then. A scope that has changed nothing yet is not waited for.
      */
    def requestMutationGeneration(): Long = mutationMonitor.synchronized {
      mutationGeneration.get() + activeDurable
    }

    def recordMutation(): Unit = mutationMonitor.synchronized {
      val generation = mutationGeneration.incrementAndGet()
      if (cutsEnabled) completedStores("*") = generation
    }

    def exclusionDecision(since: Long, metadata: Map[String, Option[MvMetadata]]): Either[String, Set[String]] =
      mutationMonitor.synchronized {
        val active = activeScopes.iterator.flatMap(_.stores).toSet
        val completed = completedStores.iterator.collect {
          case (store, generation) if generation > since => store
        }.toSet
        val changedActive = active.intersect(completed)
        // A full recompute journals how to undo it before it starts. A command that reads that view refuses while the
        // journal is there, so a finished command depends only on the rest of the metadata, which a listing returned.
        def unchanged(committed: Option[MvMetadata], observed: Option[MvMetadata]): Boolean =
          committed == observed || committed == observed.map(_.withoutWriteJournal)
        val changedReads = completedMetadata.iterator.collect {
          case ((store, observed), generation)
              if generation > since && active(store) && !metadata.get(store).exists(unchanged(_, observed)) =>
            store
        }.toSet
        if (since < footprintFloor) Left(s"footprint_floor_advanced:$footprintFloor")
        else if (active.contains("*")) Left("untracked_active_scope")
        else if (active.nonEmpty && completed.contains("*")) Left("global_mutation_after_cut")
        else if (changedActive.nonEmpty)
          Left(s"active_store_changed_after_cut:${changedActive.toSeq.sorted.mkString(",")}")
        else if (changedReads.nonEmpty)
          Left(s"active_metadata_read_changed_after_cut:${changedReads.toSeq.sorted.mkString(",")}")
        else Right(active)
      }

    def hasActiveScopes: Boolean    = mutationMonitor.synchronized(activeScopes.nonEmpty)
    def hasSelectiveScopes: Boolean = mutationMonitor.synchronized(activeScopes.exists(_.selective))
    def activeStores: Set[String]   = mutationMonitor.synchronized(activeScopes.iterator.flatMap(_.stores).toSet)

    def committedCut(generation: Long): Unit = mutationMonitor.synchronized {
      completedStores.iterator
        .collect { case (store, changed) if changed <= generation => store }
        .toVector
        .foreach(completedStores.remove)
      completedMetadata.iterator
        .collect { case (read, changed) if changed <= generation => read }
        .toVector
        .foreach(completedMetadata.remove)
      footprintFloor = math.max(footprintFloor, generation)
    }

    private val replacementMonitor = new Object
    private val replacementOwners  = scala.collection.mutable.Map.empty[Thread, Int]
    private var awaitingPublishers = 0

    def openReplacement(owner: Thread): Unit = replacementMonitor.synchronized {
      replacementOwners(owner) = replacementOwners.getOrElse(owner, 0) + 1
    }

    def closeReplacement(owner: Thread): Unit = replacementMonitor.synchronized {
      replacementOwners.get(owner).foreach { open =>
        if (open <= 1) replacementOwners -= owner else replacementOwners(owner) = open - 1
      }
      replacementMonitor.notifyAll()
    }

    def replacementOpen: Boolean = replacementMonitor.synchronized(replacementOwners.nonEmpty)

    def ownsReplacement(thread: Thread): Boolean = replacementMonitor.synchronized(replacementOwners.contains(thread))

    def awaitReplacements(): Unit = replacementMonitor.synchronized {
      awaitingPublishers += 1
      try while (replacementOwners.nonEmpty) replacementMonitor.wait(1000L)
      finally awaitingPublishers -= 1
    }

    def publisherAwaitingReplacement: Boolean = replacementMonitor.synchronized(awaitingPublishers > 0)
  }

  /** An uncommitted CREATE OR REPLACE swap. Between its journal and the commit that clears it, the catalog
    * names the old generation while the new one is the one being committed. A publication captured in that
    * window lets a fresh driver roll back a swap that later commits and retires the old data, so no
    * publication captures the root while any window is open. Close is idempotent.
    */
  final class ReplacementWindow private[OpenIvmStateBarrier] (release: () => Unit) {
    private val open = new AtomicBoolean(true)

    def close(): Unit = if (open.compareAndSet(true, false)) release()
  }

  /** Opens a replacement window. Open it before the swap journal is written and close it only after the
    * swap commits or is rolled back. A capture already running finishes first: the journal write is a
    * barrier mutation that waits for it.
    */
  private[openivm] def openReplacement(spark: SparkSession): ReplacementWindow =
    if (OpenIvmStateSync.guardedSqlEnabled(spark) || stateSyncConfigured(spark)) {
      val state = forRoot(root(spark))
      val owner = Thread.currentThread()
      state.openReplacement(owner)
      new ReplacementWindow(() => state.closeReplacement(owner))
    } else new ReplacementWindow(() => ())

  private[openivm] def publicationAwaitingReplacementForTesting(spark: SparkSession): Boolean =
    forRoot(root(spark)).publisherAwaitingReplacement

  /** An owned refresh admission. Admission waits out captures that are already
    * queued (as a barrier read would) but then holds nothing. The ticket takes
    * the root read barrier for each store operation. With publication cuts,
    * the ticket records every written shard so capture can retain their prior
    * committed state together. Unknown root writes, or disabled cuts, keep the
    * barrier until the ticket closes. A capture observes every recovery-state
    * write of the refresh or none of them. Until the first write the
    * ticket is not an active mutation, so captures requested by other views are
    * neither delayed by nor waiting for it.
    *
    * A ticket thread acquires the read barrier without queueing behind waiting
    * captures: it may already hold refresh-scoped locks (for example a staging
    * consumption lock) that an earlier dirty ticket needs before it can close.
    * Only tickets admitted before a capture was queued can delay it, which is the
    * same bound a whole-refresh read hold gives.
    */
  private final class AdmissionTicket(val state: RootState) {
    val reads                 = scala.collection.mutable.Set.empty[String]
    val metadataReads         = scala.collection.mutable.Set.empty[(String, Option[MvMetadata])]
    var dirty                 = false
    var tracked               = false
    var scope: MutationScope  = null
    var dirtyRequestedEpochMs = 0L
    var dirtyRequestedNs      = 0L
    var dirtyAcquiredEpochMs  = 0L
    var dirtyAcquiredNs       = 0L
    val waits                 = scala.collection.mutable.ArrayBuffer.empty[(Long, Long, Long, Long, Long)]
  }

  private[rocksdb] val OwnedAdmissionKey  = "spark.openivm.stateSync.ownedAdmission.enabled"
  private[rocksdb] val PublicationCutsKey = "spark.openivm.stateSync.publicationCuts.enabled"

  private val roots                  = new ConcurrentHashMap[NioPath, RootState]()
  private val rootOverrideForTesting = new ThreadLocal[NioPath]()
  private val checkpointWorkerPath   = new ThreadLocal[String]()
  private val admissionTicket        = new ThreadLocal[AdmissionTicket]()
  private val openScopes             = ThreadLocal.withInitial[List[MutationScope]](() => Nil)
  private val metadataRead           = ThreadLocal.withInitial[Boolean](() => false)
  @volatile private var stateSyncConfiguredHookForTesting: SparkSession => Boolean = null

  private def stateSyncConfigured(spark: SparkSession): Boolean = {
    val hook = stateSyncConfiguredHookForTesting
    if (hook == null) FeatureGate.stateSyncUri(spark).isDefined else hook(spark)
  }

  private[openivm] def setStateSyncConfiguredHookForTesting(hook: SparkSession => Boolean): Unit =
    stateSyncConfiguredHookForTesting = hook

  private def trackingEnabled(spark: SparkSession): Boolean =
    stateSyncConfigured(spark) && FeatureGate.stateSyncCheckpointEnabled(spark)

  private[rocksdb] def publicationCutsEnabled(spark: SparkSession): Boolean =
    trackingEnabled(spark) && spark.conf.get(PublicationCutsKey, "true").toBoolean &&
      spark.conf.get(OwnedAdmissionKey, "true").toBoolean &&
      !OpenIvmStateSync.guardedSqlEnabled(spark) && !OpenIvmRocksDBConf.fromSpark(spark).multiProcess

  private[openivm] def root(spark: SparkSession): NioPath =
    Option(rootOverrideForTesting.get())
      .getOrElse(OpenIvmStatePaths.openIvmRoot(spark))
      .toFile
      .getCanonicalFile
      .toPath

  private[rocksdb] def withRootForTesting[A](path: NioPath)(body: => A): A = {
    val previous = rootOverrideForTesting.get()
    rootOverrideForTesting.set(path)
    try body
    finally if (previous == null) rootOverrideForTesting.remove() else rootOverrideForTesting.set(previous)
  }

  private def forRoot(path: NioPath): RootState =
    roots.computeIfAbsent(path, p => new RootState(p))

  private[common] def withStagingWrite[A](spark: SparkSession, registering: Boolean)(body: => A): A = {
    val state = forRoot(root(spark))
    withRead(state) {
      try body
      finally if (registering) state.stagingGeneration.incrementAndGet()
    }
  }

  // Called under the deletion's mutation barrier. Another holder may have already written the stage
  // without registering it. Once that writer leaves, its registration invalidates this scan even if
  // local readers have since pruned the record that the published snapshot still needs.
  private[common] def stagingScan(spark: SparkSession): () => Boolean = {
    val state      = forRoot(root(spark))
    val generation = state.stagingGeneration.get()
    () =>
      !state.hasSelectiveScopes &&
        state.lock.getReadLockCount == state.lock.getReadHoldCount && state.stagingGeneration.get() == generation
  }

  private def forDbPath(dbPath: String): RootState = {
    var path             = Paths.get(dbPath).toAbsolutePath.normalize()
    var state: RootState = null
    while (path != null && state == null) {
      state = roots.get(path)
      path = path.getParent
    }
    state
  }

  private[rocksdb] def verifiedPublication(spark: SparkSession, generation: Option[String]): Unit =
    forRoot(root(spark)).lineage = Some(Lineage(generation))

  // A write after capture descends from that cut even while upload is in flight.
  // Only a generation independently found committed can ever match either anchor.
  private[rocksdb] def capturedPublication(spark: SparkSession, generation: String): Unit = {
    val state = forRoot(root(spark))
    state.lineage = state.lineage.map(_.copy(captured = Some(generation)))
  }

  /** Counts a write of refresh evidence to `spark`'s refresh profile. Call it under the root barrier, with the write. */
  private[common] def evidenceRecorded(spark: SparkSession): Unit = {
    forRoot(root(spark)).evidenceGeneration.incrementAndGet()
    ()
  }

  /** The refresh evidence written to `spark`'s root so far. A capture, which holds the barrier, sees exactly this. */
  private[rocksdb] def evidenceGeneration(spark: SparkSession): Long = forRoot(root(spark)).evidenceGeneration.get()

  /** Records that a committed publication captured the refresh evidence of `spark`'s root through `generation`. */
  private[rocksdb] def publishedEvidence(spark: SparkSession, generation: Long): Unit = {
    forRoot(root(spark)).publishedEvidenceGeneration.accumulateAndGet(generation, (a: Long, b: Long) => math.max(a, b))
    ()
  }

  /** Whether `spark`'s root holds refresh evidence that no committed publication captured. */
  private[rocksdb] def unpublishedEvidence(spark: SparkSession): Boolean = {
    val state = forRoot(root(spark))
    state.trackingEnabled && state.evidenceGeneration.get() > state.publishedEvidenceGeneration.get()
  }

  /** Whether no command is admitted under `spark`'s root and nothing holds or waits for its barrier, so a capture would
    * neither wait for a command nor hold one back.
    */
  private[rocksdb] def idle(spark: SparkSession): Boolean = {
    val state = forRoot(root(spark))
    state.admitted.get() == 0 && state.lock.getReadLockCount == 0 && !state.lock.isWriteLocked &&
    !state.lock.hasQueuedThreads
  }

  private[rocksdb] def publicationLineage(dbPath: String): Option[Seq[String]] =
    Option(forDbPath(dbPath)).flatMap { state =>
      state.lineage.map { lineage =>
        val store = state.path.relativize(Paths.get(dbPath)).toString.replace(java.io.File.separatorChar, '/')
        store +: (lineage.published.toList ++ lineage.captured)
      }
    }

  private def ticketFor(state: RootState): AdmissionTicket = {
    val ticket = admissionTicket.get()
    if (ticket != null && (ticket.state eq state)) ticket else null
  }

  /** Acquires the root read barrier without queueing behind waiting captures;
    * waits only while a capture holds the barrier. Returns the wait interval
    * when the acquisition had to wait.
    */
  private def bargeRead(state: RootState): Option[(Long, Long, Long, Long)] = {
    val lock = state.lock.readLock()
    if (lock.tryLock()) None
    else {
      val requestedEpochMs = System.currentTimeMillis()
      val requestedNs      = System.nanoTime()
      var backoffNs        = 20000L
      var interrupted      = false
      while (!lock.tryLock()) {
        LockSupport.parkNanos(backoffNs)
        if (Thread.interrupted()) interrupted = true
        backoffNs = math.min(backoffNs * 2, 2000000L)
      }
      if (interrupted) Thread.currentThread().interrupt()
      Some((requestedEpochMs, requestedNs, System.currentTimeMillis(), System.nanoTime()))
    }
  }

  private def markDirty(ticket: AdmissionTicket): Unit =
    if (!ticket.dirty) {
      ticket.dirtyRequestedEpochMs = System.currentTimeMillis()
      ticket.dirtyRequestedNs = System.nanoTime()
      bargeRead(ticket.state)
      ticket.dirtyAcquiredEpochMs = System.currentTimeMillis()
      ticket.dirtyAcquiredNs = System.nanoTime()
      ticket.dirty = true
      if (ticket.state.trackingEnabled && ticket.scope == null) {
        // Its own store calls count their own writes; the ticket counts only writes outside them.
        ticket.scope = ticket.state.openScope(diagnostic = false, durable = false)
        ticket.tracked = true
      }
    }

  private def recordTicketWrite(ticket: AdmissionTicket, dbPath: String): Unit = {
    if (ticket.scope == null) {
      ticket.scope = ticket.state.openScope(diagnostic = false, durable = false)
      ticket.scope.selective = true
      ticket.tracked = true
    }
    val store = ticket.state.path
      .relativize(Paths.get(dbPath).toAbsolutePath.normalize())
      .toString
      .replace(java.io.File.separatorChar, '/')
    ticket.state.markDurable(ticket.scope, store)
  }

  private def recordRead(state: RootState, dbPath: String): Unit =
    if (state.cutsEnabled && !metadataRead.get() && !diagnosticStore(state, dbPath)) {
      val store = state.path
        .relativize(Paths.get(dbPath).toAbsolutePath.normalize())
        .toString
        .replace(java.io.File.separatorChar, '/')
      val ticket = ticketFor(state)
      if (ticket != null) ticket.reads += store
      openScopes.get().filter(_.state eq state).foreach(_.reads += store)
    }

  /** Catalog enumeration observes a projection, not every column family in a view's shard. The cut validates
    * the exact returned metadata against its committed baseline before excluding that shard.
    */
  private[common] def withMetadataRead(dbPath: String)(body: => Option[MvMetadata]): Option[MvMetadata] = {
    val previous = metadataRead.get()
    metadataRead.set(true)
    try {
      val value = body
      val state = forDbPath(dbPath)
      if (state != null && state.cutsEnabled) {
        val store = state.path
          .relativize(Paths.get(dbPath).toAbsolutePath.normalize())
          .toString
          .replace(java.io.File.separatorChar, '/')
        val ticket = ticketFor(state)
        if (ticket != null) ticket.metadataReads += ((store, value))
        openScopes.get().filter(_.state eq state).foreach(_.metadataReads += ((store, value)))
      }
      value
    } finally metadataRead.set(previous)
  }

  private def closeTicket(ticket: AdmissionTicket): Unit =
    if (ticket.tracked) {
      if (!ticket.dirty) bargeRead(ticket.state)
      try {
        ticket.scope.reads ++= ticket.reads
        ticket.scope.metadataReads ++= ticket.metadataReads
        ticket.state.closeScope(ticket.scope)
      } finally {
        if (!ticket.dirty) ticket.state.lock.readLock().unlock()
        ticket.tracked = false
        ticket.scope = null
      }
    }

  private def withRead[A](state: RootState)(body: => A): A = {
    val ticket = ticketFor(state)
    if (ticket == null) {
      val lock = state.lock.readLock()
      lock.lock()
      try body
      finally lock.unlock()
    } else if (ticket.dirty) body
    else {
      val waited = bargeRead(state)
      try body
      finally {
        val releasedNs = System.nanoTime()
        state.lock.readLock().unlock()
        waited.foreach(wait => ticket.waits += ((wait._1, wait._2, wait._3, wait._4, releasedNs)))
      }
    }
  }

  private def withMutationTracking[A](state: RootState, diagnostic: Boolean, durable: Boolean)(body: => A): A =
    if (!state.trackingEnabled) body
    else {
      val scope = state.openScope(diagnostic, durable)
      val outer = openScopes.get()
      openScopes.set(scope :: outer)
      try body
      finally {
        if (outer.isEmpty) openScopes.remove() else openScopes.set(outer)
        state.closeScope(scope)
      }
    }

  private def withRootMutation[A](state: RootState, diagnostic: Boolean, durable: Boolean)(body: => A): A = {
    val ticket = ticketFor(state)
    if (ticket == null || diagnostic) withRead(state)(withMutationTracking(state, diagnostic, durable)(body))
    else {
      markDirty(ticket)
      withMutationTracking(state, diagnostic, durable)(body)
    }
  }

  /** Runs a state mutation under the root barrier. A synchronized root's writer lease is taken first, so a second
    * application fails before it changes anything; `writer = false` is only for reads that need the barrier, and
    * such a scope changes no durable generation.
    */
  def withMutation[A](spark: SparkSession, writer: Boolean = true)(body: => A): A =
    if (OpenIvmStateSync.guardedSqlEnabled(spark) || stateSyncConfigured(spark)) {
      OpenIvmStateSync.maybeRestore(spark)
      val state = forRoot(root(spark))
      if (writer) OpenIvmStateSync.requireWriter(spark, state.path)
      state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
      val observer = writeObserverForTesting
      if (writer && observer != null && state.trackingEnabled) observer(state.path.toString, true)
      if (writer) withRootMutation(state, diagnostic = false, durable = true)(body)
      else withRead(state)(body)
    } else body

  /** [[withMutation]] for a body whose every state change is a write to a RocksDB store under the root. Those writes
    * report themselves, so a body that writes nothing changes no durable generation.
    */
  private[openivm] def withStoreMutation[A](spark: SparkSession)(body: => A): A =
    if (OpenIvmStateSync.guardedSqlEnabled(spark) || stateSyncConfigured(spark)) {
      OpenIvmStateSync.maybeRestore(spark)
      val state = forRoot(root(spark))
      OpenIvmStateSync.requireWriter(spark, state.path)
      state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
      if (state.cutsEnabled && ticketFor(state) != null) withRead(state)(body)
      else withRootMutation(state, diagnostic = false, durable = false)(body)
    } else body

  /** Makes the admitted refresh on this thread hold the root barrier before it
    * writes files under the state root outside a barrier-wrapped store call.
    */
  private[openivm] def admitStateWrite(spark: SparkSession): Unit =
    if (admissionTicket.get() != null) {
      val ticket = ticketFor(forRoot(root(spark)))
      if (ticket != null) {
        markDirty(ticket)
        if (ticket.scope != null) {
          val observer = writeObserverForTesting
          if (observer != null) observer(ticket.state.path.toString, true)
          ticket.state.markDurable(ticket.scope)
        }
      }
    }

  /** Ends the barrier epoch of the admitted command on this thread: a ticket that holds the read barrier finishes its
    * mutation and releases the barrier, so a capture observes every state write the command made so far, and the
    * command's next state write takes the barrier again. Returns whether this thread then holds no read barrier, as a
    * capture needs; a scope that took the barrier other than through a ticket keeps it until it ends.
    */
  private[openivm] def endAdmittedEpoch(spark: SparkSession): Boolean = {
    val state  = forRoot(root(spark))
    val ticket = ticketFor(state)
    if (ticket != null) {
      closeTicket(ticket)
      if (ticket.dirty) {
        ticket.dirty = false
        ticket.tracked = false
        ticket.scope = null
        state.lock.readLock().unlock()
      }
    }
    state.lock.getReadHoldCount == 0
  }

  // Stores whose rows are read only to report on past commands, never to maintain or recover a view.
  private val DiagnosticStores = Set(
    "refresh_profile/rocksdb",
    "refresh_sql_log/rocksdb",
    org.openivm.spark.common.RefreshProfileCatalog.LocalPhases
  )

  private def diagnosticStore(state: RootState, dbPath: String): Boolean = {
    val path = Paths.get(dbPath).toAbsolutePath.normalize()
    path.startsWith(state.path) &&
    DiagnosticStores.contains(state.path.relativize(path).toString.replace(java.io.File.separatorChar, '/'))
  }

  /** Records that the store at `dbPath` changed on disk. A write to a diagnostic store moves only the diagnostic
    * generation. Any other write makes this thread's innermost scope of its root durable, else its admitted
    * refresh, else counts at once: no publication that captured the root before this write covers a request made
    * after it.
    */
  private[rocksdb] def recordWrite(dbPath: String): Unit = {
    val state = forDbPath(dbPath)
    if (state != null && state.trackingEnabled) {
      val observer = writeObserverForTesting
      if (diagnosticStore(state, dbPath)) {
        state.diagnosticGeneration.incrementAndGet()
        if (observer != null) observer(dbPath, false)
      } else {
        if (observer != null) observer(dbPath, true)
        val ticket = ticketFor(state)
        if (state.cutsEnabled && ticket != null) recordTicketWrite(ticket, dbPath)
        else
          openScopes.get().find(scope => (scope.state eq state) && !scope.diagnostic) match {
            case Some(scope) =>
              scope.reads ++= openScopes.get().filter(_.state eq state).flatMap(_.reads)
              scope.metadataReads ++= openScopes.get().filter(_.state eq state).flatMap(_.metadataReads)
              val store = state.path
                .relativize(Paths.get(dbPath).toAbsolutePath.normalize())
                .toString
                .replace(java.io.File.separatorChar, '/')
              state.markDurable(scope, store)
            case None =>
              val ticket = ticketFor(state)
              if (ticket != null && ticket.scope != null) state.markDurable(ticket.scope)
              else state.recordMutation()
          }
      }
    }
  }

  // Sees each store write the generations count, with whether it is durable.
  @volatile private var writeObserverForTesting: (String, Boolean) => Unit = null

  private[spark] def setWriteObserverForTesting(observer: (String, Boolean) => Unit): Unit =
    writeObserverForTesting = observer

  private def reportBarrier(
      report: (Long, Long, Long, Long, Long, Boolean) => Unit,
      requestedEpochMs: Long,
      requestedNs: Long,
      acquiredEpochMs: Long,
      acquiredNs: Long,
      releasedNs: Long,
      succeeded: Boolean
  ): Unit =
    try report(requestedEpochMs, requestedNs, acquiredEpochMs, acquiredNs, releasedNs, succeeded)
    catch { case NonFatal(_) => telemetryLog.warn("OpenIVM state barrier timing export failed") }

  private def withAdmission[A](state: RootState, report: Option[(Long, Long, Long, Long, Long, Boolean) => Unit])(
      body: => A
  ): A =
    if (ticketFor(state) != null) {
      val startedEpochMs = System.currentTimeMillis()
      val startedNs      = System.nanoTime()
      var succeeded      = false
      try {
        val result = body
        succeeded = true
        result
      } finally
        report.foreach(
          reportBarrier(_, startedEpochMs, startedNs, startedEpochMs, startedNs, System.nanoTime(), succeeded)
        )
    } else {
      val lock             = state.lock.readLock()
      val requestedEpochMs = System.currentTimeMillis()
      val requestedNs      = System.nanoTime()
      lock.lock()
      lock.unlock()
      val admittedEpochMs = System.currentTimeMillis()
      val admittedNs      = System.nanoTime()
      val ticket          = new AdmissionTicket(state)
      val previous        = admissionTicket.get()
      admissionTicket.set(ticket)
      state.admitted.incrementAndGet()
      var succeeded = false
      try {
        val result = body
        succeeded = true
        result
      } finally {
        state.admitted.decrementAndGet()
        if (previous == null) admissionTicket.remove() else admissionTicket.set(previous)
        val releasedNs = System.nanoTime()
        try closeTicket(ticket)
        finally if (ticket.dirty) lock.unlock()
        report.foreach { sink =>
          reportBarrier(sink, requestedEpochMs, requestedNs, admittedEpochMs, admittedNs, admittedNs, succeeded)
          if (ticket.dirty)
            reportBarrier(
              sink,
              ticket.dirtyRequestedEpochMs,
              ticket.dirtyRequestedNs,
              ticket.dirtyAcquiredEpochMs,
              ticket.dirtyAcquiredNs,
              releasedNs,
              succeeded
            )
          ticket.waits.foreach { wait =>
            reportBarrier(sink, wait._1, wait._2, wait._3, wait._4, wait._5, succeeded)
          }
        }
      }
    }

  def withMeasuredMutation[A](spark: SparkSession)(
      report: (Long, Long, Long, Long, Long, Boolean) => Unit
  )(body: => A): A = {
    val measured = spark.sparkContext.getConf.getBoolean(BoundedTelemetryQueue.EnabledKey, false) ||
      spark.conf.get(FeatureGate.ProfileRefreshKey, "false").toBoolean
    if (!(OpenIvmStateSync.guardedSqlEnabled(spark) || stateSyncConfigured(spark))) body
    else if (spark.conf.get(OwnedAdmissionKey, "true").toBoolean) {
      OpenIvmStateSync.maybeRestore(spark)
      val state = forRoot(root(spark))
      OpenIvmStateSync.requireWriter(spark, state.path)
      state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
      state.cutsEnabled = state.cutsEnabled || publicationCutsEnabled(spark)
      withAdmission(state, if (measured) Some(report) else None)(body)
    } else if (!measured) withMutation(spark)(body)
    else {
      OpenIvmStateSync.maybeRestore(spark)
      val state = forRoot(root(spark))
      OpenIvmStateSync.requireWriter(spark, state.path)
      state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
      val lock             = state.lock.readLock()
      val requestedEpochMs = System.currentTimeMillis()
      val requestedNs      = System.nanoTime()
      lock.lock()
      val acquiredEpochMs = System.currentTimeMillis()
      val acquiredNs      = System.nanoTime()
      var succeeded       = false
      try {
        val result = withMutationTracking(state, diagnostic = false, durable = true)(body)
        succeeded = true
        result
      } finally {
        val releasedNs = System.nanoTime()
        lock.unlock()
        reportBarrier(report, requestedEpochMs, requestedNs, acquiredEpochMs, acquiredNs, releasedNs, succeeded)
      }
    }
  }

  private[rocksdb] def withCurrentMutationGeneration[A](spark: SparkSession)(body: Long => A): A =
    if (trackingEnabled(spark)) {
      OpenIvmStateSync.maybeRestore(spark)
      val state = forRoot(root(spark))
      state.trackingEnabled = true
      withRead(state)(
        body(
          if (publicationCutsEnabled(spark)) state.mutationGeneration.get()
          else state.requestMutationGeneration()
        )
      )
    } else body(0L)

  private[rocksdb] def currentMutationGeneration(spark: SparkSession): Long =
    forRoot(root(spark)).mutationGeneration.get()

  /** How many durable changes to the root have finished, when this application counts every one of them (see
    * [[mutationCoverageEnabled]]); None otherwise. Two equal values mean that no durable change finished in between.
    */
  private[spark] def trackedMutationGeneration(spark: SparkSession): Option[Long] =
    if (!mutationCoverageEnabled(spark)) None
    else {
      val state = forRoot(root(spark))
      if (state.trackingEnabled) Some(state.mutationGeneration.get()) else None
    }

  private[rocksdb] def markRestoredMutationGeneration(spark: SparkSession): Unit =
    forRoot(root(spark)).recordMutation()

  private[rocksdb] def register(spark: SparkSession): Unit = {
    val state = forRoot(root(spark))
    state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
    state.cutsEnabled = state.cutsEnabled || publicationCutsEnabled(spark)
    ()
  }

  /** A scheduler thread can serialize an immutable input block for a refresh that already holds
    * the read barrier. Queueing behind a capture waiting on that refresh would deadlock both.
    */
  private[common] def withInputBlock[A](dbPath: String)(body: => A): A = {
    val state = forDbPath(dbPath)
    if (state == null) body
    else {
      bargeRead(state)
      try body
      finally state.lock.readLock().unlock()
    }
  }

  private[openivm] def withDbOperation[A](dbPath: String)(body: => A): A = {
    val checkpointPath = checkpointWorkerPath.get()
    if (checkpointPath != null) {
      if (dbPath != checkpointPath) throw new IllegalStateException("Checkpoint worker accessed another database")
      body
    } else {
      val state = forDbPath(dbPath)
      if (state == null) body
      else
        withRead(state) {
          recordRead(state, dbPath)
          body
        }
    }
  }

  // Inspection takes the root before any registry slot/native mutex, sharing
  // the scan deadline rather than entering the ordinary unbounded read wait.
  private[rocksdb] def withDbInspection[A](dbPath: String, budget: OpenIvmMetadataSnapshot.Budget)(
      body: => Either[String, A]
  ): Either[String, A] =
    if (checkpointWorkerPath.get() != null) withDbOperation(dbPath)(body)
    else {
      val state = forDbPath(dbPath)
      if (state == null) body
      else {
        val lock = state.lock.readLock()
        if (!lock.tryLock(budget.remainingNanos, TimeUnit.NANOSECONDS)) Left("busy")
        else
          try body
          finally lock.unlock()
      }
    }

  /** Runs a change of the store at `dbPath` under its root barrier. Its writes report themselves through
    * [[recordWrite]]; `durable` counts the scope as a durable change from its start, as creating or deleting a store
    * does.
    */
  private[openivm] def withDbMutation[A](dbPath: String, durable: Boolean = false)(body: => A): A = {
    if (checkpointWorkerPath.get() != null)
      throw new IllegalStateException("Checkpoint worker attempted to mutate database state")
    val state = forDbPath(dbPath)
    if (state == null) body
    else {
      val observer = writeObserverForTesting
      if (durable && observer != null && state.trackingEnabled) observer(dbPath, !diagnosticStore(state, dbPath))
      val ticket = ticketFor(state)
      if (state.cutsEnabled && ticket != null && !diagnosticStore(state, dbPath))
        withRead(state) {
          if (durable) recordTicketWrite(ticket, dbPath)
          body
        }
      else withRootMutation(state, diagnostic = diagnosticStore(state, dbPath), durable = durable)(body)
    }
  }

  private[rocksdb] val ParallelCaptureKey = "spark.openivm.stateSync.parallelCapture.enabled"

  /** Captures each store of `jobs` into its destination. With `copyClosed`, a closed store unchanged since this JVM
    * last captured it is copied from its files instead of being opened (#583).
    */
  private[rocksdb] def captureDatabases(
      spark: SparkSession,
      jobs: Vector[(String, NioPath)],
      reuse: Boolean,
      copyClosed: Boolean = false
  ): Vector[OpenIvmCheckpointReuse.Capture] = {
    val outcomes = new Array[OpenIvmCheckpointReuse.Capture](jobs.size)
    def capture(index: Int): Unit = {
      val job = jobs(index)
      OpenIvmSnapshotArchive.checkInterrupted()
      Files.createDirectories(job._2.getParent)
      outcomes(index) = OpenIvmRocksDBRegistry.checkpoint(spark, job._1, job._2, reuse, copyClosed)
    }

    val state = forRoot(root(spark))
    require(state.lock.isWriteLockedByCurrentThread, "Database capture requires the root write barrier")
    val parallel = spark.conf.get(ParallelCaptureKey, "false").toBoolean &&
      !OpenIvmRocksDBConf.fromSpark(spark).multiProcess && jobs.size > 1 &&
      jobs.map(_._1).distinct.size == jobs.size && jobs.forall(job => forDbPath(job._1) eq state)
    if (!parallel) {
      OpenIvmMetrics.increment("state_sync.capture.serial")
      jobs.indices.foreach(capture)
    } else {
      val count = math.min(jobs.size, math.min(4, Runtime.getRuntime.availableProcessors()))
      OpenIvmMetrics.increment("state_sync.capture.worker_pool")
      OpenIvmMetrics.updateHistogram("state_sync.capture.worker_pool.width", count.toLong)
      val pool        = Executors.newFixedThreadPool(count)
      val completion  = new ExecutorCompletionService[Unit](pool)
      val next        = new AtomicInteger(0)
      val stop        = new AtomicBoolean(false)
      var interrupted = false
      try {
        (0 until count).foreach { _ =>
          completion.submit(new Callable[Unit] {
            override def call(): Unit = {
              var index = next.getAndIncrement()
              while (index < jobs.size && !stop.get()) {
                val job = jobs(index)
                checkpointWorkerPath.set(job._1)
                try capture(index)
                finally checkpointWorkerPath.remove()
                index = next.getAndIncrement()
              }
            }
          })
        }
        (0 until count).foreach(_ => completion.take().get())
      } catch {
        case error: ExecutionException => throw error.getCause
        case error: InterruptedException =>
          interrupted = true
          throw error
      } finally {
        stop.set(true)
        pool.shutdown()
        // No worker may still hold a native handle or touch the staging tree at barrier release.
        while (!pool.isTerminated)
          try pool.awaitTermination(Long.MaxValue, TimeUnit.NANOSECONDS)
          catch { case _: InterruptedException => interrupted = true }
        if (interrupted) Thread.currentThread().interrupt()
      }
    }
    outcomes.toVector
  }

  private[rocksdb] def mutationCoverageEnabled(spark: SparkSession): Boolean =
    if (!trackingEnabled(spark) || OpenIvmRocksDBConf.fromSpark(spark).multiProcess) false
    else
      try {
        val stateRoot = root(spark)
        val conf      = spark.sessionState.newHadoopConf()
        val warehouseDisjoint = localPathOf(spark.conf.get("spark.sql.warehouse.dir")) match {
          case Some(path) => disjoint(stateRoot, path)
          case None       => nonLocalFileSystem(spark.conf.get("spark.sql.warehouse.dir"), conf)
        }
        val remoteUri = FeatureGate.stateSyncUri(spark).get
        val remoteDisjoint = remoteLocalPath(remoteUri) match {
          case Some(path) => disjoint(stateRoot, path)
          case None       => remoteHasNonLocalScheme(remoteUri)
        }
        observeTelemetrySinks(spark, stateRoot)
        val telemetryIsUncaptured = !forRoot(stateRoot).untrackedSinkObserved
        FeatureGate.statePath(spark).isDefined &&
        warehouseDisjoint &&
        remoteDisjoint &&
        telemetryIsUncaptured
      } catch {
        case NonFatal(_) => false
      }

  // An overlapping/unknown sink may still write after the originating request finishes (or its
  // configuration changes). Once observed, do not reuse cached coverage for this live root.
  private[rocksdb] def markUntrackedSink(stateRoot: NioPath): Unit =
    forRoot(stateRoot).untrackedSinkObserved = true

  private[rocksdb] def hasUntrackedSink(stateRoot: NioPath): Boolean =
    forRoot(stateRoot).untrackedSinkObserved

  private[rocksdb] def observeTelemetrySinks(spark: SparkSession, stateRoot: NioPath): Unit = {
    val disjoint =
      try {
        val sinks = Seq(FeatureGate.telemetryUri(spark), FeatureGate.oneLakeTelemetryDir(spark)).flatten
        val spanSinksDisjoint = sinks.isEmpty || {
          val conf = spark.sessionState.newHadoopConf()
          sinks.forall(telemetrySinkDisjoint(_, conf, stateRoot))
        }
        spanSinksDisjoint && queueSinkDisjoint(spark, stateRoot)
      } catch { case NonFatal(_) => false }
    if (!disjoint) markUntrackedSink(stateRoot)
    observeRuntimeTelemetrySinks(stateRoot)
  }

  private[rocksdb] def observeRuntimeTelemetrySinks(stateRoot: NioPath): Unit =
    if (!BoundedTelemetryRuntime.sinksDisjoint((uri, conf) => telemetrySinkDisjoint(uri, conf, stateRoot)))
      markUntrackedSink(stateRoot)

  private def queueSinkDisjoint(spark: SparkSession, stateRoot: NioPath): Boolean = {
    // The plugin reads driver SparkConf and driver Hadoop configuration, not the SQL session overrides.
    val sc = spark.sparkContext
    BoundedTelemetryQueue
      .configuredDestinationUris(sc.getConf)
      .forall(telemetrySinkDisjoint(_, sc.hadoopConfiguration, stateRoot))
  }

  /** Whether telemetry written to `value` stays outside `stateRoot`. A `file:` URI names a local path whichever
    * filesystem serves the scheme, as Hive's `ProxyLocalFileSystem` does, so that path must lie outside the root. Any
    * other URI must name an authority on a filesystem that is not the local one, whatever class implements it, as
    * OneLake's `abfss:` is, and a path that is not the root's own.
    */
  private[spark] def telemetrySinkDisjoint(value: String, conf: Configuration, stateRoot: NioPath): Boolean =
    try {
      val path = new Path(value)
      val uri  = path.toUri
      // Do not guess what a relative or default-FS path maps to.
      if (!path.isAbsolute || uri.getScheme == null || uri.getFragment != null || uri.getQuery != null) false
      else if (uri.getScheme.equalsIgnoreCase("file")) {
        if (uri.getAuthority != null) false
        else {
          val lexical = Paths.get(uri).toAbsolutePath.normalize()
          // Resolve existing ancestor symlinks even when the output directory does not yet exist.
          // Probe each path once: a sink directory that a queue worker creates or removes between
          // separate existence probes must not read as unresolvable and permanently disable reuse.
          def resolve(path: NioPath): NioPath =
            try path.toRealPath()
            catch {
              case _: NoSuchFileException if !Files.isSymbolicLink(path) && path.getParent != null =>
                resolve(path.getParent).resolve(path.getFileName)
            }
          disjoint(stateRoot, lexical) && disjoint(stateRoot, resolve(lexical))
        }
      } else
        // A filesystem that writes the URI's path to local disk, as a local emulation may, must still miss the root.
        uri.getAuthority != null && nonLocalFileSystem(value, conf) &&
        scala.util.Try(Paths.get(uri.getPath).normalize()).toOption.forall(disjoint(stateRoot, _))
    } catch { case NonFatal(_) => false }

  /** The local path `value` names: a path without a scheme or a `file:` URI. None for any other scheme. */
  private def localPathOf(value: String): Option[NioPath] = {
    val uri = new Path(value).toUri
    if (uri.getScheme == null) Some(Paths.get(value).toFile.getCanonicalFile.toPath)
    else if (uri.getScheme.equalsIgnoreCase("file")) Some(Paths.get(uri).toFile.getCanonicalFile.toPath)
    else None
  }

  /** Whether `value` names a filesystem that cannot hold local files, such as OneLake's `abfss:`. A scheme whose
    * implementation is the local filesystem, or that cannot be resolved, is not.
    */
  private def nonLocalFileSystem(value: String, conf: Configuration): Boolean =
    try {
      val scheme = new Path(value).toUri.getScheme
      scheme != null && !scheme.equalsIgnoreCase("file") && {
        val impl = FileSystem.getFileSystemClass(scheme, conf)
        !classOf[LocalFileSystem].isAssignableFrom(impl) && !classOf[RawLocalFileSystem].isAssignableFrom(impl)
      }
    } catch { case NonFatal(_) => false }

  private def remoteLocalPath(value: String): Option[NioPath] =
    try {
      val uri = new Path(value).toUri
      Option(uri.getScheme).filter(_.equalsIgnoreCase("file")).map(_ => Paths.get(uri).toFile.getCanonicalFile.toPath)
    } catch {
      case NonFatal(_) => None
    }

  private def remoteHasNonLocalScheme(value: String): Boolean =
    try Option(new Path(value).toUri.getScheme).exists(scheme => !scheme.equalsIgnoreCase("file"))
    catch { case NonFatal(_) => false }

  private def disjoint(left: NioPath, right: NioPath): Boolean =
    !left.startsWith(right) && !right.startsWith(left)

  private[spark] def currentMutationGenerationForTesting(spark: SparkSession): Long =
    currentMutationGeneration(spark)

  private[common] def captureQueuedForTesting(spark: SparkSession): Boolean =
    forRoot(root(spark)).lock.hasQueuedThreads

  private[rocksdb] def withMutationRootForTesting(path: NioPath)(body: => Unit): Unit = {
    val state = forRoot(path.toFile.getCanonicalFile.toPath)
    withRead(state) {
      state.trackingEnabled = true
      val scope = state.openScope(diagnostic = false, durable = true)
      try body
      finally state.closeScope(scope)
    }
  }

  private[rocksdb] def withCaptureRootForTesting(path: NioPath)(body: => Unit): Unit = {
    val state = forRoot(path.toFile.getCanonicalFile.toPath)
    val lock  = state.lock.writeLock()
    lock.lockInterruptibly()
    try body
    finally lock.unlock()
  }

  private[rocksdb] def captureQueuedForTesting(path: NioPath): Boolean =
    forRoot(path.toFile.getCanonicalFile.toPath).lock.hasQueuedThreads ||
      forRoot(path.toFile.getCanonicalFile.toPath).waitingCuts.get() > 0

  private[rocksdb] def exclusionDecision(
      spark: SparkSession,
      since: Long,
      metadata: Map[String, Option[MvMetadata]]
  ): Either[String, Set[String]] =
    forRoot(root(spark)).exclusionDecision(since, metadata)

  private[rocksdb] def committedCut(spark: SparkSession, generation: Long): Unit =
    forRoot(root(spark)).committedCut(generation)

  private[rocksdb] def activeStores(spark: SparkSession): Set[String] =
    forRoot(root(spark)).activeStores

  private[rocksdb] def mutationGenerationForTesting(path: NioPath): Long =
    forRoot(path.toFile.getCanonicalFile.toPath).mutationGeneration.get()

  private[rocksdb] def diagnosticGenerationForTesting(path: NioPath): Long =
    forRoot(path.toFile.getCanonicalFile.toPath).diagnosticGeneration.get()

  private[rocksdb] def requestMutationGenerationForTesting(path: NioPath): Long =
    forRoot(path.toFile.getCanonicalFile.toPath).requestMutationGeneration()

  /** Captures the root exclusively. A `publication` capture also waits until no replacement window is open,
    * so a published snapshot never carries an uncommitted swap journal.
    */
  private[rocksdb] def withCapture[A](
      spark: SparkSession,
      publication: Boolean = false,
      canExclude: () => Boolean = () => false
  )(body: => A): A = {
    val state = forRoot(root(spark))
    state.trackingEnabled = state.trackingEnabled || trackingEnabled(spark)
    if (state.lock.getReadHoldCount > 0 && !state.lock.isWriteLockedByCurrentThread)
      throw new IllegalStateException("OpenIVM state capture cannot run inside a state mutation")
    if (publication && state.ownsReplacement(Thread.currentThread()))
      throw new IllegalStateException("OpenIVM state publication cannot run inside its own uncommitted replacement")
    val lock      = state.lock.writeLock()
    val reentrant = lock.isHeldByCurrentThread
    lock.lockInterruptibly()
    // Windows open without the barrier, so only the outermost capture can wait one out without holding it.
    while (publication && !reentrant && state.replacementOpen) {
      lock.unlock()
      state.awaitReplacements()
      lock.lockInterruptibly()
    }
    var locked = true
    try {
      if (!reentrant) {
        state.waitingCuts.incrementAndGet()
        try
          while (
            (publication && state.replacementOpen) ||
            (state.hasActiveScopes && !(publication && canExclude()))
          ) {
            lock.unlock()
            locked = false
            Thread.sleep(10L)
            lock.lockInterruptibly()
            locked = true
          }
        finally state.waitingCuts.decrementAndGet()
      }
      body
    } finally if (locked) lock.unlock()
  }
}
