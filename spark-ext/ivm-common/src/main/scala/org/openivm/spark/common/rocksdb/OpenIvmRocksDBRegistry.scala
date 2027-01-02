package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.util.ShutdownHookManager
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.OpenIvmListenerQueue
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.rocksdb.{RocksDBException, Status}
import org.slf4j.LoggerFactory

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, LinkOption, NoSuchFileException, Paths}
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.locks.ReentrantLock
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

object OpenIvmRocksDBRegistry {
  private val log = LoggerFactory.getLogger(getClass)

  // Table files averaging under this are the flushes of stores opened for one small write at a time.
  private val SmallTableBytes = 4L * 1024L * 1024L

  /** A store opened for one operation at a time never stays open for [[OpenIvmMaintenanceCoordinator]], so it does
    * that pass's work itself after each use: it retires old commit manifests and compacts its small table files once
    * they pile up. Otherwise every write would leave one more manifest and more table files in the state root.
    */
  private def maintainTransient(db: OpenIvmRocksDB, conf: OpenIvmRocksDBConf): Unit =
    try {
      db.cleanup(conf.minVersionsToRetain)
      db.compactSmallTables(conf.compactionThresholdSstCount, SmallTableBytes)
      ()
    } catch {
      case NonFatal(error) => log.warn(s"openivm-rocksdb maintenance failed for ${db.path}", error)
    }

  /** Invariant snapshot used by deterministic tests to assert the registry has
    * quiesced: no live native handles, no map-reachable entries, no slots.
    */
  private[rocksdb] final case class HandleSnapshot(
      liveHandleCount: Int,
      reachableHandleCount: Int,
      slotCount: Int
  )

  private final case class Entry(
      db: OpenIvmRocksDB,
      columnFamilies: Set[String],
      appIds: Set[String]
  )

  private final case class Handover(db: OpenIvmRocksDB, conf: OpenIvmRocksDBConf, columnFamilies: Set[String])

  private final class Slot(canonicalPath: String) {
    private val lock = new ReentrantLock(true)
    // Nested dependency mutations borrow the outer operation's handle, never a second native lock.
    private var scoped: Entry = null
    // Written under `lock`; read without it to find a live handle, which a reader re-checks before use.
    @volatile private var entry: Entry = null
    // Set (under `lock`) at the instant this slot is pruned from `entries`.
    // A thread that fetched this slot from the map BEFORE the prune can still
    // call `getOrOpen`; without this flag it would re-populate a slot that is
    // no longer the map's canonical slot for the path, leaving an ORPHANED live
    // RocksDB whose `<dbPath>/LOCK` a fresh slot then fails to acquire
    // ("lock hold by current process"). A retired slot refuses `getOrOpen` so
    // the registry re-fetches the current slot instead.
    // Written under `lock` and never cleared, so a reader may check it without the lock.
    @volatile private var retired: Boolean   = false
    @volatile var initializingNewDb: Boolean = false
    // A store that `transient` left open under `lock` for the next thread already waiting in `transient`, so a queue
    // of writers opens it once. Every other use of the slot closes it first.
    private var handedOver: Handover = null
    private val transientWaiters     = new AtomicInteger(0)
    // Timed operations in the order they arrived, guarded by itself. Only the first one waits for `lock`, so an
    // operation whose deadline moves keeps its place.
    private val timedQueue = new java.util.ArrayDeque[AnyRef]()
    // When a timed operation last ran to its end, written under `lock`.
    @volatile private var finished = Option.empty[Long]

    private def closeHandover(): Unit = {
      val open = handedOver
      handedOver = null
      if (open != null) open.db.close()
    }

    /** When a timed operation last finished, or `began` if none has since. */
    def progressSince(began: Long): Long = finished.filter(_ - began > 0L).getOrElse(began)

    private def deadline(conf: OpenIvmRocksDBConf, began: Long): Long =
      progressSince(began) + TimeUnit.MILLISECONDS.toNanos(conf.lockTimeoutMs)

    private def awaitTurn(conf: OpenIvmRocksDBConf, began: Long, turn: AnyRef): Unit = {
      def left: Long = deadline(conf, began) - System.nanoTime()
      def expired(): Nothing =
        throw OpenIvmStateLockedException.busy(
          canonicalPath,
          conf.lockTimeoutMs,
          new java.util.concurrent.TimeoutException
        )
      try {
        timedQueue.synchronized {
          timedQueue.add(turn)
          while (timedQueue.peek ne turn) {
            if (left <= 0L) expired()
            TimeUnit.NANOSECONDS.timedWait(timedQueue, left)
          }
        }
        if (!lock.tryLock(left, TimeUnit.NANOSECONDS)) expired()
      } catch {
        case e: InterruptedException =>
          Thread.currentThread().interrupt()
          throw OpenIvmStateLockedException.busy(canonicalPath, conf.lockTimeoutMs, e)
      }
    }

    private def endTurn(turn: AnyRef): Unit = timedQueue.synchronized {
      timedQueue.remove(turn)
      timedQueue.notifyAll()
    }

    def getOrOpen(spark: SparkSession, appId: String, requestedColumnFamilies: Set[String]): OpenIvmRocksDB = {
      lock.lock()
      try {
        if (retired) throw SlotRetiredSignal
        val current = entry
        if (current != null) {
          OpenIvmMetrics.increment("rocksdb.registry.get_or_open.hit")
          assertSubset(canonicalPath, current, requestedColumnFamilies)
          if (!current.appIds.contains(appId)) {
            entry = current.copy(appIds = current.appIds + appId)
          }
          current.db
        } else {
          OpenIvmMetrics.increment("rocksdb.registry.get_or_open.miss")
          closeHandover()
          val conf = OpenIvmRocksDBConf.fromSpark(spark)
          val db = new OpenIvmRocksDB(
            canonicalPath,
            conf,
            requestedColumnFamilies.toSeq.sorted.filterNot(_ == OpenIvmRocksDB.DefaultColumnFamilyName)
          )
          initializingNewDb = !conf.multiProcess && Files.notExists(Paths.get(canonicalPath), LinkOption.NOFOLLOW_LINKS)
          try {
            if (initializingNewDb) beforeFirstOpenForTesting(canonicalPath)
            db.load()
            OpenIvmMaintenanceCoordinator.register(db, conf)
            entry = Entry(db, requestedColumnFamilies, Set(appId))
            publishOpenEntryCount(openEntryCount.incrementAndGet())
            db
          } catch {
            case error: Throwable =>
              cleanupFailedOpen(db, error)
          } finally initializingNewDb = false
        }
      } finally {
        lock.unlock()
      }
    }

    def checkpoint(
        spark: SparkSession,
        destination: java.nio.file.Path,
        reuse: Boolean,
        copyClosed: Boolean
    ): OpenIvmCheckpointReuse.Capture = {
      lock.lock()
      try {
        if (retired) throw SlotRetiredSignal
        // Without other processes, the sequence number shows later captures whether the store changed.
        val sequenced = !OpenIvmRocksDBConf.fromSpark(spark).multiProcess
        if (entry != null) {
          val capture =
            if (reuse) OpenIvmCheckpointReuse.checkpoint(entry.db, destination)
            else {
              val families = entry.db.checkpointTo(destination)
              OpenIvmCheckpointReuse.Capture("fresh", families.contains(OpenIvmRocksDB.RetainedBlocks))
            }
          if (sequenced) capture.copy(sequence = Some(entry.db.latestSequenceNumber), families = entry.db.familyNames)
          else capture
        } else {
          closeHandover()
          val conf  = OpenIvmRocksDBConf.fromSpark(spark)
          val store = java.nio.file.Paths.get(canonicalPath)
          // Another process can change a store without this JVM seeing it. In this one, the slot lock held here admits
          // no other open of the store.
          val copying  = copyClosed && !conf.multiProcess
          val replayed = if (copying) OpenIvmClosedStoreCapture.replay(store, destination) else None
          replayed match {
            case Some(capture) =>
              OpenIvmMetrics.increment("rocksdb.registry.checkpoint.closed_copy")
              capture.copy(outcome = "closed", sequence = None)
            case None =>
              OpenIvmMetrics.increment("rocksdb.registry.checkpoint.closed_open")
              val db = new OpenIvmRocksDB(canonicalPath, conf, Seq.empty)
              val (capture, settled) =
                try {
                  val families = db.checkpointTo(destination)
                  OpenIvmCheckpointReuse.Capture(
                    if (reuse) "fallback" else "fresh",
                    families.contains(OpenIvmRocksDB.RetainedBlocks),
                    sequence = if (sequenced) Some(db.latestSequenceNumber) else None,
                    families = families
                  ) -> (copying && db.headSettled)
                } finally db.close()
              if (settled) OpenIvmClosedStoreCapture.remember(store, destination, capture)
              else if (copying) OpenIvmClosedStoreCapture.forget(store)
              capture
          }
        }
      } finally lock.unlock()
    }

    /** The open store's sequence number and column families; None when the store is not open. */
    def openState(): Option[(Long, Set[String])] = {
      lock.lock()
      try Option(entry).map(open => (open.db.latestSequenceNumber, open.db.familyNames))
      finally lock.unlock()
    }

    def closeNow(): Boolean = {
      lock.lock()
      try {
        closeHandover()
        if (entry != null) {
          closeEntry(canonicalPath, entry)
          entry = null
          publishOpenEntryCount(openEntryCount.decrementAndGet())
        }
        entry == null
      } finally {
        lock.unlock()
      }
    }

    def closeForAppId(appId: String): Boolean = {
      lock.lock()
      try {
        val current = entry
        if (current != null && current.appIds.contains(appId)) {
          val remainingAppIds = current.appIds - appId
          if (remainingAppIds.isEmpty) {
            closeEntry(canonicalPath, current)
            entry = null
            publishOpenEntryCount(openEntryCount.decrementAndGet())
          } else {
            entry = current.copy(appIds = remainingAppIds)
          }
        }
        entry == null
      } finally {
        lock.unlock()
      }
    }

    def overrideAppIds(appIds: Set[String]): Unit = {
      lock.lock()
      try {
        val current = entry
        if (current == null) {
          throw new IllegalArgumentException(s"No open RocksDB registry entry found for $canonicalPath")
        }
        entry = current.copy(appIds = appIds)
      } finally {
        lock.unlock()
      }
    }

    /** Atomically retire-and-report for pruning: if the slot holds no open
      * entry it is marked retired (so no later `getOrOpen` reuses it) and `true`
      * is returned, telling the caller it is safe to remove from `entries`. A
      * slot that still has an entry is left untouched. Called inside the map's
      * `computeIfPresent` so the retire + map removal are atomic with respect to
      * a concurrent `getOrOpen` that has already fetched this slot.
      *
      * Never waits: the map bin also holds other stores' slots, and a store being
      * opened or closed keeps its slot locked. A thread that holds the slot or
      * waits for it opens the store or prunes the slot itself.
      */
    def retireIfEmpty(): Boolean =
      !lock.hasQueuedThreads && timedQueue.synchronized(timedQueue.isEmpty) && lock.tryLock() && {
        try {
          if (entry == null && scoped == null && handedOver == null) retired = true
          retired
        } finally lock.unlock()
      }

    def isRetired: Boolean = retired

    def hasEntry: Boolean = {
      lock.lock()
      try entry != null
      finally lock.unlock()
    }

    def currentDbForTesting: Option[OpenIvmRocksDB] = {
      lock.lock()
      try Option(entry).map(_.db)
      finally lock.unlock()
    }

    /** The open handle, if any, without waiting for the slot. */
    def live: Option[OpenIvmRocksDB] = Option(entry).map(_.db)

    /** Runs `body` with this JVM's open handle, or with one opened for `body` alone and closed after it. The slot
      * stays locked throughout, so no other thread of this JVM opens the store natively meanwhile. A thread that
      * waits without a deadline can take over an open handle. Timed waiters may leave the queue, so they
      * never participate in handoff and release the store for other drivers after each operation.
      *
      * `timedFrom` is when a timed operation began. It fails once none has finished for a whole lock timeout since, be
      * it for an operation of this JVM or another driver's lock, however long a queue that keeps moving takes.
      */
    def transient[A](conf: OpenIvmRocksDBConf, requestedColumnFamilies: Set[String], timedFrom: Option[Long])(
        body: OpenIvmRocksDB => A
    ): A = {
      // An operation nested in another one of this thread shares its turn.
      timedFrom.filterNot(_ => lock.isHeldByCurrentThread) match {
        case None =>
          transientWaiters.incrementAndGet()
          lock.lock()
          transientWaiters.decrementAndGet()
          locked(conf, requestedColumnFamilies, timedFrom)(body)
        case Some(began) =>
          val turn = new Object
          try {
            awaitTurn(conf, began, turn)
            locked(conf, requestedColumnFamilies, timedFrom)(body)
          } finally endTurn(turn)
      }
    }

    /** [[transient]] once this thread has `lock`, which it releases. */
    private def locked[A](conf: OpenIvmRocksDBConf, requestedColumnFamilies: Set[String], timedFrom: Option[Long])(
        body: OpenIvmRocksDB => A
    ): A =
      try {
        if (retired) throw SlotRetiredSignal
        val current = if (entry != null) entry else scoped
        val result = if (current != null) {
          assertSubset(canonicalPath, current, requestedColumnFamilies)
          body(current.db)
        } else {
          if (
            handedOver != null && (timedFrom.isDefined || handedOver.conf != conf || handedOver.columnFamilies != requestedColumnFamilies)
          )
            closeHandover()
          val received = handedOver
          handedOver = null
          val db =
            if (received != null) received.db
            else
              new OpenIvmRocksDB(
                canonicalPath,
                conf,
                requestedColumnFamilies.toSeq.sorted.filterNot(_ == OpenIvmRocksDB.DefaultColumnFamilyName),
                lockDeadlineNanos = timedFrom.map(deadline(conf, _))
              )
          var failure: Throwable = null
          try {
            def run(): A = {
              val result = body(db)
              maintainTransient(db, conf)
              result
            }
            if (timedFrom.isDefined) db.withSession {
              scoped = Entry(db, requestedColumnFamilies, Set.empty)
              run()
            }
            else {
              if (received == null) db.load()
              run()
            }
          } catch {
            case error: Throwable =>
              failure = error
              throw error
          } finally {
            scoped = null
            if (timedFrom.isEmpty && failure == null && transientWaiters.get() > 0)
              handedOver = Handover(db, conf, requestedColumnFamilies)
            else
              try db.close()
              catch {
                case closeError: Throwable =>
                  if (failure != null) failure.addSuppressed(closeError) else throw closeError
              }
          }
        }
        if (timedFrom.isDefined && lock.getHoldCount == 1) finished = Some(System.nanoTime())
        result
      } finally lock.unlock()

    /** Recovers a transaction whose owner stopped before publishing it, as any open of the store would, when no
      * other process holds the store. In single-process mode this JVM must not hold it either: its own commits
      * finish under its handle. False while a holder may still publish it.
      */
    def recoverIfUnheld(conf: OpenIvmRocksDBConf, waitNanos: Long): Boolean = {
      if (!lock.tryLock(math.max(0L, waitNanos), TimeUnit.NANOSECONDS)) return false
      try {
        val current = entry
        if (retired) false
        else if (current != null) {
          // A multi-process entry keeps no native handle between operations, so opening it recovers the store.
          current.db.conf.multiProcess && {
            try {
              current.db.load()
              true
            } catch { case _: OpenIvmStateLockedException => false }
          }
        } else {
          closeHandover()
          val db = new OpenIvmRocksDB(canonicalPath, conf, Seq.empty, lockWait = 0L)
          try {
            db.load()
            true
          } catch {
            case _: OpenIvmStateLockedException => false
          } finally db.close()
        }
      } finally lock.unlock()
    }

    def captureMetadataIfOpen(
        appId: String,
        budget: OpenIvmMetadataSnapshot.Budget
    ): Either[String, OpenIvmMetadataSnapshot.Captured] = {
      if (!lock.tryLock(budget.remainingNanos, TimeUnit.NANOSECONDS))
        return Left("busy")
      try {
        if (retired || entry == null) Left("not_open")
        else if (!entry.appIds.contains(appId)) Left("not_owned")
        else entry.db.captureMetadataIfOpen(budget)
      } finally lock.unlock()
    }

    /** Close any live entry, then run `afterClose` (a caller-supplied filesystem
      * delete) — all while holding `lock`, so no concurrent [[getOrOpen]] can
      * install a handle on this path between the close and the delete (the
      * classic close/delete TOCTOU). The slot is marked `retired` before the
      * lock is released, so an opener that fetched this slot earlier observes
      * the retirement (via `SlotRetiredSignal`) and retries against a fresh
      * slot rather than reopening half-deleted state. Returns false WITHOUT
      * running `afterClose` when the slot was already retired, telling the
      * caller to retry with a fresh slot.
      *
      * `retired` is set in a `finally` so it holds even when `afterClose`
      * throws: the handle is already closed and the dead slot must still be
      * evicted, so lifecycle state stays safe and retryable while the delete
      * failure propagates to the caller instead of being silently swallowed.
      */
    def closeAndRun(afterClose: () => Unit): Boolean = {
      lock.lock()
      try {
        if (retired) {
          false
        } else {
          closeHandover()
          if (entry != null) {
            closeEntry(canonicalPath, entry)
            entry = null
            publishOpenEntryCount(openEntryCount.decrementAndGet())
          }
          try {
            afterClose()
          } finally {
            retired = true
          }
          true
        }
      } finally {
        lock.unlock()
      }
    }
  }

  private val entries               = new ConcurrentHashMap[String, Slot]()
  private val listenerAppIds        = ConcurrentHashMap.newKeySet[String]()
  private val openEntryCount        = new AtomicInteger(0)
  private val shutdownHookInstalled = new AtomicBoolean(false)

  // Before Spark's own hook (FileSystem priority + 30): drain while the SparkContext and the
  // cached Hadoop file systems (closed at FileSystem priority) are still open.
  private val ShutdownHookPriority  = FileSystem.SHUTDOWN_HOOK_PRIORITY + 35
  private val ShutdownCloseMarginMs = 30000L

  // Test-only park point, invoked after `slotFor` selects a slot but before the
  // slot lock is acquired. Lets a deterministic test force the exact
  // select-then-retire-then-open interleaving. A volatile no-op in production.
  @volatile private var afterSlotSelectionHookForTesting: String => Unit = (_: String) => ()
  @volatile private var beforeFirstOpenForTesting: String => Unit        = (_: String) => ()

  private[spark] def setBeforeFirstOpenForTesting(hook: String => Unit): Unit =
    beforeFirstOpenForTesting = hook

  // The slot is still opening a path that did not exist before this open. No registration can be written there yet.
  private[common] def isInitializingNewDb(dbPath: String): Boolean =
    Option(entries.get(canonicalLocalPath(dbPath))).exists(_.initializingNewDb)

  // Internal control signal: a `getOrOpen` reached a slot that was retired by a
  // concurrent prune. The caller re-fetches the current slot and retries. Never
  // escapes the registry; carries no stack trace (hot path, not an error).
  private object SlotRetiredSignal extends RuntimeException("openivm-rocksdb slot retired") {
    override def fillInStackTrace(): Throwable = this
  }
  // A retired slot is removed from the map in the same `computeIfPresent` that
  // retires it, so the retry converges within a couple of spins; the bound only
  // guards against an unforeseen livelock.
  private val MaxSlotRetries = 1024

  def getOrOpen(spark: SparkSession, dbPath: String, columnFamilies: Seq[String]): OpenIvmRocksDB = {
    installShutdownHookIfNeeded(spark)
    OpenIvmStateSync.maybeRestore(spark)
    if (new java.io.File(dbPath, "CURRENT").isFile)
      OpenIvmStateBarrier.withDbOperation(dbPath) {
        getOrOpenAfterRestore(spark, dbPath, columnFamilies)
      }
    else
      OpenIvmStateBarrier.withDbMutation(dbPath) {
        getOrOpenAfterRestore(spark, dbPath, columnFamilies)
      }
  }

  private def getOrOpenAfterRestore(
      spark: SparkSession,
      dbPath: String,
      columnFamilies: Seq[String]
  ): OpenIvmRocksDB = {
    val appId         = spark.sparkContext.applicationId
    val canonicalPath = canonicalLocalPath(dbPath)
    val requestedColumnFamilies =
      (Set(OpenIvmRocksDB.DefaultColumnFamilyName) ++ columnFamilies.filterNot(
        _ == OpenIvmRocksDB.DefaultColumnFamilyName
      ))

    registerSparkListenerIfNeeded(spark, appId)
    var attempts = 0
    while (true) {
      val slot = slotFor(canonicalPath)
      afterSlotSelectionHookForTesting(canonicalPath)
      try {
        return slot.getOrOpen(spark, appId, requestedColumnFamilies)
      } catch {
        case SlotRetiredSignal =>
          // The slot was retired by a concurrent prune or closeAndDelete. Help
          // evict the exact dead slot (identity- and retired-checked, so a fresh
          // concurrent slot is never dropped), then retry against a live slot.
          evictIfRetired(canonicalPath, slot)
          attempts += 1
          if (attempts >= MaxSlotRetries) {
            throw new IllegalStateException(
              s"openivm-rocksdb registry could not obtain a live slot for $canonicalPath " +
                s"after $MaxSlotRetries retries (persistent prune/get race)"
            )
          }
          OpenIvmMetrics.increment("rocksdb.registry.get_or_open.slot_retired_retry")
      }
    }
    // Unreachable: the loop only exits via `return` or `throw`.
    throw new IllegalStateException("unreachable")
  }

  def close(dbPath: String): Unit = {
    OpenIvmStateBarrier.withDbOperation(dbPath) {
      closeUnderBarrier(dbPath)
    }
  }

  private final case class CachedRead(token: String, value: Any)

  private final class ReadCache {
    @volatile var last: Option[CachedRead] = None
  }

  /** How long housekeeping that may skip a store, such as pruning, waits for another commit to it to publish. */
  private[common] val HousekeepingPatienceMs = 2000L

  // Values derived from committed snapshots, keyed by store and by what was derived, reused while the store's
  // commit token is unchanged.
  private val committedReads = new ConcurrentHashMap[(String, String), ReadCache]()

  private def readSnapshot[A](path: String, families: Set[String], cacheKey: Option[String])(
      body: OpenIvmRocksDB.StateReader => A
  ): OpenIvmRocksDB.CommittedRead[A] = {
    import OpenIvmRocksDB.CommittedRead
    def load() = OpenIvmRocksDB.readCommitted(path, families)(body)

    cacheKey match {
      case None => OpenIvmStateBarrier.withDbOperation(path)(load())
      case Some(key) =>
        val cache   = committedReads.computeIfAbsent(path -> key, _ => new ReadCache)
        def token() = OpenIvmRocksDB.commitToken(path)
        def cached(current: Option[String]): Option[CommittedRead[A]] =
          cache.last
            .filter(value => current.contains(value.token))
            .map(value => CommittedRead.Read(value.value.asInstanceOf[A]))

        cached(token()).getOrElse {
          OpenIvmStateBarrier.withDbOperation(path) {
            cache.synchronized {
              val before = token()
              cached(before).getOrElse {
                val snapshot = load()
                snapshot match {
                  case CommittedRead.Read(value) =>
                    before.filter(token().contains).foreach(t => cache.last = Some(CachedRead(t, value)))
                  case CommittedRead.Absent      => cache.last = None
                  case _: CommittedRead.InFlight => ()
                }
                snapshot
              }
            }
          }
        }
    }
  }

  private def liveHandle(canonicalPath: String): Option[OpenIvmRocksDB] =
    Option(entries.get(canonicalPath)).flatMap(_.live).filter(db => !db.conf.multiProcess && !db.isClosed)

  /** Whether this JVM keeps the store at `dbPath` open. Every store counts in multi-process mode, where each
    * operation takes the store's cross-process lock instead.
    */
  private[common] def holds(spark: SparkSession, dbPath: String): Boolean =
    OpenIvmRocksDBConf.fromSpark(spark).multiProcess || liveHandle(canonicalLocalPath(dbPath)).isDefined

  /** The committed state of the store at `dbPath`, read without taking its lock or keeping it open.
    *
    * A store this JVM keeps open is read through that handle, consistent with this JVM's own commits. Any other
    * store is read from a RocksDB read-only snapshot closed before this returns, so reading another view's or
    * another application's state never blocks its owner, never pins a handle and writes nothing. A snapshot
    * that shows an unpublished commit to `families` is read again; a commit whose owner stopped is first
    * recovered, as any open of the store would. `cacheKey` names what `body` derives: the value is reused while
    * the store commits nothing. After `patienceMs` (default: the lock timeout) a commit still in flight fails
    * with [[OpenIvmStateLockedException]]. `None` when no store exists.
    */
  private[common] def read[A](
      spark: SparkSession,
      dbPath: String,
      families: Set[String],
      cacheKey: Option[String],
      patienceMs: Option[Long] = None,
      waitForFirstOpen: Boolean = false
  )(body: OpenIvmRocksDB.StateReader => A): Option[A] = {
    OpenIvmStateSync.maybeRestore(spark)
    val canonicalPath = canonicalLocalPath(dbPath)
    afterSlotSelectionHookForTesting(canonicalPath)
    val conf     = OpenIvmRocksDBConf.fromSpark(spark)
    val waitMs   = patienceMs.getOrElse(conf.lockTimeoutMs)
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs)
    val current  = new File(canonicalPath, "CURRENT")
    if (waitForFirstOpen && conf.multiProcess && !current.isFile)
      awaitFirstCurrent(current, deadline, waitMs)
    var result    = Option.empty[Option[A]]
    var failure   = Option.empty[Throwable]
    var pause     = 5L
    var missingAt = Option.empty[(String, Set[String])]
    while (result.isEmpty) {
      if (!current.isFile) result = Some(None)
      else
        liveHandle(canonicalPath) match {
          case Some(db) =>
            try result = Some(Some(db.withSession(body(db.reader))))
            catch {
              // A DROP closed the handle meanwhile: read whatever replaced it.
              case closed: IllegalStateException if db.isClosed => failure = Some(closed)
            }
          case None =>
            try {
              readSnapshot(canonicalPath, families, cacheKey)(body) match {
                case OpenIvmRocksDB.CommittedRead.Read(value) => result = Some(Some(value))
                case OpenIvmRocksDB.CommittedRead.Absent      => result = Some(None)
                case OpenIvmRocksDB.CommittedRead.InFlight(transactions) =>
                  failure = Some(new IOException(s"unpublished transactions ${transactions.mkString(", ")}"))
                  if (recoverAbandoned(canonicalPath, conf, deadline)) pause = 0L
              }
            } catch {
              // The owner may delete a file the snapshot is opening: compaction, log rollover or a DROP. RocksDB
              // reports that as Corruption, so the store is corrupt only if a re-read misses the same files while
              // CURRENT and its MANIFEST are unchanged.
              case error: RocksDBException if Option(error.getStatus).exists(_.getCode == Status.Code.Corruption) =>
                val missing = missingFiles(canonicalPath, error)
                val seen    = manifestState(canonicalPath) -> missing
                if (missing.isEmpty || missingAt.contains(seen))
                  throw new OpenIvmStateCorruptException(canonicalPath, error)
                missingAt = Some(seen)
                failure = Some(error)
                pause = 0L
              case error: RocksDBException => failure = Some(error)
              case error: IOException      => failure = Some(error)
            }
        }
      if (result.isEmpty) {
        if (System.nanoTime() - deadline > 0L)
          throw OpenIvmStateLockedException.busy(canonicalPath, waitMs, failure.orNull)
        if (pause > 0L) Thread.sleep(pause)
        pause = math.min(math.max(pause * 2L, 5L), 250L)
      }
    }
    result.get
  }

  private def awaitFirstCurrent(current: File, deadline: Long, waitMs: Long): Unit = {
    val directory = current.getParentFile.toPath
    val path      = current.toPath
    def opening: Boolean =
      Files.notExists(path, LinkOption.NOFOLLOW_LINKS) && {
        try {
          val state = Files.readAttributes(directory, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
          state.isDirectory && System.currentTimeMillis() - state.lastModifiedTime().toMillis < waitMs
        } catch { case _: NoSuchFileException => false }
      }
    var remaining = deadline - System.nanoTime()
    if (remaining > 0L && opening) {
      OpenIvmMetrics.increment("rocksdb.registry.read.await_first_open")
      do {
        TimeUnit.NANOSECONDS.sleep(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(50L)))
        remaining = deadline - System.nanoTime()
      } while (remaining > 0L && opening)
    }
  }

  private val StoreFile = """(\d+)\.(sst|ldb|log|blob)|MANIFEST-\d+""".r

  /** The store files a RocksDB "No such file or directory" status names that the store no longer has. */
  private def missingFiles(canonicalPath: String, error: RocksDBException): Set[String] = {
    val message = (Option(error.getMessage) ++ Option(error.getStatus).flatMap(s => Option(s.getState))).mkString(" ")
    def absent(name: String): Boolean = !new File(canonicalPath, name).exists()
    if (!message.contains("No such file or directory")) Set.empty
    else
      StoreFile
        .findAllMatchIn(message)
        .flatMap { m =>
          Option(m.group(2)) match {
            // RocksDB looks for a missing NNNNNN.sst under its legacy NNNNNN.ldb name too, and may report either.
            case Some("sst" | "ldb") =>
              Some(s"${m.group(1)}.sst").filter(table => absent(table) && absent(s"${m.group(1)}.ldb"))
            case _ => Some(m.matched).filter(absent)
          }
        }
        .toSet
  }

  /** The MANIFEST that CURRENT names and its length, which change whenever the store records a new version. */
  private def manifestState(canonicalPath: String): String =
    try {
      val manifest = new String(Files.readAllBytes(Paths.get(canonicalPath, "CURRENT")), UTF_8).trim
      s"$manifest:${new File(canonicalPath, manifest).length()}"
    } catch {
      case NonFatal(_) => ""
    }

  private[rocksdb] def recoverAbandoned(canonicalPath: String, conf: OpenIvmRocksDBConf, deadline: Long): Boolean =
    OpenIvmStateBarrier.withDbOperation(canonicalPath) {
      val slot = slotFor(canonicalPath)
      try slot.recoverIfUnheld(conf, deadline - System.nanoTime())
      finally pruneSlotIfEmpty(canonicalPath)
    }

  /** Runs `body` with a writable handle to the store at `dbPath` without keeping the store open: this JVM's handle
    * when it keeps one, else one opened for `body` alone and closed after it, so another application can take the
    * store once `body` ends. In multi-process mode every operation already does so. A store another application
    * holds fails with [[OpenIvmStateLockedException]]. `body` must use only the handle it is given for this store.
    */
  private[common] def withTransient[A](
      spark: SparkSession,
      dbPath: String,
      columnFamilies: Seq[String],
      bounded: Boolean = false
  )(
      body: OpenIvmRocksDB => A
  ): A = {
    val conf = OpenIvmRocksDBConf.fromSpark(spark)
    if (conf.multiProcess && !bounded) body(getOrOpen(spark, dbPath, columnFamilies))
    else {
      installShutdownHookIfNeeded(spark)
      OpenIvmStateSync.maybeRestore(spark)
      val canonicalPath = canonicalLocalPath(dbPath)
      val requested =
        Set(OpenIvmRocksDB.DefaultColumnFamilyName) ++ columnFamilies.filterNot(
          _ == OpenIvmRocksDB.DefaultColumnFamilyName
        )
      def underBarrier(): A = {
        var timedFrom = if (bounded) Some(System.nanoTime()) else None
        var result    = Option.empty[A]
        var attempts  = 0
        while (result.isEmpty) {
          val slot = slotFor(canonicalPath)
          if (bounded) afterSlotSelectionHookForTesting(canonicalPath)
          try result = Some(slot.transient(conf, requested, timedFrom)(body))
          catch {
            case SlotRetiredSignal =>
              evictIfRetired(canonicalPath, slot)
              timedFrom = timedFrom.map(slot.progressSince)
              attempts += 1
              if (attempts >= MaxSlotRetries)
                throw new IllegalStateException(
                  s"openivm-rocksdb registry could not obtain a live slot for $canonicalPath " +
                    s"after $MaxSlotRetries retries (persistent prune/get race)"
                )
          } finally pruneSlotIfEmpty(canonicalPath)
        }
        result.get
      }
      if (new File(canonicalPath, "CURRENT").isFile) OpenIvmStateBarrier.withDbOperation(canonicalPath)(underBarrier())
      else OpenIvmStateBarrier.withDbMutation(canonicalPath)(underBarrier())
    }
  }

  private def closeUnderBarrier(dbPath: String): Unit = {
    val canonicalPath = canonicalLocalPath(dbPath)
    val slot          = entries.get(canonicalPath)
    if (slot != null) {
      slot.closeNow()
      pruneSlotIfEmpty(canonicalPath)
    }
    OpenIvmMaintenanceCoordinator.shutdownIfIdle()
  }

  /** Lookup only: no slot creation, registry ownership changes, state restore,
    * native open, migration, or maintenance registration. The selected slot is
    * leased until every value has been copied, excluding close/delete/eviction;
    * the DB session additionally excludes direct close and concurrent writes.
    * A stale retired slot reports unavailable rather than reopening or retrying.
    */
  private[rocksdb] def captureMetadataIfOpen(
      spark: SparkSession,
      dbPath: String,
      budget: OpenIvmMetadataSnapshot.Budget
  ): (String, Either[String, OpenIvmMetadataSnapshot.Captured]) = {
    val canonicalPath = canonicalLocalPath(dbPath)
    val result =
      if (spark.sparkContext.isStopped) Left("application_stopped")
      else {
        val slot = entries.get(canonicalPath)
        if (slot == null) Left("absent")
        else
          OpenIvmStateBarrier.withDbInspection(canonicalPath, budget) {
            slot.captureMetadataIfOpen(spark.sparkContext.applicationId, budget)
          }
      }
    canonicalPath -> result
  }

  /** Close the RocksDB at `dbPath` (if open) and run `delete` under the SAME
    * per-path slot lock, so no concurrent [[getOrOpen]] can reopen the path
    * between the close and the delete (the classic close/delete TOCTOU). The
    * native `<dbPath>/LOCK` is released by the close before `delete` runs; the
    * slot is then retired and removed so an opener that raced in retries into a
    * fresh slot (a brand-new DB) instead of observing half-deleted state.
    *
    * `delete` receives the canonical local path and MUST be idempotent: a lost
    * close/delete race can run it again on an already-removed directory. If
    * `delete` throws, the handle is already closed and the dead slot is still
    * retired and evicted, but the exception is propagated — a cleanup failure
    * is never silently swallowed, and the path stays reopenable. Exclusion is
    * per-slot; other paths are never blocked.
    */
  def closeAndDelete(dbPath: String)(delete: String => Unit): Unit =
    OpenIvmStateBarrier.withDbMutation(dbPath, durable = true) {
      closeAndDeleteUnderBarrier(dbPath)(delete)
    }

  private def closeAndDeleteUnderBarrier(dbPath: String)(delete: String => Unit): Unit = {
    val canonicalPath = canonicalLocalPath(dbPath)
    var completed     = false
    while (!completed) {
      val slot = slotFor(canonicalPath)
      afterSlotSelectionHookForTesting(canonicalPath)
      try {
        completed = slot.closeAndRun { () =>
          OpenIvmClosedStoreCapture.forget(java.nio.file.Paths.get(canonicalPath))
          delete(canonicalPath)
        }
      } finally {
        evictIfRetired(canonicalPath, slot)
      }
    }
    OpenIvmMaintenanceCoordinator.shutdownIfIdle()
  }

  def closeAllForSparkContext(appId: String): Unit = {
    listenerAppIds.remove(appId)
    entries.entrySet().asScala.toSeq.foreach { mapEntry =>
      OpenIvmStateBarrier.withDbOperation(mapEntry.getKey) {
        mapEntry.getValue.closeForAppId(appId)
        pruneSlotIfEmpty(mapEntry.getKey)
      }
    }
    OpenIvmMaintenanceCoordinator.shutdownIfIdle()
  }

  def closeAll(): Unit = {
    entries.entrySet().asScala.toSeq.foreach { mapEntry =>
      OpenIvmStateBarrier.withDbOperation(mapEntry.getKey) {
        mapEntry.getValue.closeNow()
        pruneSlotIfEmpty(mapEntry.getKey)
      }
    }
    OpenIvmClosedStoreCapture.clear()
    OpenIvmMaintenanceCoordinator.shutdownIfIdle()
  }

  private[rocksdb] def checkpoint(
      spark: SparkSession,
      dbPath: String,
      destination: java.nio.file.Path,
      reuse: Boolean,
      copyClosed: Boolean = false
  ): OpenIvmCheckpointReuse.Capture = {
    val canonicalPath                           = canonicalLocalPath(dbPath)
    var completed                               = false
    var outcome: OpenIvmCheckpointReuse.Capture = null
    while (!completed) {
      val slot = slotFor(canonicalPath)
      try {
        outcome = slot.checkpoint(spark, destination, reuse, copyClosed)
        completed = true
      } catch {
        case SlotRetiredSignal => evictIfRetired(canonicalPath, slot)
      }
    }
    pruneSlotIfEmpty(canonicalPath)
    outcome
  }

  /** The sequence number and column families of the store at `dbPath` if it is open in this JVM; None otherwise. */
  private[rocksdb] def openState(dbPath: String): Option[(Long, Set[String])] =
    Option(entries.get(canonicalLocalPath(dbPath))).flatMap(_.openState())

  private def slotFor(canonicalPath: String): Slot = {
    val fresh    = new Slot(canonicalPath)
    val existing = entries.putIfAbsent(canonicalPath, fresh)
    if (existing != null) existing else fresh
  }

  private def publishOpenEntryCount(count: Int): Unit =
    OpenIvmMetrics.OpenDbHandles.set(count)

  private[rocksdb] def pruneSlotIfEmpty(canonicalPath: String): Unit =
    entries.computeIfPresent(
      canonicalPath,
      new java.util.function.BiFunction[String, Slot, Slot] {
        override def apply(path: String, slot: Slot): Slot =
          // Retire + report atomically: `computeIfPresent` holds the map bin so
          // the retire (under the slot lock) and the removal (returning null)
          // are one step relative to a concurrent `getOrOpen` on this slot.
          if (slot.retireIfEmpty()) null else slot
      }
    )

  // Remove a slot from the map only if it is the exact slot we looked up AND it
  // is retired. Identity-checked so a fresh slot installed by a concurrent
  // open+retry is never evicted. Runs under the map bin lock and, like
  // `pruneSlotIfEmpty`, never waits for a slot lock there.
  private def evictIfRetired(canonicalPath: String, expected: Slot): Unit =
    entries.computeIfPresent(
      canonicalPath,
      new java.util.function.BiFunction[String, Slot, Slot] {
        override def apply(path: String, slot: Slot): Slot =
          if ((slot eq expected) && slot.isRetired) null else slot
      }
    )

  private def canonicalLocalPath(path: String): String =
    new File(RocksDBCodec.requireLocalPath(path)).getCanonicalPath

  private[rocksdb] def overrideAppIdsForTesting(dbPath: String, appIds: Set[String]): Unit = {
    val canonicalPath = canonicalLocalPath(dbPath)
    val slot = Option(entries.get(canonicalPath)).getOrElse(
      throw new IllegalArgumentException(s"No open RocksDB registry entry found for $canonicalPath")
    )
    slot.overrideAppIds(appIds)
  }

  private[rocksdb] def setAfterSlotSelectionHookForTesting(hook: String => Unit): Unit =
    afterSlotSelectionHookForTesting = hook

  private[rocksdb] def clearAfterSlotSelectionHookForTesting(): Unit =
    afterSlotSelectionHookForTesting = (_: String) => ()

  /** Invariant probe: the live, map-reachable RocksDB handle for `dbPath`, if
    * any. Proves an opened handle is reachable (not orphaned in an evicted slot).
    */
  private[rocksdb] def liveHandleForTesting(dbPath: String): Option[OpenIvmRocksDB] =
    Option(entries.get(canonicalLocalPath(dbPath))).flatMap(_.currentDbForTesting)

  private[rocksdb] def mappedSlotCountForTesting: Int = entries.size

  private[rocksdb] def openEntryCountForTesting: Int = openEntryCount.get()

  private[rocksdb] def handleSnapshotForTesting: HandleSnapshot =
    HandleSnapshot(
      liveHandleCount = openEntryCount.get(),
      reachableHandleCount = entries.values().asScala.count(_.hasEntry),
      slotCount = entries.size()
    )

  private def installShutdownHookIfNeeded(spark: SparkSession): Unit =
    if (shutdownHookInstalled.compareAndSet(false, true)) {
      val drainMs = FeatureGate.stateSyncDrainTimeoutMs(spark)
      val hook: Runnable = () =>
        try {
          // Publications drained here still need the writer lease, so it is released only afterwards.
          try OpenIvmStateSync.drainAtSessionEnd(None, drainMs)
          finally OpenIvmStateSync.releaseWriterLeases(None)
          ()
        } finally closeAll()
      try
        ShutdownHookManager
          .get()
          .addShutdownHook(hook, ShutdownHookPriority, drainMs + ShutdownCloseMarginMs, TimeUnit.MILLISECONDS)
      catch { case _: IllegalStateException => () } // The JVM is already shutting down.
    }

  /** Drain asynchronous publications before RocksDB closes, at application end and JVM shutdown. */
  private[rocksdb] def installSessionEndHooks(spark: SparkSession): Unit = {
    installShutdownHookIfNeeded(spark)
    registerSparkListenerIfNeeded(spark, spark.sparkContext.applicationId)
  }

  private def registerSparkListenerIfNeeded(spark: SparkSession, appId: String): Unit =
    if (listenerAppIds.add(appId)) {
      val drainMs = FeatureGate.stateSyncDrainTimeoutMs(spark)
      // SparkContext.stop() waits for the listener bus, so it returns only after this drain. OpenIVM's own queue delivers
      // the end of the application at once, while a slow shared queue holds it behind a backlog or drops it when full.
      OpenIvmListenerQueue.add(
        spark.sparkContext,
        new SparkListener {
          override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit =
            try {
              try OpenIvmStateSync.drainAtSessionEnd(Some(appId), drainMs)
              finally OpenIvmStateSync.releaseWriterLeases(Some(appId))
              ()
            } finally OpenIvmRocksDBRegistry.closeAllForSparkContext(appId)
        }
      )
    }

  private def assertSubset(canonicalPath: String, entry: Entry, requestedColumnFamilies: Set[String]): Unit = {
    val missing = requestedColumnFamilies.diff(entry.columnFamilies)
    if (missing.nonEmpty) {
      val missingName = missing.toSeq.sorted.head
      throw new IllegalArgumentException(
        s"OpenIVM RocksDB at $canonicalPath is already open without required column family '$missingName'. " +
          s"Registered column families: ${entry.columnFamilies.toSeq.sorted.mkString(", ")}"
      )
    }
  }

  private def cleanupFailedOpen(db: OpenIvmRocksDB, error: Throwable): Nothing = {
    try {
      OpenIvmMaintenanceCoordinator.unregister(db)
    } catch {
      case NonFatal(closeError) => error.addSuppressed(closeError)
    }

    try {
      db.close()
    } catch {
      case NonFatal(closeError) => error.addSuppressed(closeError)
    }

    throw error
  }

  private def closeEntry(canonicalPath: String, entry: Entry): Unit = {
    var firstError: Throwable = null

    try {
      OpenIvmMaintenanceCoordinator.unregister(entry.db)
    } catch {
      case NonFatal(error) => firstError = error
    }

    try {
      entry.db.close()
    } catch {
      case NonFatal(error) =>
        if (firstError == null) {
          firstError = error
        } else {
          firstError.addSuppressed(error)
        }
    }

    if (firstError != null) {
      log.warn(s"openivm-rocksdb registry failed to close $canonicalPath", firstError)
    }
  }
}
