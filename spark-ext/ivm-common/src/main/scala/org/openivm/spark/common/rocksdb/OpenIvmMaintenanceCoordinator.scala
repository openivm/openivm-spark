package org.openivm.spark.common.rocksdb

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.openivm.spark.common.MonotonicClockDomain
import org.openivm.spark.insights.OpenIvmInsightJson
import org.openivm.spark.telemetry.BoundedTelemetryRuntime
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.slf4j.LoggerFactory

import scala.collection.mutable
import scala.util.control.NonFatal

object OpenIvmMaintenanceCoordinator {
  import OpenIvmRocksDB.{SmallSstAverageBytes, SstCensus}

  private val log           = LoggerFactory.getLogger(getClass)
  private val sweepSequence = new AtomicLong()

  private val registrations = mutable.HashMap.empty[OpenIvmRocksDB, OpenIvmRocksDBConf]

  // The live SST count of each store right after its last maintenance compaction. A store keeps about one SST per
  // target file size, so a large one stays above any fixed count after compacting. Compacting it again only once its
  // count doubles keeps the total work linear in what it holds instead of recompacting it on every pass.
  private val compacted = mutable.HashMap.empty[OpenIvmRocksDB, Int]

  @volatile private var running                               = false
  private var daemonThread: Thread                            = _
  @volatile private var beforeSleepHookForTesting: () => Unit = () => ()

  private[rocksdb] def setBeforeSleepHookForTesting(hook: () => Unit): Unit =
    beforeSleepHookForTesting = hook

  private[rocksdb] def clearBeforeSleepHookForTesting(): Unit =
    beforeSleepHookForTesting = () => ()

  def register(db: OpenIvmRocksDB, conf: OpenIvmRocksDBConf): Unit = {
    val threadToInterrupt = this.synchronized {
      val previousInterval = currentIntervalMsLocked()
      val existingDaemon   = daemonThread != null && daemonThread.isAlive
      registrations.update(db, conf)
      startDaemonIfNeededLocked()
      if (existingDaemon && currentIntervalMsLocked() < previousInterval) daemonThread else null
    }
    if (threadToInterrupt != null) {
      threadToInterrupt.interrupt()
    }
  }

  def unregister(db: OpenIvmRocksDB): Unit = {
    this.synchronized {
      registrations.remove(db)
      compacted.remove(db)
    }
  }

  def shutdown(): Unit = {
    val threadToJoin = this.synchronized {
      running = false
      registrations.clear()
      compacted.clear()
      val current = daemonThread
      daemonThread = null
      current
    }

    joinDaemon(threadToJoin)
  }

  def shutdownIfIdle(): Unit = {
    val threadToJoin = this.synchronized {
      if (registrations.nonEmpty) {
        null
      } else {
        running = false
        val current = daemonThread
        daemonThread = null
        current
      }
    }

    joinDaemon(threadToJoin)
  }

  private def joinDaemon(threadToJoin: Thread): Unit =
    if (threadToJoin != null) {
      threadToJoin.interrupt()
      threadToJoin.join(1000L)
    }

  private def startDaemonIfNeededLocked(): Unit =
    if (daemonThread == null || !daemonThread.isAlive) {
      running = true
      daemonThread = new Thread(() => runLoop(), "openivm-rocksdb-maintenance")
      daemonThread.setDaemon(true)
      daemonThread.start()
    }

  private def currentIntervalMsLocked(): Long =
    if (registrations.isEmpty) {
      OpenIvmRocksDBConf.default.maintenanceIntervalMs
    } else {
      registrations.valuesIterator.map(_.maintenanceIntervalMs).min
    }

  private def runLoop(): Unit =
    while (running) {
      val sleepMs = this.synchronized {
        if (!running) 0L else currentIntervalMsLocked()
      }
      if (!running) {
        return
      }

      beforeSleepHookForTesting()
      val intervalElapsed =
        try {
          Thread.sleep(sleepMs)
          true
        } catch {
          // Registration and removal wake us to recalculate the interval. They
          // must not turn a scheduled maintenance pass into an immediate sweep.
          case _: InterruptedException => false
        }

      if (!running) {
        return
      }

      if (intervalElapsed) sweep()
    }

  private[rocksdb] def sweep(
      emit: String => Unit = BoundedTelemetryRuntime.offer,
      afterSnapshot: () => Unit = () => ()
  ): Unit = {
    val sweepId   = sweepSequence.incrementAndGet()
    val startedAt = Instant.now().toString
    val snapshot  = this.synchronized(registrations.toVector)
    afterSnapshot()
    if (snapshot.isEmpty) {
      emit(
        OpenIvmInsightJson.obj(
          "event_type"      -> "rocksdb_maintenance_sweep",
          "clock_domain_id" -> MonotonicClockDomain.id,
          "sweep_id"        -> sweepId,
          "started_at"      -> startedAt,
          "outcome"         -> "empty_sweep",
          "inspected"       -> false
        )
      )
    }
    snapshot.foreach { case (db, conf) =>
      val runStarted    = System.nanoTime()
      var outcome       = "failed"
      var lockWait      = Option.empty[Long]
      var before        = Option.empty[SstCensus]
      var after         = Option.empty[SstCensus]
      var doublingFloor = Option.empty[Int]
      try {
        if (db.isClosed) outcome = "closed"
        else {
          OpenIvmMetrics.increment("rocksdb.maintenance.run.count")
          val waitStarted = System.nanoTime()
          db.withWriteLock {
            val holdStarted = System.nanoTime()
            val waited      = holdStarted - waitStarted
            lockWait = Some(waited)
            OpenIvmMetrics.updateTimer("rocksdb.maintenance.lock_wait", waited)
            try {
              val registeredFloor = this.synchronized {
                registrations.get(db).map(_ => 2 * compacted.getOrElse(db, 0))
              }
              if (db.isClosed) outcome = "closed"
              else
                registeredFloor match {
                  case None => outcome = "registration_race"
                  case Some(floor) =>
                    doublingFloor = Some(floor)
                    db.cleanup(conf.minVersionsToRetain)
                    val decision = db.compactSmallTables(conf.compactionThresholdSstCount, floor)
                    before = Some(decision.before)
                    if (decision.outcome == "compacted") {
                      OpenIvmMetrics.increment("rocksdb.maintenance.compaction.count")
                      val files = db.sstCensus
                      after = Some(files)
                      this.synchronized(if (registrations.contains(db)) compacted.update(db, files.count))
                    }
                    outcome = decision.outcome
                }
            } finally OpenIvmMetrics.updateTimer("rocksdb.maintenance.lock_hold", System.nanoTime() - holdStarted)
          }
          OpenIvmMetrics.updateTimer("rocksdb.maintenance.run", System.nanoTime() - runStarted)
        }
      } catch {
        case NonFatal(error) =>
          log.warn(s"openivm-rocksdb maintenance failed for ${db.path}", error)
      }
      emit(
        OpenIvmInsightJson.obj(
          "event_type"                   -> "rocksdb_maintenance_sweep",
          "clock_domain_id"              -> MonotonicClockDomain.id,
          "sweep_id"                     -> sweepId,
          "started_at"                   -> startedAt,
          "store_id"                     -> OpenIvmSnapshotObjects.sha256(RocksDBCodec.utf8(db.path)),
          "db_scope"                     -> OpenIvmRocksDBTelemetry.scopeForPath(db.path),
          "outcome"                      -> outcome,
          "inspected"                    -> before.isDefined,
          "lock_wait_ns"                 -> lockWait,
          "count_threshold"              -> conf.compactionThresholdSstCount,
          "average_size_threshold_bytes" -> SmallSstAverageBytes,
          "doubling_floor"               -> doublingFloor,
          "effective_count_threshold"    -> doublingFloor.map(math.max(conf.compactionThresholdSstCount, _)),
          "sst_count_before"             -> before.map(_.count),
          "sst_bytes_before"             -> before.map(_.bytes),
          "sst_count_after"              -> after.map(_.count),
          "sst_bytes_after"              -> after.map(_.bytes)
        )
      )
    }
  }

  private[rocksdb] def isRunning: Boolean = {
    val current = daemonThread
    current != null && current.isAlive
  }
}
