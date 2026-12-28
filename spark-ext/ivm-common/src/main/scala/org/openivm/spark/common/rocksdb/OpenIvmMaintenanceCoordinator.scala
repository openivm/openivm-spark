package org.openivm.spark.common.rocksdb

import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.slf4j.LoggerFactory

import scala.collection.mutable
import scala.util.control.NonFatal

object OpenIvmMaintenanceCoordinator {
  private val log = LoggerFactory.getLogger(getClass)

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

      if (intervalElapsed) {
        val snapshot = this.synchronized {
          registrations.toSeq
        }

        snapshot.foreach { case (db, conf) =>
          try {
            if (!db.isClosed) {
              val runStarted = System.nanoTime()
              OpenIvmMetrics.increment("rocksdb.maintenance.run.count")
              db.withWriteLock {
                val holdStarted = System.nanoTime()
                if (!db.isClosed) {
                  db.cleanup(conf.minVersionsToRetain)
                  val last = this.synchronized(compacted.getOrElse(db, 0))
                  if (db.sstFileCount > math.max(conf.compactionThresholdSstCount, 2 * last)) {
                    OpenIvmMetrics.increment("rocksdb.maintenance.compaction.count")
                    db.compactRange()
                    val files = db.sstFileCount
                    this.synchronized(if (registrations.contains(db)) compacted.update(db, files))
                  }
                }
                OpenIvmMetrics.updateTimer("rocksdb.maintenance.lock_hold", System.nanoTime() - holdStarted)
              }
              OpenIvmMetrics.updateTimer("rocksdb.maintenance.run", System.nanoTime() - runStarted)
            }
          } catch {
            case NonFatal(error) =>
              log.warn(s"openivm-rocksdb maintenance failed for ${db.path}", error)
          }
        }
      }
    }

  private[rocksdb] def isRunning: Boolean = {
    val current = daemonThread
    current != null && current.isAlive
  }
}
