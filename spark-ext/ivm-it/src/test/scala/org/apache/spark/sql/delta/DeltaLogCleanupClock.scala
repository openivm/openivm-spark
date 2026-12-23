package org.apache.spark.sql.delta

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.ManualClock

import scala.concurrent.duration.FiniteDuration

object DeltaLogCleanupClock {
  def expire(spark: SparkSession, path: Path, elapsed: FiniteDuration): Long = {
    val clock = new ManualClock(System.currentTimeMillis())
    DeltaLog.invalidateCache(spark, path)
    try {
      val log = DeltaLog.forTable(spark, path, clock)
      clock.advance(elapsed.toMillis)
      log.cleanUpExpiredLogs(log.update())
      DeltaHistoryManager.getEarliestDeltaFile(log)
    } finally DeltaLog.invalidateCache(spark, path)
  }
}
