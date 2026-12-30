package org.apache.spark.sql.delta.openivm

import org.apache.spark.sql.delta.{DeltaHistoryManager, DeltaLog}

object DeltaHistoryAccess {
  def earliestRetained(log: DeltaLog): Long        = DeltaHistoryManager.getEarliestDeltaFile(log)
  def earliestReconstructible(log: DeltaLog): Long = log.history.getEarliestRecreatableCommit
}
