package org.apache.spark.openivm

import org.apache.spark.{SparkEnv, TaskContext}

/** Task memory facts that Spark keeps package-private, for an operator that sorts its partitions as `SortExec` does. */
object OpenIvmTaskMemory {

  /** The page size Spark's own sorts allocate on this executor. */
  def pageSizeBytes: Long = SparkEnv.get.memoryManager.pageSizeBytes

  /** Adds a sort's peak memory to the running task's peak execution memory, as `SortExec` does. */
  def recordPeak(bytes: Long): Unit = Option(TaskContext.get()).foreach(_.taskMetrics().incPeakExecutionMemory(bytes))
}
