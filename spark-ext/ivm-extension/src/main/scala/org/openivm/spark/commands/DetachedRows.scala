package org.openivm.spark.commands

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.{LogicalRDD, SQLExecution}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel

import scala.util.control.NonFatal

/** Rows computed once, which every later read returns or fails on, where Spark could compute other rows again (#842).
  *
  * A sum of floating-point values can end in other digits each time Spark adds the values again: after a lost executor
  * it repeats part of a stage and reads the partial sums in another order, and it computes a cached result again where
  * a block is missing. Two reads of the same rows can then differ, so that one counts, removes or proves other rows than
  * the next appends, and a view loses or doubles a row without an error. A local checkpoint keeps the rows as the job
  * that computed them left them and cuts them off from that computation: a read that misses a block fails, and the
  * refresh with it, before it commits.
  */
private[commands] object DetachedRows {

  // Staged rows whose plan depends on no floating-point sum: Spark computes them the same again where a block is lost.
  private val repeatable = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[RDD[_], java.lang.Boolean]())

  /** `data`, marked as rows Spark computes the same again. */
  def repeats(data: RDD[InternalRow]): RDD[InternalRow] = {
    repeatable.put(data, java.lang.Boolean.TRUE)
    data
  }

  /** Whether every read of `data` returns the same rows: they were kept as first computed, or compute the same again. */
  def fixed(data: RDD[_]): Boolean = data.isCheckpointed || repeatable.containsKey(data)

  /** `data`, kept as the first job that computes all of it leaves it. */
  def mark(data: RDD[InternalRow]): RDD[InternalRow] = data.persist(StorageLevel.MEMORY_AND_DISK).localCheckpoint()

  /** Fails unless a job computed all of `data` and kept it. */
  def verify(data: RDD[InternalRow]): Unit =
    require(data.isCheckpointed, "Staged rows did not detach from their computation")

  /** Whether every read of `rows` returns the same rows. */
  def detached(rows: DataFrame): Boolean = rows.queryExecution.analyzed match {
    case staged: LogicalRDD => staged.rdd.isCheckpointed
    case _                  => false
  }

  /** `rows` computed once, with the data to release when no read remains. */
  def apply(rows: DataFrame): (DataFrame, RDD[InternalRow]) = {
    val execution = rows.queryExecution
    SQLExecution.withNewExecutionId(execution, Some("openivm_detached_rows")) {
      val data = mark(execution.toRdd.map(_.copy()))
      try {
        data.count()
        verify(data)
        StreamingDatasetAccess.fromInternalRows(rows.sparkSession, data, rows.schema) -> data
      } catch {
        case NonFatal(error) =>
          data.unpersist()
          throw error
      }
    }
  }

  // Spark 3.5 does not name the error class of a task's failure, only its text.
  private val LostBlock = "Checkpoint block rdd_\\d+_\\d+ not found".r

  /** Whether `error` reports that a block of kept rows is gone with the executor that held it. */
  def lost(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(64)
      .exists(cause => LostBlock.findFirstIn(String.valueOf(cause.getMessage)).isDefined)
}
