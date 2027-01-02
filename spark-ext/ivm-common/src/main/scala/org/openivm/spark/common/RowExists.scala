package org.openivm.spark.common

import org.apache.spark.sql.Dataset
import org.apache.spark.sql.execution.{LocalTableScanExec, SQLExecution}

import scala.concurrent.{Await, ExecutionContext, Promise}
import scala.concurrent.duration.Duration

private[spark] object RowExists {
  def apply(rows: Dataset[_]): Boolean = {
    val execution = rows.queryExecution
    SQLExecution.withNewExecutionId(execution, Some("openivm_row_exists")) {
      execution.executedPlan match {
        case local: LocalTableScanExec => local.executeTake(1).nonEmpty
        case _ =>
          val data      = execution.toRdd
          val context   = rows.sparkSession.sparkContext
          val found     = Promise[Boolean]()
          val interrupt = context.getLocalProperty("spark.job.interruptOnCancel")
          // A witness cancels only this job, without interrupting shared storage clients.
          context.setLocalProperty("spark.job.interruptOnCancel", "false")
          val job =
            try
              context.submitJob(
                data,
                (partition: Iterator[org.apache.spark.sql.catalyst.InternalRow]) => partition.hasNext,
                data.partitions.indices,
                (_: Int, present: Boolean) => { if (present) found.trySuccess(true); () },
                ()
              )
            finally context.setLocalProperty("spark.job.interruptOnCancel", interrupt)
          job.onComplete { result =>
            found.tryComplete(result.map(_ => false))
            ()
          }(ExecutionContext.global)
          try {
            val result = Await.result(found.future, Duration.Inf)
            job.value.foreach(_.get)
            result
          } finally {
            if (!job.isCompleted) {
              job.cancel()
              Await.ready(job, Duration.Inf)
            }
          }
      }
    }
  }
}
