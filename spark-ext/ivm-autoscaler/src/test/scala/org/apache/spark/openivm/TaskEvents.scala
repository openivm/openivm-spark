package org.apache.spark.openivm

import org.apache.spark.{Success, TaskEndReason, TaskState}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.scheduler._

/** Events of stage 1, made of parts that only Spark's own packages can create. */
object TaskEvents {
  def stage(tasks: Int): SparkListenerStageSubmitted =
    SparkListenerStageSubmitted(new StageInfo(1, 0, "", tasks, Nil, Nil, "", resourceProfileId = 0))

  def task(index: Int): TaskInfo = new TaskInfo(index, index, 0, index, 0L, "1", "host", TaskLocality.ANY, false)

  def start(task: TaskInfo): SparkListenerTaskStart = SparkListenerTaskStart(1, 0, task)

  def end(task: TaskInfo, reason: TaskEndReason): SparkListenerTaskEnd = {
    if (reason == Success) task.markFinished(TaskState.FINISHED, 1000L)
    SparkListenerTaskEnd(1, 0, "", reason, task, null, new TaskMetrics)
  }
}
