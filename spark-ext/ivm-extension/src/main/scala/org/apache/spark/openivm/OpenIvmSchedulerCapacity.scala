package org.apache.spark.openivm

import org.apache.spark.SparkContext
import org.apache.spark.scheduler.SparkListenerEvent

import scala.util.control.NonFatal

/** Scheduler facts that Spark keeps package-private. */
object OpenIvmSchedulerCapacity {

  /** Tasks the scheduler can run at once for the default resource profile.
    *
    * Unlike `defaultParallelism`, this ignores `spark.default.parallelism`: in
    * `local[*]` it is the JVM's core count. None when no backend reports slots,
    * for example before any executor registers.
    */
  def concurrentTasks(context: SparkContext): Option[Int] =
    try {
      val slots = context.maxNumConcurrentTasks(context.resourceProfileManager.defaultResourceProfile)
      if (slots > 0) Some(slots) else None
    } catch { case NonFatal(_) => None }

  /** Post an event to every listener queue, behind all events posted before it. */
  def post(context: SparkContext, event: SparkListenerEvent): Unit =
    context.listenerBus.post(event)
}
