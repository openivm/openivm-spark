package org.apache.spark.sql.openivm

import org.apache.spark.SparkContext
import org.apache.spark.scheduler.SparkListenerInterface

/** OpenIVM's own queue on Spark's listener bus.
  *
  * The bus hands every event to each of its queues, and a full queue drops the event, the end of the application
  * included. Listeners that other libraries add to the shared queue can slow it until it drops events, so OpenIVM
  * listens on a queue of its own, where it still sees the end of the application that publishes its state and
  * releases its writer lease.
  */
object OpenIvmListenerQueue {
  val Name = "openivm"

  def add(context: SparkContext, listener: SparkListenerInterface): Unit =
    context.listenerBus.addToQueue(listener, Name)
}
