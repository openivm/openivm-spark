package org.openivm.spark.autoscaler

import org.apache.spark.openivm.ExecutorLimits.Range

import scala.collection.mutable

/** How many executors Spark may hold and how many it must, decided once a second.
  *
  * The maximum follows what the driver can keep busy now. The minimum follows what the same pipeline needed next the last
  * time it got this far, early enough for the executors to be there.
  *
  * @param slots  tasks an executor runs at once
  * @param bounds the limits that are never left
  */
private[autoscaler] final class AllocationPolicy(slots: Int, bounds: Range, settings: Settings) {
  private val recent  = mutable.Queue.empty[(Long, Double)]
  private var current = bounds
  private var cap     = Int.MaxValue
  private var waiting = Option.empty[(Long, Int)]

  /** @param soon   task slots needed until an executor ordered now could be there, 0 where nothing is known
    * @param target the executors Spark has on order or holds
    */
  def decide(atMs: Long, now: Demand, soon: Double, target: Int): Range = {
    val have = now.executors.toDouble * slots
    // The executors that are there finish small work before new ones come.
    val worthwhile = now.coreSeconds > have * settings.arrival.toSeconds
    recent.enqueue((atMs, if (worthwhile) now.cores else math.min(now.cores, have)))
    while (recent.head._1 <= atMs - settings.lasting.toMillis) recent.dequeue()
    val low  = executors(soon)
    val high = executors(recent.iterator.map(_._2).max).max(low)
    current = Range(steady(current.minimum, low), steady(current.maximum, high)).within(bounds)
    served(atMs, current, now.executors, target)
  }

  private def executors(cores: Double): Int = math.ceil(cores * settings.headroom / slots).toInt

  /** Small steps down aren't worth telling the cluster manager. */
  private def steady(before: Int, after: Int): Int = if (after < before && after > before * 0.9) before else after

  /** Some clusters serve an order only once all of it fits. Where no executor came for a while, half of it may fit. */
  private def served(atMs: Long, range: Range, executors: Int, target: Int): Range = {
    if (executors >= cap) cap = Int.MaxValue
    val ordered = target.min(range.maximum)
    waiting match {
      case _ if ordered <= executors               => waiting = None
      case Some((_, before)) if executors > before => waiting = Some((atMs, executors))
      case Some((since, _)) if atMs - since >= settings.patience.toMillis =>
        cap = executors + ((ordered - executors) / 2).max(1)
        waiting = Some((atMs, executors))
      case Some(_) => ()
      case None    => waiting = Some((atMs, executors))
    }
    Range(range.minimum.min(cap), range.maximum.min(cap)).within(bounds)
  }
}
