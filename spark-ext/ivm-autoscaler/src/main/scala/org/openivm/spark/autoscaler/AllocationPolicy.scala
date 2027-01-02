package org.openivm.spark.autoscaler

import org.apache.spark.openivm.ExecutorLimits.Range

import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

/** How many executors Spark may hold and how many it must, decided once a second.
  *
  * The maximum follows what the driver can keep busy now. The minimum follows what the same pipeline needed next the last
  * time it got this far: executors are ordered early enough to be there, and none leaves that is needed again before it
  * could be back.
  *
  * @param slots  tasks an executor runs at once
  * @param bounds the limits that are never left
  */
private[autoscaler] final class AllocationPolicy(slots: Int, bounds: Range, settings: Settings) {
  import AllocationPolicy._

  private val recent  = new Peak(settings.lasting.toMillis)
  private val earlier = new Peak(settings.after.toMillis)
  private var current = bounds
  private var cap     = Int.MaxValue
  private var waiting = Option.empty[Order]
  private var had     = 0
  private var leftMs  = Option.empty[Long]

  /** @param soon   task slots needed until an executor ordered now could be there, 0 where nothing is known
    * @param again  task slots needed until an executor that leaves now could be back. None where no earlier run says so:
    *               then Spark grows as it does by itself.
    * @param target the executors Spark has on order or holds
    */
  def decide(atMs: Long, now: Demand, soon: Double, again: Option[Double], target: Int): Range = {
    val have = now.executors.toDouble * slots
    // The executors that are there finish small work before new ones come.
    val worthwhile = now.coreSeconds > have * settings.arrival.toSeconds
    val wanted     = recent.add(atMs, if (worthwhile) now.cores else math.min(now.cores, have))
    val before     = earlier.add(atMs, now.cores)
    val kept       = executors(again.fold(before)(_.max(before))).min(now.executors)
    val low        = executors(soon).max(kept)
    val high       = if (again.isEmpty) bounds.maximum else executors(wanted).max(low)
    current = Range(steady(current.minimum, low), steady(current.maximum, high)).within(bounds)
    served(atMs, current, now.executors, target)
  }

  private def executors(cores: Double): Int = math.ceil(cores * settings.headroom / slots).toInt

  /** Small steps down aren't worth telling the cluster manager. */
  private def steady(before: Int, after: Int): Int = if (after < before && after > before * 0.9) before else after

  /** Some clusters serve an order only once all of it fits. Where no executor came for a while, half of it may fit. While
    * the cluster gives up nodes, every order takes longer.
    */
  private def served(atMs: Long, range: Range, executors: Int, target: Int): Range = {
    if (executors < had) leftMs = Some(atMs)
    had = executors
    if (executors >= cap) cap = Int.MaxValue
    val ordered = target.min(range.maximum)
    waiting match {
      case _ if ordered <= executors =>
        waiting = None
        cap = Int.MaxValue
      case Some(order) if executors > order.executors => waiting = Some(Order(atMs, executors, settings.patience))
      case Some(order) if atMs - order.atMs >= order.patience.toMillis =>
        cap = executors + ((ordered - executors) / 2).max(1)
        waiting = Some(Order(atMs, executors, settings.patience))
      case Some(_) => ()
      case None =>
        val shrinking = leftMs.exists(atMs - _ <= settings.comeback.toMillis)
        waiting = Some(Order(atMs, executors, if (shrinking) settings.comeback else settings.patience))
    }
    Range(range.minimum.min(cap), range.maximum.min(cap)).within(bounds)
  }

  /** The largest value of the last `spanMs`. */
  private final class Peak(spanMs: Long) {
    private val values = mutable.Queue.empty[(Long, Double)]
    def add(atMs: Long, value: Double): Double = {
      values.enqueue((atMs, value))
      while (values.head._1 <= atMs - spanMs) values.dequeue()
      values.iterator.map(_._2).max
    }
  }
}

private object AllocationPolicy {

  /** More executors than there were at that time are on order. */
  private final case class Order(atMs: Long, executors: Int, patience: FiniteDuration)
}
