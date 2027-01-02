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
  * @param slots   tasks an executor runs at once
  * @param bounds  the limits that are never left
  * @param minimum the configured minimum, which holds where nothing is known about the pipeline
  */
private[autoscaler] final class AllocationPolicy(slots: Int, bounds: Range, minimum: Int, settings: Settings) {
  import AllocationPolicy._

  private val recent  = new Peak(settings.lasting.toMillis)
  private val earlier = new Peak(settings.after.toMillis)
  private var current = bounds
  private var cap     = Int.MaxValue
  private var waiting = Option.empty[Order]
  private var had     = 0
  private var leftMs  = Option.empty[Long]
  private var unmetMs = Option.empty[Long]

  /** @param foreseen what the same pipeline needed next, None where no earlier run says: then Spark grows as it does by
    *                 itself
    * @param target   the executors Spark has on order or holds
    */
  def decide(atMs: Long, now: Demand, foreseen: Option[Foreseen], target: Int): Range = {
    val have = now.executors.toDouble * slots
    // The executors that are there finish small work before new ones come.
    val worthwhile = now.coreSeconds > have * settings.arrival.toSeconds
    val wanted     = recent.add(atMs, if (worthwhile) now.cores else math.min(now.cores, have))
    val before     = earlier.add(atMs, now.cores)
    val ahead      = foreseen.filter(next => believed(atMs, now, next.soon.max(next.again)))
    // What was needed once is often needed again, but not where the earlier run was past its last large step.
    val kept = executors(ahead.fold(before)(next => next.again.max(before.min(next.rest * Unlike)))).min(now.executors)
    val low  = executors(ahead.fold(0.0)(_.soon)).max(kept)
    val high = if (foreseen.isEmpty) bounds.maximum else executors(wanted).max(low)
    current = Range(steady(current.minimum, low), steady(current.maximum, high)).within(bounds)
    val range = served(atMs, current, now.executors, target)
    if (foreseen.isEmpty) Range(current.minimum.max(minimum), bounds.maximum).within(bounds) else range
  }

  /** A prediction that hasn't come true for so long that executors would have left by themselves isn't used again until one
    * does. So the wrong one costs no more than that, whatever it's made from.
    */
  private def believed(atMs: Long, now: Demand, foreseen: Double): Boolean = {
    if (executors(foreseen).min(bounds.maximum) <= 2 * executors(now.cores)) unmetMs = None
    else if (unmetMs.isEmpty) unmetMs = Some(atMs)
    unmetMs.forall(atMs - _ <= settings.after.toMillis)
  }

  private def executors(cores: Double): Int = math.ceil(cores * settings.headroom / slots).toInt

  /** Small steps aren't worth telling the cluster manager. */
  private def steady(before: Int, after: Int): Int = if (math.abs(after - before) < before * 0.1) before else after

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

/** What an earlier run of the pipeline needed after it had got this far, in task slots.
  *
  * @param soon  until an executor ordered now could be there
  * @param again until an executor that leaves now could be back
  * @param rest  at any time until its end
  */
private[autoscaler] final case class Foreseen(soon: Double, again: Double, rest: Double)

private object AllocationPolicy {

  /** How many times more a run can still need than the earlier one did from here on. */
  private val Unlike = 4

  /** More executors than there were at that time are on order. */
  private final case class Order(atMs: Long, executors: Int, patience: FiniteDuration)
}
