package org.apache.spark.openivm

import org.apache.spark.{ExecutorAllocationManager, SparkContext}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.scheduler.{SparkListenerInterface, SparkListenerUnpersistRDD}

import scala.util.{Failure, Try}
import scala.util.control.NonFatal

/** The executor limits of Spark's dynamic allocation, moved while the application runs.
  *
  * Only the minimum and the maximum move. Spark's allocation manager stays the one that asks for executors and the one
  * that retires them, so everything that keeps an executor alive stays in force: its idle timeout, the blocks cached on
  * it and the shuffle files that other stages still read.
  */
final class ExecutorLimits private[openivm] (
    manager: ExecutorAllocationManager,
    setter: ExecutorLimits.Setter,
    val configured: ExecutorLimits.Range
) {
  import ExecutorLimits._

  private var current = configured

  /** Whether the maximum can move. Where that would change the configured value, which other code reads, only the
    * minimum does.
    */
  def maximumMoves: Boolean = setter.maximumMoves

  /** Moves the limits. The maximum never exceeds the configured one; the minimum can go below it. */
  def set(wanted: Range): Unit = synchronized {
    val range = wanted
      .copy(maximum = if (maximumMoves) wanted.maximum else configured.maximum)
      .within(Range(0, configured.maximum))
    if (range != current) {
      // In this order the minimum never exceeds the maximum in between.
      if (range.maximum >= current.maximum) {
        setMaximum(range.maximum)
        setter.minimum(range.minimum)
      } else {
        setter.minimum(range.minimum)
        setMaximum(range.maximum)
      }
      current = range
    }
    align(range)
  }

  /** Puts the configured limits back, whatever state a failed change left. */
  def restore(): Unit = synchronized {
    val failures = Seq(Try(setter.minimum(configured.minimum)), Try(setMaximum(configured.maximum))).collect {
      case Failure(error) => error
    }
    current = configured
    failures.foreach(throw _)
  }

  private def setMaximum(executors: Int): Unit = if (maximumMoves) setter.maximum(executors)

  /** The executors Spark last asked the cluster manager for. */
  def target: Int = manager.synchronized(manager.numExecutorsTargetPerResourceProfileId(Profile))

  /** False once a job brought its own resource profile: the limits apply to each profile, and the demand doesn't. */
  def oneProfile: Boolean = manager.synchronized(manager.numExecutorsTargetPerResourceProfileId.size == 1)

  /** Spark compares its target with the limits only where the demand changed. Left one step beside a limit, the target
    * moves onto it in Spark's next round, which also tells the cluster manager.
    */
  private def align(range: Range): Unit = manager.synchronized {
    val targets = manager.numExecutorsTargetPerResourceProfileId
    val target  = targets(Profile)
    if (target < range.minimum || target > range.maximum) {
      val needed = manager.maxNumExecutorsNeededPerResourceProfile(Profile)
      if (target < range.minimum && needed <= range.minimum) targets(Profile) = range.minimum + 1
      else if (target > range.maximum && needed >= range.maximum) targets(Profile) = range.maximum - 1
    }
  }
}

object ExecutorLimits {

  private val Profile    = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
  private val MinimumKey = "spark.dynamicAllocation.minExecutors"
  private val MaximumKey = "spark.dynamicAllocation.maxExecutors"

  /** Longer than a few rounds of Spark's allocation manager. */
  private val SettleMs = 500L

  final case class Range(minimum: Int, maximum: Int) {
    def within(outer: Range): Range = {
      val high = maximum.max(outer.minimum).max(1).min(outer.maximum)
      Range(minimum.max(outer.minimum).min(high), high)
    }
  }

  private[openivm] trait Setter {
    def maximumMoves: Boolean
    def minimum(executors: Int): Unit
    def maximum(executors: Int): Unit
  }

  /** The limits of this application, or None where it has no dynamic allocation or its limits can't move. */
  def of(context: SparkContext): Option[ExecutorLimits] =
    context.executorAllocationManager.flatMap { manager =>
      val conf       = context.conf
      val configured = Range(conf.getInt(MinimumKey, 0), conf.getInt(MaximumKey, Int.MaxValue))
      fields(manager, configured)
        .orElse(offered(context, configured))
        .map(new ExecutorLimits(manager, _, configured))
    }

  /** Open-source Spark reads its limits once, into two fields of the allocation manager. None where a changed field
    * doesn't last, because the runtime keeps reading its limits from somewhere else.
    */
  private[openivm] def fields(manager: AnyRef, configured: Range): Option[Setter] =
    try {
      val low  = manager.getClass.getDeclaredField("minNumExecutors")
      val high = manager.getClass.getDeclaredField("maxNumExecutors")
      Seq(low, high).foreach(_.setAccessible(true))
      val setter = new Setter {
        override def maximumMoves: Boolean         = true
        override def minimum(executors: Int): Unit = manager.synchronized(low.setInt(manager, executors))
        override def maximum(executors: Int): Unit = manager.synchronized(high.setInt(manager, executors))
      }
      val probe = if (configured.maximum > configured.minimum.max(1)) configured.maximum - 1 else configured.maximum
      setter.maximum(probe)
      Thread.sleep(SettleMs)
      val lasts = manager.synchronized(high.getInt(manager)) == probe
      setter.maximum(configured.maximum)
      if (lasts) Some(setter) else None
    } catch { case NonFatal(_) => None }

  /** A runtime that offers limits that can change while it runs. Its maximum is also the configured one, which the
    * engine keys its measured times by, so only the minimum moves.
    */
  private[openivm] def offered(runtime: AnyRef, configured: Range): Option[Setter] =
    try {
      val low = runtime.getClass.getMethod("updateMinExecutors", classOf[Int])
      val setter = new Setter {
        override def maximumMoves: Boolean         = false
        override def minimum(executors: Int): Unit = low.invoke(runtime, Int.box(executors))
        override def maximum(executors: Int): Unit = ()
      }
      setter.minimum(configured.minimum)
      Some(setter)
    } catch { case NonFatal(_) => None }

  /** A queue of its own: every task is an event, and a slow reader must not hold up the listeners that publish
    * OpenIVM's state.
    */
  private val Queue = "openivmAutoscaler"

  def listen(context: SparkContext, listener: SparkListenerInterface): Unit =
    context.listenerBus.addToQueue(listener, Queue)

  /** Events the listener hasn't seen yet, or None once Spark dropped one. */
  def unseenEvents(context: SparkContext): Option[Int] = {
    val metrics = context.listenerBus.metrics.metricRegistry
    if (Option(metrics.getCounters.get(s"queue.$Queue.numDroppedEvents")).exists(_.getCount > 0L)) None
    else
      Some(Option(metrics.getGauges.get(s"queue.$Queue.size")).map(_.getValue) match {
        case Some(size: java.lang.Number) => size.intValue()
        case _                            => 0
      })
  }

  def activeContext: Option[SparkContext] = SparkContext.getActive

  def executors(context: SparkContext): Seq[String] = context.getExecutorIds()

  private val DeltaStates = Seq("Delta Table State", "Delta Source Snapshot")

  /** Delta's cached states of table versions. Each is small, is spread over most executors and keeps them all from being
    * retired; the log files it was computed from are still there. Nothing else is listed: OpenIVM's own cached rows can
    * be expensive, and a local checkpoint can't be computed again.
    */
  def deltaStates(context: SparkContext): Seq[Int] =
    context.getPersistentRDDs.collect {
      case (id, rdd) if rdd.checkpointData.isEmpty && DeltaStates.exists(Option(rdd.name).getOrElse("").startsWith) =>
        id
    }.toSeq

  /** Removes an RDD's blocks from the executors. It stays marked as cached: whoever computes it next caches it again. */
  def dropBlocks(context: SparkContext, rdd: Int): Unit = {
    context.env.blockManager.master.removeRdd(rdd, blocking = false)
    context.listenerBus.post(SparkListenerUnpersistRDD(rdd))
  }
}
