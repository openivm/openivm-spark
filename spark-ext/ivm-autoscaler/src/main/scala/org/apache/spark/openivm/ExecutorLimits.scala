package org.apache.spark.openivm

import org.apache.spark.{ExecutorAllocationClient, ExecutorAllocationManager, SparkContext}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.scheduler.{SparkListenerInterface, SparkListenerUnpersistRDD}

import scala.util.control.NonFatal

/** The executor limits of Spark's dynamic allocation, moved while the application runs.
  *
  * Only the minimum, the maximum and the order that follows from them move. Spark's allocation manager stays the one that
  * asks for executors where work is waiting, and the only one that retires them, so everything that keeps an executor
  * alive stays in force: its idle timeout, the blocks cached on it and the shuffle files that other stages still read.
  */
final class ExecutorLimits private[openivm] (
    manager: ExecutorAllocationManager,
    client: ExecutorAllocationClient,
    setter: ExecutorLimits.Setter,
    val configured: ExecutorLimits.Range
) {
  import ExecutorLimits._

  private var current  = configured
  private var restored = false

  /** Whether the maximum can move. Where that would change the configured value, which other code reads, only the
    * minimum does.
    */
  def maximumMoves: Boolean = setter.maximumMoves

  /** Moves the limits, until [[restore]]. The maximum never exceeds the configured one; the minimum can go below it. */
  def set(wanted: Range): Unit = synchronized(if (!restored) {
    val range = wanted
      .copy(maximum = if (maximumMoves) wanted.maximum else configured.maximum)
      .within(Range(0, configured.maximum))
    // Spark's next round sees both limits and the target that fits them.
    manager.synchronized {
      if (range != current) write(range)
      align(range)
    }
  })

  /** Puts the configured limits back for good. Where that fails it can be called again. */
  def restore(): Unit = synchronized {
    restored = true
    manager.synchronized(write(configured))
  }

  private def write(range: Range): Unit = {
    // In this order the minimum never exceeds the maximum in between. A failed change can have left either of them.
    if (range.maximum >= current.maximum || restored) {
      setter.maximum(range.maximum)
      setter.minimum(range.minimum)
    } else {
      setter.minimum(range.minimum)
      setter.maximum(range.maximum)
    }
    current = range
  }

  /** The executors Spark last asked the cluster manager for. */
  def target: Int = manager.synchronized(manager.numExecutorsTargetPerResourceProfileId(Profile))

  /** False once a job brought its own resource profile: the limits apply to each profile, and the demand doesn't. */
  def oneProfile: Boolean = manager.synchronized(manager.numExecutorsTargetPerResourceProfileId.size == 1)

  /** Spark moves its target to a changed limit only where the demand changes too, and never before the first stage. */
  private def align(range: Range): Unit = {
    val target = manager.numExecutorsTargetPerResourceProfileId(Profile)
    if (target < range.minimum) order(range.minimum)
    else if (target > range.maximum && manager.maxNumExecutorsNeededPerResourceProfile(Profile) >= range.maximum)
      order(range.maximum)
  }

  /** Tells the cluster manager the new target, as Spark does it. Where it can't be reached, the old one stays. */
  private def order(executors: Int): Unit = {
    val targets = manager.numExecutorsTargetPerResourceProfileId
    val before  = targets(Profile)
    targets(Profile) = executors
    val told =
      try client.requestTotalExecutors(targets.toMap, Map(Profile -> 0), Map(Profile -> Map.empty[String, Int]))
      catch { case NonFatal(_) => false }
    if (!told) targets(Profile) = before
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
    (context.executorAllocationManager, context.schedulerBackend) match {
      case (Some(manager), client: ExecutorAllocationClient) =>
        val conf       = context.conf
        val configured = Range(conf.getInt(MinimumKey, 0), conf.getInt(MaximumKey, Int.MaxValue))
        fields(manager, configured)
          .orElse(offered(context, configured))
          .map(new ExecutorLimits(manager, client, _, configured))
      case _ => None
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
      val lasts =
        try {
          setter.maximum(probe)
          Thread.sleep(SettleMs)
          manager.synchronized(high.getInt(manager)) == probe
        } finally setter.maximum(configured.maximum)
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

  /** Spark's own allocation counts tasks from this queue. A queue more is not an option: some runtimes allow only a few,
    * and then the next component that needs one fails.
    */
  private val Queue = "executorManagement"

  def listen(context: SparkContext, listener: SparkListenerInterface): Unit =
    context.listenerBus.addToManagementQueue(listener)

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

  def cachedRdds(context: SparkContext): Map[Int, String] =
    context.getPersistentRDDs.map { case (id, rdd) => id -> Option(rdd.name).getOrElse(rdd.toString).take(120) }.toMap

  // As Delta names the cached state of a table version.
  private val DeltaState = """Delta (?:Table State(?: with Stats)?|Source Snapshot) #\d+ - .+""".r

  /** Delta's cached states of table versions. They are small, spread over most executors, and computed from log files
    * that stay. OpenIVM's own cached rows aren't among them, nor is a local checkpoint, which can't be computed again.
    */
  def deltaStates(context: SparkContext): Seq[Int] =
    context.getPersistentRDDs.collect {
      case (id, rdd)
          if rdd.checkpointData.isEmpty && DeltaState.pattern.matcher(Option(rdd.name).getOrElse("")).matches =>
        id
    }.toSeq

  /** Lets Spark retire an executor that holds blocks of this RDD. The blocks stay as long as their executor does, and
    * what is lost with it is computed again when it's read, as after any lost executor.
    */
  def unprotect(context: SparkContext, rdd: Int): Unit = context.listenerBus.post(SparkListenerUnpersistRDD(rdd))
}
