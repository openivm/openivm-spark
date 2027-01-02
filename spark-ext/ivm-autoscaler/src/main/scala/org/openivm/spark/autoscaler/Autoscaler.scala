package org.openivm.spark.autoscaler

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.openivm.ExecutorLimits
import org.apache.spark.openivm.ExecutorLimits.Range
import org.apache.spark.sql.SparkSessionExtensions

import java.util.concurrent.{ScheduledThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.util.control.NonFatal

/** Starts the autoscaler with the application's first session, where `spark.openivm.autoscaler.enabled` is set:
  * `spark.sql.extensions=...,org.openivm.spark.autoscaler.OpenIvmAutoscalerExtension`.
  */
final class OpenIvmAutoscalerExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = Autoscaler.start()
}

/** Holds as many executors as the pipeline needs, and orders them before it needs them.
  *
  * Once a second it moves the minimum and the maximum of Spark's dynamic allocation ([[ExecutorLimits]]). Everything else
  * stays Spark's. Whatever goes wrong here puts the configured limits back and ends the autoscaler, never the
  * application.
  *
  * The configured minimum is only what the application starts with, because some clusters grow an application only if it
  * asked for more than their own minimum at its start.
  */
private[autoscaler] final class Autoscaler private (context: SparkContext, settings: Settings) extends Logging {
  import Autoscaler._

  private val startedMs = System.currentTimeMillis()
  private val ended     = new AtomicBoolean(false)
  private val listener  = new DemandListener(started, finish)
  private val decisions = pool("openivm-autoscaler", 1)
  // Storage can hang, so the thread that waits for it isn't the one that watches the decisions.
  private val storage  = pool("openivm-autoscaler-history", 1)
  private val watchdog = pool("openivm-autoscaler-watchdog", 1)
  private val history  = settings.history.map(new RunHistory(_, context.hadoopConfiguration))

  @volatile private var forecast = new Forecast(Nil, settings)
  @volatile private var state    = Option.empty[State]
  private var steps              = Vector.empty[(String, Long)]
  @volatile private var decided  = System.nanoTime()
  @volatile private var stopped  = Option.empty[String]

  /** What is known once the limits can move and the size of an executor is clear. */
  private final class State(val limits: ExecutorLimits, val slots: Int, executorCores: Int) {
    val bounds: Range = Range(settings.minimum, settings.maximum).within(Range(0, limits.configured.maximum))
    val policy        = new AllocationPolicy(slots, bounds, settings)
    val log = new RunLog(
      context.applicationId,
      startedMs,
      settings.step.toMillis,
      executorCores,
      context.getConf.getInt("spark.driver.cores", 1)
    )
    val dropped      = mutable.HashMap.empty[Int, Long]
    var firstOrdered = false
  }

  private def begin(): Unit = {
    ExecutorLimits.listen(context, listener)
    every(storage, 0L, StorageMs)(remember())
    every(decisions, 0L, 1000L)(decide())
    every(watchdog, WatchMs, WatchMs)(watch())
  }

  private def started(step: String, timeMs: Long): Unit = synchronized {
    val at = (timeMs - startedMs).max(0L)
    steps = steps :+ ((step, at))
    forecast.started(step, at)
    state.foreach(_.log.mark(step, at))
  }

  /** Predicts from these runs, with the steps that started before they were read. */
  private def predictFrom(earlier: Seq[RunRecord]): Unit = synchronized {
    val next = new Forecast(earlier, settings)
    steps.foreach { case (step, at) => next.started(step, at) }
    forecast = next
  }

  private def decide(): Unit = {
    decided = System.nanoTime()
    state match {
      case None =>
        prepare().foreach { ready =>
          synchronized {
            steps.foreach { case (step, at) => ready.log.mark(step, at) }
            state = Some(ready)
          }
        }
      case Some(s) => step(s)
    }
  }

  private def prepare(): Option[State] = {
    val conf = context.getConf
    listener.seed(ExecutorLimits.executors(context), conf.getInt("spark.executor.cores", 0))
    val cores = conf.getInt("spark.executor.cores", listener.coresPerExecutor)
    if (cores <= 0) None // No executor has registered yet.
    else
      ExecutorLimits.of(context) match {
        case None =>
          end("the executor limits of this application can't change while it runs")
          None
        case Some(limits) =>
          val slots = (cores / conf.getInt("spark.task.cpus", 1).max(1)).max(1)
          val ready = new State(limits, slots, cores)
          logWarning(
            s"OpenIVM's autoscaler moves Spark's executor limits between ${ready.bounds.minimum} and " +
              s"${ready.bounds.maximum}${if (limits.maximumMoves) "" else " (only the minimum)"}. " +
              s"Run records: ${settings.history.getOrElse("none, so nothing is predicted")}."
          )
          Some(ready)
      }
  }

  private def step(s: State): Unit = {
    val nowMs = System.currentTimeMillis()
    val at    = nowMs - startedMs
    if (settings.failAfter.exists(_.toMillis <= at)) throw new IllegalStateException("failure requested by a test")
    ExecutorLimits.unseenEvents(context) match {
      case None                                 => end("Spark dropped events it counts tasks by")
      case Some(unseen) if unseen > LaggingFrom => s.limits.set(s.limits.configured) // Blind until it has caught up.
      case Some(_) if !s.limits.oneProfile      => end("a job brought its own resource profile")
      case Some(_) =>
        val now    = listener.demand(nowMs, settings.tasksPerSecond)
        val soon   = forecast.soon(at)
        val target = s.limits.target
        val range  = s.policy.decide(at, now, soon, target)
        s.limits.set(range)
        forecast.observe(at, now.cores)
        s.log.add(at, now, range, target, soon)
        if (range.minimum > now.executors && !s.firstOrdered && !listener.anyStage) {
          // Spark orders nothing before the first stage of an application.
          s.firstOrdered = true
          context.setJobDescription("OpenIVM autoscaler: first order")
          context.parallelize(Seq(0), 1).countAsync()
        }
        if (at / 1000L % DropEvery == 0L && now.executors > range.minimum.max(target)) dropStates(s, nowMs)
    }
  }

  /** Executors wait to be retired and hold nothing but states Delta hasn't read for a while. */
  private def dropStates(s: State, nowMs: Long): Unit =
    ExecutorLimits.deltaStates(context).foreach { rdd =>
      val unused = listener.unusedMs(rdd, nowMs)
      if (unused >= UnusedMs && !s.dropped.get(rdd).exists(_ >= nowMs - unused)) {
        ExecutorLimits.dropBlocks(context, rdd)
        s.dropped(rdd) = nowMs
      }
    }

  private var savedMs = System.currentTimeMillis()
  private var loaded  = false

  /** Everything that touches storage. Without it the autoscaler goes on, predicting nothing. */
  private def remember(): Unit = history.foreach { records =>
    try {
      if (!loaded) {
        loaded = true
        val earlier = records.latest()
        if (earlier.nonEmpty) predictFrom(earlier)
      }
      if (records.stopRequested()) end(s"${settings.history.getOrElse("")}/${RunHistory.StopFile} exists")
      if (System.currentTimeMillis() - savedMs >= SaveMs) save(records, finished = false)
    } catch { case NonFatal(error) => logInfo("OpenIVM's autoscaler couldn't reach its run records", error) }
  }

  private def save(records: RunHistory, finished: Boolean): Unit = {
    savedMs = System.currentTimeMillis()
    state.filter(_.log.useful).foreach { s =>
      records.write(startedMs, context.applicationId, s.log.json(finished, listener.taskMs, stopped))
    }
  }

  private def watch(): Unit =
    if (System.nanoTime() - decided > TimeUnit.MILLISECONDS.toNanos(StuckMs)) end("its decisions stopped coming")

  /** Spark's own allocation takes over, with the configured limits. */
  private def end(reason: String): Unit = if (ended.compareAndSet(false, true)) {
    stopped = Some(reason)
    try state.foreach(_.limits.restore())
    catch { case error if survivable(error) => logWarning("OpenIVM's autoscaler couldn't restore the limits", error) }
    logWarning(s"OpenIVM's autoscaler has ended, Spark's own allocation continues: $reason")
    close()
  }

  private def finish(): Unit = if (ended.compareAndSet(false, true)) close()

  private def close(): Unit = {
    decisions.shutdown()
    watchdog.shutdown()
    val last: Runnable = () =>
      try history.foreach(save(_, finished = stopped.isEmpty))
      catch { case NonFatal(_) => () }
    try {
      val saved = storage.submit(last)
      storage.shutdown()
      // The application is going down, so this is the last chance to write the record.
      if (stopped.isEmpty) saved.get(LastSaveMs, TimeUnit.MILLISECONDS)
    } catch { case NonFatal(_) => () }
  }

  private def every(pool: ScheduledThreadPoolExecutor, afterMs: Long, periodMs: Long)(body: => Unit): Unit = {
    val task: Runnable = () =>
      try if (!ended.get) { if (context.isStopped) finish() else body }
      catch { case error if survivable(error) => end(error.toString) }
    pool.scheduleWithFixedDelay(task, afterMs, periodMs, TimeUnit.MILLISECONDS)
  }
}

private[autoscaler] object Autoscaler extends Logging {
  private val StorageMs   = 5000L
  private val SaveMs      = 60000L
  private val LastSaveMs  = 10000L
  private val WatchMs     = 10000L
  private val StuckMs     = 180000L // Spark's allocation manager can wait two minutes for the cluster manager
  private val LaggingFrom = 20000
  private val DropEvery   = 10L
  private val UnusedMs    = 60000L

  private var active = Option.empty[SparkContext]

  /** Starts once per application, if it's switched on. */
  def start(): Unit = synchronized {
    try
      ExecutorLimits.activeContext.filterNot(context => active.exists(_ eq context)).foreach { context =>
        active = Some(context)
        if (Settings.enabled(context.getConf)) new Autoscaler(context, Settings.of(context.getConf)).begin()
      }
    catch { case error if survivable(error) => logWarning("OpenIVM's autoscaler couldn't start", error) }
  }

  /** A runtime whose Spark differs from the one this was built for fails to link. That ends the autoscaler, too. */
  private def survivable(error: Throwable): Boolean = error match {
    case _: LinkageError => true
    case other           => NonFatal(other)
  }

  private def pool(name: String, threads: Int): ScheduledThreadPoolExecutor =
    new ScheduledThreadPoolExecutor(
      threads,
      (task: Runnable) => {
        val thread = new Thread(task, name)
        thread.setDaemon(true)
        thread
      }
    )
}
