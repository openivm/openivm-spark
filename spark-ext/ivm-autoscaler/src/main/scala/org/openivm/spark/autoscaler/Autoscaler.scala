package org.openivm.spark.autoscaler

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.openivm.ExecutorLimits
import org.apache.spark.openivm.ExecutorLimits.Range
import org.apache.spark.sql.SparkSessionExtensions

import java.io.File
import java.util.concurrent.{ScheduledThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.util.Try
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
  private val begun     = System.nanoTime()
  private val ended     = new AtomicBoolean(false)
  private val listener  = new DemandListener(started, finish)
  private val decisions = pool("openivm-autoscaler", 1)
  // Storage can hang, so the threads that wait for it aren't the one that watches the decisions.
  private val storage  = pool("openivm-autoscaler-history", 1)
  private val stopFile = pool("openivm-autoscaler-stop", 1)
  private val watchdog = pool("openivm-autoscaler-watchdog", 1)
  private val history  = settings.history.map(new RunHistory(_, context.hadoopConfiguration))
  private val setup    = Setup.of(context)

  @volatile private var forecast = new Forecast(Nil, settings)
  @volatile private var state    = Option.empty[State]
  private var steps              = Vector.empty[(String, Mark)]
  @volatile private var decided  = System.nanoTime()
  @volatile private var stopped  = Option.empty[String]

  /** What is known once the limits can move and the size of an executor is clear. */
  private final class State(val limits: ExecutorLimits, executorCores: Int, taskCores: Int) {
    val slots: Int    = (executorCores / taskCores).max(1)
    val bounds: Range = Range(settings.minimum, settings.maximum).within(Range(0, limits.configured.maximum))
    val fixed: Range  = Range(limits.configured.minimum, settings.maximum).within(Range(0, limits.configured.maximum))
    val policy        = new AllocationPolicy(slots, bounds, limits.configured.minimum, settings)
    val log = new RunLog(
      context.applicationId,
      setup,
      startedMs,
      settings.step.toMillis,
      executorCores,
      context.getConf.getInt("spark.driver.cores", 1),
      taskCores
    )
    val unprotected = mutable.HashMap.empty[Int, Long]
    var enough      = Option.empty[Int]
  }

  private def begin(): Unit = {
    ExecutorLimits.listen(context, listener)
    every(storage, 0L, StorageMs)(remember())
    every(stopFile, 0L, StorageMs)(lookForStop())
    every(decisions, 0L, 1000L)(decide())
    every(watchdog, WatchMs, WatchMs)(watch())
  }

  /** Since the start, whatever happens to the system's clock. */
  private def elapsedMs: Long = (System.nanoTime() - begun) / 1000000L

  private def started(step: String, timeMs: Long, jobs: Int): Unit = synchronized {
    val mark = Mark((timeMs - startedMs).max(0L).min(elapsedMs), jobs)
    steps = steps :+ (step -> mark)
    forecast.started(step, mark)
    state.foreach(_.log.mark(step, mark))
  }

  /** Predicts from these runs, with the steps that started before they were read. */
  private def predictFrom(earlier: Seq[RunRecord]): Unit = synchronized {
    val next = new Forecast(earlier, settings)
    steps.foreach { case (step, mark) => next.started(step, mark) }
    forecast = next
  }

  private def decide(): Unit = {
    decided = System.nanoTime()
    state match {
      case None =>
        prepare().foreach { ready =>
          synchronized {
            steps.foreach { case (step, mark) => ready.log.mark(step, mark) }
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
        case Some(limits) if settings.limitOnly && !limits.maximumMoves =>
          end("the maximum of this application can't change while it runs")
          None
        case Some(limits) =>
          val ready = new State(limits, cores, conf.getInt("spark.task.cpus", 1).max(1))
          logWarning(
            (if (settings.limitOnly)
               s"OpenIVM's autoscaler holds Spark at ${ready.fixed.maximum} executors at most, nothing else. "
             else
               s"OpenIVM's autoscaler moves Spark's executor limits between ${ready.bounds.minimum} and " +
                 s"${ready.bounds.maximum}${if (limits.maximumMoves) "" else " (only the minimum)"}. ") +
              s"Run records: ${settings.history.getOrElse("none, so nothing is predicted")}."
          )
          Some(ready)
      }
  }

  private def step(s: State): Unit = {
    val at    = elapsedMs
    val nowMs = startedMs + at
    if (settings.failAfter.exists(_.toMillis <= at)) throw new IllegalStateException("failure requested by a test")
    learn(s)
    val most = Range(0, s.enough.getOrElse(Int.MaxValue))
    ExecutorLimits.unseenEvents(context) match {
      case _ if settings.limitOnly => // Holds, whatever the listener sees.
        val range = s.fixed.within(most)
        s.limits.set(range)
        val now = listener.demand(nowMs, settings.tasksPerSecond)
        s.log.add(at, now, listener.startedJobs, range, s.limits.target, 0.0)
      case None                                 => end("Spark dropped events it counts tasks by")
      case Some(unseen) if unseen > LaggingFrom => s.limits.set(s.limits.configured) // Blind until it has caught up.
      case Some(_) if !s.limits.oneProfile      => end("a job brought its own resource profile")
      case Some(_) =>
        val now  = listener.demand(nowMs, settings.tasksPerSecond)
        val jobs = listener.startedJobs
        forecast.observe(at, jobs, now.cores)
        val next   = forecast.foreseen(at)
        val target = s.limits.target
        val range  = s.policy.decide(at, now, next, target).within(most)
        s.limits.set(range)
        s.log.add(at, now, jobs, range, target, next.fold(0.0)(_.soon))
        if (settings.deltaStates && at / 1000L % StatesEvery == 0L && now.executors > range.minimum.max(target))
          unprotectStates(s, nowMs)
        if (now.idleCached > 0 && at / 1000L % HoldersEvery == 0L) {
          val names = ExecutorLimits.cachedRdds(context)
          s.log.holders(listener.holders.map { case (rdd, on) => names.getOrElse(rdd, s"RDD $rdd") -> on })
        }
    }
  }

  /** The maximum from earlier runs. It changes when this run turns out to be of another kind than it looked. */
  private def learn(s: State): Unit = settings.slowdown.foreach { slowdown =>
    val enough = forecast.enough(slowdown, s.slots, s.bounds.maximum)
    if (enough != s.enough) {
      s.enough = enough
      val longer = f"${slowdown * 100}%.0f%%"
      logWarning(
        enough.fold("OpenIVM's autoscaler has no earlier run to learn the maximum from.")(most =>
          s"OpenIVM's autoscaler holds at most $most executors: no earlier run would have taken over $longer longer."
        )
      )
    }
  }

  /** There are executors to retire, and some hold nothing but states Delta hasn't read for a while. */
  private def unprotectStates(s: State, nowMs: Long): Unit =
    ExecutorLimits.deltaStates(context).foreach { rdd =>
      val unused = listener.unusedMs(rdd, nowMs)
      if (unused >= UnusedMs && !s.unprotected.get(rdd).exists(_ >= nowMs - unused)) {
        ExecutorLimits.unprotect(context, rdd)
        s.unprotected(rdd) = nowMs
      }
    }

  private var savedMs = System.currentTimeMillis()
  private var loaded  = false

  /** Everything that touches storage. Without it the autoscaler goes on, predicting nothing. */
  private def remember(): Unit = history.foreach { records =>
    try {
      if (!loaded) {
        val earlier = records.latest(setup)
        loaded = true // Until then it's tried again: a session can start before it may read its storage.
        if (earlier.nonEmpty) predictFrom(earlier)
      }
      if (System.currentTimeMillis() - savedMs >= SaveMs) save(records, finished = false)
    } catch { case NonFatal(error) => logInfo("OpenIVM's autoscaler couldn't reach its run records", error) }
  }

  // Its own, so that it doesn't wait for a connection the other one can't open.
  private val stopHistory = settings.history.map(new RunHistory(_, context.hadoopConfiguration))

  private def lookForStop(): Unit = stopHistory.foreach { records =>
    val found =
      try records.stopRequested()
      catch { case NonFatal(_) => false }
    if (found) end(s"${settings.history.getOrElse("")}/${RunHistory.StopFile} exists")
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
    val back = state.forall(s => (1 to RestoreTries).exists(attempt => restored(s, attempt)))
    logWarning(s"OpenIVM's autoscaler has ended, Spark's own allocation continues: $reason")
    if (!back) logError("OpenIVM's autoscaler couldn't put the configured executor limits back")
    close()
  }

  private def restored(s: State, attempt: Int): Boolean =
    try {
      if (attempt > 1) Thread.sleep(1000L)
      s.limits.restore()
      true
    } catch { case error if survivable(error) => false }

  private def finish(): Unit = if (ended.compareAndSet(false, true)) close()

  private def close(): Unit = {
    Seq(decisions, watchdog, stopFile).foreach(_.shutdown())
    // The listener goes first and on a thread of its own, whatever storage does. Spark removes it itself at the
    // application's end, where the listener's own thread is the one that waits here.
    if (stopped.isDefined) {
      val removal = pool("openivm-autoscaler-end", 1)
      removal.execute(() => context.removeSparkListener(listener))
      removal.shutdown()
    }
    try {
      val last: Runnable = () =>
        try history.foreach(save(_, finished = stopped.isEmpty))
        catch { case NonFatal(_) => () }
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

/** What has to be the same for one run to predict the next: the engine, and how Spark splits and spreads the work. */
private object Setup {
  private val Engine = "org.openivm.spark.OpenIvmSparkExtensions"
  private val Keys   = Seq("spark.dynamicAllocation.maxExecutors", "spark.executor.cores", "spark.default.parallelism")

  def of(context: SparkContext): String = {
    val engine = Try {
      val loader = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
      val jar    = new File(Class.forName(Engine, false, loader).getProtectionDomain.getCodeSource.getLocation.toURI)
      s"${jar.getName}:${jar.length()}"
    }.getOrElse("no engine")
    (engine +: Keys.map(context.getConf.get(_, ""))).mkString("|")
  }
}

private[autoscaler] object Autoscaler extends Logging {
  private val StorageMs    = 5000L
  private val SaveMs       = 60000L
  private val LastSaveMs   = 10000L
  private val WatchMs      = 10000L
  private val StuckMs      = 180000L // Spark's allocation manager can wait two minutes for the cluster manager
  private val LaggingFrom  = 5000
  private val StatesEvery  = 10L
  private val HoldersEvery = 30L
  private val RestoreTries = 10
  private val UnusedMs     = 60000L

  private var active = Option.empty[SparkContext]

  /** Starts once per application, if it's switched on. */
  def start(): Unit = synchronized {
    try
      ExecutorLimits.activeContext.filterNot(context => active.exists(_ eq context)).foreach { context =>
        active = Some(context)
        if (Settings.enabled(context.getConf)) {
          val settings = Settings.of(context.getConf, context.hadoopConfiguration.get("fs.defaultFS", ""))
          new Autoscaler(context, settings).begin()
        }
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
