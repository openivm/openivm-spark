package org.openivm.spark.commands

import com.sun.management.OperatingSystemMXBean
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{FeatureGate, MvCatalog, StatementSnapshots}

import java.lang.management.{ManagementFactory, MemoryType}
import java.util.Locale
import java.util.concurrent.{LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Rehearses the next refresh of a view while the last of the views it reads still refresh, with
  * `spark.openivm.lookAhead.enabled` (see [[RefreshMaterializedViewCommand.rehearse]]).
  *
  * A dbt run refreshes each view once, after the views it reads. So a view is due when each of them has refreshed, or
  * does now, since the view itself last did. The refresh takes nothing from its rehearsal: it finds the commits it reads
  * in the [[org.openivm.spark.common.LookupCache]] and the versions in Delta's cache, and looks at everything else again.
  */
private[commands] object LookAhead extends Logging {
  private val Threads       = 2
  private val GraphMs       = 60000L
  private val BusyCpu       = 0.7
  private val BusyHeap      = 0.75
  private val WaitForRoomMs = 200L

  private final class Rehearsal(@volatile var stopped: Boolean = false)

  private final case class View(name: TableIdentifier, reads: Set[String])

  // What this driver refreshed, in the order it finished.
  private final class Run {
    val running    = mutable.Map.empty[String, Int].withDefaultValue(0)
    val finished   = mutable.Map.empty[String, Long]
    val rehearsals = mutable.Map.empty[String, Rehearsal]
    val rehearsed  = mutable.Map.empty[String, Long]
    var order      = 0L
    var views      = Map.empty[String, View]
    var viewsAt    = 0L

    def isDue(key: String, view: View): Boolean = {
      val last = finished.getOrElse(key, -1L)
      def changed(at: Long) = view.reads.exists(finished.get(_).exists(_ > at))
      view.reads.nonEmpty && running(key) == 0 && rehearsed.get(key).forall(at => at < last || changed(at)) &&
      !rehearsals.contains(key) && view.reads.forall(read => running(read) > 0 || finished.get(read).exists(_ > last))
    }

    /** The views that read `key`, directly or not, in the longest chain below it. */
    def chain(key: String): Int = {
      val known = mutable.Map.empty[String, Int]
      def below(at: String): Int = known.getOrElse(
        at, {
          known(at) = 0
          val length = views.collect { case (reader, view) if view.reads(at) => 1 + below(reader) }
          known(at) = if (length.isEmpty) 0 else length.max
          known(at)
        }
      )
      below(key)
    }
  }

  private val runs = new java.util.WeakHashMap[SparkContext, Run]()

  private def run(spark: SparkSession): Run =
    runs.synchronized(runs.computeIfAbsent(spark.sparkContext, (_: SparkContext) => new Run))

  /** Runs `body`, the refresh of `name`. Its rehearsal stops, and the views that read `name` can become due. */
  def refreshing[A](spark: SparkSession, name: TableIdentifier)(body: => A): A =
    if (!FeatureGate.lookAheadEnabled(spark) || StatementSnapshots.rehearses) body
    else {
      val run = this.run(spark)
      val key = keyOf(spark, name)
      // Before a statement has restored the state of this driver, nothing else may.
      val restored = run.synchronized {
        run.running(key) += 1
        run.rehearsals.get(key).foreach(_.stopped = true)
        run.finished.nonEmpty
      }
      if (restored) look(spark, run)
      var refreshed = false
      try {
        val result = body
        refreshed = true
        result
      } finally {
        run.synchronized {
          run.running(key) -= 1
          if (refreshed) {
            run.order += 1L
            run.finished(key) = run.order
          }
        }
        if (refreshed) look(spark, run)
      }
    }

  private def keyOf(spark: SparkSession, name: TableIdentifier): String =
    MvCommandHelper.metaName(MvCatalog.qualifiedName(spark, name)).toLowerCase(Locale.ROOT)

  private val threadIds = new AtomicInteger
  private lazy val workers: ThreadPoolExecutor = {
    val pool = new ThreadPoolExecutor(
      Threads,
      Threads,
      30L,
      TimeUnit.SECONDS,
      new LinkedBlockingQueue[Runnable](),
      (task: Runnable) => {
        val thread = new Thread(task, s"openivm-look-ahead-${threadIds.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    )
    pool.allowCoreThreadTimeOut(true)
    pool
  }

  private def look(spark: SparkSession, run: Run): Unit = workers.execute { () =>
    try
      if (!spark.sparkContext.isStopped)
        SparkSessionAccess.withActiveSession(spark) {
          SparkSessionAccess.withOwnProperties(spark, "openivm-look-ahead") {
            refreshGraph(spark, run)
            var found = next(run)
            while (found.isDefined) {
              found.foreach { case (key, view, rehearsal) => rehearse(spark, run, key, view, rehearsal) }
              found = next(run)
            }
          }
        }
    catch { case NonFatal(_) | _: LinkageError => () }
  }

  private def refreshGraph(spark: SparkSession, run: Run): Unit =
    if (run.synchronized(System.currentTimeMillis() - run.viewsAt > GraphMs)) {
      val views = MvCatalog.list(spark).flatMap { meta =>
        MvCommandHelper.readMvDependencyMap(meta.properties).toOption.map { upstreams =>
          val reads = upstreams.map(up => keyOf(spark, spark.sessionState.sqlParser.parseTableIdentifier(up.key)))
          keyOf(spark, meta.name) -> View(meta.name, reads.toSet)
        }
      }.toMap
      run.synchronized {
        run.views = views
        run.viewsAt = System.currentTimeMillis()
      }
    }

  private def next(run: Run): Option[(String, View, Rehearsal)] = {
    def due = run.synchronized {
      val due = run.views.filter { case (key, view) => run.isDue(key, view) }
      if (due.isEmpty) None else Some(due.maxBy { case (key, _) => run.chain(key) })
    }
    while (due.isDefined && !hasRoom) Thread.sleep(WaitForRoomMs)
    run.synchronized(due.map { case (key, view) =>
      val rehearsal = new Rehearsal
      run.rehearsals(key) = rehearsal
      (key, view, rehearsal)
    })
  }

  private def rehearse(spark: SparkSession, run: Run, key: String, view: View, rehearsal: Rehearsal): Unit = {
    val started = System.nanoTime()
    val order   = run.synchronized(run.order)
    val ended =
      try RefreshMaterializedViewCommand(view.name).rehearse(spark, () => rehearsal.stopped).getOrElse("nothing to plan")
      catch { case failure @ (NonFatal(_) | _: LinkageError) => s"it failed: ${failure.getMessage}" }
      finally
        run.synchronized {
          run.rehearsals -= key
          run.rehearsed(key) = order
        }
    logInfo(s"[openivm] rehearsed the refresh of $key in ${(System.nanoTime() - started) / 1000000L} ms: $ended")
  }

  /** Waits until no rehearsal runs or is due, and returns the views rehearsed since each last refreshed. */
  private[commands] def rehearsedForTesting(spark: SparkSession): Set[String] = {
    while (workers.getActiveCount > 0 || !workers.getQueue.isEmpty) Thread.sleep(20L)
    val run = this.run(spark)
    run.synchronized(run.rehearsed.collect { case (key, at) if at >= run.finished.getOrElse(key, -1L) => key }.toSet)
  }

  private def hasRoom: Boolean = {
    val cpu = ManagementFactory.getOperatingSystemMXBean match {
      case system: OperatingSystemMXBean => system.getProcessCpuLoad
      case _                             => 0.0
    }
    // What the last collection left, as garbage is no reason to wait.
    val heap = ManagementFactory.getMemoryPoolMXBeans.asScala
      .filter(_.getType == MemoryType.HEAP)
      .flatMap(pool => Option(pool.getCollectionUsage))
      .map(_.getUsed)
      .sum
    cpu < BusyCpu && heap < BusyHeap * Runtime.getRuntime.maxMemory
  }
}
