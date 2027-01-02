package org.openivm.spark.autoscaler

import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

/** What one run of a pipeline needed, as the next one is predicted from it.
  *
  * @param stepMs the time each entry of `slots` and `jobs` covers
  * @param slots  the mean task slots that were needed in it
  * @param jobs   the Spark jobs that had started by then
  * @param marks  where the run was when each step of the pipeline began
  * @param held   the executors it had
  */
private[autoscaler] final case class RunRecord(
    stepMs: Long,
    slots: IndexedSeq[Int],
    jobs: IndexedSeq[Int],
    marks: Map[String, Mark],
    held: IndexedSeq[Int] = IndexedSeq.empty
) {

  /** Whether it filled its views for the first time. What follows it is a refresh, which needs far less. */
  val firstLoad: Boolean = marks.keys.count(_.startsWith(DemandListener.FirstLoad)) * 3 > marks.size

  /** The fewest executors, `most` at most, with which the run takes `slowdown` longer than with as many as it had work
    * for.
    *
    * Work for twice the slots there are takes twice as long, and everything else as long as before. That's the most fewer
    * executors can cost: work that waits often fits into a quieter moment.
    *
    * @param each the task slots of an executor
    */
  def enough(slowdown: Double, each: Int, most: Int): Int = {
    val work = slots.indices.map { step =>
      val had = held.lift(step).fold(Double.MaxValue)(_.toDouble * each)
      // Where the run had too few executors itself, more would have shortened it.
      if (had == 0) (0, 1.0) else (slots(step), (had / slots(step).max(1)).min(1.0))
    }
    val longest = work.map(_._2).sum * (1 + slowdown)
    def takes(executors: Int) = work.map { case (need, time) =>
      time * (need.toDouble / (executors * each)).max(1.0)
    }.sum
    (1 until most).find(takes(_) <= longest).getOrElse(most)
  }

  /** When so many jobs had started. The run's end where they never did. */
  def reachedMs(started: Int): Long = {
    var low  = 0
    var high = jobs.size
    while (low < high) {
      val middle = (low + high) / 2; if (jobs(middle) < started) low = middle + 1 else high = middle
    }
    low * stepMs
  }
}

/** How far a run was.
  *
  * @param atMs milliseconds since its start
  * @param jobs Spark jobs it had started
  */
private[autoscaler] final case class Mark(atMs: Long, jobs: Int)

/** What the pipeline needs next, from what it needed the last time it got this far.
  *
  * A run is placed in an earlier one by the steps of the pipeline both started. Between two of them it moves on with the
  * clock, but not past a job that hasn't started yet: what came after that is still to come.
  *
  * @param earlier the records of earlier runs, the newest first
  */
private[autoscaler] final class Forecast(earlier: Seq[RunRecord], settings: Settings) {
  import Forecast._

  private var seen      = Vector.empty[(String, Mark)]
  private val started   = mutable.HashSet.empty[String]
  private var basis     = earlier.find(!_.firstLoad)
  private var clockMs   = 0L                         // how much later than the earlier run this one is
  private var extraJobs = 0                          // how many more jobs it has started
  private var jobs      = 0
  private var held      = Option.empty[(Long, Long)] // where it waits for the next job, and since when
  private val accuracy  = mutable.Queue.empty[(Long, Double, Double)]
  private val limits    = mutable.HashMap.empty[Boolean, Int]

  /** A step of this run started. */
  def started(name: String, now: Mark): Unit = synchronized {
    if (started.add(name)) {
      seen = (seen :+ (name -> now)).takeRight(Recent)
      // A first load refreshes its views as well, so their names alone don't tell it from a later refresh.
      val loading = seen.exists { case (step, _) => step.startsWith(DemandListener.FirstLoad) }
      basis = earlier.zipWithIndex
        .map { case (run, age) =>
          val shared = if (run.firstLoad && !loading) 0 else seen.count { case (step, _) => run.marks.contains(step) }
          (shared, -age, run)
        }
        .filter { case (shared, _, run) => shared > 0 || (seen.size < Strange && !run.firstLoad) }
        .sortBy { case (shared, newer, _) => (shared, newer) }
        .lastOption
        .map(_._3)
      basis.foreach { run =>
        // Parallel steps don't always start in the same order, so one of them alone can mislead.
        val shared = seen.flatMap { case (step, mark) => run.marks.get(step).map(mark -> _) }.takeRight(Anchors)
        if (shared.nonEmpty) {
          clockMs = middle(shared.map { case (mark, before) => mark.atMs - before.atMs })
          extraJobs = middle(shared.map { case (mark, before) => (mark.jobs - before.jobs).toLong }).toInt
        }
      }
    }
  }

  /** This run has started `count` jobs until now and needs `slots`. A day with few changes needs less than the one it's
    * predicted from, and a prediction that doesn't come true at all soon counts for nothing.
    */
  def observe(atMs: Long, count: Int, slots: Double): Unit = synchronized {
    jobs = count
    basis.filter(_ => seen.nonEmpty).foreach { run =>
      val at = position(run, atMs)
      // While a job takes longer than it did, this run still needs what was needed before the next one.
      val compared = if (waiting(atMs)) at - run.stepMs else at
      accuracy.enqueue((atMs, slots, run.slots.lift((compared / run.stepMs).toInt).getOrElse(0).toDouble))
    }
    while (accuracy.headOption.exists(_._1 <= atMs - TrustMs)) accuracy.dequeue()
  }

  /** The executors that were enough for every one of the earlier runs of this kind. None where there is none. */
  def enough(slowdown: Double, each: Int, most: Int): Option[Int] = synchronized {
    basis.map { run =>
      limits.getOrElseUpdate(
        run.firstLoad,
        earlier.filter(_.firstLoad == run.firstLoad).map(_.enough(slowdown, each, most)).max
      )
    }
  }

  /** What is needed from `atMs` on. None where no earlier run says. */
  def foreseen(atMs: Long): Option[Foreseen] = synchronized {
    basis.filter(run => atMs <= UnmarkedMs || seen.exists { case (step, _) => run.marks.contains(step) }).map { run =>
      val from = position(run, atMs)
      val sure = trust
      // Needed for at least as long as `lasting`: a shorter need isn't worth an order.
      def level(until: Long, lasting: FiniteDuration) = {
        val slots = run.slots.slice((from / run.stepMs).toInt, (until / run.stepMs).toInt + 1)
        val steps = (lasting.toMillis / run.stepMs).toInt.max(1)
        if (slots.size < steps) 0.0 else slots.sorted(Ordering[Int].reverse)(steps - 1) * sure
      }
      Foreseen(
        level(from + settings.ahead.toMillis, settings.lasting),
        level(from + settings.comeback.toMillis, settings.step),
        level(run.slots.size * run.stepMs, settings.step)
      )
    }
  }

  private def trust: Double = {
    val settled = SettledSlots * accuracy.size.min(60)
    val (actual, predicted) = accuracy.foldLeft((settled, settled)) { case ((a, p), (_, slots, foreseen)) =>
      (a + slots, p + foreseen)
    }
    if (predicted <= 0) 1.0 else (actual / predicted).min(1.0)
  }

  /** Where the earlier run was when it had got this far. */
  private def position(run: RunRecord, atMs: Long): Long = {
    val clock = (atMs - clockMs).max(0L)
    if (run.jobs.isEmpty || seen.isEmpty) clock
    else {
      val reached = run.reachedMs(jobs - extraJobs - Slack)
      val next    = run.reachedMs(jobs - extraJobs + 1 + Slack)
      if (clock < next) {
        held = None
        clock.max(reached.min(clock + LeadMs))
      } else {
        // Jobs that bring it no further don't extend the wait, and a job that never comes doesn't hold it up for long.
        if (!held.exists(_._1 == next)) held = Some((next, atMs))
        if (waiting(atMs)) next else clock
      }
    }
  }

  private def waiting(atMs: Long): Boolean = held.exists { case (_, since) => atMs - since <= HoldMs }
}

private[autoscaler] object Forecast {
  private val Recent     = 10
  private val Anchors    = 3
  private val Strange    = 3       // steps after which a run that shares none of them isn't the same pipeline
  private val UnmarkedMs = 180000L // a session that runs no known step for this long isn't a run of the pipeline
  private val Slack        = 3 // jobs: Spark plans a query while it runs, so the same one can take a few more or less
  private val HoldMs       = 300000L
  private val LeadMs       = 300000L
  private val TrustMs      = 600000L
  private val SettledSlots = 60.0

  private def middle(values: Seq[Long]): Long =
    if (values.size < Anchors) values.last else values.sorted.apply(values.size / 2)
}
