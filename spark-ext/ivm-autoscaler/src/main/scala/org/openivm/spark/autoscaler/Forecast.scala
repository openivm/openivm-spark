package org.openivm.spark.autoscaler

import scala.collection.mutable

/** What one run of a pipeline needed, as the next one is predicted from it.
  *
  * @param stepMs the time each entry of `cores` covers
  * @param cores  the mean task slots that were needed in it
  * @param marks  when each step of the pipeline began, in milliseconds since the run's start
  */
private[autoscaler] final case class RunRecord(stepMs: Long, cores: IndexedSeq[Int], marks: Map[String, Long])

/** What the pipeline needs next, from what it needed the last times it got this far.
  *
  * A run is placed in an earlier one by the steps both started. Between two steps it moves on with the clock.
  *
  * @param earlier the records of earlier runs, the newest first
  */
private[autoscaler] final class Forecast(earlier: Seq[RunRecord], settings: Settings) {
  import Forecast._

  private var seen     = Vector.empty[(String, Long)]
  private val started  = mutable.HashSet.empty[String]
  private var basis    = earlier.headOption
  private var offsetMs = 0L
  private var heldMs   = Option.empty[Long] // since when this run waits for the next known step
  private val accuracy = mutable.Queue.empty[(Long, Double, Double)]

  def known: Boolean = synchronized(basis.isDefined)

  /** A step of this run started, `atMs` after the run did. */
  def started(name: String, atMs: Long): Unit = synchronized {
    if (started.add(name)) {
      seen = (seen :+ ((name, atMs))).takeRight(Recent)
      basis = earlier.zipWithIndex
        .map { case (run, age) => (seen.count { case (step, _) => run.marks.contains(step) }, -age, run) }
        .filter { case (shared, _, _) => shared > 0 || seen.size < Strange }
        .sortBy { case (shared, newer, _) => (shared, newer) }
        .lastOption
        .map(_._3)
      heldMs = None
      basis.foreach { run =>
        // Parallel steps don't always start in the same order, so one of them alone can mislead.
        val offsets = seen.flatMap { case (step, at) => run.marks.get(step).map(at - _) }.takeRight(Offsets)
        if (offsets.size == Offsets) offsetMs = offsets.sorted.apply(Offsets / 2)
        else offsets.lastOption.foreach(offsetMs = _)
      }
    }
  }

  /** Task slots needed from `atMs` until an executor ordered then could be there: the level that holds long enough for
    * it to be worth an order.
    */
  def soon(atMs: Long): Double = synchronized {
    basis.filterNot(_ => seen.isEmpty && atMs > UnmarkedMs).fold(0.0) { run =>
      val from   = position(run, atMs)
      val until  = from + settings.ahead.toMillis
      val first  = (from / run.stepMs).toInt
      val levels = run.cores.slice(first, (until / run.stepMs).toInt + 1).sorted(Ordering[Int].reverse)
      val steps  = (settings.lasting.toMillis / run.stepMs).toInt.max(1)
      if (levels.size < steps) 0.0 else levels(steps - 1) * trust(atMs)
    }
  }

  /** Compares the prediction with what was needed. A day with few changes needs less than the one it's predicted from. */
  def observe(atMs: Long, cores: Double): Unit = synchronized {
    if (heldMs.isEmpty && seen.nonEmpty) basis.foreach { run =>
      accuracy.enqueue((atMs, cores, run.cores.lift((position(run, atMs) / run.stepMs).toInt).getOrElse(0).toDouble))
    }
    while (accuracy.headOption.exists(_._1 <= atMs - TrustMs)) accuracy.dequeue()
  }

  private def trust(atMs: Long): Double = {
    val settled = 60.0 * accuracy.size.min(60)
    val (actual, predicted) = accuracy.foldLeft((settled, settled)) { case ((a, p), (_, cores, foreseen)) =>
      (a + cores, p + foreseen)
    }
    if (predicted <= 0) 1.0 else (actual / predicted).max(0.25).min(1.0)
  }

  /** Where the earlier run was when it had got this far. A slower run waits at the next step it hasn't started: what
    * comes after it is still to come. Steps that never start don't hold it up for long.
    */
  private def position(run: RunRecord, atMs: Long): Long = {
    val clock   = (atMs - offsetMs).max(0L)
    val reached = seen.flatMap { case (step, _) => run.marks.get(step) }
    val next =
      if (reached.isEmpty) None
      else {
        val last = reached.max
        run.marks.collect { case (step, at) if at > last && !started.contains(step) => at }.reduceOption(_ min _)
      }
    next.filter(clock > _) match {
      case None => clock
      case Some(at) =>
        val since = heldMs.getOrElse { heldMs = Some(atMs); atMs }
        if (atMs - since > HoldMs) clock else at
    }
  }
}

private[autoscaler] object Forecast {
  private val Recent     = 10
  private val Offsets    = 3
  private val Strange    = 3       // steps after which a run that shares none of them isn't the same pipeline
  private val UnmarkedMs = 180000L // a session that runs no known step for this long isn't a run of the pipeline
  private val HoldMs     = 300000L
  private val TrustMs    = 600000L
}
