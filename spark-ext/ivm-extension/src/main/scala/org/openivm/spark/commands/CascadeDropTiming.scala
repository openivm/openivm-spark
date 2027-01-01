package org.openivm.spark.commands

import scala.collection.mutable

private[spark] object CascadeDropTiming {
  private val active = new ThreadLocal[mutable.Map[String, Long]]()
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  def collect[A](name: String)(body: => A): A = {
    if (active.get() != null) return body
    val times = mutable.Map.empty[String, Long]
    active.set(times)
    val total = System.nanoTime()
    try body
    finally {
      record("total", total)
      active.remove()
      val fields = times.toSeq.sortBy(_._1).map { case (key, ns) => s"${key}_ms=${ns / 1000000L}" }.mkString(" ")
      logger.warn(s"[openivm] CASCADE_PHASE_TIMING target=$name $fields")
    }
  }

  def record(phase: String, started: Long): Unit = {
    val times = active.get()
    if (times != null) times(phase) = times.getOrElse(phase, 0L) + (System.nanoTime() - started)
  }

  def track[A](phase: String)(body: => A): A = {
    val started = System.nanoTime()
    try body
    finally record(phase, started)
  }
}
