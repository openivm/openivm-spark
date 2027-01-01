package org.openivm.spark.commands

import java.time.Instant
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.{FileContext, Options, Path}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.insights.OpenIvmInsightsBroker

import scala.collection.mutable
import scala.util.control.NonFatal

private[spark] object CascadeDropTiming {
  private val active = new ThreadLocal[mutable.Map[String, Long]]()
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  private val json = new ObjectMapper()

  def collect[A](spark: SparkSession, name: String)(body: => A): A = {
    if (active.get() != null) return body
    val times = mutable.Map.empty[String, Long]
    active.set(times)
    val total     = System.nanoTime()
    val started   = Instant.now().toString
    val request   = OpenIvmInsightsBroker.currentRequestId(spark)
    var succeeded = false
    try {
      val result = body
      succeeded = true
      result
    } finally {
      record("total", total)
      active.remove()
      val metrics = times.toSeq.sortBy(_._1).map { case (key, ns) => s"${key}_ms" -> (ns / 1000000L) }
      val fields  = metrics.map { case (key, elapsed) => s"$key=$elapsed" }.mkString(" ")
      val receipt = json.createObjectNode()
      receipt.put("target", name)
      receipt.put("started_at", started)
      receipt.put("finished_at", Instant.now().toString)
      receipt.put("succeeded", succeeded)
      request.foreach(receipt.put("request_id", _))
      metrics.foreach { case (key, elapsed) => receipt.put(key, elapsed) }
      logger.warn(
        s"[openivm] CASCADE_PHASE_TIMING target=$name request=${request.getOrElse("none")} succeeded=$succeeded $fields"
      )
      try persist(spark, json.writeValueAsBytes(receipt))
      catch { case NonFatal(error) => logger.warn(s"[openivm] Could not persist CASCADE timings for $name", error) }
    }
  }

  private def persist(spark: SparkSession, data: Array[Byte]): Unit =
    OpenIvmStateSync.publicationBinding(spark).destination.foreach { uri =>
      val state = new Path(uri)
      val dir   = new Path(state.getParent, s"_openivm-cascade-profile/${spark.sparkContext.applicationId}")
      val conf  = spark.sessionState.newHadoopConf()
      val fs    = dir.getFileSystem(conf)
      if (!fs.mkdirs(dir) && !fs.exists(dir)) throw new java.io.IOException(s"Could not create $dir")
      val id      = UUID.randomUUID().toString
      val pending = fs.makeQualified(new Path(dir, s".$id.tmp"))
      val target  = fs.makeQualified(new Path(dir, s"$id.json"))
      val out     = fs.create(pending, false)
      try out.write(data)
      finally out.close()
      FileContext.getFileContext(fs.getUri, conf).rename(pending, target, Options.Rename.NONE)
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
