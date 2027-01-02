package org.openivm.spark.autoscaler

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.openivm.ExecutorLimits.Range

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable
import scala.util.Try

/** The running application's own record: what it needed, what it held and what it was allowed, in steps of `stepMs`. */
private[autoscaler] final class RunLog(
    application: String,
    startedMs: Long,
    stepMs: Long,
    executorCores: Int,
    driverCores: Int
) {
  import RunLog._

  private val names  = Seq("needed_cores", "busy_cores", "executors", "minimum", "maximum", "ordered", "expected_cores")
  private val series = names.map(_ -> mutable.ArrayBuffer.empty[Mean])
  private val marks  = mutable.LinkedHashMap.empty[String, Long]
  private var held   = 0.0 // executor milliseconds
  private var busy   = 0.0 // task milliseconds
  private var lastMs = 0L

  def add(atMs: Long, now: Demand, range: Range, target: Int, soon: Double): Unit = synchronized {
    val step = (atMs / stepMs).toInt
    val values = Seq(now.cores, now.running.toDouble, now.executors.toDouble, range.minimum.toDouble) ++
      Seq(range.maximum.toDouble, target.toDouble, soon)
    series.zip(values).foreach { case ((_, steps), value) =>
      while (steps.size <= step) steps += new Mean
      steps(step).add(value)
    }
    held += (atMs - lastMs).toDouble * now.executors
    busy += (atMs - lastMs).toDouble * now.running
    lastMs = atMs
  }

  def mark(name: String, atMs: Long): Unit = synchronized(if (!marks.contains(name)) marks(name) = atMs)

  /** Whether this was a run of a pipeline, so that the next one can be predicted from it. */
  def useful: Boolean = synchronized(marks.nonEmpty)

  def json(finished: Boolean, ranMs: Long, stopped: Option[String]): String = synchronized {
    val root = Mapper.createObjectNode()
    root.put("version", Version).put("application", application).put("started_ms", startedMs)
    root.put("seconds", lastMs / 1000L).put("finished", finished).put("step_ms", stepMs)
    root.put("executor_cores", executorCores).put("driver_cores", driverCores)
    stopped.foreach(root.put("stopped", _))
    val hours = root.putObject("core_hours")
    hours.put("executors_held", round(held * executorCores / HourMs)).put("tasks_occupied", round(busy / HourMs))
    hours.put("tasks_ran", round(ranMs / HourMs)).put("driver", round(lastMs * driverCores / HourMs))
    val steps = root.putObject("marks_ms")
    marks.foreach { case (name, at) => steps.put(name, at) }
    series.foreach { case (name, means) =>
      val array = root.putArray(name)
      means.foreach(mean => array.add(mean.value))
    }
    Mapper.writeValueAsString(root)
  }
}

private[autoscaler] object RunLog {
  val Version        = 1
  private val HourMs = 3600000.0
  private val Mapper = new ObjectMapper()

  private def round(hours: Double): Double = math.round(hours * 1000) / 1000.0

  private final class Mean {
    private var sum              = 0.0
    private var count            = 0
    def add(value: Double): Unit = { sum += value; count += 1 }
    def value: Long              = if (count == 0) 0L else math.round(sum / count)
  }

  /** The part of a record that the next run is predicted from, None where it isn't one. */
  def read(json: String): Option[RunRecord] = {
    val root = Mapper.readTree(json)
    if (root == null || root.path("version").asInt() != Version) None
    else {
      val marks = Map.newBuilder[String, Long]
      val names = root.path("marks_ms").fieldNames()
      while (names.hasNext) { val name = names.next(); marks += name -> root.path("marks_ms").path(name).asLong() }
      Some(RunRecord(root.path("step_ms").asLong(), ints(root.path("needed_cores")), marks.result()))
        .filter(run => run.stepMs > 0 && run.marks.nonEmpty && run.cores.nonEmpty)
    }
  }

  private def ints(array: JsonNode): IndexedSeq[Int] = (0 until array.size()).map(array.get(_).asInt())
}

/** The folder of run records, and the file in it that switches the autoscaler off while it runs. */
private[autoscaler] final class RunHistory(folder: String, hadoop: Configuration) {
  import RunHistory._

  private val root                   = new Path(folder)
  private val runs                   = new Path(root, "runs")
  private lazy val files: FileSystem = root.getFileSystem(hadoop)

  /** The latest records, the newest first. A record that can't be read is left out. */
  def latest(): Seq[RunRecord] =
    if (!files.exists(runs)) Nil
    else
      files
        .listStatus(runs)
        .filter(_.getPath.getName.endsWith(".json"))
        .sortBy(_.getPath.getName)
        .takeRight(Records)
        .reverse
        .toSeq
        .flatMap(status => Try(RunLog.read(text(status.getPath, status.getLen))).getOrElse(None))

  def write(startedMs: Long, application: String, json: String): Unit = {
    val out = files.create(new Path(runs, f"$startedMs%013d-$application.json"), true)
    try out.write(json.getBytes(UTF_8))
    finally out.close()
  }

  def stopRequested(): Boolean = files.exists(new Path(root, StopFile))

  private def text(path: Path, length: Long): String = {
    val bytes = new Array[Byte](length.toInt)
    val in    = files.open(path)
    try in.readFully(0L, bytes)
    finally in.close()
    new String(bytes, UTF_8)
  }
}

private[autoscaler] object RunHistory {
  val StopFile        = "STOP"
  private val Records = 8
}
