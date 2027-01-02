package org.openivm.spark.autoscaler

import org.apache.spark.Resubmitted
import org.apache.spark.scheduler._
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.apache.spark.storage.RDDBlockId

import scala.collection.mutable

/** What the application needs right now.
  *
  * @param cores       task slots the driver could keep busy with the stages that are running
  * @param coreSeconds work left in those stages
  * @param running     tasks running
  * @param executors   executors registered
  * @param idle        executors that run no task
  * @param idleCached  idle executors that hold cached blocks, which keep Spark from retiring them
  */
private[autoscaler] final case class Demand(
    cores: Double,
    coreSeconds: Double,
    running: Int,
    executors: Int,
    idle: Int = 0,
    idleCached: Int = 0
)

/** Follows the application's stages, tasks and executors through Spark's own events.
  *
  * @param onStep called once for each step of the pipeline, when its first statement starts, with its name, the time and
  *               the jobs started before it
  */
private[autoscaler] final class DemandListener(onStep: (String, Long, Int) => Unit, onEnd: () => Unit)
    extends SparkListener {
  import DemandListener._

  private val stages    = mutable.TreeMap.empty[(Int, Int), Work]
  private val executors = mutable.HashMap.empty[String, Held]
  private val lastUse   = mutable.HashMap.empty[Int, Long]
  private val steps     = mutable.HashSet.empty[String]
  private var running   = 0
  private var submitted = false
  private var jobs      = 0
  private var ranMs     = 0L

  /** Executors that registered before this listener did. */
  def seed(ids: Seq[String], cores: Int): Unit =
    synchronized(ids.foreach(id => executors.getOrElseUpdate(id, new Held(cores))))

  def demand(nowMs: Long, tasksPerSecond: Double): Demand = synchronized {
    var starts = tasksPerSecond
    var cores  = 0.0
    var work   = 0.0
    stages.values.foreach { stage =>
      val each = stage.taskSeconds(nowMs)
      val open = (stage.tasks - stage.finished).max(0)
      val busy = math.min(open.toDouble, starts * each)
      cores += busy
      starts -= busy / each
      work += ((open - stage.running).max(0) + stage.running / 2.0) * each
    }
    val idle = executors.values.filter(_.running == 0)
    Demand(cores, work, running, executors.size, idle.size, idle.count(_.blocks.nonEmpty))
  }

  /** The cached RDDs on executors that run no task, with the number of those executors. */
  def holders: Map[Int, Int] = synchronized {
    executors.values.filter(_.running == 0).flatMap(_.blocks.keys).groupBy(identity).map { case (rdd, on) =>
      rdd -> on.size
    }
  }

  def anyStage: Boolean = synchronized(submitted)

  /** Spark jobs that have started. */
  def startedJobs: Int = synchronized(jobs)

  /** The cores of a registered executor, 0 before there is one. */
  def coresPerExecutor: Int = synchronized(executors.values.headOption.fold(0)(_.cores))

  /** Run time of all finished tasks. */
  def taskMs: Long = synchronized(ranMs)

  /** How long no stage has read this cached RDD. It counts from the first time this is asked where none ever did. */
  def unusedMs(rdd: Int, nowMs: Long): Long = synchronized {
    if (stages.values.exists(_.cached.contains(rdd))) 0L else nowMs - lastUse.getOrElseUpdate(rdd, nowMs)
  }

  override def onJobStart(event: SparkListenerJobStart): Unit = synchronized(jobs += 1)

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = synchronized {
    val info = event.stageInfo
    submitted = true
    stages((info.stageId, info.attemptNumber())) =
      new Work(info.numTasks, info.rddInfos.filter(_.storageLevel.isValid).map(_.id).toSet)
  }

  override def onStageCompleted(event: SparkListenerStageCompleted): Unit = synchronized {
    val info = event.stageInfo
    stages.remove((info.stageId, info.attemptNumber())).foreach { stage =>
      val now = info.completionTime.getOrElse(System.currentTimeMillis())
      stage.cached.foreach(lastUse(_) = now)
    }
  }

  override def onTaskStart(event: SparkListenerTaskStart): Unit = synchronized {
    running += 1
    executors.get(event.taskInfo.executorId).foreach(_.running += 1)
    stages.get((event.stageId, event.stageAttemptId)).foreach { stage =>
      stage.running += 1
      stage.launchedMs += event.taskInfo.launchTime
    }
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = synchronized {
    val stage = stages.get((event.stageId, event.stageAttemptId))
    val took  = Option(event.taskMetrics).map(m => m.executorRunTime + m.executorDeserializeTime).getOrElse(0L)
    if (event.reason == Resubmitted) stage.foreach { stage =>
      // A finished task whose output was lost with its executor runs again. It didn't end a second time.
      stage.finished = (stage.finished - 1).max(0)
      stage.finishedMs = (stage.finishedMs - took).max(0L)
    }
    else {
      running = (running - 1).max(0)
      ranMs += took
      executors.get(event.taskInfo.executorId).foreach(held => held.running = (held.running - 1).max(0))
      stage.foreach { stage =>
        stage.running = (stage.running - 1).max(0)
        stage.launchedMs -= event.taskInfo.launchTime
        if (event.taskInfo.successful) {
          stage.finished += 1
          stage.finishedMs += took
        }
      }
    }
  }

  override def onExecutorAdded(event: SparkListenerExecutorAdded): Unit =
    synchronized(executors(event.executorId) = new Held(event.executorInfo.totalCores))

  override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit =
    synchronized(executors.remove(event.executorId))

  override def onBlockUpdated(event: SparkListenerBlockUpdated): Unit = event.blockUpdatedInfo.blockId match {
    case RDDBlockId(rdd, partition) =>
      val info = event.blockUpdatedInfo
      synchronized(executors.get(info.blockManagerId.executorId).foreach { held =>
        val blocks = held.blocks.getOrElse(rdd, Set.empty)
        val left   = if (info.storageLevel.isValid) blocks + partition else blocks - partition
        if (left.isEmpty) held.blocks.remove(rdd) else held.blocks(rdd) = left
      })
    case _ => ()
  }

  override def onUnpersistRDD(event: SparkListenerUnpersistRDD): Unit =
    synchronized(executors.values.foreach(_.blocks.remove(event.rddId)))

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case start: SparkListenerSQLExecutionStart =>
      stepOf(start.sparkPlanInfo.nodeName, start.physicalPlanDescription, start.description)
        .filter(name => synchronized(steps.add(name)))
        .foreach(onStep(_, start.time, startedJobs))
    case _ => ()
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = onEnd()
}

private[autoscaler] object DemandListener {

  /** How long a task is assumed to take before one of its stage has finished: so long that the driver is no limit, and
    * Spark orders what it would order by itself.
    */
  private val UnknownTaskMs = 30000.0

  private final class Held(val cores: Int) {
    var running = 0
    val blocks  = mutable.HashMap.empty[Int, Set[Int]] // the cached partitions of each RDD
  }

  private final class Work(val tasks: Int, val cached: Set[Int]) {
    var running    = 0
    var finished   = 0
    var launchedMs = 0L // sum over the running tasks
    var finishedMs = 0L // sum over the finished tasks

    /** The mean task of this stage. A task that already runs longer than the finished ones took counts as long as it
      * runs: the long ones finish last.
      */
    def taskSeconds(nowMs: Long): Double = {
      val done  = if (finished > 0) finishedMs.toDouble / finished else UnknownTaskMs
      val since = if (running > 0) nowMs - launchedMs.toDouble / running else 0.0
      val mean  = if (running == 0) done else (finished * done + running * math.max(since, done)) / (finished + running)
      math.max(mean / 1000.0, 0.005)
    }
  }

  private val ViewCommand = """(Create|Refresh)MaterializedView\w*Command""".r
  private val ViewName    = """(?:`[^`]+`\.){0,2}`([^`]+)`""".r
  private val DbtNode     = """(?s)(?:Delta: )?(?:model|seed|snapshot|test)\.\w+\.([\w.\-]+)(?::.*)?""".r

  /** What the name of a step begins with that fills a view for the first time, which needs far more than a refresh. */
  val FirstLoad = "create "

  /** The step of the pipeline that a statement belongs to: the view it maintains, or the dbt node it's labelled with. */
  private[autoscaler] def stepOf(node: String, plan: => String, description: String): Option[String] =
    ViewCommand.findFirstMatchIn(node) match {
      case Some(command) =>
        val first = if (command.group(1) == "Create") FirstLoad else ""
        ViewName.findFirstMatchIn(plan).map(first + _.group(1))
      case None => Option(description).collect { case DbtNode(name) => name }
    }
}
