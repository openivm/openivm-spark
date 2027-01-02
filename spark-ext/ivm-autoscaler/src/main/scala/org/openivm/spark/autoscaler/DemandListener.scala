package org.openivm.spark.autoscaler

import org.apache.spark.scheduler._
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart

import scala.collection.mutable

/** What the application needs right now.
  *
  * @param cores       task slots the driver could keep busy with the stages that are running
  * @param coreSeconds work left in those stages
  * @param running     tasks running
  * @param executors   executors registered
  */
private[autoscaler] final case class Demand(cores: Double, coreSeconds: Double, running: Int, executors: Int)

/** Follows the application's stages, tasks and executors through Spark's own events.
  *
  * @param onStep called once for each step of the pipeline, with its name, when its first statement starts
  */
private[autoscaler] final class DemandListener(onStep: (String, Long) => Unit, onEnd: () => Unit)
    extends SparkListener {
  import DemandListener._

  private val stages    = mutable.TreeMap.empty[(Int, Int), Work]
  private val executors = mutable.HashMap.empty[String, Int]
  private val lastUse   = mutable.HashMap.empty[Int, Long]
  private val steps     = mutable.HashSet.empty[String]
  private var running   = 0
  private var submitted = false
  private var ranMs     = 0L

  /** Executors that registered before this listener did. */
  def seed(ids: Seq[String], cores: Int): Unit = synchronized(ids.foreach(id => executors.getOrElseUpdate(id, cores)))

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
    Demand(cores, work, running, executors.size)
  }

  def anyStage: Boolean = synchronized(submitted)

  /** The cores of a registered executor, 0 before there is one. */
  def coresPerExecutor: Int = synchronized(executors.values.headOption.getOrElse(0))

  /** Run time of all finished tasks. */
  def taskMs: Long = synchronized(ranMs)

  /** How long no stage has read this cached RDD. It counts from the first time this is asked where none ever did. */
  def unusedMs(rdd: Int, nowMs: Long): Long = synchronized {
    if (stages.values.exists(_.cached.contains(rdd))) 0L else nowMs - lastUse.getOrElseUpdate(rdd, nowMs)
  }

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
    stages.get((event.stageId, event.stageAttemptId)).foreach { stage =>
      stage.running += 1
      stage.launchedMs += event.taskInfo.launchTime
    }
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = synchronized {
    running = (running - 1).max(0)
    val took = Option(event.taskMetrics).map(m => m.executorRunTime + m.executorDeserializeTime).getOrElse(0L)
    ranMs += took
    stages.get((event.stageId, event.stageAttemptId)).foreach { stage =>
      stage.running = (stage.running - 1).max(0)
      stage.launchedMs -= event.taskInfo.launchTime
      if (event.taskInfo.successful) {
        stage.finished += 1
        stage.finishedMs += took
      }
    }
  }

  override def onExecutorAdded(event: SparkListenerExecutorAdded): Unit =
    synchronized(executors(event.executorId) = event.executorInfo.totalCores)

  override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit =
    synchronized(executors.remove(event.executorId))

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case start: SparkListenerSQLExecutionStart =>
      stepOf(start).filter(name => synchronized(steps.add(name))).foreach(onStep(_, start.time))
    case _ => ()
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = onEnd()
}

private[autoscaler] object DemandListener {

  /** How long a task takes before one of its stage has finished. */
  private val UnknownTaskMs = 1000.0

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

  private val DbtNode     = """\b(?:model|seed|snapshot|test|operation)\.[\w.\-]+""".r
  private val ViewCommand = """(?:Create|Refresh)MaterializedView\w*Command""".r
  private val Identifier  = """(?:`[^`]+`\.){0,2}`[^`]+`""".r

  /** The step of the pipeline a statement belongs to: the dbt node that labels its jobs, or the view it maintains. */
  private[autoscaler] def stepOf(start: SparkListenerSQLExecutionStart): Option[String] =
    Option(start.description).flatMap(DbtNode.findFirstIn(_)).orElse {
      if (ViewCommand.findFirstIn(start.sparkPlanInfo.nodeName).isEmpty) None
      else Identifier.findFirstIn(start.physicalPlanDescription)
    }
}
