package org.openivm.spark.commands

import org.apache.spark.SparkContext
import org.apache.spark.openivm.OpenIvmSchedulerCapacity
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerEvent,
  SparkListenerJobStart,
  SparkListenerStageCompleted,
  SparkListenerTaskEnd
}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{
  SparkListenerDriverAccumUpdates,
  SparkListenerSQLAdaptiveExecutionUpdate,
  SparkListenerSQLExecutionStart
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.OpenIvmListenerQueue
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.executor.DistributedRowNumberExec
import org.openivm.spark.common.DeltaCommits._

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable
import scala.util.control.NonFatal

/** The Spark-side shape a CREATE's initial load ran with, for its profile row.
  *
  * The load runs under the session's own shuffle settings; this only reports
  * the task slots, the partition counts those settings resolve to, and what
  * the load's jobs did.
  */
private[commands] object CreateLoadShape {

  private val OwnerProperty    = "openivm.create.load"
  private val DrainTimeoutMs   = 2000L
  private val MaxLoggedCommits = 8L

  /** Task slots and the shuffle partition counts the session resolves to. */
  def parallelismDetail(spark: SparkSession): String = {
    val conf               = spark.sessionState.conf
    val adaptiveCoalescing = conf.adaptiveExecutionEnabled && conf.coalesceShufflePartitionsEnabled
    val slots              = OpenIvmSchedulerCapacity.concurrentTasks(spark.sparkContext)
    val minimum = conf.getConf(SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM).getOrElse {
      if (conf.getConf(SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST)) spark.sparkContext.defaultParallelism else 1
    }
    s"slots=${slots.getOrElse(0)};adaptive_coalesce=$adaptiveCoalescing;" +
      s"initial_partitions=${conf.numShufflePartitions};min_partitions=$minimum"
  }

  /** Files and bytes live in a freshly written Delta table, from its commit log.
    * Empty when the table has more than a handful of commits to read.
    */
  def outputLayout(spark: SparkSession, location: String): String =
    try
      DeltaTableVersion
        .deltaLogOption(spark, location)
        .flatMap { log =>
          val latest = log.update().version
          if (latest < 0L || latest >= MaxLoggedCommits) None
          else {
            var files   = 0L
            var bytes   = Option(0L)
            var records = Option(0L)
            log.commits(0L, failOnDataLoss = false).filter(_._1 <= latest).foreach { case (_, actions) =>
              actions.foreach {
                // OPTIMIZE replaces files with dataChange=false. It changes
                // the physical layout but preserves the logical row count.
                case add: AddFile =>
                  files += 1L
                  bytes = bytes.map(_ + add.size)
                  if (add.dataChange) records = for { total <- records; n <- add.numLogicalRecords } yield total + n
                case remove: RemoveFile =>
                  files -= 1L
                  bytes = for { total <- bytes; size <- remove.size } yield total - size
                  if (remove.dataChange)
                    records = for { total <- records; n <- remove.numLogicalRecords } yield total - n
                case _ => ()
              }
            }
            Some(
              s"output_files=$files;output_commits=${latest + 1L}" +
                bytes.fold("")(n => s";output_bytes=$n") +
                records.fold("")(n => s";output_rows=$n")
            )
          }
        }
        .getOrElse("")
    catch { case NonFatal(_) => "" }

  /** Start collecting the Spark jobs this thread submits, or None when disabled. */
  def observe(spark: SparkSession, enabled: Boolean): Option[Observer] =
    if (!enabled) None
    else
      try {
        val observer = new Observer(spark.sparkContext)
        observer.start()
        Some(observer)
      } catch { case NonFatal(_) => None }

  private final class Drained(val observer: Observer) extends SparkListenerEvent {
    override def logEvent: Boolean = false
  }

  private final class StageTotals {
    var tasks        = 0L
    var wallMs       = 0L
    var runMs        = 0L
    var cpuNs        = 0L
    var gcMs         = 0L
    var spillMemory  = 0L
    var spillDisk    = 0L
    var shuffleRead  = 0L
    var shuffleWrite = 0L
    var peakMemory   = 0L
    var finishedTask = 0L
    var taskSumMs    = 0L
    var taskMaxMs    = 0L
  }

  /** Listener scoped to the jobs one CREATE load submits.
    *
    * Jobs are claimed by a local property on the loading thread, which Spark
    * copies to the AQE stage and broadcast jobs the statement starts.
    */
  final class Observer private[CreateLoadShape] (context: SparkContext) extends SparkListener {
    private val token    = UUID.randomUUID().toString
    private val lock     = new AnyRef
    private val drained  = new CountDownLatch(1)
    private var previous = Option.empty[String]

    private var jobs       = 0L
    private val executions = mutable.LinkedHashSet.empty[Long]
    private val stageOwner = mutable.HashSet.empty[Int]
    private val stages     = mutable.LinkedHashMap.empty[Int, StageTotals]
    private val plans      = mutable.HashMap.empty[Long, SparkPlanInfo]
    private val accums     = mutable.HashMap.empty[Long, Long]

    private[CreateLoadShape] def start(): Unit = {
      previous = Option(context.getLocalProperty(OwnerProperty))
      OpenIvmListenerQueue.add(context, this)
      context.setLocalProperty(OwnerProperty, token)
    }

    /** Stop observing and describe what ran. Call once, on the thread that started it. */
    def finish(): String =
      try {
        context.setLocalProperty(OwnerProperty, previous.orNull)
        OpenIvmSchedulerCapacity.post(context, new Drained(this))
        val complete =
          try drained.await(DrainTimeoutMs, TimeUnit.MILLISECONDS)
          catch {
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
              false
          }
        context.removeSparkListener(this)
        lock.synchronized(describe(complete))
      } catch { case NonFatal(_) => "" }

    override def onJobStart(event: SparkListenerJobStart): Unit = {
      val properties = event.properties
      if (properties != null && token == properties.getProperty(OwnerProperty)) lock.synchronized {
        jobs += 1L
        event.stageIds.foreach(stageOwner += _)
        Option(properties.getProperty("spark.sql.execution.id")).foreach { id =>
          try executions += id.toLong
          catch { case _: NumberFormatException => () }
        }
      }
    }

    override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
      if (event.taskInfo != null) lock.synchronized {
        if (stageOwner.contains(event.stageId)) {
          val totals   = stages.getOrElseUpdate(event.stageId, new StageTotals)
          val duration = event.taskInfo.duration
          totals.finishedTask += 1L
          totals.taskSumMs += duration
          totals.taskMaxMs = math.max(totals.taskMaxMs, duration)
        }
      }

    override def onStageCompleted(event: SparkListenerStageCompleted): Unit = lock.synchronized {
      val info = event.stageInfo
      if (stageOwner.contains(info.stageId)) {
        val totals = stages.getOrElseUpdate(info.stageId, new StageTotals)
        totals.tasks = info.numTasks.toLong
        totals.wallMs = (for { start <- info.submissionTime; end <- info.completionTime } yield end - start)
          .getOrElse(0L)
        Option(info.taskMetrics).foreach { metrics =>
          totals.runMs = metrics.executorRunTime
          totals.cpuNs = metrics.executorCpuTime
          totals.gcMs = metrics.jvmGCTime
          totals.spillMemory = metrics.memoryBytesSpilled
          totals.spillDisk = metrics.diskBytesSpilled
          totals.shuffleRead = metrics.shuffleReadMetrics.totalBytesRead
          totals.shuffleWrite = metrics.shuffleWriteMetrics.bytesWritten
          totals.peakMemory = metrics.peakExecutionMemory
        }
        info.accumulables.foreach { case (id, accumulable) =>
          accumulable.value.foreach {
            case value: Long             => accums.update(id, value)
            case value: java.lang.Number => accums.update(id, value.longValue)
            case _                       => ()
          }
        }
      }
    }

    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case done: Drained if done.observer eq this => drained.countDown()
      case start: SparkListenerSQLExecutionStart =>
        lock.synchronized(plans.update(start.executionId, start.sparkPlanInfo))
      case update: SparkListenerSQLAdaptiveExecutionUpdate =>
        lock.synchronized(plans.update(update.executionId, update.sparkPlanInfo))
      case updates: SparkListenerDriverAccumUpdates =>
        lock.synchronized(updates.accumUpdates.foreach { case (id, value) => accums.update(id, value) })
      case _ => ()
    }

    private def describe(complete: Boolean): String = {
      val all                                                       = stages.values.toVector
      def sum(f: StageTotals => Long): Long                         = all.iterator.map(f).sum
      val joins                                                     = mutable.TreeMap.empty[String, Int]
      var windows                                                   = 0
      var coalesced, skewed, skewedPartitions, skewSplits, joinRows = 0L
      def metric(node: SparkPlanInfo, name: String): Long =
        node.metrics.iterator.filter(_.name == name).flatMap(m => accums.get(m.accumulatorId)).sum
      def walk(node: SparkPlanInfo): Unit = {
        val name = node.nodeName
        if (name.endsWith("Join") || name == "CartesianProduct") {
          joins.update(name, joins.getOrElse(name, 0) + 1)
          joinRows = math.max(joinRows, metric(node, "number of output rows"))
        }
        if (name.startsWith("Window") || name == DistributedRowNumberExec.NodeName) windows += 1
        if (name == "AQEShuffleRead") {
          if (node.simpleString.contains("coalesced")) coalesced += 1L
          if (node.simpleString.contains("skewed")) skewed += 1L
          skewedPartitions += metric(node, "number of skewed partitions")
          skewSplits += metric(node, "number of skewed partition splits")
        }
        node.children.foreach(walk)
      }
      executions.foreach(id => plans.get(id).foreach(walk))
      val heaviest = stages.toVector.sortBy { case (_, totals) => -totals.runMs }.headOption
      val heaviestDetail = heaviest.fold("") { case (id, totals) =>
        val mean = if (totals.finishedTask > 0L) totals.taskSumMs / totals.finishedTask else 0L
        s";heaviest_stage=$id;heaviest_tasks=${totals.tasks};heaviest_wall_ms=${totals.wallMs};" +
          s"heaviest_task_max_ms=${totals.taskMaxMs};heaviest_task_mean_ms=$mean;" +
          s"heaviest_cpu_ms=${totals.cpuNs / 1000000L}"
      }
      val joinDetail = if (joins.isEmpty) "none" else joins.map { case (name, n) => s"$name:$n" }.mkString(",")
      s"jobs=$jobs;stages=${all.size};tasks=${sum(_.tasks)};run_ms=${sum(_.runMs)};" +
        s"cpu_ms=${sum(_.cpuNs) / 1000000L};gc_ms=${sum(_.gcMs)};" +
        s"spill_memory_bytes=${sum(_.spillMemory)};spill_disk_bytes=${sum(_.spillDisk)};" +
        s"shuffle_read_bytes=${sum(_.shuffleRead)};shuffle_write_bytes=${sum(_.shuffleWrite)};" +
        s"peak_execution_memory=${if (all.isEmpty) 0L else all.iterator.map(_.peakMemory).max};" +
        s"joins=$joinDetail;max_join_output_rows=$joinRows;windows=$windows;coalesced_reads=$coalesced;skewed_reads=$skewed;" +
        s"skewed_partitions=$skewedPartitions;skew_splits=$skewSplits" + heaviestDetail +
        s";listener_drained=$complete"
    }
  }
}
