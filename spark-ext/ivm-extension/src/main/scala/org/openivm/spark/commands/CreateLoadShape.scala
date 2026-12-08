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
import org.openivm.spark.common.DeltaTableVersion

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable
import scala.util.control.NonFatal

/** Shuffle layout of a CREATE's initial load, and the Spark-side shape it ran with.
  *
  * The initial load is the one full computation of a view. With adaptive
  * coalescing on, it starts from at least one shuffle partition per task slot
  * and coalesces to no fewer than that, so a CPU-bound join uses every slot and
  * its wall time does not rest on a few long tasks sharing cores with each other.
  * Coalescing still merges partitions under the minimum partition size, so
  * small views keep a compact layout. Without adaptive coalescing nothing would
  * merge small partitions, so the configured partitioning is kept. Refreshes
  * keep the session's configuration.
  */
private[commands] object CreateLoadShape {

  val InitialPartitionNumKey: String = SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key
  val MinPartitionNumKey: String     = SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key

  private val OwnerProperty    = "openivm.create.load"
  private val DrainTimeoutMs   = 2000L
  private val MaxLoggedCommits = 8L

  /** Session settings the initial load runs under, and what they resolve to. */
  final case class Parallelism(overrides: Map[String, String], detail: String)

  def parallelism(spark: SparkSession): Parallelism = {
    val conf               = spark.sessionState.conf
    val adaptiveCoalescing = conf.adaptiveExecutionEnabled && conf.coalesceShufflePartitionsEnabled
    val slots              = OpenIvmSchedulerCapacity.concurrentTasks(spark.sparkContext)
    val explicitMin        = conf.getConf(SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM)
    val parallelismFirst   = conf.getConf(SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST)
    val defaultParallelism = spark.sparkContext.defaultParallelism
    val initial            = conf.numShufflePartitions
    val applied = slots.fold(Map.empty[String, String])(
      overrides(adaptiveCoalescing, initial, explicitMin, parallelismFirst, defaultParallelism, _)
    )
    val minimum =
      applied.get(MinPartitionNumKey).map(_.toInt).orElse(explicitMin).getOrElse {
        if (parallelismFirst) defaultParallelism else 1
      }
    val detail =
      s"slots=${slots.getOrElse(0)};adaptive_coalesce=$adaptiveCoalescing;" +
        s"initial_partitions=${applied.get(InitialPartitionNumKey).fold(initial)(_.toInt)};" +
        s"min_partitions=$minimum;layout_raised=${applied.nonEmpty}"
    Parallelism(applied, detail)
  }

  /** Overrides that give the initial load one partition per task slot.
    *
    * @param adaptiveCoalescing whether AQE and partition coalescing are both on
    * @param initialPartitions partitions a shuffle starts with before coalescing
    * @param explicitMinPartitions `minPartitionNum`, when the session sets it
    * @param parallelismFirst whether coalescing keeps `defaultParallelism` partitions
    * @param defaultParallelism the context's default parallelism
    * @param slots tasks the scheduler can run at once
    */
  private[commands] def overrides(
      adaptiveCoalescing: Boolean,
      initialPartitions: Int,
      explicitMinPartitions: Option[Int],
      parallelismFirst: Boolean,
      defaultParallelism: Int,
      slots: Int
  ): Map[String, String] =
    if (!adaptiveCoalescing || slots <= 0) Map.empty
    else {
      val initial =
        if (initialPartitions < slots) Map(InitialPartitionNumKey -> slots.toString) else Map.empty[String, String]
      // Without parallelism-first coalescing the session sized partitions by
      // bytes on purpose; only an explicit floor is raised.
      val floor = explicitMinPartitions.orElse(if (parallelismFirst) Some(defaultParallelism) else None)
      val minimum =
        floor.filter(_ < slots).fold(Map.empty[String, String])(_ => Map(MinPartitionNumKey -> slots.toString))
      initial ++ minimum
    }

  /** Run `body` with `overrides` set on the session, restoring prior values after. */
  def withOverrides[A](spark: SparkSession, overrides: Map[String, String])(body: => A): A =
    if (overrides.isEmpty) body
    else {
      val previous = overrides.keys.map(key => key -> spark.conf.getOption(key)).toList
      overrides.foreach { case (key, value) => spark.conf.set(key, value) }
      try body
      finally
        previous.foreach {
          case (key, Some(value)) => spark.conf.set(key, value)
          case (key, None)        => spark.conf.unset(key)
        }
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
            var bytes   = 0L
            var records = Option(0L)
            log.getChanges(0L, failOnDataLoss = false).filter(_._1 <= latest).foreach { case (_, actions) =>
              actions.foreach {
                case add: AddFile if add.dataChange =>
                  files += 1L; bytes += add.size
                  records = for { total <- records; n <- add.numLogicalRecords } yield total + n
                case remove: RemoveFile if remove.dataChange =>
                  files -= 1L; bytes -= remove.size.getOrElse(0L)
                  records = for { total <- records; n <- remove.numLogicalRecords } yield total - n
                case _ => ()
              }
            }
            Some(
              s"output_files=$files;output_bytes=$bytes;output_commits=${latest + 1L}" +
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
      context.addSparkListener(this)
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
        if (name.startsWith("Window")) windows += 1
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
