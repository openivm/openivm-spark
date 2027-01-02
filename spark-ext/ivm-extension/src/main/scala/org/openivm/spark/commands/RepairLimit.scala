package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  Count,
  First,
  Last,
  Max,
  MaxBy,
  Min,
  MinBy
}
import org.apache.spark.sql.catalyst.expressions.RuntimeReplaceableAggregate
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata, SqlSettingsDigestInput}

import scala.util.control.ControlThrowable

/** How long a repair may look for the keys it changes: as long as computing the view takes. After that, computing the
  * view and writing the rows that differ costs less than going on.
  */
private[commands] final class RepairLimit(val limitMs: Long) {
  private val start     = System.nanoTime()
  def elapsedMs: Long   = (System.nanoTime() - start) / 1000000L
  def exceeded: Boolean = elapsedMs >= limitMs
}

/** A repair refused, before anything was written, a refresh that may compute the view: the statement runs again and
  * finds the refusal [[RepairLimit.refuse]] recorded.
  */
private[commands] final class ComputeInstead(val reason: String) extends ControlThrowable

private[commands] object RepairLimit {

  /** The cluster CREATE measured [[RecomputeDiff.LoadMsProperty]] on. */
  val ClusterProperty = "_ivm_create_load_cluster"

  object Exceeded extends ControlThrowable

  /** The cores this application may use, as configured: executors come and go while it runs. */
  def cluster(spark: SparkSession): String = {
    val conf = spark.sparkContext.getConf
    val executors =
      if (conf.getBoolean("spark.dynamicAllocation.enabled", false)) "spark.dynamicAllocation.maxExecutors"
      else "spark.executor.instances"
    (spark.sparkContext.master +: Seq(executors, "spark.executor.cores").map(conf.get(_, ""))).mkString("|")
  }

  /** None where neither CREATE nor a refresh recorded on this cluster what computing the view takes, and where that is
    * less than the minimum: most of such a refresh is driver work, which a computation does not shorten. The repair
    * then runs to its end.
    */
  def of(spark: SparkSession, meta: MvMetadata): Option[RepairLimit] =
    new Costs(spark, meta).limitMs.map(new RepairLimit(_))

  private lazy val timer = {
    val pool = new java.util.concurrent.ScheduledThreadPoolExecutor(
      1,
      (task: Runnable) => {
        val thread = new Thread(task, "openivm-repair-limit")
        thread.setDaemon(true)
        thread
      }
    )
    pool.setRemoveOnCancelPolicy(true)
    pool
  }

  /** Runs `search`, which writes nothing, for at most `limitMs`: then its Spark jobs are cancelled and it returns None,
    * also where it ended in the meantime, since it may have read a cancelled job as a missing proof.
    */
  def bounded[A](spark: SparkSession, limitMs: Option[Long])(search: => A): Option[A] = limitMs match {
    case None => Some(search)
    case Some(limit) =>
      val context  = spark.sparkContext
      val tag      = s"openivm-repair-${java.util.UUID.randomUUID()}"
      val exceeded = new java.util.concurrent.atomic.AtomicBoolean(false)
      context.addJobTag(tag)
      val cancel: Runnable = () => {
        exceeded.set(true)
        context.cancelJobsWithTag(tag)
      }
      // Repeated, because the search can submit more jobs after the first ones were cancelled.
      val task = timer.scheduleWithFixedDelay(cancel, limit, 500L, java.util.concurrent.TimeUnit.MILLISECONDS)
      try {
        val found = search
        if (exceeded.get) None else Some(found)
      } catch {
        case Exceeded                                       => None
        case scala.util.control.NonFatal(_) if exceeded.get => None
      } finally {
        task.cancel(false)
        context.removeJobTag(tag)
      }
  }

  /** How long CREATE's load took, if it ran on a cluster of this size. */
  def loadMs(spark: SparkSession, meta: MvMetadata): Option[Long] =
    RecomputeDiff
      .recorded(meta.properties, RecomputeDiff.LoadMsProperty)
      .flatMap(load => scala.util.Try(load.toLong).toOption)
      .filter(_ => meta.properties.get(ClusterProperty).contains(cluster(spark)))

  /** How long the last refresh that repaired the view's keys took to write it, and the last that computed it whole, as
    * `<milliseconds>;<cluster>`.
    */
  val RepairMsProperty  = "_ivm_last_repair_ms"
  val ComputeMsProperty = "_ivm_last_compute_ms"

  def recorded(ms: Long, cluster: String): String = s"$ms;$cluster"

  /** Why the view's keys cannot be repaired, as `<identity>;<reason>`. Refreshes compute the view without trying the
    * repair again until its definition, the engine or an SQL setting changes.
    */
  val RefusedProperty = "_ivm_repair_refused"

  private def identity(spark: SparkSession, meta: MvMetadata): String =
    MaintenanceBuild.sha256(
      MaintenanceBuild.fingerprint(spark).getOrElse("") +: meta.querySql +:
        SqlSettingsDigestInput.semantic(spark).toSeq.sorted.flatMap { case (key, value) => Seq(key, value) }
    )

  def refusal(spark: SparkSession, meta: MvMetadata, reason: String): (String, String) =
    RefusedProperty -> s"${identity(spark, meta)};$reason"

  def refuse(spark: SparkSession, meta: MvMetadata, reason: String): Unit =
    MvCatalog.lookup(spark, meta.name).foreach { stored =>
      MvCatalog.updateProperties(spark, stored.name, stored.properties + refusal(spark, meta, reason))
    }

  /** Test-only session setting: why the repair of a view that reads the clock refuses. */
  private[commands] val TestRefusalKey = "spark.openivm.test.clockedRepairRefusal"

  /** What writing the view since `started` cost, for the choice the next refresh makes. Each computation takes a
    * twentieth off the recorded repair, so that a later refresh tries the repair again: what it costs depends on what
    * changed.
    */
  def measured(
      spark: SparkSession,
      meta: MvMetadata,
      whole: Boolean,
      started: Long,
      profile: RefreshProfile
  ): Map[String, String] = {
    val costs = new Costs(spark, meta)
    if (!costs.enabled) Map.empty
    else {
      val ms   = (System.nanoTime() - started) / 1000000L
      val took = recorded(ms, cluster(spark))
      if (!whole) costs.trial.foreach { compute =>
        profile.appendStep("window_repair_limit", s"decision=trial;repair_ms=$ms;compute_ms=$compute", 0L)
      }
      if (!whole) Map(RepairMsProperty -> took)
      else
        Map(ComputeMsProperty -> took) ++
          costs.repair.map(ms => RepairMsProperty -> recorded(ms - ms / 20, cluster(spark)))
    }
  }

  // A whole cluster reads its inputs and computes a view from them faster than this, in bytes per millisecond.
  private val SlowestCompute = 32L * 1024

  /** What refreshing `meta`'s view by repairing its keys and by computing it whole is expected to cost. */
  final class Costs(spark: SparkSession, meta: MvMetadata) {
    private val minMs    = FeatureGate.repairLimitMinMs(spark)
    private val current  = cluster(spark)
    val enabled: Boolean = minMs < Long.MaxValue
    private def last(key: String): Option[Long] =
      meta.properties.get(key).map(_.split(";", 2)).collect { case Array(ms, `current`) => ms }.flatMap(number)
    private def number(text: String): Option[Long] = scala.util.Try(text.toLong).toOption
    val repair: Option[Long]                       = last(RepairMsProperty)
    private val load     = RecomputeDiff.recorded(meta.properties, RecomputeDiff.LoadMsProperty).flatMap(number)
    private val computed = last(ComputeMsProperty)
    private val compute  = computed.orElse(loadMs(spark, meta))

    /** Why this build cannot repair the view. */
    lazy val refused: Option[String] = meta.properties
      .get(RefusedProperty)
      .map(_.split(";", 2))
      .collect { case Array(by, reason) if by == identity(spark, meta) => reason }

    /** Whether a refresh may compute the view where its repair refuses: as an earlier one did, or as the first may. The
      * caller checks what else a computation needs, such as rows no tie decides and a view within
      * [[MaxComparedBytes]]. A larger one still refuses.
      */
    def computable: Boolean =
      enabled && refused.isEmpty && (meta.properties.contains(ComputeMsProperty) || load.exists(_ >= minMs))

    /** What computing the view took where no refresh has repaired it since, so that a repair is the first to be measured. */
    def trial: Option[Long] = computed.filter(_ >= minMs && repair.isEmpty)

    def limitMs: Option[Long] = compute.filter(_ => enabled).filter(_ >= minMs)

    /** What writing the view took when it was last refreshed, the cheaper way where both were measured. */
    def refreshMs: Option[Long] = (repair ++ computed).reduceOption(_ min _).filter(_ >= minMs)

    /** What is recorded once the view was rebuilt in `ms` instead. Each time takes a twentieth off what a refresh took,
      * so that a later one tries it again.
      */
    def rebuilt(ms: Long): Map[String, String] =
      Map(RecomputeDiff.LoadMsProperty -> ms.toString, ClusterProperty -> current) ++
        Seq(RepairMsProperty -> repair, ComputeMsProperty -> computed).collect { case (key, Some(took)) =>
          key -> recorded(took - took / 20, current)
        }

    // A view created by an older engine or on another cluster. A wrong estimate costs one refresh time, which then
    // records what computing the view takes.
    private def estimate: Option[Long] = load.orElse {
      val sizes = meta.sourceTables.distinct.map(DeltaTableVersion.deltaLogOption(spark, _).map(_.update().sizeInBytes))
      if (sizes.isEmpty || sizes.exists(_.isEmpty)) None else Some(sizes.flatten.sum / SlowestCompute)
    }
    private lazy val expected = compute.orElse(estimate)

    /** Whether to compute the view: its last repair took clearly longer than computing it or, in the first refresh that
      * could measure either, computing it takes at most `unknownMs`. The next refresh tries the repair, whose search
      * for keys ends after [[limitMs]], and from then on the cheaper of the two runs.
      */
    def computeFirst(unknownMs: Long): Boolean = enabled && (refused.nonEmpty || (repair match {
      case Some(ms) => ms >= minMs && expected.exists(c => ms > c + c / 4)
      case None     => computed.isEmpty && compute.exists(c => c >= minMs && c <= unknownMs)
    }))

    /** Whether computing the view costs no more than proving its stored rows, which computes it as well. */
    def replacesProof: Boolean = compute.exists(_ >= minMs)

    def detail: String = {
      def text(ms: Option[Long]) = ms.fold("none")(_.toString)
      // The estimate reads every input's log, so it is only made where the decision needs it.
      val shown = if (repair.exists(_ >= minMs)) expected else compute.orElse(load)
      s"load_ms=${text(load)};compute_ms=${text(shown)};repair_ms=${text(repair)}" +
        refused.fold("")(reason => s";repair_refused=$reason")
    }
  }

  // Computing and comparing takes up to twice the load of a large view. Measured at full production size, the repairs
  // of views that load within five minutes took more than four times their load.
  private val ScopedUnknownMs = 300000L

  // Comparing more stored rows than this can take longer than a repair, and spill more than the executors hold.
  val MaxComparedBytes: Long = 64L * 1024 * 1024 * 1024

  private val StoresView = """(?i)\bCREATE\s+TABLE\s+[^\s;]*openivm_current_""".r.unanchored

  /** Whether the compiled `program` stores the whole new view to find its changes, as for a DISTINCT below a join. */
  def computesView(program: String): Boolean = StoresView.findFirstIn(program).nonEmpty

  /** The expected costs of a view to compute whole instead of looking for the keys to repair. A `compiled` program
    * often only appends its changes, so a computation follows only one that took longer.
    */
  def computeFirst(
      spark: SparkSession,
      meta: MvMetadata,
      compiled: Boolean,
      storedBytes: => Option[Long]
  ): Option[String] =
    Some(new Costs(spark, meta))
      .filter(_.computeFirst(if (compiled) 0L else ScopedUnknownMs))
      .filter(_ => storedBytes.exists(_ <= MaxComparedBytes))
      .map(_.detail)

  private def floating(t: DataType): Boolean = t == DoubleType || t == FloatType

  private def addsFloats(f: AggregateFunction): Boolean = f match {
    case _: Min | _: Max | _: Count | _: First | _: Last | _: MaxBy | _: MinBy => false
    case r: RuntimeReplaceableAggregate =>
      r.replacement match {
        case inner: AggregateFunction => addsFloats(inner)
        case _                        => true
      }
    // An average of integers adds them up as DOUBLE.
    case _ => f.aggBufferAttributes.exists(a => floating(a.dataType))
  }

  /** Whether `query` adds floating-point values and returns any: added in another order, every sum could change a
    * little, and each such row would be written.
    */
  def returnsFloatSums(query: LogicalPlan): Boolean =
    query.output.exists(a => floating(a.dataType)) &&
      query
        .collectWithSubqueries { case node => node }
        .exists(_.expressions.exists(_.exists {
          case a: AggregateExpression => addsFloats(a.aggregateFunction)
          case _                      => false
        }))

  /** Recorded once a computation returned a sum that could be the stored one, added in another order. */
  val RoundingProperty = "_ivm_sums_round"

  /** Whether computing `query` again returns every row that did not change, except for the rounding of its sums. CREATE
    * found that no order-dependent function of the view meets a tie.
    */
  def determined(meta: MvMetadata, query: LogicalPlan): Boolean =
    meta.properties.get(TieOrder.DependentKey).contains("false") && CdfNetChangeGrouping.valueDetermined(query)

  /** Whether computing `query` again returns every row that did not change bit for bit, so that it writes no others. */
  def repeatable(meta: MvMetadata, query: LogicalPlan): Boolean = determined(meta, query) && !returnsFloatSums(query)
}
