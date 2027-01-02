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
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvMetadata}

import scala.util.control.ControlThrowable

/** How long a repair may look for the keys it changes: as long as CREATE took to load the view. After that, computing
  * the view and writing the rows that differ costs less than going on.
  */
private[commands] final class RepairLimit(val limitMs: Long) {
  private val start     = System.nanoTime()
  def elapsedMs: Long   = (System.nanoTime() - start) / 1000000L
  def exceeded: Boolean = elapsedMs >= limitMs
}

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

  /** None where CREATE recorded no load time, or one of another cluster, and where the load took less than the minimum:
    * most of such a refresh is driver work, which a load does not shorten. The repair then runs to its end.
    */
  def of(spark: SparkSession, meta: MvMetadata): Option[RepairLimit] =
    loadMs(spark, meta).filter(_ >= FeatureGate.repairLimitMinMs(spark)).map(new RepairLimit(_))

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

  /** What writing the view since `started` cost, for the choice the next refresh makes. */
  def measured(spark: SparkSession, whole: Boolean, started: Long): Map[String, String] =
    if (FeatureGate.repairLimitMinMs(spark) == Long.MaxValue) Map.empty
    else {
      val ms = (System.nanoTime() - started) / 1000000L
      Map((if (whole) ComputeMsProperty else RepairMsProperty) -> recorded(ms, cluster(spark)))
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
    private val repair                             = last(RepairMsProperty)
    private val load    = RecomputeDiff.recorded(meta.properties, RecomputeDiff.LoadMsProperty).flatMap(number)
    private val compute = last(ComputeMsProperty).orElse(loadMs(spark, meta))
    // A view created by an older engine or on another cluster. A wrong estimate costs one refresh time, which then
    // records what computing the view takes.
    private def estimate: Option[Long] = load.orElse {
      val sizes = meta.sourceTables.distinct.map(DeltaTableVersion.deltaLogOption(spark, _).map(_.update().sizeInBytes))
      if (sizes.isEmpty || sizes.exists(_.isEmpty)) None else Some(sizes.flatten.sum / SlowestCompute)
    }
    private lazy val expected = compute.orElse(estimate)

    /** Whether to compute the view: its last repair took clearly longer than computing it or, without a recorded
      * repair, computing it takes at most `unknownMs`. A repair reads the inputs at least twice, to find its keys and
      * to read their rows, so it gains little there even where the change is small.
      */
    def computeFirst(unknownMs: Long): Boolean = enabled && (repair match {
      case Some(ms) => ms >= minMs && expected.exists(c => ms > c + c / 4)
      case None     => compute.exists(c => c >= minMs && c <= unknownMs)
    })

    /** Whether computing the view costs no more than proving its stored rows, which computes it as well. */
    def replacesProof: Boolean = compute.exists(_ >= minMs)

    def detail: String = {
      def text(ms: Option[Long]) = ms.fold("none")(_.toString)
      // The estimate reads every input's log, so it is only made where the decision needs it.
      val shown = if (repair.exists(_ >= minMs)) expected else compute.orElse(load)
      s"load_ms=${text(load)};compute_ms=${text(shown)};repair_ms=${text(repair)}"
    }
  }

  // Computing and comparing takes up to twice the load of a large view. Measured at full production size, the repairs
  // of views that load within five minutes took more than four times their load.
  private val ScopedUnknownMs = 300000L

  // Comparing more stored rows than this can take longer than a repair, and spill more than the executors hold.
  val MaxComparedBytes: Long = 64L * 1024 * 1024 * 1024

  /** The expected costs of a view to compute whole instead of looking for the keys to repair. */
  def computeFirst(spark: SparkSession, meta: MvMetadata, storedBytes: => Option[Long]): Option[String] =
    Some(new Costs(spark, meta))
      .filter(_.computeFirst(ScopedUnknownMs))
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

  /** Whether computing `query` again returns every row that did not change bit for bit, so that it writes no others.
    * CREATE found that no order-dependent function of the view meets a tie.
    */
  def repeatable(meta: MvMetadata, query: LogicalPlan): Boolean =
    meta.properties.get(TieOrder.DependentKey).contains("false") && CdfNetChangeGrouping.valueDetermined(query) &&
      !returnsFloatSums(query)
}
