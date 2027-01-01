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
import org.openivm.spark.common.{FeatureGate, MvMetadata}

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

  /** How long the last refresh that repaired the view's keys took to write it, and the last that computed it whole. */
  val RepairMsProperty  = "_ivm_last_repair_ms"
  val ComputeMsProperty = "_ivm_last_compute_ms"

  /** What writing the view since `started` cost, for the choice the next refresh makes. */
  def measured(spark: SparkSession, meta: MvMetadata, whole: Boolean, started: Long): Map[String, String] =
    if (of(spark, meta).isEmpty) Map.empty
    else
      Map((if (whole) ComputeMsProperty else RepairMsProperty) -> ((System.nanoTime() - started) / 1000000L).toString)

  final class Costs(meta: MvMetadata, loadMs: Long) {
    private def recorded(key: String): Option[Long] =
      meta.properties.get(key).flatMap(v => scala.util.Try(v.toLong).toOption)
    private val repair  = recorded(RepairMsProperty)
    private val compute = recorded(ComputeMsProperty).getOrElse(loadMs)

    /** Whether the last repair took clearly longer than computing the view. Without one, a view that loads within
      * `unknownMs` is computed: its repair reads the inputs at least twice, to find its keys and to read their rows, so
      * it gains little even where the change is small.
      */
    def repairCostsMore(unknownMs: Long): Boolean = repair.fold(compute <= unknownMs)(_ > compute + compute / 4)
    def detail: String =
      s"load_ms=$loadMs;compute_ms=$compute;repair_ms=${repair.fold("none")(_.toString)}"
  }

  val CalendarUnknownMs       = 120000L
  private val WindowUnknownMs = 60000L

  // Comparing more stored rows than this can take longer than a narrow repair.
  private val MaxComparedBytes = 1024L * 1024 * 1024

  /** The expected costs of a window view to compute whole instead of looking for the keys to repair. */
  def computeFirst(spark: SparkSession, meta: MvMetadata, storedBytes: => Option[Long]): Option[String] =
    of(spark, meta)
      .map(limit => new Costs(meta, limit.limitMs))
      .filter(_.repairCostsMore(WindowUnknownMs))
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
