package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  Average,
  Count,
  Max,
  Min,
  Sum
}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DecimalType, DoubleType, FloatType}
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
    for {
      load <- RecomputeDiff.recorded(meta.properties, RecomputeDiff.LoadMsProperty)
      ms   <- scala.util.Try(load.toLong).toOption
      if ms >= FeatureGate.repairLimitMinMs(spark) && meta.properties.get(ClusterProperty).contains(cluster(spark))
    } yield new RepairLimit(ms)

  /** How long the last refresh that repaired the keys of a calendar view took, and the last that computed it whole. */
  val RepairMsProperty  = "_ivm_calendar_repair_ms"
  val ComputeMsProperty = "_ivm_calendar_compute_ms"

  final class Costs(meta: MvMetadata, loadMs: Long) {
    private def recorded(key: String): Option[Long] =
      meta.properties.get(key).flatMap(v => scala.util.Try(v.toLong).toOption)
    private val repair  = recorded(RepairMsProperty)
    private val compute = recorded(ComputeMsProperty).getOrElse(loadMs)

    /** Whether the last repair took clearly longer than computing the view. Without one, a view that loads quickly is
      * computed: its repair reads the inputs at least twice, so it gains little even where the change is small.
      */
    def repairCostsMore: Boolean = repair.fold(compute <= MaxCalendarComputeMs)(_ > compute + compute / 4)
    def detail: String =
      s"load_ms=$loadMs;compute_ms=$compute;repair_ms=${repair.fold("none")(_.toString)}"
  }

  private val MaxCalendarComputeMs = 120000L

  // The size one task reads and compares in about a second.
  private val SmallViewBytes = 16L * 1024 * 1024
  // Above this load time a repair that turns out narrow could cost much less than computing the view.
  private val MaxComputeFirstMs = 60000L

  /** The load time of a view to compute whole instead of looking for the keys to repair. A repair reads the inputs at
    * least twice, to find its keys and to read their rows; CREATE's load read them once. Comparing with the few stored
    * rows adds almost nothing.
    */
  def computeFirst(spark: SparkSession, meta: MvMetadata, storedBytes: => Option[Long]): Option[Long] =
    of(spark, meta).map(_.limitMs).filter(_ <= MaxComputeFirstMs).filter(_ => storedBytes.exists(_ <= SmallViewBytes))

  private def addsFloats(f: AggregateFunction): Boolean = f match {
    case s: Sum => s.dataType == DoubleType || s.dataType == FloatType
    // An average of integers adds them up as DOUBLE.
    case a: Average => !a.child.dataType.isInstanceOf[DecimalType]
    case _          => false
  }

  /** Whether `query` adds floating-point values and returns any: added in another order, every sum could change a
    * little, and each such row would be written.
    */
  def returnsFloatSums(query: LogicalPlan): Boolean =
    query.output.exists(a => a.dataType == DoubleType || a.dataType == FloatType) &&
      query
        .collectWithSubqueries { case node => node }
        .exists(_.expressions.exists(_.exists {
          case a: AggregateExpression => addsFloats(a.aggregateFunction)
          case _                      => false
        }))

  /** Whether computing `query` again returns every row that did not change bit for bit, so that it writes no others. */
  def repeatable(meta: MvMetadata, query: LogicalPlan): Boolean =
    meta.properties.get(TieOrder.DependentKey).contains("false") && CdfNetChangeGrouping.valueDetermined(query) &&
      !query.exists(_.expressions.exists(_.exists {
        case AggregateExpression(f, _, _, _, _) =>
          f match {
            case _: Min | _: Max | _: Count => false
            case _: Sum | _: Average        => addsFloats(f)
            case _                          => true
          }
        case _ => false
      }))
}
