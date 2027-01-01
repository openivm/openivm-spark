package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, Sum}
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

  /** Whether computing `query` again returns every row that did not change bit for bit, so that it writes no others. */
  def repeatable(meta: MvMetadata, query: LogicalPlan): Boolean =
    meta.properties.get(TieOrder.DependentKey).contains("false") && CdfNetChangeGrouping.valueDetermined(query) &&
      !query.exists(_.expressions.exists(_.exists {
        case AggregateExpression(f, _, _, _, _) =>
          f match {
            case _: Min | _: Max | _: Count => false
            case s: Sum                     => s.dataType == DoubleType || s.dataType == FloatType
            // An average of integers adds them up as DOUBLE.
            case a: Average => !a.child.dataType.isInstanceOf[DecimalType]
            case _          => true
          }
        case _ => false
      }))
}
