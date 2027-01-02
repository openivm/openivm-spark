package org.apache.spark.sql.execution.joins

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, RoundRobinPartitioning, UnknownPartitioning}
import org.apache.spark.sql.execution.{RDDScanExec, SparkPlan, SQLExecution, UnaryExecNode}
import org.apache.spark.sql.execution.exchange.{REPARTITION_BY_NUM, ShuffleExchangeExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf

/** Split rows, not file ranges: a large Parquet row group can leave most file-split tasks empty. */
case class BalancedJoinInputExec(child: SparkPlan, maxPartitions: Int) extends UnaryExecNode {
  override def output: Seq[Attribute]           = child.output
  override def outputPartitioning: Partitioning = UnknownPartitioning(0)
  override def outputOrdering: Seq[SortOrder]   = Nil
  override lazy val metrics: Map[String, SQLMetric] = Map(
    "profiledRows"       -> SQLMetrics.createMetric(sparkContext, "input rows measured"),
    "largestPartition"   -> SQLMetrics.createMetric(sparkContext, "largest measured input partition"),
    "balancedPartitions" -> SQLMetrics.createMetric(sparkContext, "row-balanced partitions")
  )

  override protected def doExecute(): RDD[InternalRow] = {
    if (!SQLConf.get.sortBeforeRepartition) return child.execute()
    val rows = child.execute()
    val (count, largest) = rows
      .mapPartitions { input =>
        var count = 0L
        while (input.hasNext) {
          input.next()
          count = Math.addExact(count, 1L)
        }
        Iterator.single((count, count))
      }
      .fold((0L, 0L)) { case ((n, max), (m, next)) => (Math.addExact(n, m), math.max(max, next)) }
    longMetric("profiledRows") += count
    longMetric("largestPartition") += largest
    val useful = if (count == 0L) 1L else 1L + (count - 1L) / BalancedJoinInputExec.RowsPerTask
    val target = math.min(maxPartitions.toLong, useful).toInt
    val result =
      if (count < BalancedJoinInputExec.MinRows || target < 2 || largest <= (count / target) * 2L) rows
      else {
        longMetric("balancedPartitions") += target
        val input = RDDScanExec(child.output, rows, "measured range input")
        ShuffleExchangeExec(RoundRobinPartitioning(target), input, REPARTITION_BY_NUM).execute()
      }
    SQLMetrics.postDriverMetricUpdates(
      sparkContext,
      sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY),
      metrics.values.toSeq
    )
    result
  }

  override protected def withNewChildInternal(newChild: SparkPlan): BalancedJoinInputExec = copy(child = newChild)
}

object BalancedJoinInputExec {
  val MinRows: Long     = 1L << 20
  val RowsPerTask: Long = 1L << 16
}
