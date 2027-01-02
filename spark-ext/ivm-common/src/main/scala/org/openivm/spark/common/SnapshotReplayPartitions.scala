package org.openivm.spark.common

import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, RepartitionByExpression}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

private[spark] object SnapshotReplayPartitions {
  val Key   = "spark.databricks.delta.snapshotPartitions"
  val Small = 8

  private val automatic         = ConcurrentHashMap.newKeySet[SparkSession]()
  private val BytesPerPartition = 8L * 1024L * 1024L
  private val ReplayPaths       = Set("add_path_canonical", "remove_path_canonical")

  def withAutomatic[A](spark: SparkSession)(body: => A): A =
    if (spark.conf.getOption(Key).isDefined) body
    else {
      spark.conf.set(Key, Small)
      automatic.add(spark)
      try body
      finally {
        automatic.remove(spark)
        spark.conf.unset(Key)
      }
    }

  def rule(spark: SparkSession): Rule[LogicalPlan] = new Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan =
      if (
        !FeatureGate.enabled(spark) || !automatic.contains(spark) ||
        !spark.conf.getOption(Key).contains(Small.toString)
      ) plan
      else
        // Snapshot lookup does not replay the log; Delta builds this exchange only when its state is needed.
        plan.transformUp {
          case repartition: RepartitionByExpression
              if repartition.optNumPartitions.contains(Small) &&
                repartition.partitionExpressions.size == 1 &&
                repartition.partitionExpressions.head.references.map(_.name).toSet == ReplayPaths =>
            val leaves = repartition.child.collectLeaves()
            val indexes = leaves.collect {
              case relation: LogicalRelation
                  if relation.relation.isInstanceOf[HadoopFsRelation] &&
                    relation.relation.asInstanceOf[HadoopFsRelation].location.isInstanceOf[DeltaLogFileIndex] =>
                relation.relation.asInstanceOf[HadoopFsRelation].location.asInstanceOf[DeltaLogFileIndex]
            }
            if (indexes.isEmpty || indexes.size != leaves.size) repartition
            else {
              val bytes    = indexes.map(_.sizeInBytes).sum
              val bySize   = if (bytes <= 0L) Small.toLong else (bytes - 1L) / BytesPerPartition + 1L
              val capacity = math.max(Small.toLong, 2L * spark.sparkContext.defaultParallelism)
              val partitions =
                math.max(Small, math.min(Int.MaxValue.toLong, math.min(bySize, capacity)).toInt)
              if (partitions == Small) repartition
              else repartition.copy(optNumPartitions = Some(partitions))
            }
        }
  }
}
