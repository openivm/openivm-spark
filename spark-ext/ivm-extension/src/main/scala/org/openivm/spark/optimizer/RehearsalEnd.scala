package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLogFileIndex
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.analyzer.SparkStrategyCompat
import org.openivm.spark.common.StatementSnapshots

/** Ends a rehearsal (see [[StatementSnapshots.rehearsing]]) before a query that reads rows, or that reads a Delta log on
  * the cluster while other tasks wait for it.
  */
private[spark] final class RehearsalEnd(spark: SparkSession) extends SparkStrategyCompat {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    if (StatementSnapshots.rehearses && plan.collectLeaves().exists(reads)) StatementSnapshots.reads()
    Nil
  }

  private def reads(leaf: LogicalPlan): Boolean = leaf match {
    case relation: LogicalRelation =>
      relation.relation match {
        case files: HadoopFsRelation if files.location.isInstanceOf[DeltaLogFileIndex] => tasksWait
        case _                                                                         => true
      }
    case _ => false
  }

  private def tasksWait: Boolean = {
    val tracker = spark.sparkContext.statusTracker
    tracker.getActiveStageIds().flatMap(tracker.getStageInfo(_)).exists { stage =>
      stage.numTasks() > stage.numActiveTasks() + stage.numCompletedTasks()
    }
  }
}
