package org.openivm.spark.analyzer

import org.apache.spark.sql.catalyst.analysis.LocalTempView
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan}
import org.apache.spark.sql.execution.command.{CreateViewCommand, SetCommand}
import org.openivm.spark.common.StatementSnapshots

/** A command of a refresh itself can change the catalog or a table, so the refresh no longer shares its looks at them
  * (see [[StatementSnapshots.planning]]).
  */
private[spark] object PlanningEnd extends (LogicalPlan => Unit) {

  override def apply(plan: LogicalPlan): Unit = plan match {
    case command: Command if changes(command) => StatementSnapshots.writes()
    case _                                    => ()
  }

  private def changes(command: Command): Boolean = command match {
    case _: SetCommand           => false
    case view: CreateViewCommand => view.viewType != LocalTempView
    case other                   => !other.nodeName.startsWith("Describe") && !other.nodeName.startsWith("Show")
  }
}
