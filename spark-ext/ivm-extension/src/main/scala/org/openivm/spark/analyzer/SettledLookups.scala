package org.openivm.spark.analyzer

import org.apache.spark.sql.catalyst.analysis.LocalTempView
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan}
import org.apache.spark.sql.execution.command.{CreateViewCommand, SetCommand}
import org.openivm.spark.common.StatementSnapshots

/** A command of the statement itself can change the catalog or a table, so it ends what the statement keeps of the
  * lookups it made after its locks (see [[StatementSnapshots.settle]]).
  */
private[spark] object SettledLookups extends (LogicalPlan => Unit) {

  override def apply(plan: LogicalPlan): Unit = plan match {
    case command: Command if changes(command) => StatementSnapshots.written()
    case _                                    => ()
  }

  private def changes(command: Command): Boolean = command match {
    case _: SetCommand           => false
    case view: CreateViewCommand => view.viewType != LocalTempView
    case other                   => !other.nodeName.startsWith("Describe") && !other.nodeName.startsWith("Show")
  }
}