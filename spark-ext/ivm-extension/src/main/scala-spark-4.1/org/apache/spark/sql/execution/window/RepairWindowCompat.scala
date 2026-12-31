package org.apache.spark.sql.execution.window

import org.apache.spark.sql.catalyst.expressions.{Attribute, InterpretedOrdering, UnsafeRow}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.execution.metric.SQLMetric

private[window] abstract class RepairRowStoreBase extends ExternalAppendOnlyUnsafeRowArray(0, 0L, 0, 0L)

private[window] trait RepairWindowCompat extends WindowExecBase with WindowEvaluatorFactoryBase {
  override def childOutput: Seq[Attribute] = child.output
  override def spillSize: SQLMetric        = longMetric("spillSize")
  protected def maxBufferBytes: Long = RepairWindowExec.MaxBufferBytes.min(conf.windowExecBufferSpillSizeThreshold)
  protected def samePartition: (UnsafeRow, UnsafeRow) => Boolean =
    if (partitionSpec.forall(e => UnsafeRowUtils.isBinaryStable(e.dataType))) _ == _
    else {
      val ordering = InterpretedOrdering.forSchema(partitionSpec.map(_.dataType))
      (left, right) => ordering.compare(left, right) == 0
    }
}
