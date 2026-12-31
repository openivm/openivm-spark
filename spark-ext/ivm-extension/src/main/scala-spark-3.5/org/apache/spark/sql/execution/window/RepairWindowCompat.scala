package org.apache.spark.sql.execution.window

import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray

private[window] abstract class RepairRowStoreBase extends ExternalAppendOnlyUnsafeRowArray(0, 0)

private[window] trait RepairWindowCompat extends WindowExecBase {
  protected def samePartition: (UnsafeRow, UnsafeRow) => Boolean = _ == _
  protected def maxBufferBytes: Long                             = RepairWindowExec.MaxBufferBytes
}
