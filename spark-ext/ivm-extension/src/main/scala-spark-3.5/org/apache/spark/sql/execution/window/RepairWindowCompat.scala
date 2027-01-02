package org.apache.spark.sql.execution.window

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{ExternalAppendOnlyUnsafeRowArray, UnaryExecNode}

private[window] abstract class RepairRowStoreBase extends ExternalAppendOnlyUnsafeRowArray(0, 0)

// Spark 3.5 exposes its frame factories only to subclasses of its native window operator.
private final class RepairWindowFrames(plan: RepairWindowExec)
    extends WindowExec(plan.windowExpression, plan.partitionSpec, plan.orderSpec, plan.child) {
  def frames: Seq[(Seq[Expression], InternalRow => WindowFunctionFrame)] =
    windowFrameExpressionFactoryPairs.map { case (expressions, factory) => expressions.toVector -> factory }
  def projection(expressions: Seq[Expression]): UnsafeProjection = createResultProjection(expressions)
}

private[window] trait RepairWindowCompat extends UnaryExecNode { self: RepairWindowExec =>
  private lazy val nativeWindow                   = new RepairWindowFrames(this)
  protected def windowFrameExpressionFactoryPairs = nativeWindow.frames
  protected def createResultProjection(expressions: Seq[Expression]): UnsafeProjection =
    nativeWindow.projection(expressions)
  protected def samePartition: (UnsafeRow, UnsafeRow) => Boolean = _ == _
  protected def maxBufferBytes: Long                             = RepairWindowExec.MaxBufferBytes
}
