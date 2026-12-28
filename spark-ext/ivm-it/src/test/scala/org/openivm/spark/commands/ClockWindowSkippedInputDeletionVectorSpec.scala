package org.openivm.spark.commands

/** [[ClockWindowSkippedInputSpec]] over Fabric's table defaults, where DML marks rows with deletion vectors in place. */
class ClockWindowSkippedInputDeletionVectorSpec extends ClockWindowSkippedInputSpec {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ RetainedCaptureSpec.FabricTables
}
