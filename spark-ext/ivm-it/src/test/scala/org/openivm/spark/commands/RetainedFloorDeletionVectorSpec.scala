package org.openivm.spark.commands

/** [[RetainedFloorSpec]] over Fabric's table defaults, where DML marks rows with deletion vectors in place. */
class RetainedFloorDeletionVectorSpec extends RetainedFloorSpec {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ RetainedCaptureSpec.FabricTables
}
