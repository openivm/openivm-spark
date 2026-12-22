package org.openivm.spark.parity

import org.openivm.spark.commands.PendingCreateLogStore
import org.openivm.spark.parity.base.CdfMode

class WindowRunningIncrementalCdfSpec extends WindowRunningIncrementalScenarios with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf.updated("spark.delta.logStore.file.impl", classOf[PendingCreateLogStore].getName)
}
