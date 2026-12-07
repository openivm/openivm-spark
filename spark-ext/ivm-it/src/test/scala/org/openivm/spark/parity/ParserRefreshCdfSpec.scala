package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.CdfMode

/** CDF-mode entry point for [[ParserRefreshScenarios]]. */
class ParserRefreshCdfSpec extends ParserRefreshScenarios with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.GuardResolutionReuseEnabledKey -> "true")
}
