package org.openivm.spark.parity

import org.openivm.spark.parity.base.CdfMode

/** [[ZeroCountGroupPublishScenarios]] in CDF mode with deletion vectors on every table, the views' own included. */
class ZeroCountGroupPublishDvCdfSpec extends ZeroCountGroupPublishScenarios with CdfMode {
  override protected def deletionVectors: Boolean = true
}
