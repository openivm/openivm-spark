package org.openivm.spark.commands

import org.openivm.spark.parity.base.CdfMode

/** CDF-mode entry point for [[StrictSessionSettingsScenarios]]. */
class StrictSessionSettingsCdfSpec extends StrictSessionSettingsScenarios with CdfMode {
  // The receipt assertions exercise the compiled program before and after the settings change.
  override protected def compiledProgramOnly: Boolean = true
}
