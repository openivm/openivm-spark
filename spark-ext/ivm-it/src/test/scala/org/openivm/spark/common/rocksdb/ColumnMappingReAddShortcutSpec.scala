package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.CdfMode

/** The no-op and net-zero exits consume a metadata-only range without reading it, so the column check precedes them. */
class ColumnMappingReAddShortcutSpec extends ColumnMappingReAddScenarios("column-mapping-readd-shortcut") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    FeatureGate.NoopFastExitEnabledKey          -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  override protected def rebuildReason: String = "cdf_rebaseline"

  it("recomputes or refuses views over a re-added column before a no-write exit") {
    val src = "cmrs_readd"
    prepare(src)
    reAdd(src)
    assertRecomputedOrRefused(src, "cdf_rebaseline", "source_column_identity_changed")
    assertIncrementalAfterInsert(src, views(src).init)
  }
}
