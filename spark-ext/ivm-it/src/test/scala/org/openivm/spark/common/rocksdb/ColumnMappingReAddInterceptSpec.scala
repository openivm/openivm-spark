package org.openivm.spark.common.rocksdb

import java.io.File

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.InterceptMode

/** Intercept mode captures commits without staging records from the Delta log, including metadata-only ones. */
class ColumnMappingReAddInterceptSpec
    extends ColumnMappingReAddScenarios("column-mapping-readd-intercept")
    with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  override protected def rebuildReason: String = "replacement_or_unavailable_classifier"

  it("recomputes or refuses views over a re-added column") {
    val src = "cmri_readd"
    prepare(src)
    reAdd(src)
    assertRecomputedOrRefused(
      src,
      "replacement_or_unavailable_classifier",
      "Recompute it in place with REFRESH MATERIALIZED VIEW"
    )
    assertIncrementalAfterInsert(src, views(src).init)
  }
}
