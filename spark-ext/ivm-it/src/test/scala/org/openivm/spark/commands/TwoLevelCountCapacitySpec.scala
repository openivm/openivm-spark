package org.openivm.spark.commands

import org.openivm.spark.common.TwoLevelCountState
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TwoLevelCountCapacitySpec extends IvmParitySpecBase("two-level-count-capacity") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.driver.maxResultSize" -> "4k")

  it("rolls back a grouped update that exceeds the driver result budget") {
    val state   = new TwoLevelCountState.Store(spark, "default.bounded_counts")
    val initial = TwoLevelCountState.Delta(Array[Byte](1), "small", hasNullKey = false, 1L, 0L)
    val totals  = state.applyChanges("source", 0L, None, bootstrap = true)(Iterator.single(initial))
    val before  = state.cursor
    val wide    = TwoLevelCountState.Delta(Array[Byte](2), "x" * 3000, hasNullKey = false, 1L, 0L)

    intercept[IllegalStateException] {
      state.applyChanges("source", 1L, before, bootstrap = false)(Iterator.single(wide))
    }.getMessage should include("driver group budget")
    state.cursor shouldBe before
    state.applyChanges("source", 0L, before, bootstrap = false)(Iterator.empty) shouldBe totals
  }
}
