package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

/** Where a refresh may place the floor below which an input's rows are dropped, and when it must refuse its clock. */
class RetainedFloorRiseSpec extends AnyFunSpec with Matchers {

  private val Hour = 3600L * 1000000L
  private val Day  = 24L * Hour
  private val c0   = DateTimeUtils.instantToMicros(Instant.parse("2026-03-10T12:00:00Z"))
  private val wall = c0 + 300L * Day

  it("places the floor 48 hours before the clock, a day behind the previous evaluation, never past the actual time") {
    RetainedFloor.next(c0 + Day, c0, wall) shouldBe Some(c0 - Day)
    // The view last evaluated a week ago.
    RetainedFloor.next(c0, c0 - 7L * Day, wall) shouldBe Some(c0 - 8L * Day)
    // The clock is set ten days ahead of the actual time `c0`.
    RetainedFloor.next(c0 + 10L * Day, c0 + 9L * Day, c0) shouldBe Some(c0 - 2L * Day)
    // The clock went back.
    RetainedFloor.next(c0 + 2L * Day, c0 + 3L * Day, wall) shouldBe None
  }

  it("refuses a clock more than a day behind a floor, naming the view and its code") {
    val floor = c0 - Day
    RetainedFloor.requireCovers("rfr_view", "rfr_src", floor, floor + Day)
    val refused = intercept[RetainedFloor.Regression] {
      RetainedFloor.requireCovers("rfr_view", "rfr_src", floor, floor + Day - 1L)
    }
    refused.getMessage should startWith(RetainedFloor.ClockRegression)
    refused.getMessage should include("'rfr_view'")
    refused.floor shouldBe floor
  }
}
