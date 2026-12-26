package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.catalyst.expressions.{
  AttributeReference,
  Cast,
  CurrentDate,
  DateFormatClass,
  DateSub,
  GreaterThanOrEqual,
  Literal
}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{StringType, TimestampType}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

/** Where a refresh may place the floor below which an input's rows are dropped, and when it must refuse its clock. */
class RetainedFloorRiseSpec extends AnyFunSpec with Matchers {

  private val Hour = 3600L * 1000000L
  private val Day  = 24L * Hour
  private val c0   = DateTimeUtils.instantToMicros(Instant.parse("2026-03-10T12:00:00Z"))
  private val wall = c0 + 300L * Day

  private def micros(at: String): Long = DateTimeUtils.instantToMicros(Instant.parse(at))

  // `column >= date_format(<today less days>, format)`, as an analyzed lookback bound reads in UTC: the analyzer casts
  // the date it formats to a timestamp.
  private def lookback(column: String, days: Int, format: String): RetainedFloor = {
    val today = CurrentDate(Some("UTC"))
    val start = if (days == 0) today else DateSub(today, Literal(days))
    val bound = DateFormatClass(Cast(start, TimestampType, Some("UTC")), Literal(format), Some("UTC"))
    RetainedFloor(GreaterThanOrEqual(AttributeReference(column, StringType)(), bound), Some(c0 - 2L * Day))
  }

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

  it("raises a floor by at least 12 hours, and only when its bound's threshold moves") {
    val daily  = lookback("ymd", 7, "yyyyMMdd")
    val raised = daily.raise(c0 + Day, c0, wall, "UTC").get
    raised.micros shouldBe Some(c0 - Day)
    raised.raised shouldBe true
    raised.bound("UTC").get.sql should include("DATE '2026-03-09'")
    // Six hours later the floor would rise only six hours.
    daily.raise(c0 + 6L * Hour, c0, wall, "UTC") shouldBe None

    // A month's threshold stays put through the month.
    val monthly = lookback("ym", 0, "yyyyMM")
    monthly.raise(c0 + Day, c0, wall, "UTC") shouldBe None
    monthly
      .raise(micros("2026-04-05T12:00:00Z"), micros("2026-04-04T12:00:00Z"), wall, "UTC")
      .flatMap(_.micros) shouldBe Some(micros("2026-04-03T12:00:00Z"))
  }
}
