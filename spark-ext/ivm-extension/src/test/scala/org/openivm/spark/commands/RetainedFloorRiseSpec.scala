package org.openivm.spark.commands

import java.time.{Instant, LocalDate}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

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

  it("waits for the floor just below the one the rows held put a quarter of them under, allowing for appended rows") {
    val floors = RetainedFloor.ladder(RetainedFloor(Literal(true), Some(c0))).flatMap(_.micros)
    floors.head shouldBe c0
    floors(1) shouldBe c0 + 12L * Hour
    floors.last should be > c0 + 4L * 365L * Day
    // 100 rows, the oldest a while above the candidate: rung 9 is the first to drop a quarter of them.
    val dropped = floors.indices.map(i => if (i == 0) 0L else math.min(100L, math.max(0L, (i - 6) * 10L)))
    RetainedFloor.Count.of(floors, 100L, dropped, None).due shouldBe floors(8)
    // 40 rows appended while the floor moved two days since the previous count: rung 10 allows for the next ones.
    val previous = RetainedFloor.Count(c0 - 2L * Day, 60L, 0L, c0)
    val growth   = RetainedFloor.Count.of(floors, 100L, dropped, Some(previous))
    growth.due shouldBe floors(9)
    growth.dropped shouldBe 0L
    // A quarter never drops within the ladder, so the next count waits for its top.
    RetainedFloor.Count.of(floors, 100L, floors.map(_ => 1L), None).due shouldBe floors.last
    val counted = RetainedFloor(Literal(true), Some(c0), counted = Some(growth))
    counted.due(RetainedFloor(Literal(true), Some(floors(9) - 1L))) shouldBe false
    counted.due(RetainedFloor(Literal(true), Some(floors(9)))) shouldBe true
  }

  // A copy of `window`-day lookback rows, `perDay` a day, created at `c0` over `history` days of them and refreshed
  // daily for `days` days: the days a refresh raised its floor, and after each refresh the rows it holds and the rows
  // its window needs, those from two days before the window on.
  private def daily(window: Int, history: Int, days: Int, perDay: Long = 1000L) = {
    val day0 = LocalDate.of(2026, 3, 10)
    // The first day a floor keeps, as an offset from `day0`.
    def keeps(floor: RetainedFloor): Int = {
      val from = floor.bound("UTC").get.asInstanceOf[GreaterThanOrEqual].right.eval().toString
      ChronoUnit.DAYS.between(day0, LocalDate.parse(from, DateTimeFormatter.BASIC_ISO_DATE)).toInt
    }
    var floor  = lookback("ymd", window, "yyyyMMdd")
    var all    = (1 - history to 0).map(_ -> perDay).toMap
    var held   = all.filter(_._1 >= keeps(floor))
    val raised = Vector.newBuilder[Int]
    val trace = (1 to days).map { d =>
      val clock = c0 + d * Day
      floor.raise(clock, clock - Day, clock + 300L * Day, "UTC").filter(floor.due).foreach { higher =>
        val ladder  = RetainedFloor.ladder(higher)
        val total   = held.values.sum
        val dropped = ladder.map(f => held.collect { case (day, n) if day < keeps(f) => n }.sum)
        if (RetainedFloor.worthRaising(total, dropped.head)) {
          held = held.filter(_._1 >= keeps(higher))
          floor = higher
          raised += d
        } else {
          val count = RetainedFloor.Count.of(ladder.flatMap(_.micros), total, dropped, floor.counted)
          floor = floor.copy(counted = Some(count))
        }
      }
      held += d -> perDay
      all += d  -> perDay
      (d, held.values.sum, all.collect { case (day, n) if day >= d - window - 2 => n }.sum)
    }
    raised.result() -> trace
  }

  it("raises a floor on time when the rows a copy holds start far above it, as after a short history") {
    // Thirty days of rows under a 30- and a 90-day lookback: CREATE's floor lies 2 and 62 days below the oldest.
    Seq(30 -> 14, 90 -> 94).foreach { case (window, first) =>
      val (raised, trace) = daily(window, history = 30, days = 3 * window)
      withClue(s"$window-day window: ") {
        raised.head shouldBe first
        raised.size should be > 1
        trace.foreach { case (day, held, needed) => withClue(s"day $day: ")(held * 3 should be <= needed * 4) }
      }
    }
  }
}
