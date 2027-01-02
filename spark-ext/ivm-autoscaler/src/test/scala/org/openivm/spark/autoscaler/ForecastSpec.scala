package org.openivm.spark.autoscaler

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._

class ForecastSpec extends AnyFunSpec with Matchers {
  private val settings = Settings(
    minimum = 1,
    maximum = 199,
    history = None,
    arrival = 150.seconds,
    comeback = 10.minutes,
    deltaStates = false,
    tasksPerSecond = 2000
  )

  // Ten minutes that need 10 slots, then ten that need 1,000. A Spark job starts every half minute.
  private val run = RunRecord(
    stepMs = 10000L,
    slots = IndexedSeq.fill(60)(10) ++ IndexedSeq.fill(60)(1000),
    jobs = IndexedSeq.tabulate(120)(_ / 3 + 1),
    marks = Map("first" -> Mark(0L, 0), "small" -> Mark(300000L, 10), "large" -> Mark(600000L, 20))
  )

  private def ms(minute: Double): Long                  = (minute * 60000).toLong
  private def soon(f: Forecast, minute: Double): Double = f.foreseen(ms(minute)).fold(-1.0)(_.soon)

  private val Nothing = -1.0

  /** A run that starts the step "small" with its eleventh job, as the recorded one did after five minutes. */
  private def reaching(small: Double, earlier: RunRecord*): Forecast = {
    val forecast = new Forecast(earlier, settings)
    forecast.started("first", Mark(0L, 0))
    forecast.started("small", Mark(ms(small), 10))
    forecast.observe(ms(small), 11, 10)
    forecast
  }

  it("sees a need coming as long ahead as an executor takes, and not earlier") {
    val forecast = reaching(small = 5, run)
    forecast.observe(ms(7), 15, 10)
    soon(forecast, 7) shouldBe 10.0
    forecast.observe(ms(8), 17, 10)
    soon(forecast, 8) shouldBe 1000.0
    forecast.observe(ms(20), 41, 10)
    soon(forecast, 20) shouldBe 0.0
  }

  it("sees what is needed again, and what at all until the end") {
    val late     = run.copy(slots = IndexedSeq.fill(115)(10) ++ IndexedSeq.fill(5)(1000))
    val forecast = reaching(small = 5, late)
    forecast.observe(ms(6), 13, 10)
    forecast.foreseen(ms(6)) shouldBe Some(Foreseen(soon = 10, again = 10, rest = 1000))
    forecast.observe(ms(10), 21, 10)
    forecast.foreseen(ms(10)) shouldBe Some(Foreseen(soon = 10, again = 1000, rest = 1000))
    forecast.observe(ms(21), 41, 10)
    forecast.foreseen(ms(21)).map(_.rest) shouldBe Some(0.0)
  }

  it("follows a run that is faster or slower than the recorded one") {
    val faster = reaching(small = 1, run)
    faster.observe(ms(4), 17, 10)
    soon(faster, 4) shouldBe 1000.0

    val slower = reaching(small = 15, run)
    slower.observe(ms(16), 13, 10)
    soon(slower, 16) shouldBe 10.0
    slower.observe(ms(18), 17, 10)
    soon(slower, 18) shouldBe 1000.0
  }

  it("isn't held up where a step takes a few jobs less") {
    val forecast = reaching(small = 5, run)
    forecast.observe(ms(8), 14, 10)
    soon(forecast, 8) shouldBe 1000.0
  }

  it("keeps expecting what comes after a job that takes longer, then goes on without it") {
    val forecast = reaching(small = 5, run)
    (8 * 60 to 13 * 60).foreach { second =>
      forecast.observe(second * 1000L, 17, 10)
      soon(forecast, second / 60.0) shouldBe 1000.0
    }
    forecast.observe(ms(21), 17, 10)
    soon(forecast, 21) shouldBe 0.0
  }

  it("predicts from the latest run of the same pipeline only") {
    val other = run.copy(slots = IndexedSeq.fill(120)(5000), marks = Seq("x", "y", "z").map(_ -> Mark(0L, 0)).toMap)
    val same  = reaching(small = 5, other, run)
    same.observe(ms(8), 17, 10)
    soon(same, 8) shouldBe 1000.0

    val stranger = new Forecast(Seq(other), settings)
    Seq("first", "small", "large").foreach(stranger.started(_, Mark(1000L, 0)))
    soon(stranger, 0.1) shouldBe Nothing
  }

  it("orders nothing for a session that doesn't run the pipeline") {
    val forecast = new Forecast(Seq(run.copy(slots = IndexedSeq.fill(120)(1000))), settings)
    soon(forecast, 0) shouldBe 1000.0
    soon(forecast, 3.5) shouldBe Nothing
    forecast.started("something else", Mark(ms(4), 9))
    soon(forecast, 4) shouldBe Nothing
  }

  it("doesn't expect of a refresh what the first load needed") {
    // A first load creates each view and then refreshes it.
    val load    = run.copy(marks = run.marks ++ run.marks.map { case (step, mark) => s"create $step" -> mark })
    val refresh = run.copy(slots = IndexedSeq.fill(120)(20))
    def first(earlier: RunRecord*)(steps: String*): Double = {
      val forecast = new Forecast(earlier, settings)
      steps.foreach(forecast.started(_, Mark(0L, 0)))
      forecast.observe(ms(7.5), 16, 20)
      soon(forecast, 7.5)
    }
    soon(new Forecast(Seq(load), settings), 0) shouldBe Nothing
    first(load)("first") shouldBe Nothing
    first(load, refresh)("first") shouldBe 20.0
    first(refresh, load)("create first", "first") shouldBe 1000.0
  }

  it("lets an earlier run that was nothing like this one count for nothing within minutes") {
    val night = IndexedSeq.fill(2880)(3200)
    val wrong = RunRecord(10000L, night, night.indices.map(_ + 1), Map("first" -> Mark(0L, 0)))
    val burst = wrong.copy(slots = Vector(0, 3200, 3200, 3200), jobs = Vector(0, 150, 150, 150))
    // One job that never ends, a new job every four minutes, and one just before the forecast gives up waiting.
    for (earlier <- Seq(wrong, burst); jobs <- Seq[Int => Int](_ => 1, second => second / 240 + 1, _ / 299)) {
      val forecast = new Forecast(Seq(earlier), settings)
      forecast.started("first", Mark(0L, 0))
      (1 to 36000).foreach { second =>
        forecast.observe(second * 1000L, jobs(second), 0)
        if (second > 600) soon(forecast, second / 60.0) should be < 10.0
      }
    }
  }

  it("finds the fewest executors a run can do with, and never less than it costs") {
    // Sixty steps that fit, and sixty that need 100 executors of ten slots.
    run.enough(slowdown = 0, each = 10, most = 199) shouldBe 100
    run.enough(slowdown = 0.1, each = 10, most = 199) shouldBe 84
    run.enough(slowdown = 1, each = 10, most = 199) shouldBe 34
    run.enough(slowdown = 0.1, each = 10, most = 50) shouldBe 50
  }

  it("asks for more executors than a run had that was held back by them") {
    val halved = run.copy(held = IndexedSeq.fill(120)(50))
    halved.enough(slowdown = 0, each = 10, most = 199) shouldBe 100
    halved.enough(slowdown = 0.1, each = 10, most = 199) shouldBe 77
  }

  it("holds what was enough for every earlier run of the same kind") {
    val load    = run.copy(marks = run.marks ++ run.marks.map { case (step, mark) => s"create $step" -> mark })
    val small   = run.copy(slots = IndexedSeq.fill(120)(300))
    val large   = run.copy(slots = IndexedSeq.fill(120)(500))
    val refresh = new Forecast(Seq(small, large, load), settings)
    refresh.enough(slowdown = 0, each = 10, most = 199) shouldBe Some(50)
    Seq("create first", "first").foreach(refresh.started(_, Mark(0L, 0)))
    refresh.enough(slowdown = 0, each = 10, most = 199) shouldBe Some(100)
    new Forecast(Nil, settings).enough(slowdown = 0, each = 10, most = 199) shouldBe None
  }
}
