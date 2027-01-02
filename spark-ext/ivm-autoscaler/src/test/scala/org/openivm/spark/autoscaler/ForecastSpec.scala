package org.openivm.spark.autoscaler

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._

class ForecastSpec extends AnyFunSpec with Matchers {
  private val settings =
    Settings(minimum = 1, maximum = 199, history = None, arrival = 150.seconds, tasksPerSecond = 2000)

  // Ten minutes of little work, then ten minutes that need 1,000 cores from the step "large" on.
  private val run = RunRecord(
    stepMs = 10000L,
    cores = IndexedSeq.fill(60)(10) ++ IndexedSeq.fill(60)(1000),
    marks = Map("first" -> 0L, "small" -> 300000L, "large" -> 600000L)
  )

  private def minutes(m: Double): Long = (m * 60000).toLong

  it("sees a step coming as long ahead as an executor takes, and not earlier") {
    val forecast = new Forecast(Seq(run), settings)
    forecast.started("first", 0L)
    forecast.started("small", minutes(5))
    forecast.soon(minutes(7)) shouldBe 10.0
    forecast.soon(minutes(8)) shouldBe 1000.0
    forecast.started("large", minutes(10))
    forecast.soon(minutes(19)) shouldBe 1000.0
    forecast.soon(minutes(20)) shouldBe 0.0
  }

  it("follows a run that is faster or slower than the recorded one") {
    val faster = new Forecast(Seq(run), settings)
    faster.started("first", 0L)
    faster.started("small", minutes(1))
    faster.soon(minutes(4)) shouldBe 1000.0

    val slower = new Forecast(Seq(run), settings)
    slower.started("first", 0L)
    slower.started("small", minutes(15))
    slower.soon(minutes(16)) shouldBe 10.0
    slower.soon(minutes(18)) shouldBe 1000.0
  }

  it("keeps expecting a late step for a while, then goes on without it") {
    val late = new Forecast(Seq(run), settings)
    late.started("small", minutes(5))
    (10 to 15).foreach(m => late.soon(minutes(m)) shouldBe 1000.0)
    late.soon(minutes(21)) shouldBe 0.0
  }

  it("predicts from the latest run of the same pipeline only") {
    val other = RunRecord(10000L, IndexedSeq.fill(120)(5000), Map("x" -> 0L, "y" -> 1000L, "z" -> 2000L))
    val same  = new Forecast(Seq(other, run), settings)
    same.started("first", 0L)
    same.started("small", minutes(5))
    same.soon(minutes(8)) shouldBe 1000.0

    val stranger = new Forecast(Seq(other), settings)
    Seq("first", "small", "large").foreach(stranger.started(_, 1000L))
    stranger.known shouldBe false
    stranger.soon(2000L) shouldBe 0.0
  }

  it("orders nothing for a session that doesn't run the pipeline") {
    val busy     = RunRecord(10000L, IndexedSeq.fill(120)(1000), Map("first" -> 30000L))
    val forecast = new Forecast(Seq(busy), settings)
    forecast.soon(0L) shouldBe 1000.0
    forecast.soon(minutes(3.5)) shouldBe 0.0
  }

  it("expects less on a day that turns out to need less") {
    val forecast = new Forecast(Seq(run), settings)
    forecast.started("large", 0L)
    (1 to 300).foreach(s => forecast.observe(s * 1000L, 100))
    forecast.soon(300000L) shouldBe 250.0
  }
}
