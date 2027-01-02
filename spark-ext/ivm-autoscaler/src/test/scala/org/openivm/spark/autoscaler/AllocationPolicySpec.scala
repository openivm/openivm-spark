package org.openivm.spark.autoscaler

import org.apache.spark.openivm.ExecutorLimits.Range
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._

class AllocationPolicySpec extends AnyFunSpec with Matchers {
  private val settings =
    Settings(
      minimum = 1,
      maximum = 199,
      None,
      arrival = 150.seconds,
      comeback = 10.minutes,
      deltaStates = false,
      tasksPerSecond = 2000
    )
  private def policy = new AllocationPolicy(slots = 64, Range(1, 199), minimum = 3, settings)

  private def needs(cores: Double, coreSeconds: Double, executors: Int) = Demand(cores, coreSeconds, 0, executors)
  private val quiet                                                     = needs(1, 1, 38)
  private def next(soon: Double, again: Double, rest: Double = 1e6)     = Some(Foreseen(soon, again, rest))

  it("lets Spark order what the driver can keep busy, and orders what is needed soon") {
    policy.decide(0L, needs(2000, 1e6, executors = 1), next(0, 0), target = 1) shouldBe Range(1, 38)
    policy.decide(0L, needs(64, 64, executors = 1), next(1280, 1280), target = 1) shouldBe Range(24, 24)
  }

  it("orders nothing for work that is done before new executors come") {
    policy.decide(0L, needs(640, 5000, executors = 2), next(0, 0), target = 2) shouldBe Range(2, 3)
  }

  it("keeps executors that are needed again before they could be back, without ordering more") {
    policy.decide(0L, quiet, next(0, 640), target = 1) shouldBe Range(12, 12)
    policy.decide(0L, quiet, next(0, 64000), target = 1) shouldBe Range(38, 38)
    policy.decide(0L, quiet, next(0, 0), target = 1) shouldBe Range(1, 1)
  }

  it("keeps what was needed in the last twenty minutes") {
    val decisions = policy
    decisions.decide(0L, needs(2000, 1e6, 38), next(0, 0), target = 38) shouldBe Range(38, 38)
    decisions.decide(1190000L, quiet, next(0, 0), target = 1) shouldBe Range(38, 38)
    decisions.decide(1200000L, quiet, next(0, 0), target = 1) shouldBe Range(1, 1)
  }

  it("lets executors go at once after the earlier run's last large step") {
    val decisions = policy
    decisions.decide(0L, needs(2000, 1e6, 38), next(0, 0), target = 38) shouldBe Range(38, 38)
    decisions.decide(60000L, quiet, next(0, 0, rest = 320), target = 38) shouldBe Range(24, 24)
    decisions.decide(120000L, quiet, next(0, 0, rest = 1), target = 6) shouldBe Range(1, 1)
  }

  it("keeps the configured limits where nothing is known about the pipeline, even if an order isn't served") {
    val decisions = policy
    Seq(0L, 240L, 480L, 3600L).foreach { second =>
      decisions.decide(second * 1000, needs(640, 5000, executors = 2), None, target = 199) shouldBe Range(3, 199)
    }
  }

  it("drops a prediction that doesn't come true for twenty minutes, until one does") {
    val decisions = policy
    def at(minute: Int, cores: Double) =
      decisions.decide(minute * 60000L, needs(cores, cores, 38), next(2000, 2000), target = 38).minimum
    at(0, cores = 1) shouldBe 38
    at(20, cores = 1) shouldBe 38
    at(21, cores = 1) shouldBe 1
    at(300, cores = 1) shouldBe 1
    at(301, cores = 1500) shouldBe 38
    at(302, cores = 1) shouldBe 38
  }

  it("halves an order that isn't served, and orders the rest once the half has come") {
    val decisions = policy
    def at(s: Long, executors: Int, target: Int) =
      decisions.decide(s * 1000, needs(1e5, 1e9, executors), next(0, 0), target).maximum
    at(0, executors = 16, target = 199) shouldBe 199
    at(239, executors = 16, target = 199) shouldBe 199
    at(240, executors = 16, target = 199) shouldBe 107
    at(300, executors = 60, target = 107) shouldBe 107
    at(310, executors = 107, target = 107) shouldBe 199
  }

  it("gives an order ten minutes where executors left shortly before") {
    val decisions = policy
    def at(s: Long, executors: Int, target: Int) =
      decisions.decide(s * 1000, needs(1e5, 1e9, executors), next(0, 0), target).maximum
    at(0, executors = 16, target = 16)
    at(60, executors = 2, target = 2)
    at(300, executors = 2, target = 199) shouldBe 199
    at(899, executors = 2, target = 199) shouldBe 199
    at(900, executors = 2, target = 199) shouldBe 100
  }
}
