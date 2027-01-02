package org.openivm.spark.autoscaler

import org.apache.spark.openivm.ExecutorLimits.Range
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._

class AllocationPolicySpec extends AnyFunSpec with Matchers {
  private val settings =
    Settings(minimum = 1, maximum = 199, history = None, arrival = 150.seconds, tasksPerSecond = 2000)
  private def policy = new AllocationPolicy(slots = 64, Range(1, 199), settings)

  private def needs(cores: Double, coreSeconds: Double, executors: Int) = Demand(cores, coreSeconds, 0, executors)

  it("lets Spark order what the driver can keep busy, and holds what is needed soon") {
    policy.decide(0L, needs(cores = 2000, coreSeconds = 1e6, executors = 1), soon = 0, target = 1) shouldBe Range(1, 38)
    policy.decide(0L, needs(cores = 64, coreSeconds = 64, executors = 1), soon = 1280, target = 1) shouldBe Range(
      24,
      24
    )
  }

  it("orders nothing for work that is done before new executors come") {
    policy.decide(0L, needs(cores = 640, coreSeconds = 5000, executors = 2), soon = 0, target = 2) shouldBe Range(1, 3)
  }

  it("keeps the maximum for a while after the need is gone") {
    val decisions = policy
    decisions.decide(0L, needs(2000, 1e6, 38), soon = 0, target = 38) shouldBe Range(1, 38)
    decisions.decide(20000L, needs(1, 1, 38), soon = 0, target = 1) shouldBe Range(1, 38)
    decisions.decide(31000L, needs(1, 1, 38), soon = 0, target = 1) shouldBe Range(1, 1)
  }

  it("halves an order that isn't served, and orders the rest once the half has come") {
    val decisions                   = policy
    def at(s: Long, executors: Int) = decisions.decide(s * 1000, needs(1e5, 1e9, executors), soon = 0, target = 199)
    at(0, executors = 16) shouldBe Range(1, 199)
    at(239, executors = 16) shouldBe Range(1, 199)
    at(240, executors = 16) shouldBe Range(1, 107)
    decisions.decide(300000L, needs(1e5, 1e9, 60), soon = 0, target = 107) shouldBe Range(1, 107)
    decisions.decide(310000L, needs(1e5, 1e9, 107), soon = 0, target = 107) shouldBe Range(1, 199)
  }
}
