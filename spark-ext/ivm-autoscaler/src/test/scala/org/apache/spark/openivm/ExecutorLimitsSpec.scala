package org.apache.spark.openivm

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.openivm.ExecutorLimits.Range
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class ExecutorLimitsSpec extends AnyFunSpec with Matchers {
  import ExecutorLimitsSpec._

  private val configured = Range(1, 199)

  it("moves both limits of a manager that reads them once") {
    val manager = new Manager(1, 199)
    val setter  = ExecutorLimits.fields(manager, configured).get
    manager.limits shouldBe ((1, 199))
    setter.maximum(64)
    setter.minimum(16)
    manager.limits shouldBe ((16, 64))
  }

  it("moves only the minimum where the runtime reads its limits from its settings") {
    val runtime = new Runtime(1, 199)
    try {
      ExecutorLimits.fields(runtime.manager, configured) shouldBe None
      val setter = ExecutorLimits.offered(runtime, configured).get
      setter.maximumMoves shouldBe false
      setter.maximum(64)
      setter.minimum(16)
      runtime.settings shouldBe ((16, 199))
    } finally runtime.stop()
  }

  it("offers nothing where neither works") {
    ExecutorLimits.fields(new Object, configured) shouldBe None
    ExecutorLimits.offered(new Object, configured) shouldBe None
  }

  it("doesn't move the limits any more after they were restored") {
    val conf = new SparkConf(false)
      .setMaster("local-cluster[1,1,1024]")
      .setAppName("limits")
      .set("spark.dynamicAllocation.enabled", "true")
      .set("spark.dynamicAllocation.shuffleTracking.enabled", "true")
      .set("spark.dynamicAllocation.minExecutors", "3")
      .set("spark.dynamicAllocation.maxExecutors", "9")
    val context = new SparkContext(conf)
    try {
      val limits  = ExecutorLimits.of(context).get
      val manager = context.executorAllocationManager.get
      def now = Seq("minNumExecutors", "maxNumExecutors").map { name =>
        val field = manager.getClass.getDeclaredField(name)
        field.setAccessible(true)
        field.getInt(manager)
      }
      limits.set(Range(1, 5))
      now shouldBe Seq(1, 5)
      limits.restore()
      limits.set(Range(1, 5))
      now shouldBe Seq(3, 9)
    } finally context.stop()
  }

  it("keeps every range inside the configured one") {
    Range(0, 0).within(Range(2, 10)) shouldBe Range(2, 2)
    Range(50, 60).within(Range(2, 10)) shouldBe Range(10, 10)
    Range(0, 0).within(Range(0, 10)) shouldBe Range(0, 1)
  }
}

object ExecutorLimitsSpec {
  private[openivm] class Manager(low: Int, high: Int) {
    private var minNumExecutors = low
    private var maxNumExecutors = high
    def limits: (Int, Int)      = synchronized((minNumExecutors, maxNumExecutors))
    def read(from: (Int, Int)): Unit = synchronized {
      minNumExecutors = from._1
      maxNumExecutors = from._2
    }
  }

  private[openivm] class Runtime(low: Int, high: Int) {
    @volatile var settings: (Int, Int) = (low, high)
    val manager                        = new Manager(low, high)
    private val rounds = new Thread(() =>
      try while (true) { manager.read(settings); Thread.sleep(50L) }
      catch { case _: InterruptedException => () }
    )
    rounds.start()
    def updateMinExecutors(executors: Int): Unit = settings = (executors, settings._2)
    def stop(): Unit                             = rounds.interrupt()
  }
}
