package org.openivm.spark.commands

import org.apache.spark.sql.types.StructType
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

class CdfNetChangeMemoSpec extends AnyFunSpec with Matchers {
  it("shares a running probe with another refresh using the same Delta versions") {
    val source  = CdfNetChangeMemo.Source("/backing", UUID.randomUUID().toString, StructType(Nil), None)
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val probes  = new AtomicInteger()

    def caller(): FutureTask[Boolean] = new FutureTask[Boolean](new Callable[Boolean] {
      override def call(): Boolean = CdfNetChangeMemo.getOrCompute(source, 1, 2) {
        probes.incrementAndGet()
        started.countDown()
        assert(release.await(10, TimeUnit.SECONDS))
        false
      }
    })

    val first  = caller()
    val second = caller()
    val waiter = new Thread(second)
    new Thread(first).start()
    try {
      started.await(10, TimeUnit.SECONDS) shouldBe true
      waiter.start()
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (waiter.getState != Thread.State.WAITING && probes.get() == 1 && System.nanoTime() < deadline) {
        Thread.sleep(1)
      }
      waiter.getState shouldBe Thread.State.WAITING
      probes.get() shouldBe 1
    } finally release.countDown()

    first.get(10, TimeUnit.SECONDS) shouldBe false
    second.get(10, TimeUnit.SECONDS) shouldBe false
  }

  it("allows retry after a failed probe") {
    val source = CdfNetChangeMemo.Source("/backing", UUID.randomUUID().toString, StructType(Nil), None)
    intercept[IllegalStateException] {
      CdfNetChangeMemo.getOrCompute(source, 1, 2)(throw new IllegalStateException("probe failed"))
    }
    CdfNetChangeMemo.getOrCompute(source, 1, 2)(true) shouldBe true
  }
}
