package org.openivm.spark.commands

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.openivm.spark.testkit.TestPools

import scala.concurrent.{Await, Future}
import scala.concurrent.duration._

class AnyRowsLimitConcurrencySpec extends AnyRowsLimitFixture("any-rows-limit-concurrency") {
  private val budget = 120.seconds

  it("creates at the captured source version when another session changes every qualifying row") {
    val src  = new Source("arlc_create")
    val view = "arlc_create_mv"
    src.append("(1,1,true),(2,2,true),(3,3,true)")
    val cut    = src.version
    val writer = spark.newSession()
    val fired  = new AtomicBoolean(false)
    TestPools.withPool(1) { implicit ec =>
      CommandConcurrencyInjection.withBeforeCreateDataWrite {
        if (fired.compareAndSet(false, true))
          Await.result(Future(writer.sql(s"UPDATE ${src.ref} SET v = v + 10").collect()), budget)
      } { create(view, s"${src.body(src.ref)} LIMIT 2") }
    }
    fired.get() shouldBe true
    check(view, 2, src, cut)
    refreshMv(view)
    check(view, 2, src, src.version)
  }

  it("publishes two distinct, complete cuts when a source writer and a second refresh overlap the first") {
    val src   = new Source("arlc_writers")
    val view  = "arlc_writers_mv"
    val child = "arlc_writers_counts"
    src.append("(1,1,true),(2,1,true),(3,1,true),(4,1,true)")
    create(view, s"${src.body(src.ref)} LIMIT 3")
    val counts = s"SELECT v, COUNT(*) AS n FROM $view GROUP BY v"
    create(child, counts)
    spark.sql(s"UPDATE ${src.ref} SET v = 2")
    val firstCut = src.version
    val writer   = spark.newSession()
    val second   = spark.newSession()
    val fired    = new AtomicBoolean(false)
    val key      = s"default.$view"
    TestPools.withPool(2) { implicit ec =>
      val next = RefreshMutex.withLock(key) {
        val thread  = new AtomicReference[Thread]()
        val started = new CountDownLatch(1)
        val waiting = Future {
          thread.set(Thread.currentThread())
          started.countDown()
          second.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        }
        started.await(budget.toSeconds, TimeUnit.SECONDS) shouldBe true
        val deadline = budget.fromNow
        while (!RefreshMutex.hasQueuedThread(key, thread.get()) && !waiting.isCompleted && deadline.hasTimeLeft())
          Thread.sleep(10L)
        RefreshMutex.hasQueuedThread(key, thread.get()) shouldBe true
        CommandConcurrencyInjection.withAfterRefreshCollect {
          if (fired.compareAndSet(false, true))
            Await.result(Future(writer.sql(s"UPDATE ${src.ref} SET v = 3").collect()), budget)
        } { refreshMv(view) }
        fired.get() shouldBe true
        check(view, 3, src, firstCut)
        waiting
      }
      Await.result(next, budget)
    }
    check(view, 3, src, src.version)
    refreshMv(child)
    assertMvCorrect(child, counts)
    val settled = mvDataVersion(view) -> mvDataVersion(child)
    refreshMv(view)
    refreshMv(child)
    (mvDataVersion(view) -> mvDataVersion(child)) shouldBe settled
  }
}
