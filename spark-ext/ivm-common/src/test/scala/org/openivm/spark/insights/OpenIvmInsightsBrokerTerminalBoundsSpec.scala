package org.openivm.spark.insights

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.insights.OpenIvmInsightsContract.{CaptureStatus, FailureCode, RequestStatus}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.jdk.CollectionConverters._

class OpenIvmInsightsBrokerTerminalBoundsSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private val queueCapacity       = 32
  private val warehouse =
    new File(s"target/test-warehouse-insights-terminal-bounds-${UUID.randomUUID().toString.take(8)}")

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("OpenIvmInsightsBrokerTerminalBoundsSpec")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.scheduler.listenerbus.eventqueue.shared.capacity", queueCapacity.toString)
      .config(OpenIvmInsightsContract.ConfigPrefix + "maxCaptures", "1")
      // request_started fits exactly; request_succeeded does not.
      .config(OpenIvmInsightsContract.MaxFieldBytesKey, "15")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      delete(warehouse)
    } finally super.afterAll()
  }

  describe("built-in terminal event bounds") {
    it("bounds completion workers and releases metric state while the listener is stalled") {
      val sc     = spark.sparkContext
      val resume = new CountDownLatch(1)
      val stalled = new SparkListener {
        override def onJobEnd(event: SparkListenerJobEnd): Unit = {
          resume.await(20, TimeUnit.SECONDS)
          ()
        }
      }
      sc.addSparkListener(stalled)
      try {
        sc.parallelize(Seq(1), 1).count()
        for (id <- Seq("drain-a", "drain-b")) {
          OpenIvmInsightsBroker.begin(spark, id, "run", "node")
          OpenIvmInsightsBroker.end(spark, id, succeeded = true)
          OpenIvmInsightsBroker.release(spark, id)
        }
        Thread.getAllStackTraces.keySet.asScala.count(_.getName.startsWith("openivm-insights-end")) should be <= 1
        OpenIvmInsightsBroker.activeMetricRequestCount(spark) shouldBe 0
      } finally {
        resume.countDown()
        sc.removeSparkListener(stalled)
      }
    }

    it("reposts after a dropped listener barrier without waiting for another END") {
      val sc                            = spark.sparkContext
      val parked                        = new CountDownLatch(1)
      val resume                        = new CountDownLatch(1)
      val drained                       = new CountDownLatch(1)
      def terminal(id: String): Boolean = OpenIvmInsightsBroker.page(spark, id, 0L, 1).status.terminal

      OpenIvmInsightsBroker.begin(spark, "lost-cut", "run", "node")
      try {
        OpenIvmRequestMetricsCollector.postListenerBarrier(sc) {
          parked.countDown()
          resume.await(15, TimeUnit.SECONDS)
          ()
        }
        parked.await(3, TimeUnit.SECONDS) shouldBe true
        for (_ <- 1 to queueCapacity) OpenIvmRequestMetricsCollector.postListenerBarrier(sc)(drained.countDown())
        OpenIvmInsightsBroker.end(spark, "lost-cut", succeeded = true)
        resume.countDown()
        drained.await(3, TimeUnit.SECONDS) shouldBe true
        val caughtUp = new CountDownLatch(1)
        OpenIvmRequestMetricsCollector.postListenerBarrier(sc)(caughtUp.countDown())
        caughtUp.await(3, TimeUnit.SECONDS) shouldBe true
        terminal("lost-cut") shouldBe false
        OpenIvmInsightsBroker.release(spark, "lost-cut")

        // Stagger the deadlines: the second cut can only finish this early if the first deadline reposts it.
        Thread.sleep(2000L)
        OpenIvmInsightsBroker.begin(spark, "next-cut", "run", "node")
        OpenIvmInsightsBroker.end(spark, "next-cut", succeeded = true)
        val waitUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(4)
        while (!terminal("next-cut") && System.nanoTime() < waitUntil) Thread.sleep(10L)
        withClue("healthy queued END did not complete before its own deadline: ") {
          terminal("next-cut") shouldBe true
        }
        OpenIvmInsightsBroker.release(spark, "next-cut")

        OpenIvmInsightsBroker.begin(spark, "lost-cut", "run", "node")
        OpenIvmInsightsBroker.end(spark, "lost-cut", succeeded = true)
        terminal("lost-cut") shouldBe true
      } finally {
        resume.countDown()
        Seq("lost-cut", "next-cut").foreach(OpenIvmInsightsBroker.release(spark, _))
      }
    }

    it("degrades the capture without failing END and still restores context") {
      val context = spark.sparkContext
      context.setLocalProperty(OpenIvmInsightsContract.RequestIdProperty, "outer-request")
      context.setLocalProperty(OpenIvmInsightsContract.RunIdProperty, "outer-run")
      context.setLocalProperty(OpenIvmInsightsContract.DbtNodeIdProperty, "outer-node")

      OpenIvmInsightsBroker.begin(spark, "bounded", "run-bounded", "node-bounded")
      noException should be thrownBy {
        OpenIvmInsightsBroker.end(spark, "bounded", succeeded = true)
      }

      context.getLocalProperty(OpenIvmInsightsContract.RequestIdProperty) shouldBe "outer-request"
      context.getLocalProperty(OpenIvmInsightsContract.RunIdProperty) shouldBe "outer-run"
      context.getLocalProperty(OpenIvmInsightsContract.DbtNodeIdProperty) shouldBe "outer-node"

      val page = OpenIvmInsightsBroker.page(spark, "bounded", 0L, 100)
      page.status.captureStatus shouldBe CaptureStatus.Degraded
      page.status.requestStatus shouldBe Some(RequestStatus.Succeeded)
      page.status.code shouldBe Some(FailureCode.EmitFailed)
      page.status.terminal shouldBe true

      OpenIvmInsightsBroker.release(spark, "bounded")
    }
  }

  private def delete(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(delete))
    file.delete()
    ()
  }
}
