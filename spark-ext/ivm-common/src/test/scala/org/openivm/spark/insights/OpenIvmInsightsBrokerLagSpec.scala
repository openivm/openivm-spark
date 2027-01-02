package org.openivm.spark.insights

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.insights.OpenIvmInsightsContract.{
  CaptureStatus,
  DetailField,
  EventDraft,
  EventType,
  FailureCode,
  Level,
  MvQueryHashDecision,
  Operation
}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable

class OpenIvmInsightsBrokerLagSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll with BeforeAndAfterEach {

  private var spark: SparkSession = _
  private val retained            = mutable.ArrayBuffer.empty[String]
  private val mapper              = new ObjectMapper()
  private val warehouse =
    new File(s"target/test-warehouse-insights-broker-lag-${UUID.randomUUID().toString.take(8)}")

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[4]")
      .appName("OpenIvmInsightsBrokerLagSpec")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config(OpenIvmInsightsContract.ConfigPrefix + "maxCaptures", "4")
      .getOrCreate()
  }

  override def afterEach(): Unit = {
    try {
      retained.reverseIterator.foreach { requestId =>
        val page = OpenIvmInsightsBroker.page(spark, requestId, 0L, 1000)
        if (page.status.captureStatus != CaptureStatus.Missing) {
          if (!page.status.terminal) OpenIvmInsightsBroker.end(spark, requestId, succeeded = false)
          OpenIvmInsightsBroker.release(spark, requestId)
        }
      }
      retained.clear()
      Seq(
        OpenIvmInsightsContract.RequestIdProperty,
        OpenIvmInsightsContract.RunIdProperty,
        OpenIvmInsightsContract.DbtNodeIdProperty
      ).foreach(spark.sparkContext.setLocalProperty(_, null))
    } finally super.afterEach()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      delete(warehouse)
    } finally super.afterAll()
  }

  describe("request completion with a lagging Spark listener") {
    it("returns from END while a listener lags, and completes the request with its metrics afterwards") {
      val caughtUp = new CountDownLatch(1)
      val slow = new SparkListener {
        override def onJobEnd(event: SparkListenerJobEnd): Unit = {
          caughtUp.await(4, TimeUnit.SECONDS)
          ()
        }
      }
      spark.sparkContext.addSparkListener(slow)
      try {
        OpenIvmInsightsBroker
          .begin(
            spark,
            "lagging",
            "run-lagging",
            "node-lagging",
            Some("materialized_view"),
            Some("analytics.lagging_mv")
          )
        retained += "lagging"
        spark.sparkContext.parallelize(1 to 8, 2).count() shouldBe 8L
        val late = new java.util.concurrent.FutureTask[Option[Long]](() => {
          spark.sparkContext.getLocalProperty(OpenIvmInsightsContract.RequestIdProperty) shouldBe "lagging"
          OpenIvmInsightsBroker.emit(spark)(event("late_operation"))
        })
        val producer = new Thread(late)
        val start    = System.nanoTime()
        OpenIvmInsightsBroker.end(spark, "lagging", succeeded = true)
        (System.nanoTime() - start) / 1000000L should be < 2000L
        spark.sparkContext.getLocalProperty(OpenIvmInsightsContract.RequestIdProperty) shouldBe null
        OpenIvmInsightsBroker.page(spark, "lagging", 0L, 100).status.terminal shouldBe false
        producer.start()
        late.get(2, TimeUnit.SECONDS) shouldBe None
        intercept[IllegalArgumentException] {
          OpenIvmInsightsBroker.annotateMvQueryHashDecision(
            spark,
            MvQueryHashDecision(
              "analytics.lagging_mv",
              "0123456789abcdef0123456789abcdef",
              "fedcba9876543210fedcba9876543210",
              MvQueryHashDecision.RebuildPolicy,
              MvQueryHashDecision.RebuildDecision,
              "query_hash_changed"
            ),
            Some("lagging")
          )
        }.getMessage should include(FailureCode.ActiveCaptureRequired)
        // A repeated END is no error, and one with another status still is.
        OpenIvmInsightsBroker.end(spark, "lagging", succeeded = true)
        intercept[IllegalArgumentException] {
          OpenIvmInsightsBroker.end(spark, "lagging", succeeded = false)
        }.getMessage should include(FailureCode.EndStatusConflict)
      } finally caughtUp.countDown()
      try {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (!OpenIvmInsightsBroker.page(spark, "lagging", 0L, 100).status.terminal && System.nanoTime() < deadline)
          Thread.sleep(20)
        val page = OpenIvmInsightsBroker.page(spark, "lagging", 0L, 100)
        page.status.captureStatus shouldBe CaptureStatus.Complete
        page.events.map(_.code) should not contain OpenIvmInsightsContract.Code.MvQueryHashDecisionAnnotated
        val event   = page.events.find(_.code == OpenIvmInsightsContract.Code.RegularSparkCompleted).get
        val metrics = mapper.readTree(event.detailsJson.get).path(DetailField.Metrics)
        metrics.path(OpenIvmInsightsContract.MetricField.TaskCount).asLong() shouldBe 2L
      } finally spark.sparkContext.removeSparkListener(slow)
    }

    it("keeps the ID of a request released while it ends until its events arrived") {
      val caughtUp = new CountDownLatch(1)
      val slow = new SparkListener {
        override def onJobEnd(event: SparkListenerJobEnd): Unit = {
          caughtUp.await(4, TimeUnit.SECONDS)
          ()
        }
      }
      def reserve(): Unit =
        OpenIvmInsightsBroker.begin(spark, "reused", "run-reused", "node-reused", None, None, detached = true)
      spark.sparkContext.addSparkListener(slow)
      try {
        (1 to 3).foreach { i =>
          val id = s"reserved-$i"
          OpenIvmInsightsBroker.begin(spark, id, "other-run", "other-node", None, None, detached = true)
          retained += id
        }
        begin("reused")
        // The second job's events wait behind the first job's end.
        (1 to 2).foreach(_ => spark.sparkContext.parallelize(1 to 8, 2).count() shouldBe 8L)
        OpenIvmInsightsBroker.end(spark, "reused", succeeded = true)
        OpenIvmInsightsBroker.release(spark, "reused")
        OpenIvmInsightsBroker.page(spark, "reused", 0L, 100).status.captureStatus shouldBe CaptureStatus.Missing
        intercept[IllegalArgumentException](reserve()).getMessage should include(FailureCode.CaptureExists)
        val next = "replacement-capture"
        OpenIvmInsightsBroker.begin(spark, next, "other-run", "other-node", None, None, detached = true)
        retained += next
        caughtUp.countDown()
        retained.filterNot(_ == "reused").foreach { id =>
          OpenIvmInsightsBroker.end(spark, id, succeeded = true)
          OpenIvmInsightsBroker.release(spark, id)
        }
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (OpenIvmInsightsBroker.activeMetricRequestCount(spark) > 0 && System.nanoTime() < deadline)
          Thread.sleep(20)
        reserve()
        OpenIvmInsightsBroker.end(spark, "reused", succeeded = true)
        val page = OpenIvmInsightsBroker.page(spark, "reused", 0L, 100)
        page.status.captureStatus shouldBe CaptureStatus.Complete
        val event = page.events.find(_.code == OpenIvmInsightsContract.Code.RegularSparkCompleted).get
        mapper.readTree(event.detailsJson.get).path(DetailField.Metrics).isMissingNode shouldBe true
      } finally {
        caughtUp.countDown()
        spark.sparkContext.removeSparkListener(slow)
      }
    }

    it("does not credit a queued job to a later generation after END times out") {
      val sc     = spark.sparkContext
      val resume = new CountDownLatch(1)
      val stalled = new SparkListener {
        override def onJobEnd(event: SparkListenerJobEnd): Unit = {
          resume.await(30, TimeUnit.SECONDS)
          ()
        }
      }
      def terminal() = {
        val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
        def page  = OpenIvmInsightsBroker.page(spark, "late-reuse", 0L, 100)
        while (!page.status.terminal && System.nanoTime() < until) Thread.sleep(20)
        val result = page
        result.status.terminal shouldBe true
        result
      }
      sc.addSparkListener(stalled)
      try {
        begin("late-reuse")
        (1 to 2).foreach(_ => sc.parallelize(Seq(1), 1).count() shouldBe 1L)
        OpenIvmInsightsBroker.end(spark, "late-reuse", succeeded = true)
        terminal()
        OpenIvmInsightsBroker.release(spark, "late-reuse")
        begin("late-reuse")
        resume.countDown()
        OpenIvmInsightsBroker.end(spark, "late-reuse", succeeded = true)
        val event = terminal().events.find(_.code == OpenIvmInsightsContract.Code.RegularSparkCompleted).get
        mapper.readTree(event.detailsJson.get).path(DetailField.Metrics).isMissingNode shouldBe true
      } finally {
        resume.countDown()
        sc.removeSparkListener(stalled)
      }
    }
  }

  private def begin(requestId: String): Unit = {
    OpenIvmInsightsBroker.begin(spark, requestId, s"run-$requestId", s"node-$requestId")
    retained += requestId
  }

  private def event(code: String): EventDraft =
    EventDraft(
      operation = Operation.Refresh,
      stage = "test",
      eventType = EventType.ActionCompleted,
      level = Level.Info,
      code = code,
      message = s"event $code",
      operationId = Some("test-operation"),
      materializedView = Some("default.test_mv"),
      status = Some("completed"),
      detailsJson = None,
      terminal = Some(false)
    )

  private def delete(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(delete))
    file.delete()
    ()
  }
}
