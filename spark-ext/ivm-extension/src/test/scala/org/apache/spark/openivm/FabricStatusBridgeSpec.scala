package org.apache.spark.openivm

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FabricCommandBridge, FabricStatusBridge}
import org.openivm.spark.streaming.StreamingTableTestFixture
import org.scalatest.funspec.AnyFunSpec

import scala.jdk.CollectionConverters._

class FabricStatusBridgeSpec extends AnyFunSpec with StreamingTableTestFixture {
  private def checkPoll(sql: String)(poll: => FabricCommandBridge.Result): Unit = {
    val context = spark.sparkContext
    val events  = new AtomicInteger()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case _: SparkListenerSQLExecutionStart | _: SparkListenerSQLExecutionEnd => events.incrementAndGet()
        case _                                                                   => ()
      }
    }
    context.listenerBus.waitUntilEmpty(10000L)
    context.addSparkListener(listener)
    try {
      val expected = spark.sql(sql)
      val rows     = expected.collect().toSeq
      context.listenerBus.waitUntilEmpty(10000L)
      events.getAndSet(0) should be > 0
      for (_ <- 1 to 3) {
        val result = poll
        result.getSchemaJson shouldBe expected.schema.json
        result.getRows.asScala.toSeq shouldBe rows
      }
      context.listenerBus.waitUntilEmpty(10000L)
      events.get() shouldBe 0
    } finally context.removeSparkListener(listener)
  }

  it("returns SHOW status and paged events without SQL execution events") {
    spark.sql("OPENIVM INSIGHTS BEGIN REQUEST 'fpoll' RUN 'run' NODE 'model.poll'").collect()
    try {
      def page(after: Long) = FabricStatusBridge.showOpenIvmInsights(spark, "fpoll", after, 1).getRows
      val schema            = spark.sql("SHOW OPENIVM INSIGHTS FOR REQUEST 'fpoll' AFTER 0 LIMIT 1").schema
      val first             = page(0L)
      spark.sql("OPENIVM INSIGHTS END REQUEST 'fpoll' STATUS SUCCEEDED").collect()
      val complete = spark.sql("SHOW OPENIVM INSIGHTS FOR REQUEST 'fpoll' AFTER 0 LIMIT 100").collect().tail
      complete.length should be > 1
      val pages = complete.tail.scanLeft(first) { (previous, _) =>
        page(previous.get(0).getLong(schema.fieldIndex("next_sequence")))
      }
      val sequence = schema.fieldIndex("sequence")
      pages.map(_.get(1).getLong(sequence)).toSeq shouldBe complete.map(_.getLong(sequence)).toSeq
      val end = pages.last.get(0).getLong(schema.fieldIndex("next_sequence"))
      page(end).size() shouldBe 1
      for (after <- Seq(0L, first.get(0).getLong(schema.fieldIndex("next_sequence")), end))
        checkPoll(s"SHOW OPENIVM INSIGHTS FOR REQUEST 'fpoll' AFTER $after LIMIT 1") {
          FabricStatusBridge.showOpenIvmInsights(spark, "fpoll", after, 1)
        }
    } finally spark.sql("OPENIVM INSIGHTS RELEASE REQUEST 'fpoll'").collect()
  }

  it("returns targeted SHOW rows without SQL execution events and rejects catalog enumeration") {
    createSource("fpoll_source")
    appendRows("fpoll_source", "(1, 'one', 'p')")
    val run = createStreaming(
      "fpoll_target",
      readStream("fpoll_source"),
      "SELECT id, value, part FROM STREAM fpoll_source",
      options = Map("trigger" -> "availableNow")
    )
    spark.streams.get(run.queryId.get).awaitTermination(30000L) shouldBe true
    checkPoll("SHOW STREAMING TABLES IN `default` LIKE 'fpoll_target'") {
      FabricStatusBridge.showStreamingTables(spark, "`default`", "fpoll_target")
    }
    checkPoll("SHOW STREAMING TABLES LIKE 'fpoll_missing'") {
      FabricStatusBridge.showStreamingTables(spark, null, "fpoll_missing")
    }
    for (pattern <- Seq("fpoll_*", "fpoll.target", "`fpoll_target`", "one|two"))
      intercept[IllegalArgumentException](FabricStatusBridge.showStreamingTables(spark, null, pattern))
  }
}
