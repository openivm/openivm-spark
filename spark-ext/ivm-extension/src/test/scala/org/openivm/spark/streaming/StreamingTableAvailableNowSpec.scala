package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.scalatest.concurrent.Eventually
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.time.{Millis, Seconds, Span}

import java.util.concurrent.atomic.AtomicReference

class StreamingTableAvailableNowSpec extends AnyFunSpec with StreamingTableTestFixture with Eventually {

  describe("AvailableNow trigger") {
    it("runs a native Delta stream asynchronously and leaves its checkpoint-owned table query visible to SHOW") {
      val source = "strt_available_source"
      val target = "strt_available_target"
      createSource(source)
      appendRows(source, "(1, 'first', 'p'), (2, 'second', 'p')")

      val status = createStreaming(
        target,
        readStream(source),
        s"SELECT id, value, part FROM STREAM $source",
        options = Map("trigger" -> "availableNow")
      )

      status.status shouldBe "initializing"
      eventually(timeout(Span(90, Seconds)), interval(Span(100, Millis))) {
        assertBagEqual(
          target,
          "SELECT 1 AS id, 'first' AS value, 'p' AS part UNION ALL SELECT 2, 'second', 'p'"
        )
      }
      val shown = StreamingTableManager.show(spark, None).find(_.tableName == status.tableName).get
      shown.queryId shouldBe status.queryId
      shown.lastFailure shouldBe None
    }

    it("sizes a fresh Delta snapshot in the batch session unless the caller sets its partition count") {
      val key      = "spark.databricks.delta.snapshotPartitions"
      val original = spark.conf.getOption(key)
      val left     = "strt_sizing_left"
      val right    = "strt_sizing_right"
      createSource(left)
      createSource(right)
      appendRows(left, "(1, 'same', 'p'), (1, 'same', 'p')")
      appendRows(right, "(1, 'same', 'p'), (2, 'other', 'q')")

      def configure(value: Option[String]): Unit = value.fold(spark.conf.unset(key))(v => spark.conf.set(key, v))

      def check(target: String, caller: Option[String], expected: String): Unit = {
        configure(caller)
        val observed = new AtomicReference[(Option[String], Option[String])]()
        StreamingDeltaReset.beforeBatchWriteForTesting =
          _ => observed.set(SparkSession.active.conf.getOption(key) -> spark.conf.getOption(key))
        val status = createStreaming(
          target,
          readStream(left).union(readStream(right)),
          s"SELECT * FROM STREAM $left UNION ALL SELECT * FROM STREAM $right",
          options = Map("trigger" -> "availableNow")
        )
        Option(StreamingTableRegistry.queryById(spark, status.queryId.get).get)
          .foreach(_.awaitTermination(90000L) shouldBe true)
        observed.get() shouldBe (Some(expected) -> caller)
        spark.conf.getOption(key) shouldBe caller
        assertBagEqual(target, s"SELECT * FROM $left UNION ALL SELECT * FROM $right")
      }

      val previousHook = StreamingDeltaReset.beforeBatchWriteForTesting
      try {
        check("strt_sizing_auto", None, "1")
        check("strt_sizing_override", Some("3"), "3")
      } finally {
        StreamingDeltaReset.beforeBatchWriteForTesting = previousHook
        configure(original)
      }
    }
  }
}
