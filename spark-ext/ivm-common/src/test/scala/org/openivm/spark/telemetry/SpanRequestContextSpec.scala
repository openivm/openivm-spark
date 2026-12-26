package org.openivm.spark.telemetry

import java.io.File
import java.util.UUID
import java.util.concurrent.{Callable, ExecutorService, Executors, TimeUnit}

import org.apache.spark.sql.SparkSession
import org.openivm.spark.insights.OpenIvmInsightsBroker
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

/** dbt begins a request for a model with one statement and runs the model's statements with others. A shared driver can
  * run those on another thread, which may carry another model's request; a command's span still names its own (#531).
  */
class SpanRequestContextSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val root = new File(s"target/span-request-${UUID.randomUUID().toString.take(8)}").getAbsoluteFile

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("span-request-context")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", new File(root, "warehouse").getAbsolutePath)
      .getOrCreate()
  }

  override def afterAll(): Unit =
    try if (spark != null) spark.stop()
    finally super.afterAll()

  private def on[A](thread: ExecutorService)(body: => A): A =
    thread.submit(new Callable[A] { override def call(): A = body }).get(1, TimeUnit.MINUTES)

  it("names the request a dbt node began for a relation, whichever thread runs the relation's command") {
    val (first, second, idle) =
      (Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor())
    try {
      on(first)(
        OpenIvmInsightsBroker.begin(
          spark,
          "req-a",
          "run-1",
          "model.p.view_a",
          Some("materialized_view"),
          Some("lh.dbo.view_a")
        )
      )
      on(second)(
        OpenIvmInsightsBroker.begin(
          spark,
          "req-b",
          "run-1",
          "model.p.view_b",
          Some("streaming_table"),
          Some("lh.dbo.view_b")
        )
      )
      // The thread that began view_a's request runs view_b's command, and the reverse.
      on(first)(OpenIvmExecutionSpan.correlationFor(spark, "dbo.view_b")) shouldBe (Some("req-b") -> Some(
        "model.p.view_b"
      ))
      on(second)(OpenIvmExecutionSpan.correlationFor(spark, "`lh`.`dbo`.`view_a`")) shouldBe
        (Some("req-a") -> Some("model.p.view_a"))
      // A thread without a request, and a thread's own relation, name the relation's request.
      on(idle)(OpenIvmExecutionSpan.correlationFor(spark, "view_b")) shouldBe (Some("req-b") -> Some("model.p.view_b"))
      on(first)(OpenIvmExecutionSpan.correlationFor(spark, "dbo.view_a")) shouldBe (Some("req-a") -> Some(
        "model.p.view_a"
      ))
      // A relation no request targets keeps the thread's request.
      on(first)(OpenIvmExecutionSpan.correlationFor(spark, "dbo.other")) shouldBe (Some("req-a") -> Some(
        "model.p.view_a"
      ))
    } finally {
      on(first)(OpenIvmInsightsBroker.end(spark, "req-a", succeeded = true))
      on(second)(OpenIvmInsightsBroker.end(spark, "req-b", succeeded = true))
      Seq(first, second, idle).foreach(_.shutdownNow())
    }
  }

  it("names no other request for a relation that two running requests target") {
    val (first, second, idle) =
      (Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor())
    try {
      on(first)(
        OpenIvmInsightsBroker.begin(
          spark,
          "req-c",
          "run-2",
          "model.p.view_c",
          Some("materialized_view"),
          Some("dbo.view_c")
        )
      )
      on(second)(
        OpenIvmInsightsBroker.begin(
          spark,
          "req-d",
          "run-2",
          "model.q.view_c",
          Some("materialized_view"),
          Some("q.view_c")
        )
      )
      on(idle)(OpenIvmExecutionSpan.correlationFor(spark, "view_c")) shouldBe (None           -> None)
      on(first)(OpenIvmExecutionSpan.correlationFor(spark, "view_c")) shouldBe (Some("req-c") -> Some("model.p.view_c"))
      on(first)(OpenIvmExecutionSpan.correlationFor(spark, "q.view_c")) shouldBe (Some("req-d") -> Some(
        "model.q.view_c"
      ))
    } finally {
      on(first)(OpenIvmInsightsBroker.end(spark, "req-c", succeeded = true))
      on(second)(OpenIvmInsightsBroker.end(spark, "req-d", succeeded = true))
      Seq(first, second, idle).foreach(_.shutdownNow())
    }
  }
}
