package org.openivm.spark.common.rocksdb

import java.io.File
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

/** dbt creates the streams that read one upstream stream concurrently. With synchronous state sync, a CREATE waits for
  * a publication that can queue behind others for minutes before it starts its writer. A sibling CREATE must still be
  * admitted to the upstream's lifecycle guard meanwhile, so that wait cannot fail it, while the upstream's own lifecycle
  * still excludes both (#531).
  */
class StreamingSiblingAdmissionSpec extends IvmParitySpecBase("stream-sibling-admission") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                       -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey              -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey      -> new File(warehouseDir, "archive").toURI.toString,
    FeatureGate.StreamingLifecycleAdmissionTimeoutKey -> "10s"
  )

  override def afterAll(): Unit =
    try {
      OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
      if (spark != null) spark.streams.active.foreach(_.stop())
    } finally super.afterAll()

  private def create(name: String, query: String): Unit = {
    val id = spark.sql(s"CREATE STREAMING TABLE $name AS $query").head().getAs[String]("query_id")
    Option(spark.streams.get(id)).foreach(_.processAllAvailable())
  }

  private def ids(table: String): Seq[Int] = spark.table(table).collect().map(_.getInt(0)).sorted.toSeq

  it("admits a sibling of one upstream stream while another sibling's CREATE waits for its publication") {
    sql("CREATE TABLE ssa_src (id INT) USING DELTA")
    sql("INSERT INTO ssa_src VALUES (1), (2)")
    create("ssa_up", "SELECT id FROM STREAM ssa_src")
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val armed   = new AtomicBoolean(true)
    OpenIvmStateSync.setBeforeCaptureHookForTesting { () =>
      if (armed.compareAndSet(true, false)) {
        entered.countDown()
        release.await(3, TimeUnit.MINUTES)
      }
      ()
    }
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
    try {
      val first = Future(create("ssa_a", "SELECT id + 1 AS id FROM STREAM ssa_up"))
      entered.await(3, TimeUnit.MINUTES) shouldBe true
      val second = Future(create("ssa_b", "SELECT id + 2 AS id FROM STREAM ssa_up"))
      // Past the admission timeout, the sibling has still not failed: it was admitted while the publication waited.
      Thread.sleep(15000L)
      second.value.flatMap(_.failed.toOption).map(_.toString) shouldBe None
      // The upstream's own lifecycle still excludes the streams that read it.
      intercept[Exception](
        sql("CREATE STREAMING TABLE ssa_up AS SELECT id FROM STREAM ssa_src").collect()
      ).getMessage should include("could not acquire the lifecycle guard")
      release.countDown()
      Await.result(first, 3.minutes)
      Await.result(second, 3.minutes)
    } finally {
      release.countDown()
      OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
      pool.shutdownNow()
    }
    ids("ssa_a") shouldBe Seq(2, 3)
    ids("ssa_b") shouldBe Seq(3, 4)
  }
}
