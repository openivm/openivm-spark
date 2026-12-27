package org.openivm.spark.common.rocksdb

import java.io.File
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd, SparkListenerJobStart}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** A listener that another library could add to Spark's shared listener queue. Held, it keeps the queue's thread, so
  * the events behind it wait and, once the queue is full, are dropped.
  */
class SharedQueueHold extends SparkListener {
  override def onJobStart(jobStart: SparkListenerJobStart): Unit = SharedQueueHold.holdAt("job")

  override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit = SharedQueueHold.holdAt("end")
}

object SharedQueueHold {
  @volatile private var at    = ""
  @volatile private var latch = new CountDownLatch(0)

  def arm(event: String): Unit = {
    latch = new CountDownLatch(1)
    at = event
  }

  def release(): Unit = {
    at = ""
    latch.countDown()
  }

  private def holdAt(event: String): Unit = if (at == event) { latch.await(300, TimeUnit.SECONDS); () }
}

/** The refresh evidence that a refresh with nothing to apply leaves unpublished reaches the published state, and the
  * writer lease is released, even while another library's listener holds Spark's shared listener queue: whether that
  * keeps the end of the application behind it or behind a backlog, or the queue fills and drops it. A platform stops the
  * driver soon after the application ends, and may stop it without one, so the evidence must not wait for either.
  */
class SharedListenerQueueSpec extends IvmParitySpecBase("shared-listener-queue") with CdfMode {
  private val state  = new File(s"$warehouseDir-state")
  private val remote = new File(s"$warehouseDir-remote")
  // Named as text, so the spec also runs on a build without the setting.
  private val tailDelayKey = "spark.openivm.stateSync.evidenceTailDelay"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> state.getPath,
    FeatureGate.QueryLogEnabledKey       -> "true",
    // Leaves that evidence to the end of the application, as the cases that hold the shared queue need.
    tailDelayKey -> "-1",
    // A later application resolves the view through the catalog.
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    // Registered at startup, so ahead of every listener that OpenIVM adds later.
    "spark.extraListeners"                                   -> classOf[SharedQueueHold].getName,
    "spark.scheduler.listenerbus.eventqueue.shared.capacity" -> "256"
  )

  override def afterAll(): Unit =
    try {
      SharedQueueHold.release()
      super.afterAll()
    } finally Seq(state, remote).foreach(deleteDir)

  private val json = new ObjectMapper()

  private def evidence(view: String): Seq[JsonNode] =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.collect {
      case row if row.getAs[String]("view_name").split('.').last == view => json.readTree(row.getAs[String]("detail"))
    }

  private def commits: Seq[String] =
    Option(new File(remote, ".openivm-state-sync/commits").list()).toSeq.flatten.filter(_.endsWith(".commit")).sorted

  // By name: once the suite has published more generations than it retains, each new one retires the oldest.
  private def committedSince(published: Seq[String]): Seq[String] = commits.filterNot(published.toSet)

  private def newestLease =
    Some(remote.toPath.toAbsolutePath).flatMap { root =>
      val store =
        new StateSyncWriterLease.LocalStore(root.resolve(".openivm-state-sync").resolve(StateSyncWriterLease.Folder))
      store
        .sequences()
        .sorted
        .lastOption
        .flatMap(sequence => store.read(sequence).map(StateSyncWriterLease.decode(_, sequence, root.toString)))
    }

  private def leaseReleased: Boolean = newestLease.exists(!_.held)

  /** Restarts the application with `conf` over the suite's. */
  private def restartWith(conf: (String, String)*): Unit = {
    stopSpark()
    startSpark(extraSparkConf ++ conf)
  }

  /** A driver whose local state is gone, so its next command restores the newest published generation. */
  private def newDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  /** A view whose last refresh had nothing to apply: its name, the commits published before that refresh, and its ID. */
  private def refreshedWithNothingToApply(prefix: String, async: Boolean = false): (String, Seq[String], String) = {
    // After a case that failed while its application stopped.
    if (spark == null) startSpark(extraSparkConf)
    val mv = s"${prefix}_mv"
    sql(s"CREATE TABLE ${prefix}_src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM ${prefix}_src GROUP BY k")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 1), (3, 30)")
    refreshMv(mv)
    val published = commits
    // Synchronously, a refresh with nothing to apply writes only its evidence, which it does not publish.
    refreshMv(mv)
    if (!async) committedSince(published) shouldBe empty
    (mv, published, evidence(mv).last.get("refresh_id").asText())
  }

  private def verifiedByNewDriver(mv: String, refreshId: String): Unit = {
    newDriver()
    startSpark(extraSparkConf)
    sql(s"VERIFY MATERIALIZED VIEW $mv AT REFRESH '$refreshId'").head().getAs[String]("status") shouldBe "PASS"
  }

  private def endWithSharedQueueHeld(prefix: String)(hold: => Unit): Unit = {
    val (mv, published, noOp) = refreshedWithNothingToApply(prefix)
    hold
    val stopping = new Thread(() => stopSpark())
    stopping.setDaemon(true)
    stopping.start()
    try {
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
      while ((committedSince(published).isEmpty || !leaseReleased) && System.nanoTime() < deadline) Thread.sleep(100L)
      withClue("the end of the application must not wait for the held shared queue: ") {
        committedSince(published) should have size 1L
        leaseReleased shouldBe true
      }
    } finally {
      SharedQueueHold.release()
      stopping.join(TimeUnit.SECONDS.toMillis(120))
    }
    verifiedByNewDriver(mv, noOp)
  }

  /** The evidence reaches the published state soon after the refresh, with no other command and an application end that
    * publishes nothing, as when a platform stops the driver without one.
    */
  private def publishedWithoutAnotherCommand(prefix: String, async: Boolean): Unit = {
    restartWith(
      FeatureGate.StateSyncAsyncEnabledKey -> async.toString,
      FeatureGate.StateSyncDrainTimeoutKey -> "0s",
      tailDelayKey                         -> "3s"
    )
    val (mv, _, noOp) = refreshedWithNothingToApply(prefix, async)
    awaitPublishedEvidence("the evidence of the last refresh must be published without another command: ")
    stopSpark()
    verifiedByNewDriver(mv, noOp)
  }

  private def awaitPublishedEvidence(clue: String): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
    while (OpenIvmStateBarrier.unpublishedEvidence(spark) && System.nanoTime() < deadline) Thread.sleep(100L)
    withClue(clue)(OpenIvmStateBarrier.unpublishedEvidence(spark) shouldBe false)
  }

  /** Runs `body` on another thread and reports whether it finished within `seconds`. */
  private def finishes(seconds: Int)(body: => Unit): Boolean = {
    val thread = new Thread(() => body)
    thread.setDaemon(true)
    thread.start()
    thread.join(TimeUnit.SECONDS.toMillis(seconds.toLong))
    !thread.isAlive
  }

  it("publishes and releases at the end of the application while a slow listener ahead of OpenIVM's holds it") {
    endWithSharedQueueHeld("slq_slow")(SharedQueueHold.arm("end"))
  }

  it("publishes and releases at the end of the application behind a shared queue backlog that does not fill it") {
    endWithSharedQueueHeld("slq_lag") {
      SharedQueueHold.arm("job")
      // A few events wait behind this job's held start, far fewer than the queue holds, and the end of the application
      // waits behind them.
      spark.range(0L, 16L, 1L, 2).count()
      ()
    }
  }

  it("publishes and releases at the end of the application that a full shared queue drops") {
    endWithSharedQueueHeld("slq_full") {
      SharedQueueHold.arm("job")
      // This job's own events, behind its held start, fill the queue, which then drops the end of the application.
      spark.range(0L, 1L << 14, 1L, 1024).count()
      ()
    }
  }

  it("publishes the evidence of a synchronous refresh with nothing to apply soon after it, without another command") {
    publishedWithoutAnotherCommand("slq_tail_sync", async = false)
  }

  it("publishes the evidence of an asynchronous refresh with nothing to apply soon after it, without another command") {
    publishedWithoutAnotherCommand("slq_tail_async", async = true)
  }

  it("publishes nothing, and takes no lease, once another application took the writer lease over") {
    restartWith(tailDelayKey -> "1s")
    val (mv, published, noOp) = refreshedWithNothingToApply("slq_lost")
    val receipts              = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    // A second driver whose clock reads this application's lease as expired takes it over.
    val successor = StateSyncWriterLeaseSpec.lease(
      remote.toPath.toAbsolutePath,
      "successor",
      60000L,
      () => System.currentTimeMillis() + 3600000L
    )
    successor.acquire(None)
    try {
      // Long past the delay, so the publication of that evidence had its chance.
      Thread.sleep(4000L)
      withClue("without the writer lease nothing is published, and the lease is not taken back: ") {
        receipts.asScala.filter(_.acknowledged) shouldBe empty
        committedSince(published) shouldBe empty
        newestLease.exists(lease => lease.held && lease.holder.applicationId == "successor") shouldBe true
        OpenIvmStateBarrier.unpublishedEvidence(spark) shouldBe true
      }
    } finally {
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
      successor.release()
    }
    // Once the other application lets the lease go, the end of this one publishes the evidence.
    stopSpark()
    verifiedByNewDriver(mv, noOp)
  }

  it("publishes the evidence once when the end of the application comes while its idle publication runs") {
    restartWith(tailDelayKey -> "1s")
    val (mv, published, noOp) = refreshedWithNothingToApply("slq_race")
    val captures              = new AtomicInteger(0)
    val capturing             = new CountDownLatch(1)
    val proceed               = new CountDownLatch(1)
    OpenIvmStateSync.setBeforeCaptureHookForTesting { () =>
      captures.incrementAndGet()
      capturing.countDown()
      proceed.await(120, TimeUnit.SECONDS)
      ()
    }
    val stopping = new Thread(() => stopSpark())
    stopping.setDaemon(true)
    try {
      withClue("the idle publication must begin: ")(capturing.await(30, TimeUnit.SECONDS) shouldBe true)
      stopping.start()
      // The end of the application waits for that publication rather than capturing alongside it.
      stopping.join(TimeUnit.SECONDS.toMillis(3))
      stopping.isAlive shouldBe true
      captures.get() shouldBe 1
    } finally {
      proceed.countDown()
      stopping.join(TimeUnit.SECONDS.toMillis(120))
      OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
    }
    captures.get() shouldBe 1
    committedSince(published) should have size 1L
    verifiedByNewDriver(mv, noOp)
  }

  it("neither publishes nor waits for the state root while a command holds it, and publishes once it is let go") {
    restartWith(tailDelayKey -> "1s")
    val (_, published, _) = refreshedWithNothingToApply("slq_hold")
    val holding           = new CountDownLatch(1)
    val letGo             = new CountDownLatch(1)
    val session           = spark
    val holder = new Thread(() =>
      OpenIvmStateBarrier.withMutation(session, writer = false) {
        holding.countDown()
        letGo.await(120, TimeUnit.SECONDS)
        ()
      }
    )
    holder.setDaemon(true)
    holder.start()
    try {
      holding.await(30, TimeUnit.SECONDS) shouldBe true
      Thread.sleep(3000L)
      // A capture queued behind the holder would also hold back this read, which queues behind any waiting capture.
      withClue("no capture may wait for the root while a command holds it: ") {
        finishes(5)(OpenIvmStateBarrier.withMutation(session, writer = false)(())) shouldBe true
      }
      committedSince(published) shouldBe empty
    } finally {
      letGo.countDown()
      holder.join(TimeUnit.SECONDS.toMillis(30))
    }
    awaitPublishedEvidence("once the root is let go, the evidence must be published: ")
    committedSince(published) should have size 1L
  }
}
