package org.openivm.spark.common.rocksdb

import java.io.File
import java.sql.Timestamp
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.commands.RefreshEvidence
import org.openivm.spark.common.{FeatureGate, RefreshSqlLogAsyncFlusher, RefreshSqlLogRow}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** As production runs state sync: the query log on, the refresh profile off, and a local state root outside the
  * warehouse, so the generation that already covers a request acknowledges it. A command's refresh evidence is
  * published with the state that command changed, and a no-op refresh's waits for a later publication.
  */
class RefreshEvidenceDurabilitySpec extends IvmParitySpecBase("refresh-evidence-durability") with CdfMode {
  private val state  = new File(s"$warehouseDir-state")
  private val remote = new File(s"$warehouseDir-remote")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> state.getPath,
    FeatureGate.QueryLogEnabledKey       -> "true",
    // These cases leave a no-op refresh's evidence to the end of the application; SharedListenerQueueSpec covers its
    // publication by a root without commands.
    FeatureGate.StateSyncEvidenceTailDelayKey -> "-1",
    // A later application resolves the view through the catalog.
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  override def afterAll(): Unit =
    try super.afterAll()
    finally Seq(state, remote).foreach(deleteDir)

  private val json = new ObjectMapper()

  /** The evidence of each operation on `view`, in order. */
  private def evidence(view: String): Seq[JsonNode] =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.collect {
      case row if row.getAs[String]("view_name").split('.').last == view => json.readTree(row.getAs[String]("detail"))
    }

  private def commits: Seq[String] =
    Option(new File(remote, ".openivm-state-sync/commits").list()).toSeq.flatten.filter(_.endsWith(".commit")).sorted

  /** A driver whose local state is gone, so its next command restores the newest published generation. */
  private def newDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  it(
    "publishes a command's evidence with the state it acknowledges, and loses only a no-op refresh's to a lost driver"
  ) {
    val mv       = "rqd_lost_mv"
    val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()
    sql("CREATE TABLE rqd_lost_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rqd_lost_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM rqd_lost_src GROUP BY k")
    sql("INSERT INTO rqd_lost_src VALUES (1, 1), (3, 30)")
    refreshMv(mv)
    val acknowledged = evidence(mv)
    acknowledged.map(_.get("operation").asText()) shouldBe Seq("create", "refresh")

    val published = commits
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    try refreshMv(mv)
    finally OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    // Its only writes are diagnostic, so the generation that already covers it acknowledges it.
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    evidence(mv) should have size 3

    newDriver()
    evidence(mv) shouldBe acknowledged
    sql(s"VERIFY MATERIALIZED VIEW $mv").head().getAs[String]("status") shouldBe "PASS"
  }

  /** An aggregate over `<prefix>_src` whose last refresh, a no-op, the generation of the refresh before it acknowledges.
    * Returns the view, the commits and its evidence, the no-op's last.
    */
  private def acknowledgedNoOp(prefix: String): (String, Seq[String], Seq[JsonNode]) = {
    val mv = s"${prefix}_mv"
    sql(s"CREATE TABLE ${prefix}_src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM ${prefix}_src GROUP BY k")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 1), (3, 30)")
    refreshMv(mv)
    val published = commits
    refreshMv(mv)
    commits shouldBe published
    (mv, published, evidence(mv))
  }

  it("publishes a no-op refresh's evidence when the application ends, and nothing when no evidence waits") {
    val (mv, published, recorded) = acknowledgedNoOp("rqd_end")
    stopSpark()
    commits should have size (published.size + 1L)

    newDriver()
    startSpark(extraSparkConf)
    evidence(mv) shouldBe recorded
    // As a later application reads it, by the refresh's id.
    val noOp = recorded.last.get("refresh_id").asText()
    json.readTree(RefreshEvidence.evidence(spark, mv, noOp)) shouldBe recorded.last
    sql(s"VERIFY MATERIALIZED VIEW $mv AT REFRESH '$noOp'").head().getAs[String]("status") shouldBe "PASS"

    // A refresh's own publication carries its evidence, so the query log rows that follow it publish nothing more.
    sql("INSERT INTO rqd_end_src VALUES (2, 2)")
    refreshMv(mv)
    val refreshed = commits
    restartSpark(extraSparkConf)
    commits shouldBe refreshed
  }

  it("publishes it from the JVM shutdown hook too, where no session is active") {
    val (mv, published, recorded) = acknowledgedNoOp("rqd_hook")
    val drainMs                   = FeatureGate.stateSyncDrainTimeoutMs(spark)
    // As the hook runs before Spark stops: on a thread of its own, with no active or default session.
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val hook: Runnable = () => {
      try OpenIvmStateSync.drainAtSessionEnd(None, drainMs)
      finally OpenIvmStateSync.releaseWriterLeases(None)
      ()
    }
    val thread = new Thread(hook)
    thread.start()
    thread.join()
    commits should have size (published.size + 1L)
    stopSpark()
    commits should have size (published.size + 1L)

    newDriver()
    startSpark(extraSparkConf)
    evidence(mv) shouldBe recorded
  }

  it("leaves it unpublished when the drain has no time left for it") {
    val (mv, published, recorded) = acknowledgedNoOp("rqd_late")
    OpenIvmStateSync.drainAtSessionEnd(Some(spark.sparkContext.applicationId), 0L)
    commits shouldBe published
    stopSpark()
    commits shouldBe published

    newDriver()
    startSpark(extraSparkConf)
    evidence(mv) shouldBe recorded.init
  }

  it("keeps the last generation when the query log cannot write its pending rows within the drain") {
    val (mv, published, recorded) = acknowledgedNoOp("rqd_park")
    val pending = RefreshSqlLogRow(
      "rqd_park_log",
      mv,
      new Timestamp(System.currentTimeMillis()),
      0,
      0,
      "refresh",
      "rewritten_stmt",
      "other",
      0L,
      "SELECT 1"
    )
    val parked   = new CountDownLatch(1)
    val release  = new CountDownLatch(1)
    val captures = new AtomicInteger(0)
    RefreshSqlLogAsyncFlusher.beforeWriteForTesting = rows =>
      if (rows.contains(pending)) {
        parked.countDown()
        release.await(60, TimeUnit.SECONDS)
        ()
      }
    OpenIvmStateSync.setBeforeCaptureHookForTesting(() => { captures.incrementAndGet(); () })
    try {
      RefreshSqlLogAsyncFlusher.submit(spark, Seq(pending))
      parked.await(10, TimeUnit.SECONDS) shouldBe true
      OpenIvmStateSync.drainAtSessionEnd(Some(spark.sparkContext.applicationId), 5000L)
      captures.get() shouldBe 0
      commits shouldBe published
    } finally {
      release.countDown()
      RefreshSqlLogAsyncFlusher.beforeWriteForTesting = _ => ()
      OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
    }
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L) shouldBe true
    stopSpark()
    commits shouldBe published

    newDriver()
    startSpark(extraSparkConf)
    evidence(mv) shouldBe recorded.init
  }

  it("records and verifies a no-op refresh of a view over Delta inputs, which writes nothing") {
    val mv       = "rqd_input_mv"
    val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()
    sql("CREATE TABLE rqd_input_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rqd_input_src VALUES (1, 10), (2, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT k, v FROM rqd_input_src WITH ('changeFeedMode'='cdf') WHERE v > 0"
    )
    sql("INSERT INTO rqd_input_src VALUES (3, 30)")
    refreshMv(mv)
    refreshMv(mv)
    val published = commits
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    try refreshMv(mv)
    finally OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    // Its query doesn't read the clock, so its catalog row stays as it was and its only writes are diagnostic.
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    val noOp = evidence(mv).last
    noOp.get("outcome").asText() shouldBe "no_pending_deltas"
    val refreshId = noOp.get("refresh_id").asText()
    sql(s"VERIFY MATERIALIZED VIEW $mv AT REFRESH '$refreshId'").head().getAs[String]("status") shouldBe "PASS"
    assertMvCorrect(mv, "SELECT k, v FROM rqd_input_src WHERE v > 0")
  }
}
