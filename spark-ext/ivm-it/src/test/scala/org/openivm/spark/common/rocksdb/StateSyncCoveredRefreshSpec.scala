package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.util.UUID
import java.util.concurrent.{CopyOnWriteArrayList, Executors}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

class StateSyncCoveredRefreshSpec extends IvmParitySpecBase("state-sync-covered") with CdfMode {
  private val tag    = UUID.randomUUID().toString.take(8)
  private val state  = new File(s"target/state-sync-covered-state-$tag").getAbsoluteFile
  private val remote = new File(s"target/state-sync-covered-remote-$tag").getAbsoluteFile

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> state.getPath,
    FeatureGate.ProfileRefreshKey        -> "true",
    // A maintenance pass that retires old manifests is a durable change of its own, published by the next command.
    OpenIvmRocksDBConf.MaintenanceIntervalKey -> "1h"
  )

  private val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()

  override def beforeAll(): Unit = {
    super.beforeAll()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
  }

  override def afterAll(): Unit =
    try OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    finally {
      super.afterAll()
      deleteDir(state)
      deleteDir(remote)
    }

  private def commits: Seq[String] =
    Option(new File(remote, ".openivm-state-sync/commits").list()).toSeq.flatten.filter(_.endsWith(".commit")).sorted

  /** A new driver: its local state is gone, so its first command restores the newest published generation. */
  private def newDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
  }

  private def views(prefix: String): Seq[(String, String)] = Seq(
    s"${prefix}_proj"  -> s"SELECT id, v FROM ${prefix}_src WHERE v > 5",
    s"${prefix}_agg"   -> s"SELECT k, SUM(v) AS s, COUNT(*) AS c FROM ${prefix}_src GROUP BY k",
    s"${prefix}_chain" -> s"SELECT k, s FROM ${prefix}_agg WHERE c > 0"
  )

  private def create(prefix: String): Seq[(String, String)] = {
    sql(s"CREATE TABLE ${prefix}_src (id INT, k INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 1, 10), (2, 2, 20)")
    views(prefix).foreach { case (name, query) => sql(s"CREATE MATERIALIZED VIEW $name AS $query") }
    views(prefix)
  }

  it("acknowledges no-op refreshes with the generation that already covers them") {
    val all = create("sscr_noop")
    sql("INSERT INTO sscr_noop_src VALUES (3, 1, 30)")
    all.foreach { case (name, _) => refreshMv(name) }
    val published = commits
    receipts.clear()
    all.foreach { case (name, _) => refreshMv(name) }
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    receipts.asScala.foreach(_.acknowledged shouldBe true)
    all.foreach { case (name, query) => assertMvCorrect(name, query) }
  }

  it("recovers a refresh whose publication was lost after it committed, from the generation before it") {
    val all = create("sscr_lost")
    sql("INSERT INTO sscr_lost_src VALUES (3, 1, 30)")
    val published = commits
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("driver lost"))
    try intercept[Exception](refreshMv("sscr_lost_proj"))
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    commits shouldBe published

    newDriver()
    sql("INSERT INTO sscr_lost_src VALUES (4, 2, 40)")
    all.foreach { case (name, _) => refreshMv(name) }
    all.foreach { case (name, query) => assertMvCorrect(name, query) }

    newDriver()
    all.foreach { case (name, query) => assertMvCorrect(name, query) }
  }

  it("publishes the catalog row that a no-op refresh of a STRICT view over a skip-listed source rewrites") {
    val log = "sscr_log_src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    sql("CREATE TABLE sscr_log_src (id INT, k INT, v INT) USING DELTA")
    sql("INSERT INTO sscr_log_src VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30)")
    def latest(source: String) =
      "SELECT k, id, v FROM (SELECT k, id, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC, STRUCT(*)) AS rn " +
        s"FROM $source) t WHERE rn = 1"
    val strict = Seq(
      "sscr_log_proj" -> (s"SELECT id, k, v FROM $log WHERE v > 0", "SELECT id, k, v FROM sscr_log_src WHERE v > 0"),
      "sscr_log_last" -> (latest(log), latest("sscr_log_src"))
    )
    strict.foreach { case (name, (query, _)) =>
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    sql("INSERT INTO sscr_log_src VALUES (4, 2, 40)")
    strict.foreach { case (name, _) => refreshMv(name) }
    // The first refresh after a consumed change advances each view's cut.
    strict.foreach { case (name, _) => refreshMv(name) }
    val published = commits
    receipts.clear()
    // Such a view records its evaluation clock on every refresh, so a no-op refresh rewrites its catalog row.
    strict.foreach { case (name, _) => refreshMv(name) }
    commits.last should not be published.last
    receipts.asScala should not be empty
    receipts.asScala.foreach(_.acknowledged shouldBe true)
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }

    sql("INSERT INTO sscr_log_src VALUES (5, 1, 50)")
    strict.foreach { case (name, _) => refreshMv(name) }
    newDriver()
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }
  }

  it("acknowledges concurrent refreshes only with generations that cover each of them") {
    val changed   = create("sscr_hot")
    val unchanged = create("sscr_cold")
    (changed ++ unchanged).foreach { case (name, _) => refreshMv(name) }
    sql("INSERT INTO sscr_hot_src VALUES (3, 1, 30)")
    receipts.clear()
    val pool = Executors.newFixedThreadPool(4)
    try {
      implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
      val parallel = Seq(changed.take(2), unchanged.take(2)).flatten.map { case (name, _) => Future(refreshMv(name)) }
      Await.result(Future.sequence(parallel), 5.minutes)
    } finally pool.shutdown()
    Seq(changed(2), unchanged(2)).foreach { case (name, _) => refreshMv(name) }
    (changed ++ unchanged).foreach { case (name, query) => assertMvCorrect(name, query) }
    receipts.asScala should not be empty
    receipts.asScala.foreach { receipt =>
      receipt.acknowledged shouldBe true
      (receipt.reused || receipt.coverageProven) shouldBe true
      receipt.capturedMutationGeneration.foreach(_ should be >= receipt.requestedMutationGeneration)
    }

    newDriver()
    (changed ++ unchanged).foreach { case (name, query) => assertMvCorrect(name, query) }
  }
}
