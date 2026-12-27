package org.openivm.spark.common.rocksdb

import org.openivm.spark.commands.EvaluationClock
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.time.Instant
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
    "spark.sql.session.timeZone"         -> "UTC"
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

  private def stored(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  /** The stores `body` writes durably, which every state-sync request after them waits to have published. */
  private def durableWrites(body: => Unit): Seq[String] = {
    val written = new CopyOnWriteArrayList[String]()
    OpenIvmStateBarrier.setWriteObserverForTesting((path, durable) => if (durable) { written.add(path); () })
    try body
    finally OpenIvmStateBarrier.setWriteObserverForTesting(null)
    written.asScala.toSeq
  }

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

  it("acknowledges no-op refreshes after maintenance retired its stores' superseded manifests") {
    val all = create("sscr_retire")
    (3 to 6).foreach { i =>
      sql(s"INSERT INTO sscr_retire_src VALUES ($i, 1, ${i * 10})")
      all.foreach { case (name, _) => refreshMv(name) }
    }
    val stores =
      Option(new File(state, "_openivm/mvs").listFiles()).toSeq.flatten
        .map(new File(_, "rocksdb"))
        .filter(_.isDirectory)
    def retained: Int = stores.map(store => Option(new File(store, "openivm-manifests").list()).fold(0)(_.length)).sum
    val published     = commits
    val manifests     = retained
    // What a maintenance pass does to each store it holds open, here keeping only each store's current version.
    durableWrites {
      stores.foreach(store => OpenIvmRocksDBRegistry.getOrOpen(spark, store.getPath, Seq.empty).cleanup(0))
    } shouldBe empty
    retained should be < manifests
    receipts.clear()
    all.foreach { case (name, _) => refreshMv(name) }
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")

    // The generation those refreshes acknowledged still retains the manifests, and restores the same views.
    newDriver()
    all.foreach { case (name, query) => assertMvCorrect(name, query) }
    sql("INSERT INTO sscr_retire_src VALUES (7, 2, 70)")
    all.foreach { case (name, _) => refreshMv(name) }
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

  it("acknowledges a no-op refresh of a STRICT view over a skip-listed source without writing its catalog row") {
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
    val rows      = strict.map { case (name, _) => stored(name) }
    receipts.clear()
    // Their queries don't read the clock, so they keep the evaluation clock their rows record, and write nothing.
    durableWrites(strict.foreach { case (name, _) => refreshMv(name) }) shouldBe empty
    strict.map { case (name, _) => stored(name) } shouldBe rows
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }

    // A change after them still refreshes exactly, also from the state a new driver restores.
    sql("INSERT INTO sscr_log_src VALUES (5, 1, 50)")
    strict.foreach { case (name, _) => refreshMv(name) }
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }
    newDriver()
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }
  }

  it("acknowledges a concurrent burst of no-op refreshes of STRICT views over skip-listed sources without a write") {
    val views = (1 to 3).flatMap { i =>
      val src  = s"sscr_burst${i}_src"
      val read = s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      sql(s"CREATE TABLE $src (id INT, k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 1, 10), (2, 2, 20)")
      Seq(
        s"sscr_burst${i}_proj" -> (s"SELECT id, k, v FROM $read WHERE v > 0", s"SELECT id, k, v FROM $src WHERE v > 0"),
        s"sscr_burst${i}_keys" -> (s"SELECT k, id FROM $read WHERE k > 0", s"SELECT k, id FROM $src WHERE k > 0")
      )
    }
    views.foreach { case (name, (query, _)) =>
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    (1 to 3).foreach(i => sql(s"INSERT INTO sscr_burst${i}_src VALUES (3, 1, 30)"))
    views.foreach { case (name, _) => refreshMv(name) }
    views.foreach { case (name, _) => refreshMv(name) }
    val published = commits
    receipts.clear()
    val pool = Executors.newFixedThreadPool(views.size)
    val written =
      try
        durableWrites {
          implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
          Await.result(Future.sequence(views.map { case (name, _) => Future(refreshMv(name)) }), 5.minutes)
          ()
        }
      finally pool.shutdown()
    written shouldBe empty
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    views.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }
  }

  it("records each refresh's evaluation clock on a view whose query reads it") {
    // A day window above month-windowed log-mode reads, as ClockWindowDeltaInputSpec keeps STRICT.
    val read = "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"
    val months =
      "ym BETWEEN DATE_FORMAT(DATE_SUB(current_date(), 9), 'yyyyMM') AND DATE_FORMAT(current_date(), 'yyyyMM')"
    def query(options: String) =
      s"SELECT * FROM (SELECT k, t, v FROM sscr_clock_a $options WHERE $months UNION ALL " +
        s"SELECT k, t, v FROM sscr_clock_b $options WHERE $months) u WHERE t >= date_sub(current_date(), 7)"
    Seq("sscr_clock_a", "sscr_clock_b").foreach { table =>
      sql(s"CREATE TABLE $table (k INT, t TIMESTAMP, v STRING, ym STRING) USING DELTA")
      sql(
        s"INSERT INTO $table VALUES (1, TIMESTAMP '2026-03-01 08:00:00', 'old', '202603'), " +
          "(2, TIMESTAMP '2026-03-09 23:00:00', 'yesterday', '202603')"
      )
    }
    val at = Instant.parse("2026-03-10T10:30:00Z")
    EvaluationClock.withFixedClock(at) {
      sql(s"CREATE MATERIALIZED VIEW sscr_clock_mv REFRESH POLICY INCREMENTAL STRICT AS ${query(read)}").collect()
    }
    def clock = stored("sscr_clock_mv").properties("_ivm_clocked_cdf_v1").takeWhile(_ != '|')
    clock shouldBe at.toString
    val later = at.plusSeconds(3600L)
    receipts.clear()
    EvaluationClock.withFixedClock(later)(refreshMv("sscr_clock_mv"))
    clock shouldBe later.toString
    receipts.asScala.map(_.outcome) should contain("published_covered_generation")
    assertMvCorrect("sscr_clock_mv", query("").replaceAll("(?i)current_date\\(\\)", "DATE '2026-03-10'"))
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
