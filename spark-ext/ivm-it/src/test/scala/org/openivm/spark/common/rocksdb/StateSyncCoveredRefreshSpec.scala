package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{EvaluationClock, LatestDistinctOutputCdfSpec}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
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
    FeatureGate.ProfileRefreshKey        -> "true"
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
    RefreshProfileCatalog.removeAll(spark)
    all.foreach { case (name, _) => refreshMv(name) }
    val phases = sql("SHOW OPENIVM REFRESH PROFILE").collect().groupBy(_.getString(4))
    Seq(
      "unpublished_refresh_adoption",
      "state_lag_check",
      "state_barrier_wait",
      "state_sync_request_generation",
      "state_sync_destination_wait",
      "state_sync_publication",
      "spark.backup.barrier_wait",
      "spark.backup.capture"
    ).foreach { phase =>
      withClue(phase) {
        phases.keySet should contain(phase)
        phases(phase).foreach { row =>
          row.getString(6) should include("start_monotonic_ns=")
          row.getString(6) should include("duration_ns=")
          row.getString(6) should include("status=success")
        }
      }
    }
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
    RefreshProfileCatalog.removeAll(spark)
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("driver lost"))
    try intercept[Exception](refreshMv("sscr_lost_proj"))
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    commits shouldBe published
    val failedPublication = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getString(4) == "state_sync_publication")
    failedPublication should not be empty
    failedPublication.foreach(_.getString(6) should include("status=failed"))

    newDriver()
    sql("INSERT INTO sscr_lost_src VALUES (4, 2, 40)")
    all.foreach { case (name, _) => refreshMv(name) }
    all.foreach { case (name, query) => assertMvCorrect(name, query) }

    newDriver()
    all.foreach { case (name, query) => assertMvCorrect(name, query) }
  }

  it("reuses published state for clock-independent quiet subscriptions but publishes new input cuts") {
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
    durableWrites {
      strict.foreach { case (name, _) => refreshMv(name) }
    } shouldBe empty
    commits shouldBe published
    receipts.asScala should not be empty
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    receipts.asScala.foreach(_.acknowledged shouldBe true)
    strict.foreach { case (name, (_, expected)) => assertMvCorrect(name, expected) }

    sql("INSERT INTO sscr_log_src VALUES (5, 1, 50)")
    strict.foreach { case (name, _) => refreshMv(name) }
    commits.last should not be published.last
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

  for (maintenance <- Seq("OPTIMIZE", "VACUUM"))
    it(s"reuses an unchanged legacy-exact publication immediately after $maintenance and applies the next change") {
      val src  = s"sscr_legacy_${maintenance.toLowerCase}"
      val view = src + "_mv"
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
      sql(s"INSERT INTO $src VALUES (1,1,2,'b')")
      val input = s"default.$src WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
      val body =
        s"""WITH p AS (SELECT max(part) AS part FROM $input),
             | s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a
             | JOIN p ON a.part=p.part GROUP BY a.part)
             | SELECT DISTINCT t.id,hex(t.note) AS note FROM $input t JOIN s ON t.part=s.part AND t.stamp=s.stamp
             | WHERE t.id > 0""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
      // Reproduce the exact maintenance cut recorded by a release before the byte-exact decoder marker.
      val legacy = LatestDistinctOutputCdfSpec.maintainLegacy(spark, view, s"$maintenance $src")
      val id     = TableIdentifier(view)
      OpenIvmStateSync.backupNow(spark)
      val beforeUpgrade = commits
      refreshMv(view)
      val published = commits
      val recorded  = MvCatalog.lookup(spark, id).get
      published.diff(beforeUpgrade).size should be <= 1
      recorded.lastVersion shouldBe legacy.lastVersion
      recorded.changeWatermarks shouldBe legacy.changeWatermarks
      receipts.clear()
      durableWrites {
        (1 to 3).foreach(_ => refreshMv(view))
      } shouldBe empty
      MvCatalog.lookup(spark, id).get shouldBe recorded
      commits shouldBe published
      receipts.asScala.size shouldBe 3
      receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
      receipts.asScala.foreach(_.acknowledged shouldBe true)
      assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")

      sql(s"INSERT INTO $src VALUES (1,1,3,CAST(X'80' AS STRING))")
      durableWrites(refreshMv(view)) should not be empty
      commits.last should not be published.last
      assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")
      newDriver()
      assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")
    }

  for (mode <- Seq("cdf", "log"))
    it(s"reuses the first $mode idle after each changed cut without a follow-up publication") {
      val src  = s"sscr_first_$mode"
      val view = src + "_mv"
      val skip = mode == "log"
      sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,10)")
      sql(s"INSERT INTO $src VALUES (2,20)")
      sql(
        s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT id,v FROM $src WITH ('changeFeedMode'='$mode','skipChangeCommits'='$skip')"
      )
      def idle(): Unit = {
        val published = commits
        val before    = MvCatalog.lookup(spark, TableIdentifier(view)).get
        receipts.clear()
        val writes = durableWrites((1 to 3).foreach(_ => refreshMv(view)))
        val after  = MvCatalog.lookup(spark, TableIdentifier(view)).get
        val changed = (before.properties.keySet ++ after.properties.keySet)
          .filter(k => before.properties.get(k) != after.properties.get(k))
          .toSeq
          .sorted
          .map(k => s"$k: ${before.properties.get(k)} -> ${after.properties.get(k)}")
        withClue(changed.mkString("\n")) { writes shouldBe empty }
        after shouldBe before
        commits shouldBe published
        receipts.asScala.size shouldBe 3
        receipts.asScala.foreach(_.reused shouldBe true)
      }
      idle()
      Seq(s"OPTIMIZE $src", s"VACUUM $src", s"DELETE FROM $src WHERE id=1", s"INSERT INTO $src VALUES (3,30)").foreach {
        change =>
          val previous = spark.conf.getOption("spark.databricks.delta.vacuum.logging.enabled")
          spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
          try sql(change).collect()
          finally
            previous.fold(spark.conf.unset("spark.databricks.delta.vacuum.logging.enabled"))(
              spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", _)
            )
          refreshMv(view)
          idle()
          assertMvCorrect(
            view,
            if (skip)
              "SELECT 1 AS id,10 AS v UNION ALL SELECT 2,20" +
                (if (change.startsWith("INSERT")) " UNION ALL SELECT 3,30" else "")
            else s"SELECT id,v FROM $src"
          )
      }
      newDriver()
      assertMvCorrect(
        view,
        if (skip) "SELECT 1 AS id,10 AS v UNION ALL SELECT 2,20 UNION ALL SELECT 3,30"
        else s"SELECT id,v FROM $src"
      )
    }

  it("publishes a clock-dependent subscription even when advancing its clock leaves its rows unchanged") {
    sql("CREATE TABLE sscr_clock_src (id INT, seen TIMESTAMP) USING DELTA")
    sql("INSERT INTO sscr_clock_src VALUES (1, TIMESTAMP'2026-02-01 08:00:00')")
    val body = "SELECT id FROM sscr_clock_src WITH ('changeFeedMode'='log','skipChangeCommits'='true') " +
      "WHERE seen >= current_timestamp() - INTERVAL 1 DAY"
    EvaluationClock.withFixedClock(Instant.parse("2026-02-01T10:00:00Z")) {
      sql(s"CREATE MATERIALIZED VIEW sscr_clock_mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    }
    val published = commits
    receipts.clear()
    durableWrites {
      EvaluationClock.withFixedClock(Instant.parse("2026-02-01T10:30:00Z"))(refreshMv("sscr_clock_mv"))
    } should not be empty
    commits.last should not be published.last
    receipts.asScala.exists(_.published) shouldBe true
    assertMvCorrect("sscr_clock_mv", "SELECT 1 AS id")
    EvaluationClock.withFixedClock(Instant.parse("2026-02-03T10:30:00Z"))(refreshMv("sscr_clock_mv"))
    assertMvCorrect("sscr_clock_mv", "SELECT id FROM sscr_clock_src WHERE false")
  }
}
