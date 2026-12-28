package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.openivm.spark.analyzer.IvmDmlInterceptorRule
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import scala.util.Try

/** An intercept REFRESH that recomputes a view reads its sources at the cut whose staged changes it retires:
  * a write another session commits during the refresh is applied exactly once.
  */
abstract class InterceptRecomputeSnapshotBase(slug: String) extends IvmParitySpecBase(slug) with InterceptMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def projection(src: String): String = s"SELECT id, grp, amt FROM $src"
  protected def aggregate(src: String): String  = s"SELECT COUNT(*) AS n, SUM(amt) AS total FROM $src"
  protected def grouped(src: String): String    = s"SELECT grp, COUNT(*) AS n, SUM(amt) AS total FROM $src GROUP BY grp"
  protected def window(src: String): String =
    s"SELECT id, grp, amt, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt, id) AS rn FROM $src"

  protected def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, grp INT, amt INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 1, 10), (2, 2, 20)")
  }

  protected def create(mv: String, body: String, policy: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS $body"
    )

  protected def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  protected def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString("\n")

  private def commitFromAnotherSession(dml: String): Unit = {
    val other   = spark.newSession()
    var failure = Option.empty[Throwable]
    val writer  = new Thread(() => failure = Try(other.sql(dml).collect()).failed.toOption)
    writer.start()
    writer.join(120000L)
    writer.isAlive shouldBe false
    failure.foreach(error => throw error)
  }

  private def raced[A](dml: String)(install: (() => Unit) => A): A = {
    var fired = false
    val result = install { () =>
      if (!fired) {
        fired = true
        commitFromAnotherSession(dml)
      }
    }
    fired shouldBe true
    result
  }

  /** Runs `refresh` while another session commits `dml` after the refresh collected its staged changes. */
  protected def afterCollect[A](dml: String)(refresh: => A): A =
    raced(dml)(fire => CommandConcurrencyInjection.withAfterRefreshCollect(fire())(refresh))

  /** Runs `refresh` while another session commits `dml` after the refresh wrote the view. */
  protected def afterWrite[A](dml: String)(refresh: => A): A =
    raced(dml)(fire => CommandConcurrencyInjection.withBeforeRefreshFinalize(fire())(refresh))

  /** Recomputes `mv` while (4, 2, 40) commits, then maintains a later write incrementally. */
  protected def assertRacedRecompute(src: String, mv: String, body: String): Unit = {
    afterCollect(s"INSERT INTO $src VALUES (4, 2, 40)")(guarded(mv)) shouldBe "full_refresh_executed"
    assertMvCorrect(mv, body)
    val followUp = guarded(mv)
    assertMvCorrect(mv, body)
    followUp shouldBe "no_pending_deltas"
    sql(s"INSERT INTO $src VALUES (5, 1, 50)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, body)
  }

  /** A STRICT view refuses the recompute without writing; under AUTO the repair is exact. */
  protected def assertStrictRefusal(src: String, mv: String, body: String, reason: String): Unit = {
    val version = mvDataVersion(mv)
    val message = messages(intercept[Exception](guarded(mv)))
    message should include("INCREMENTAL STRICT refuses a full refresh")
    message should include(reason)
    mvDataVersion(mv) shouldBe version
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY AUTO")
    assertRacedRecompute(src, mv, body)
  }

  /** An upstream recompute retires the write it read; its consumer applies the signed delta once. */
  protected def assertRacedChain(src: String, up: String, down: String): Unit = {
    afterCollect(s"INSERT INTO $src VALUES (4, 2, 40)")(guarded(up)) shouldBe "full_refresh_executed"
    guarded(down) shouldBe "incremental_executed"
    assertMvCorrect(up, projection(src))
    assertMvCorrect(down, grouped(src))
    val followUp = (guarded(up), guarded(down))
    assertMvCorrect(up, projection(src))
    assertMvCorrect(down, grouped(src))
    followUp shouldBe ("no_pending_deltas" -> "no_pending_deltas")
    sql(s"INSERT INTO $src VALUES (5, 1, 50)")
    guarded(up) shouldBe "incremental_executed"
    guarded(down) shouldBe "incremental_executed"
    assertMvCorrect(down, grouped(src))
  }
}

class InterceptRecomputeReplaceSpec extends InterceptRecomputeSnapshotBase("intercept-recompute-replace") {

  private def replace(src: String): Unit =
    sql(s"INSERT OVERWRITE TABLE $src VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30)")

  private def prepare(prefix: String, body: String => String, policy: String = ""): (String, String) = {
    val src = s"${prefix}_src"
    val mv  = s"${prefix}_mv"
    source(src)
    create(mv, body(src), policy)
    replace(src)
    (src, mv)
  }

  it("applies a write committed during a projection's replace recompute exactly once") {
    val (src, mv) = prepare("irr_proj", projection)
    assertRacedRecompute(src, mv, projection(src))
  }

  it("applies a write committed during an aggregate's replace recompute exactly once") {
    val (src, mv) = prepare("irr_agg", aggregate)
    assertRacedRecompute(src, mv, aggregate(src))
  }

  it("applies a write committed during an INCREMENTAL aggregate's replace recompute exactly once") {
    val (src, mv) = prepare("irr_inc", aggregate, "REFRESH POLICY INCREMENTAL")
    assertRacedRecompute(src, mv, aggregate(src))
  }

  it("applies a write committed during a window's replace recompute exactly once") {
    val (src, mv) = prepare("irr_win", window)
    assertRacedRecompute(src, mv, window(src))
  }

  it("applies a write committed during an upstream view's replace recompute exactly once downstream") {
    val (src, up) = prepare("irr_chain", projection)
    create("irr_chain_down", grouped(up))
    assertRacedChain(src, up, "irr_chain_down")
  }

  it("keeps a STRICT view refusing a replace recompute, then repairs it exactly once under AUTO") {
    val (src, mv) = prepare("irr_strict", projection, "REFRESH POLICY INCREMENTAL STRICT")
    assertStrictRefusal(src, mv, projection(src), "replacement_or_unavailable_classifier")
  }

  it("applies a write committed during a plain REFRESH replace recompute exactly once") {
    val (src, mv) = prepare("irr_plain", grouped)
    afterCollect(s"INSERT INTO $src VALUES (4, 2, 40)")(refreshMv(mv))
    assertMvCorrect(mv, grouped(src))
    refreshMv(mv)
    assertMvCorrect(mv, grouped(src))
  }

  it("keeps a write committed after the recompute pending for exactly one incremental refresh") {
    val (src, mv) = prepare("irr_after", aggregate)
    afterWrite(s"INSERT INTO $src VALUES (4, 2, 40)")(guarded(mv)) shouldBe "full_refresh_executed"
    assertMvCorrect(mv, s"${aggregate(src)} WHERE id <> 4")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, aggregate(src))
    guarded(mv) shouldBe "no_pending_deltas"
  }

  it("refuses a recompute before writing when a source commits outside interception during its capture") {
    val (src, mv) = prepare("irr_foreign", aggregate)
    val version   = mvDataVersion(mv)
    var fired     = false
    val error = intercept[Exception] {
      CommandConcurrencyInjection.withDuringRecomputeCapture {
        if (!fired) {
          fired = true
          val previous = IvmDmlInterceptorRule.bypass.get()
          IvmDmlInterceptorRule.bypass.set(true)
          try sql(s"INSERT INTO $src VALUES (9, 1, 90)").collect()
          finally IvmDmlInterceptorRule.bypass.set(previous)
        }
      }(guarded(mv))
    }
    fired shouldBe true
    messages(error) should include("changed outside OpenIVM during its recompute")
    mvDataVersion(mv) shouldBe version
    guarded(mv) shouldBe "full_refresh_executed"
    assertMvCorrect(mv, aggregate(src))
    guarded(mv) shouldBe "no_pending_deltas"
  }
}

class InterceptRecomputeStateLagSpec extends InterceptRecomputeSnapshotBase("intercept-recompute-lag") {

  /** Commits (3, 1, 30), then (6, 1, 60) when `lost` is 2, each through a refresh whose state publication is lost,
    * then restarts from the stale snapshot. A single lost refresh is replayed from its own commit; a second one
    * leaves a state lag that only a recompute repairs.
    */
  private def lag(src: String, mv: String, lost: Int = 2): Unit = {
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("injected publication loss"))
    try
      Seq("(3, 1, 30)", "(6, 1, 60)").take(lost).foreach { row =>
        sql(s"INSERT INTO $src VALUES $row")
        intercept[Exception](guarded(mv))
      }
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  private def prepare(prefix: String, body: String => String, policy: String = ""): (String, String) = {
    val src = s"${prefix}_src"
    val mv  = s"${prefix}_mv"
    source(src)
    create(mv, body(src), policy)
    (src, mv)
  }

  /** Commits a target row no refresh wrote, as a writer outside OpenIVM would. */
  private def foreignCommit(mv: String): Unit = {
    val target   = s"delta.`${mvDataLocation(mv)}`"
    val previous = IvmDmlInterceptorRule.bypass.get()
    IvmDmlInterceptorRule.bypass.set(true)
    try spark.sql(s"INSERT INTO $target SELECT * FROM $target LIMIT 1").collect()
    finally IvmDmlInterceptorRule.bypass.set(previous)
  }

  it("applies a write committed during a projection's state-lag recompute exactly once") {
    val (src, mv) = prepare("irl_proj", projection)
    lag(src, mv)
    assertRacedRecompute(src, mv, projection(src))
  }

  it("applies a write committed during an aggregate's state-lag recompute exactly once") {
    val (src, mv) = prepare("irl_agg", aggregate)
    lag(src, mv)
    assertRacedRecompute(src, mv, aggregate(src))
  }

  it("applies a write committed during a window's state-lag recompute exactly once") {
    val (src, mv) = prepare("irl_win", window)
    lag(src, mv)
    assertRacedRecompute(src, mv, window(src))
  }

  it("applies a write committed during an upstream view's state-lag recompute exactly once downstream") {
    val (src, up) = prepare("irl_chain", projection)
    create("irl_chain_down", grouped(up))
    lag(src, up)
    assertRacedChain(src, up, "irl_chain_down")
  }

  it("keeps a STRICT view refusing a state-lag recompute, then repairs it exactly once under AUTO") {
    val (src, mv) = prepare("irl_strict", projection, "REFRESH POLICY INCREMENTAL STRICT")
    lag(src, mv)
    // A chain of lost refreshes alone replays exactly; a target row no refresh wrote leaves a lag that only a
    // recompute repairs.
    foreignCommit(mv)
    assertStrictRefusal(src, mv, projection(src), "state_lag")
  }

  it("replays one lost refresh incrementally and keeps a write committed during the replay pending once") {
    val (src, mv) = prepare("irl_replay", projection)
    lag(src, mv, lost = 1)
    afterCollect(s"INSERT INTO $src VALUES (4, 2, 40)")(guarded(mv)) shouldBe "incremental_executed"
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, projection(src))
    guarded(mv) shouldBe "no_pending_deltas"
    assertMvCorrect(mv, projection(src))
  }

  it("applies a write committed during a plain REFRESH state-lag recompute exactly once") {
    val (src, mv) = prepare("irl_plain", grouped)
    lag(src, mv)
    afterCollect(s"INSERT INTO $src VALUES (4, 2, 40)")(refreshMv(mv))
    assertMvCorrect(mv, grouped(src))
    refreshMv(mv)
    assertMvCorrect(mv, grouped(src))
  }
}
