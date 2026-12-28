package org.openivm.spark.parity

import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeWatermark, DeltaCommitClassifier, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier

class RefreshNoopFastExitCdfSpec extends IvmParitySpecBase("refresh-noop-fast-exit") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.NoopFastExitEnabledKey -> "true")

  describe("REFRESH NOOP fast exit") {
    it("leaves the MV unchanged, advances the CDF watermark, and still processes the next INSERT") {
      sql("CREATE TABLE IF NOT EXISTS rn_users(id INT, name STRING) USING DELTA")
      sql("INSERT INTO rn_users VALUES (1, 'Alice'), (2, 'Bob')")
      sql("CREATE MATERIALIZED VIEW rn_mv AS SELECT id, name FROM rn_users")

      val meta = MvCatalog
        .lookup(spark, TableIdentifier("rn_mv"))
        .getOrElse(fail("rn_mv metadata missing"))
      val source = meta.sourceTables.head

      val beforeRows      = mvRows()
      val beforeMvVersion = DeltaCommitClassifier.latestVersion(spark, meta.location)

      sql("ALTER TABLE rn_users SET TBLPROPERTIES ('openivm.noop.marker' = 'v1')")
      val noopSourceVersion = DeltaCommitClassifier.latestVersion(spark, source)
      refreshMv("rn_mv")

      mvRows() shouldBe beforeRows
      DeltaCommitClassifier.latestVersion(spark, meta.location) shouldBe beforeMvVersion
      CdfWatermarkCatalog.get(spark, "rn_mv", source) shouldBe Some(noopSourceVersion)

      sql("INSERT INTO rn_users VALUES (3, 'Carol')")
      val insertSourceVersion = DeltaCommitClassifier.latestVersion(spark, source)
      refreshMv("rn_mv")

      assertMvCorrect("rn_mv", "SELECT id, name FROM rn_users")
      CdfWatermarkCatalog.get(spark, "rn_mv", source) shouldBe Some(insertSourceVersion)
    }
  }

  private final class MixedCut(suffix: String, nested: Boolean = false, pinned: Boolean = true) {
    val mv   = s"rn_mixed_$suffix"
    val fact = s"${mv}_fact"
    val dim  = s"${mv}_dim"
    val hash = "0123456789abcdef0123456789abcdef"
    def query(v: Long): String = {
      val pin = if (pinned) s" VERSION AS OF $v" else ""
      s"SELECT f.id, d.label FROM $fact$pin f JOIN $dim d ON f.id=d.id"
    }
    def meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    def refresh(): String =
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    def advance(): Unit = sql(s"ALTER MATERIALIZED VIEW $mv ADVANCE SOURCE VERSIONS ($fact = 2)").collect()

    sql(s"CREATE TABLE $fact (id INT) USING DELTA")
    sql(s"INSERT INTO $fact VALUES (1)")
    val extra = if (nested) ", array(1) AS unused" else ""
    val value = if (nested) ", array(1)" else ""
    sql(s"CREATE TABLE $dim USING DELTA AS SELECT 1 AS id, 'a' AS label$extra")
    sql(s"INSERT INTO $dim VALUES (2,'b'$value),(2,'b'$value)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS ${query(1)}"
    )
    if (pinned) sql(s"INSERT INTO $fact VALUES (2)")
    val lookup  = s"default.$dim"
    val initial = meta
    initial.changeWatermarks(lookup) shouldBe ChangeWatermark.DeltaVersion(1L)
    def end: Long = DeltaCommitClassifier.latestVersion(spark, lookup)
    def aligned(): Unit = {
      mvDataVersion(mv) shouldBe initial.lastVersion
      meta.changeWatermarks shouldBe initial.changeWatermarks.updated(lookup, ChangeWatermark.DeltaVersion(end))
      CdfWatermarkCatalog.get(spark, mv, lookup) shouldBe Some(end)
      assertMvCorrect(mv, query(1))
    }
  }

  Seq("noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip").foreach { outcome =>
    it(s"publishes a mixed pinned CDF cut on $outcome before ADVANCE") {
      restartSpark(
        Map(
          FeatureGate.StateSyncAsyncEnabledKey        -> "false",
          FeatureGate.NoopFastExitEnabledKey          -> (outcome == "noop_fast_exit").toString,
          FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
        )
      )
      val cut = new MixedCut(outcome, nested = outcome == "runtime_empty_delta_skip")
      if (outcome == "cdf_net_zero_skip") {
        sql(s"INSERT INTO ${cut.dim} VALUES (9,'temporary')")
        sql(s"DELETE FROM ${cut.dim} WHERE id = 9")
      } else sql(s"OPTIMIZE ${cut.dim}").collect()
      cut.end shouldBe (if (outcome == "cdf_net_zero_skip") 3L else 2L)
      cut.refresh() shouldBe outcome
      cut.aligned()
      cut.refresh() shouldBe "no_pending_deltas"
      cut.advance()
      assertMvCorrect(cut.mv, cut.query(2))
    }
  }

  private def runtimeCut(label: String, pinned: Boolean = true): MixedCut = {
    restartSpark(
      Map(
        FeatureGate.StateSyncAsyncEnabledKey        -> "false",
        FeatureGate.NoopFastExitEnabledKey          -> "false",
        FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
      )
    )
    val cut = new MixedCut(label, nested = true, pinned = pinned)
    sql(s"OPTIMIZE ${cut.dim}").collect()
    cut.end shouldBe 2L
    cut
  }

  it("retains both CDF cursors when the runtime-empty target is unavailable") {
    val cut     = runtimeCut("missing_target", pinned = false)
    def cursors = CdfWatermarkCatalog.getAll(spark, cut.mv, cut.initial.sourceTables)
    val before  = cursors
    intercept[IllegalStateException] {
      RuntimeEmptyTarget.unavailableAtFinalize(cut.initial.location)(cut.refresh())
    }.getMessage should include("no committed Delta version")
    cut.meta shouldBe cut.initial
    cursors shouldBe before
    mvDataVersion(cut.mv) shouldBe cut.initial.lastVersion
    cut.refresh() shouldBe "runtime_empty_delta_skip"
    CdfWatermarkCatalog.get(spark, cut.mv, cut.lookup) shouldBe Some(cut.end)
    mvDataVersion(cut.mv) shouldBe cut.initial.lastVersion
    assertMvCorrect(cut.mv, cut.query(1))
  }

  it("rejects a late lookup change before taking the runtime-empty pin guard") {
    val cut     = runtimeCut("guard_lookup")
    def cursors = CdfWatermarkCatalog.getAll(spark, cut.mv, cut.initial.sourceTables)
    val before  = cursors
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        sql(s"DROP TABLE ${cut.dim}")
        sql(s"CREATE TABLE ${cut.dim} USING DELTA AS SELECT 1 AS id, 'new' AS label, array(1) AS unused")
        sql(s"INSERT INTO ${cut.dim} VALUES (2,'b',array(1)),(2,'b',array(1))")
      }(cut.refresh())
    }
    failure.getMessage should include("changed physical identity after collection")
    cut.meta shouldBe cut.initial
    cursors shouldBe before
    mvDataVersion(cut.mv) shouldBe cut.initial.lastVersion
    assertMvCorrect(cut.mv, "SELECT 1 AS id, 'a' AS label")
    refreshMv(cut.mv)
    assertMvCorrect(cut.mv, cut.query(1))
    cut.advance()
    assertMvCorrect(cut.mv, cut.query(2))
  }

  it("publishes a runtime-empty cut across a late backing property change without rewriting the target") {
    val cut = runtimeCut("guard_target")
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      spark.sql(s"ALTER TABLE delta.`${cut.initial.location}` SET TBLPROPERTIES ('test.guard'='changed')").collect()
    }(cut.refresh()) shouldBe "runtime_empty_delta_skip"
    val maintained = mvDataVersion(cut.mv)
    maintained shouldBe cut.initial.lastVersion + 1L
    CdfWatermarkCatalog.get(spark, cut.mv, cut.lookup) shouldBe Some(cut.end)
    assertMvCorrect(cut.mv, cut.query(1))
    cut.refresh() shouldBe "no_pending_deltas"
    cut.meta.lastVersion shouldBe maintained
    mvDataVersion(cut.mv) shouldBe maintained
    assertMvCorrect(cut.mv, cut.query(1))
  }

  it("keeps the original target pin across a late RESTORE on a runtime-empty cut") {
    val cut    = runtimeCut("guard_restore")
    val pin    = cut.initial.lastVersion
    val target = s"delta.`${cut.initial.location}`"
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      spark.sql(s"INSERT INTO $target SELECT * FROM $target LIMIT 1").collect()
      spark.sql(s"RESTORE TABLE $target TO VERSION AS OF $pin").collect()
    }(cut.refresh()) shouldBe "runtime_empty_delta_skip"
    val end = mvDataVersion(cut.mv)
    end should be > pin
    CdfWatermarkCatalog.get(spark, cut.mv, cut.lookup) shouldBe Some(cut.end)
    cut.refresh() shouldBe "no_pending_deltas"
    cut.meta.lastVersion shouldBe pin
    mvDataVersion(cut.mv) shouldBe end
    assertMvCorrect(cut.mv, cut.query(1))

    spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')").collect()
    spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')").collect()
    val toggled = mvDataVersion(cut.mv)
    cut.refresh() shouldBe "full_refresh_executed"
    cut.meta.lastVersion should be > toggled
    cut.meta.lastVersion shouldBe mvDataVersion(cut.mv)
    assertMvCorrect(cut.mv, cut.query(1))
    cut.refresh() shouldBe "no_pending_deltas"
  }

  it("keeps a partial runtime-empty pin guard when acquisition fails after validation") {
    val cut     = runtimeCut("guard_interrupted")
    def cursors = CdfWatermarkCatalog.getAll(spark, cut.mv, cut.initial.sourceTables)
    val before  = cursors
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withForcedOperationGuardWriteFailure(cut.refresh())
    }.getMessage should include("cannot acquire the durable pinned-operation guard")
    intercept[AnalysisException](cut.refresh()).getMessage should include("repair-required")
    intercept[AnalysisException](cut.advance()).getMessage should include("repair-required")
    cut.meta shouldBe cut.initial
    cursors shouldBe before
    mvDataVersion(cut.mv) shouldBe cut.initial.lastVersion
  }

  it("rechecks a historical secondary-only mixed pinned CDF skip and never advances across unconsumed rows") {
    restartSpark(extraSparkConf + (FeatureGate.StateSyncAsyncEnabledKey -> "false"))
    val cut = new MixedCut("gap")
    sql(s"OPTIMIZE ${cut.dim}").collect()
    cut.end shouldBe 2L
    CdfWatermarkCatalog.put(spark, cut.mv, cut.lookup, cut.end)
    cut.refresh() shouldBe "noop_fast_exit"
    cut.aligned()
    val before = cut.meta
    sql(s"UPDATE ${cut.dim} SET label = 'new' WHERE id = 1")
    CdfWatermarkCatalog.put(spark, cut.mv, cut.lookup, cut.end)
    intercept[IllegalStateException](cut.advance()).getMessage should include("run REFRESH MATERIALIZED VIEW first")
    cut.meta shouldBe before
    mvDataVersion(cut.mv) shouldBe before.lastVersion
    assertMvCorrect(cut.mv, "SELECT 1 AS id, 'a' AS label")
    cut.refresh() shouldBe "incremental_executed"
    assertMvCorrect(cut.mv, cut.query(1))
    cut.advance()
    assertMvCorrect(cut.mv, cut.query(2))
  }

  private def mvRows(): Seq[Row] =
    spark.table("rn_mv").select("id", "name").orderBy("id").collect().toSeq
}
