package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.Files

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LocalPhaseRecoverySpec extends IvmParitySpecBase("local-phase-recovery") with CdfMode {
  private val remote = new File(warehouseDir, "remote")
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey              -> "true",
    FeatureGate.StateSyncUriKey                -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "false"
  )

  it("publishes pending input with unreadable local timings and cold-verifies both receipts without them") {
    val view   = "lpr683_mv"
    val query  = "SELECT k, SUM(v) AS s FROM lpr683_src GROUP BY k"
    val state  = new File(warehouseDir, "_openivm")
    val phases = state.toPath.resolve(RefreshProfileCatalog.LocalPhases)
    def verified(at: String = ""): String = {
      val row = sql(s"VERIFY MATERIALIZED VIEW $view $at").head()
      row.getAs[String]("status") shouldBe "PASS"
      row.getAs[String]("refresh_id")
    }
    sql("CREATE TABLE lpr683_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO lpr683_src VALUES (1,4),(2,5)")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val created = verified()
    RefreshProfileCatalog.scanAll(spark).map(_.stepName) should contain("create_mv_total")
    sql("INSERT INTO lpr683_src VALUES (1,7)")
    OpenIvmRocksDBRegistry.closeAll()
    Files.write(phases.resolve("CURRENT"), Array.emptyByteArray)
    refreshMv(view)
    assertMvCorrect(view, query)
    val updated = verified()
    updated should not be created
    OpenIvmStateSync.backupNow(spark)
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(state)
    OpenIvmStateSync.resetForTesting()
    verified() shouldBe updated
    verified(s"AT REFRESH '$created'") shouldBe created
    Files.exists(phases) shouldBe false
    RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet shouldBe Set(RefreshProfileCatalog.EvidenceStep)
    sql("DELETE FROM lpr683_src WHERE k=2")
    refreshMv(view)
    assertMvCorrect(view, query)
    RefreshProfileCatalog.scanAll(spark).map(_.stepName) should contain("command_span")
  }
}
