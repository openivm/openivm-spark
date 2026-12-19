package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File

class StateSyncRecoverySpec extends IvmParitySpecBase("state-sync-recovery") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def restoreFromRemote(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  it("keeps a dropped view out of the restored catalog and allows the name to be reused") {
    val source = "default.state_sync_drop_src"
    val view   = "state_sync_drop_mv"
    val query  = s"SELECT id FROM $source"
    val create = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
    sql(create)
    sql(s"DROP MATERIALIZED VIEW $view")
    restoreFromRemote()

    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe empty
    MvCatalog.viewsForSource(spark, source) shouldBe empty
    sql(create)
    sql(s"INSERT INTO $source VALUES (2)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("retries a failed DROP publication on IF EXISTS but skips a clean miss") {
    val view = "state_sync_retry_mv"
    sql("CREATE TABLE state_sync_retry_src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM state_sync_retry_src")
    val error = new java.io.IOException("injected DROP publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw error)
    try {
      sql("DROP MATERIALIZED VIEW IF EXISTS state_sync_never_created")
      val failure = intercept[Exception](sql(s"DROP MATERIALIZED VIEW $view").collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)

    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view")
    restoreFromRemote()
    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe empty
  }

  it("restores a chained view's metadata and continues incremental refresh") {
    sql("CREATE TABLE state_sync_recovery_src(id INT, amount INT) USING DELTA")
    sql("INSERT INTO state_sync_recovery_src VALUES (1, 10)")
    sql(
      "CREATE MATERIALIZED VIEW state_sync_recovery_up AS " +
        "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )
    sql(
      "CREATE MATERIALIZED VIEW state_sync_recovery_down AS " +
        "SELECT id, total FROM state_sync_recovery_up"
    )
    sql("INSERT INTO state_sync_recovery_src VALUES (1, 20)")
    refreshMv("state_sync_recovery_up")
    refreshMv("state_sync_recovery_down")

    restoreFromRemote()
    Seq("state_sync_recovery_up", "state_sync_recovery_down").foreach { name =>
      val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
      meta.refreshType should not be RefreshTypeCode.FullRefresh
      meta.lastVersion shouldBe DeltaTableVersion.requireLatest(spark, meta.location)
    }
    assertMvCorrect(
      "state_sync_recovery_down",
      "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )

    sql("INSERT INTO state_sync_recovery_src VALUES (1, 30), (2, 5)")
    refreshMv("state_sync_recovery_up")
    refreshMv("state_sync_recovery_down")
    assertMvCorrect(
      "state_sync_recovery_down",
      "SELECT id, SUM(amount) AS total FROM state_sync_recovery_src GROUP BY id"
    )
  }
}
