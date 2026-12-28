package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.util.concurrent.atomic.AtomicBoolean

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class DeltaCatalogReceiptRetrySpec extends IvmParitySpecBase("delta-catalog-receipt-retry") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.CatalogBackendKey                 -> "delta",
    FeatureGate.CatalogPathKey                    -> new File(warehouseDir, "delta-catalog").toURI.toString,
    FeatureGate.ProfileRefreshKey                 -> "true",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def restart(conf: Map[String, String] = extraSparkConf): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    startSpark(conf)
  }

  private def source(prefix: String): String = s"default.${prefix}_orders"
  private def query(prefix: String): String =
    s"SELECT cls, COUNT(*) AS n, SUM(id) AS s FROM ${source(prefix)} GROUP BY cls"

  /** Creates a grouped view and a sibling reader, then stages one insert for both. */
  private def stageInsert(prefix: String): String = {
    val mv = s"default.${prefix}_totals"
    sql(s"CREATE TABLE ${source(prefix)} (id INT, cls STRING) USING DELTA")
    sql(s"INSERT INTO ${source(prefix)} VALUES (1, 'a'), (2, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $mv AS ${query(prefix)}")
    sql(s"CREATE MATERIALIZED VIEW default.${prefix}_rows AS SELECT id, cls FROM ${source(prefix)}")
    sql(s"INSERT INTO ${source(prefix)} VALUES (4, 'a')")
    mv
  }

  /** Fails the refresh after its catalog advance, when it opens the view's state to record the receipts. */
  private def refreshLosingReceipt(mv: String): Unit = {
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val before  = MvCatalog.lookup(spark, id).get.lastVersion
    val failure = new IOException("injected failure before the consumption receipt")
    val armed   = new AtomicBoolean(true)
    OpenIvmRocksDBRegistry.setAfterSlotSelectionHookForTesting { _ =>
      if (
        Thread.currentThread.getStackTrace.exists(frame =>
          frame.getClassName.startsWith("org.openivm.spark.common.StagingCatalog") &&
            frame.getMethodName == "markConsumed"
        ) && armed.getAndSet(false)
      ) throw failure
    }
    try {
      val error = intercept[Exception](refreshMv(mv))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmRocksDBRegistry.clearAfterSlotSelectionHookForTesting()
    MvCatalog.lookup(spark, id).get.lastVersion should be > before
  }

  private def assertExact(prefix: String): Unit = {
    assertMvCorrect(s"default.${prefix}_totals", query(prefix))
    refreshMv(s"default.${prefix}_rows")
    assertMvCorrect(s"default.${prefix}_rows", s"SELECT id, cls FROM ${source(prefix)}")
  }

  private def refreshesIncrementally(prefix: String, id: Int): Unit = {
    sql(s"INSERT INTO ${source(prefix)} VALUES ($id, 'b')")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(s"default.${prefix}_totals")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertExact(prefix)
  }

  it("recomputes a same-session retry after the receipt write fails") {
    val mv = stageInsert("dcrr_same")
    refreshLosingReceipt(mv)
    refreshMv(mv)
    assertExact("dcrr_same")
    refreshesIncrementally("dcrr_same", 5)
  }

  it("recomputes a retry on a fresh driver after the receipt write fails") {
    val mv = stageInsert("dcrr_restart")
    refreshLosingReceipt(mv)
    restart()
    refreshMv(mv)
    assertExact("dcrr_restart")
    refreshesIncrementally("dcrr_restart", 5)
  }

  it("keeps uninterrupted refreshes incremental across a fresh driver") {
    val mv = stageInsert("dcrr_clean")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertExact("dcrr_clean")
    restart()
    refreshesIncrementally("dcrr_clean", 5)
  }

  it("recomputes once after a fresh driver loses the local state") {
    val mv = stageInsert("dcrr_lost")
    refreshMv(mv)
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
    sql(s"INSERT INTO ${source("dcrr_lost")} VALUES (5, 'a')")
    refreshMv(mv)
    assertExact("dcrr_lost")
    refreshesIncrementally("dcrr_lost", 6)
  }

  it("keeps a Delta subscription on its catalog cut when its witness write was lost") {
    val src = "default.dcrr_sub_source"
    val mv  = "default.dcrr_sub"
    val id  = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    )
    val stored  = MvCatalog.lookup(spark, id).get.name
    val key     = stored.database.fold(stored.table)(db => s"$db.${stored.table}")
    val created = StagingCatalog.completedRefreshWitness(spark, key).get
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(mv)
    val advanced = MvCatalog.lookup(spark, id).get
    advanced.lastVersion should be > created.dataVersion
    StagingCatalog.recordCompletedRefresh(spark, key, created.token, created.dataVersion, created.tableId)
    restart()
    refreshMv(mv)
    mvDataVersion(mv) shouldBe advanced.lastVersion
    sql(s"INSERT INTO $src VALUES (3)")
    refreshMv(mv)
    assertMvCorrect(mv, s"SELECT id FROM $src")
  }

  it("recomputes both retries with state sync") {
    val synced = extraSparkConf ++ Map(
      FeatureGate.StatePathKey             -> new File(warehouseDir, "synced-state").getAbsolutePath,
      FeatureGate.CatalogPathKey           -> new File(warehouseDir, "synced-catalog").toURI.toString,
      FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync").toURI.toString,
      FeatureGate.StateSyncAsyncEnabledKey -> "false"
    )
    restart(synced)
    refreshLosingReceipt(stageInsert("dcrr_sync_same"))
    refreshMv("default.dcrr_sync_same_totals")
    assertExact("dcrr_sync_same")
    refreshLosingReceipt(stageInsert("dcrr_sync_restart"))
    restart(synced)
    refreshMv("default.dcrr_sync_restart_totals")
    assertExact("dcrr_sync_restart")
    refreshesIncrementally("dcrr_sync_restart", 5)
  }
}
