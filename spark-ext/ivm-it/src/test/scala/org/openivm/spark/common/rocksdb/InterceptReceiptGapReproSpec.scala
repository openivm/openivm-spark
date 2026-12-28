package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class InterceptReceiptGapReproSpec extends IvmParitySpecBase("intercept-receipt-gap") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"               -> "rocksdb",
    FeatureGate.StateSyncUriKey                   -> new File(warehouseDir, "sync").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  it("commits the intercept receipt with the target version before an intact-root retry") {
    val source = "default.irg_orders"
    val query  = s"SELECT id, cls FROM $source"
    val mv     = "default.irg_parent"
    sql(s"CREATE TABLE $source (id INT, cls STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    sql(s"CREATE MATERIALIZED VIEW default.irg_other AS $query")
    sql(s"INSERT INTO $source VALUES (4, 'b')")
    val db = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, mv),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    def catalogVersion: Long = RocksDBCodec.fromUtf8(db.get("meta", RocksDBCodec.utf8("last_version")).get).toLong
    val before               = catalogVersion
    val failure              = new IOException("interrupted immediately after the catalog manifest")
    db.setAfterManifestHookForTesting(() => if (catalogVersion > before) throw failure)
    try {
      val error = intercept[Exception](refreshMv(mv))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally db.setAfterManifestHookForTesting(() => ())
    catalogVersion should be > before
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf)
    StagingCatalog.collectFor(spark, "default.irg_other", Seq(source)) should not be empty
    refreshMv(mv)
    assertMvCorrect(mv, query)
    refreshMv("default.irg_other")
    assertMvCorrect("default.irg_other", query)
  }
}
