package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A skip-listed projection whose skipped DELETE left duplicate accepted rows loses a refresh's publication, and the
  * next application restores the remote generation from before it, in a new driver as production does or in fresh
  * local state of the same session. dbt's CREATE IF NOT EXISTS and REFRESH must recover that refresh and catch up,
  * keeping the duplicates a rebuild from the input's current rows would lose, and a repeat of them writes nothing (#516).
  */
class SkipListedDuplicateRecoverySpec extends IvmParitySpecBase("skip-listed-duplicate-recovery") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                   -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.StrictRepairEnabledKey            -> "true",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val Hash = "7c3e9a1f5b2d4e6081a3c5e7f9b1d3a5"

  private def cine(view: String, src: String): Unit =
    spark
      .sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = " +
          s"'$Hash') REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $src " +
          "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      )
      .collect()

  private def guarded(view: String): String =
    spark.sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

  private def keys(view: String): Seq[Int] = spark.table(view).collect().map(_.getInt(0)).toSeq.sorted

  // A new driver restores the last remote generation.
  private def newDriver(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  // The same session closes its stores, drops its local state and restores the last remote generation.
  private def freshLocalState(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteDir(new File(warehouseDir, "_openivm"))
    DeltaLog.clearCache()
    OpenIvmStateSync.maybeRestore(spark)
  }

  /** Seeds (1), (1), (5), deletes both 1s, inserts (2) and loses the publication of the refresh that writes it. */
  private def lose(view: String, src: String): Unit = {
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1), (1), (5)")
    cine(view, src)
    sql(s"DELETE FROM $src WHERE k = 1")
    guarded(view)
    keys(view) shouldBe Seq(1, 1, 5)
    val recorded = mvDataVersion(view)
    sql(s"INSERT INTO $src VALUES (2)")
    val failure = new IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val error = intercept[Exception](guarded(view))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    mvDataVersion(view) should be > recorded
  }

  /** dbt's run after `restart`, then its repeat in the same application and after `restart` again. */
  private def recovered(view: String, src: String, restart: () => Unit): Unit = {
    restart()
    sql(s"INSERT INTO $src VALUES (3)")
    cine(view, src)
    guarded(view)
    keys(view) shouldBe Seq(1, 1, 2, 3, 5)
    val written = mvDataVersion(view)
    cine(view, src)
    guarded(view) shouldBe "no_pending_deltas"
    restart()
    cine(view, src)
    guarded(view) shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe written
    keys(view) shouldBe Seq(1, 1, 2, 3, 5)
  }

  it("recovers the duplicates after a new driver restores the remote generation, and a repeat writes nothing") {
    lose("sldr_a_mv", "sldr_a_src")
    recovered("sldr_a_mv", "sldr_a_src", () => newDriver())
  }

  it("recovers the duplicates after the same session restores into fresh local state, and a repeat writes nothing") {
    lose("sldr_b_mv", "sldr_b_src")
    recovered("sldr_b_mv", "sldr_b_src", () => freshLocalState())
  }
}
