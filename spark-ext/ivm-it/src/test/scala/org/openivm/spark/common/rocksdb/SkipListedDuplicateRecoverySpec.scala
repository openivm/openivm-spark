package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingPathFault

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

  private def cine(view: String, src: String, hash: String = Hash): Unit =
    spark
      .sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = " +
          s"'$hash') REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $src " +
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

  it("retries a first load without reading or removing unlogged Parquet") {
    val view = "sldr_first_mv"
    val src  = "sldr_first_src"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (7), (7)")
    OpenIvmStateSync.backupNow(spark)
    val warehouse = new Path(spark.conf.get("spark.sql.warehouse.dir"))
    val conf      = spark.sessionState.newHadoopConf()
    val fs        = warehouse.getFileSystem(conf)
    StreamingPathFault.install(spark)
    StreamingPathFault.failNextRename(p => p.contains("/create-reservations/") && p.endsWith(".files"))
    try {
      val error = intercept[Exception](cine(view, src))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists { cause =>
        Option(cause.getMessage).exists(_.contains("Injected failure"))
      } shouldBe true
    } finally StreamingPathFault.disarm()
    val dest = Seq(view, s"${view}__ivm_data").map(n => new Path(warehouse, s"_ivm/views/$n")).find(fs.exists).get
    DeltaLog.forTable(spark, dest).update().version shouldBe -1L
    val orphan = fs.listStatus(dest).find(_.getPath.getName.endsWith(".parquet")).get
    orphan.getLen should be > 0L
    val foreign = new Path(dest, "independent.parquet")
    FileUtil.copy(fs, orphan.getPath, fs, foreign, false, false, conf) shouldBe true
    def bytes(p: Path): Seq[Byte] = {
      val in = fs.open(p)
      try org.apache.commons.io.IOUtils.toByteArray(in).toSeq
      finally in.close()
    }
    val original = bytes(foreign)
    newDriver()
    val eligibility = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$Hash'").head()
    eligibility.getAs[String]("reason") shouldBe "registration_missing"
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view")
    DeltaLog.forTable(spark, dest).update().version shouldBe -1L
    sql(s"INSERT INTO $src VALUES (8)")
    val changed = intercept[Exception](cine(view, src, Hash.reverse))
    Iterator.iterate[Throwable](changed)(_.getCause).takeWhile(_ != null).exists { cause =>
      Option(cause.getMessage).exists(_.contains("Unmarked skipped-input CREATE location"))
    } shouldBe true
    val saved = new Path(warehouse, s"$view-saved")
    val loss  = new IOException("driver lost immediately after retry committed version zero")
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      fs.rename(dest, saved) shouldBe true
      throw loss
    } {
      val error = intercept[Exception](cine(view, src))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(loss)
    }
    fs.rename(saved, dest) shouldBe true
    newDriver()
    val snapshot = DeltaLog.forTable(spark, dest).update()
    snapshot.version shouldBe 0L
    val logged = snapshot.allFiles.collect().map(_.path).toSet
    logged should not contain (orphan.getPath.getName)
    logged should not contain (foreign.getName)
    cine(view, src)
    assertMvCorrect(view, s"SELECT k FROM $src")
    bytes(orphan.getPath) shouldBe original
    bytes(foreign) shouldBe original
  }
}
