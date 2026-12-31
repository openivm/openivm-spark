package org.openivm.spark.common.rocksdb

import java.io.{File, IOException, RandomAccessFile}
import java.nio.file.Path

import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.rocksdb.RocksDBException

class NativeStoreFormatSpec extends IvmParitySpecBase("native-store-format") with CdfMode {
  private val remote = new File(warehouseDir, "remote")
  private val local  = new File(warehouseDir, "_openivm")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey           -> "true",
    FeatureGate.StateSyncIncrementalOneWayKey            -> "true",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "nsf_raw",
    FeatureGate.ProfileRefreshKey                        -> "true"
  )

  private def cold(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteDir(local)
  }

  private def refuse(hook: Path => Unit)(run: => Unit): StateSyncWriterException = {
    val commits = new File(remote, ".openivm-state-sync/commits")
    val before  = commits.list().toSet
    OpenIvmStateSync.beforeRestoreValidationForTesting = hook
    val error =
      try intercept[StateSyncWriterException](run)
      finally OpenIvmStateSync.beforeRestoreValidationForTesting = null
    commits.list().toSet shouldBe before
    local.exists() shouldBe false
    error.retryable shouldBe false
    error.getMessage should not include "DROP"
    error.getMessage should include("retained subscription history")
    error
  }

  it("preserves skipped corrections on a format refusal during CREATE and REFRESH, then restores the same root") {
    sql("CREATE DATABASE nsf_raw")
    sql("CREATE TABLE nsf_raw.orders (region INT, amount INT) USING DELTA")
    sql("INSERT INTO nsf_raw.orders VALUES (1,4),(1,4)")
    val query   = "SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM nsf_raw.orders GROUP BY region"
    val create  = s"CREATE MATERIALIZED VIEW IF NOT EXISTS nsf_mv AS $query"
    val refresh = "REFRESH MATERIALIZED VIEW nsf_mv"
    sql(create)
    sql("INSERT INTO nsf_raw.orders VALUES (1,0)")
    sql(refresh)
    sql("UPDATE nsf_raw.orders SET amount=amount+200")
    sql("INSERT INTO nsf_raw.orders VALUES (1,1),(1,2)")
    sql(refresh)
    assertMvCorrect("nsf_mv", "SELECT 1 AS region, 11L AS total, 5L AS n")
    val target  = mvDataLocation("nsf_mv")
    val version = mvDataVersion("nsf_mv")
    sql("INSERT INTO nsf_raw.orders VALUES (2,7),(1,-2),(4,NULL)")
    cold()
    Seq(create, refresh).foreach { statement =>
      val native = new RocksDBException("Corrupt or unsupported format_version: 6")
      val error = refuse { path =>
        if (path.getParent.getFileName.toString == "create_publications")
          throw new IOException("incomplete local state", native)
      } { sql(statement).collect(); () }
      error.errorClass shouldBe StateSyncWriterException.IncompatibleStore
      error.sqlState shouldBe "0A000"
      error.getMessage should include("create_publications/rocksdb")
      error.getMessage should include("format_version: 6")
      error.getMessage should include("writer runtime")
      error.getMessage should include("unchanged root")
      error.getCause.getCause shouldBe native
      DeltaCommitClassifier.latestVersion(spark, target) shouldBe version
    }
    sql(create)
    sql(refresh)
    val expected = "SELECT * FROM VALUES (1,9L,6L),(2,7L,1L),(4,NULL,1L) AS t(region,total,n)"
    assertMvCorrect("nsf_mv", expected)
    cold()
    sql(refresh)
    assertMvCorrect("nsf_mv", expected)
    sql(s"CREATE MATERIALIZED VIEW nsf_new AS $query")
    assertMvCorrect("nsf_new", "SELECT * FROM VALUES (1,609L,6L),(2,7L,1L),(4,NULL,1L) AS t(region,total,n)")
  }

  it("does not quarantine a profile with a newer native table format or mislabel an unrelated proof error") {
    sql("CREATE TABLE nsf_src (id INT) USING DELTA")
    sql("INSERT INTO nsf_src VALUES (1)")
    sql("CREATE MATERIALIZED VIEW nsf_profile AS SELECT id FROM nsf_src")
    sql("INSERT INTO nsf_src VALUES (2)")
    sql("REFRESH MATERIALIZED VIEW nsf_profile")
    cold()
    val error = refuse { path =>
      if (path.getParent.getFileName.toString == "refresh_profile") {
        val table = path.toFile.listFiles().find(_.getName.endsWith(".sst")).get
        // The native footer ends in a little-endian format version followed by the eight-byte table magic.
        val file = new RandomAccessFile(table, "rw")
        try {
          file.seek(file.length() - 12)
          file.writeInt(Integer.reverseBytes(99))
        } finally file.close()
      }
    } { OpenIvmStateSync.maybeRestore(spark) }
    error.errorClass shouldBe StateSyncWriterException.IncompatibleStore
    error.getMessage should include("format_version: 99")
    error.getCause.getCause shouldBe a[RocksDBException]
    val unproven = refuse { path =>
      if (path.getParent.getFileName.toString != "refresh_profile")
        throw new IOException("unsupported format_version: 6", new RocksDBException("checksum mismatch"))
    } { OpenIvmStateSync.maybeRestore(spark) }
    unproven.errorClass shouldBe StateSyncWriterException.UnprovenStore
    unproven.sqlState shouldBe "55000"
    OpenIvmStateSync.maybeRestore(spark)
    assertMvCorrect("nsf_profile", "SELECT id FROM nsf_src")
  }
}
