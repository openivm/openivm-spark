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

  private def refuse(statement: String, store: String)(hook: Path => Unit): StateSyncWriterException = {
    val commits = new File(remote, ".openivm-state-sync/commits")
    val before  = commits.list().toSet
    OpenIvmStateSync.beforeRestoreValidationForTesting = path =>
      if (path.getParent.getFileName.toString == store) hook(path)
    val error =
      try intercept[StateSyncWriterException](sql(statement).collect())
      finally OpenIvmStateSync.beforeRestoreValidationForTesting = null
    commits.list().toSet shouldBe before
    local.exists() shouldBe false
    error.retryable shouldBe false
    error.getMessage should include(s"$store/rocksdb")
    error.getMessage should not include "DROP"
    error.getMessage should include("retained subscription history")
    error
  }

  it("preserves skipped corrections on a format refusal during CREATE and REFRESH, then restores the same root") {
    sql("CREATE DATABASE nsf_raw")
    sql("CREATE TABLE nsf_raw.orders (region INT, amount INT) USING DELTA")
    sql("INSERT INTO nsf_raw.orders VALUES (1,4),(1,4),(1,0)")
    val query   = "SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM nsf_raw.orders GROUP BY region"
    val create  = s"CREATE MATERIALIZED VIEW IF NOT EXISTS nsf_mv AS $query"
    val refresh = "REFRESH MATERIALIZED VIEW nsf_mv"
    sql(create)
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
      val error = refuse(statement, "create_publications")(_ => throw new IOException("incomplete local state", native))
      error.errorClass shouldBe StateSyncWriterException.IncompatibleStore
      error.sqlState shouldBe "0A000"
      error.getMessage should include("format_version: 6")
      error.getMessage should include("writer runtime")
      error.getMessage should include("unchanged root")
      error.getCause.getCause shouldBe native
    }
    val profile = refuse(refresh, "refresh_profile") { path =>
      val file = new RandomAccessFile(path.toFile.listFiles().find(_.getName.endsWith(".sst")).get, "rw")
      try {
        file.seek(file.length() - 12) // Little-endian format version before the eight-byte table magic.
        file.writeInt(Integer.reverseBytes(99))
      } finally file.close()
    }
    profile.errorClass shouldBe StateSyncWriterException.IncompatibleStore
    profile.getMessage should include("format_version: 99")
    profile.getCause.getCause shouldBe a[RocksDBException]
    val unproven = refuse(refresh, "create_publications") { _ =>
      throw new IOException("unsupported format_version: 6", new RocksDBException("checksum mismatch"))
    }
    unproven.errorClass shouldBe StateSyncWriterException.UnprovenStore
    unproven.sqlState shouldBe "55000"
    DeltaCommitClassifier.latestVersion(spark, target) shouldBe version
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
}
