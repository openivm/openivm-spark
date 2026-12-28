package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, OpenIvmDependentsUnavailableException}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.UUID

/** A driver whose state-sync restore fails cannot tell which views read a source, so every write to that source is
  * refused instead of running without staging the changes those views need.
  */
class InterceptRestoreFailureSpec extends IvmParitySpecBase("intercept-restore-failure") with InterceptMode {

  private val remote = new File(warehouseDir, "rfail-remote")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  it("refuses every write to a source while its views cannot be restored, and stages writes once restore succeeds") {
    val source = "default.rfail_src"
    val view   = "rfail_mv"
    val query  = s"SELECT k, SUM(v) AS s FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")

    // A new driver restores from a remote whose newest commit record lost its snapshot.
    val generation = s"${"9" * 19}-${UUID.randomUUID()}"
    val record     = remote.toPath.resolve(s".openivm-state-sync/commits/$generation.commit")
    Files.write(record, s"OPENIVM_STATE_SNAPSHOT_V1\n$generation\n".getBytes(UTF_8))
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()

    val log     = DeltaLog.forTable(spark, TableIdentifier("rfail_src", Some("default")))
    val version = log.update().version
    Seq(
      s"INSERT INTO $source VALUES (3, 30)",
      s"INSERT OVERWRITE $source VALUES (4, 40)",
      s"UPDATE $source SET v = v + 1 WHERE k = 1",
      s"DELETE FROM $source WHERE k = 2",
      s"MERGE INTO $source t USING (SELECT 1 AS k, 5 AS v) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v",
      s"CREATE OR REPLACE TABLE $source USING DELTA AS SELECT 9 AS k, 9 AS v"
    ).foreach { statement =>
      val failure = intercept[Exception](sql(statement).collect())
      val causes  = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toSeq
      withClue(s"$statement failed with $failure: ") {
        causes.collectFirst { case refused: OpenIvmDependentsUnavailableException =>
          refused.table.split('.').last
        } shouldBe Some("rfail_src")
        causes.exists(cause => String.valueOf(cause.getMessage).contains("missing committed snapshot")) shouldBe true
      }
    }
    log.update().version shouldBe version

    Files.delete(record)
    sql(s"INSERT INTO $source VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
