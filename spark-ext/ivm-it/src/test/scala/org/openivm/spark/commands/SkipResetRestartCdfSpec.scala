package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{DeltaSourceChanges, FeatureGate}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object SkipResetRestart {
  val Source = "sr684_source"
  val View   = "sr684_mv"

  def refresh(spark: SparkSession): Unit = {
    spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
    spark.sql(s"REFRESH MATERIALIZED VIEW $View").collect()
    ()
  }

  def refusal(error: Throwable): DeltaSourceChanges.DestructiveReset =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case reset: DeltaSourceChanges.DestructiveReset => reset }
      .getOrElse(throw error)

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = RetypeStopRestart.start(root, 0)
    spark.sql(s"CREATE TABLE $Source (k INT, v INT) USING DELTA")
    spark.sql(s"INSERT INTO $Source VALUES (1, 10), (2, 20)")
    RetypeStopRestart.create(
      spark,
      View,
      s"SELECT k, v FROM $Source WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    spark.sql(s"DELETE FROM $Source WHERE k = 1")
    refresh(spark)
    spark.sql(s"CREATE OR REPLACE TABLE $Source USING DELTA AS SELECT 3 AS k, 30 AS v")
    try refresh(spark)
    catch {
      case error: Exception =>
        val reset = refusal(error)
        require(reset.deletedRows == 2L)
        Files.write(root.resolve("receipt"), reset.acceptance.getBytes(StandardCharsets.UTF_8))
        Runtime.getRuntime.halt(73)
    }
  }
}

class SkipResetRestartCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import SkipResetRestart._

  it("restores the unchanged accepted cut after a refusal and accepts that same reset once in a fresh JVM") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "sr684-")
    stopDriver(root, "org.openivm.spark.commands.SkipResetRestart")
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = RetypeStopRestart.start(root, 1)
    def correct(query: String): Unit = {
      val actual   = spark.table(View)
      val expected = spark.sql(query)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    try {
      val token = new String(Files.readAllBytes(root.resolve("receipt")), StandardCharsets.UTF_8)
      refusal(intercept[Exception](refresh(spark))).acceptance shouldBe token
      correct("SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)")
      spark.conf.set(FeatureGate.SkipAcceptResetKey, token)
      refresh(spark)
      spark.conf.unset(FeatureGate.SkipAcceptResetKey)
      spark.sql(s"INSERT INTO $Source VALUES (4, 40)")
      refresh(spark)
      correct(s"SELECT * FROM $Source")
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
