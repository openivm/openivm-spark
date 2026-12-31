package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CreateCommitReceiptSpec extends IvmParitySpecBase("create-commit-receipt") with CdfMode {
  it("accepts only the table and log versions belonging to the completed CREATE") {
    sql("CREATE TABLE ccr_src (id INT) USING DELTA")
    sql("INSERT INTO ccr_src VALUES (1), (1), (2)")
    val query = "SELECT id FROM ccr_src"
    sql(s"CREATE MATERIALIZED VIEW ccr_left AS $query")
    sql(s"CREATE MATERIALIZED VIEW ccr_right AS $query")
    assertMvCorrect("ccr_left", query)
    assertMvCorrect("ccr_right", query)

    def token(path: String): String =
      DeltaLog.forTable(spark, new Path(path)).update().metadata.configuration(CreateCommitReceipt.TokenKey)
    val left    = mvDataLocation("ccr_left")
    val right   = mvDataLocation("ccr_right")
    val marker  = token(left)
    val receipt = CreateCommitReceipt.read(spark, left, marker)
    CreateCommitReceipt.verify(spark, left, marker, receipt)
    intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.verify(spark, right, token(right), receipt))
    intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.verify(spark, right, marker, receipt))
    intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.verify(spark, left + "-absent", marker, receipt))

    sql("INSERT INTO ccr_src VALUES (3)")
    sql("REFRESH MATERIALIZED VIEW ccr_left")
    assertMvCorrect("ccr_left", query)
    intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.verify(spark, left, marker, receipt))
  }

  it("carries a CTAS proof through clustering but never through an intervening append") {
    sql("CREATE TABLE ccr_events (k INT, v INT) USING DELTA")
    sql("INSERT INTO ccr_events VALUES (1, 2), (2, 1)")
    // Delta on Spark 3.5 requires two dimensions for Hilbert clustering during OPTIMIZE.
    sql("CREATE MATERIALIZED VIEW ccr_ranked CLUSTER BY (k, v) AS SELECT k, v FROM ccr_events")
    val path    = mvDataLocation("ccr_ranked")
    val log     = DeltaLog.forTable(spark, new Path(path))
    val token   = log.update().metadata.configuration(CreateCommitReceipt.TokenKey)
    def receipt = CreateCommitReceipt.read(spark, path, token)
    val version = log.update().version
    receipt.ctasRowsIntact(spark, path, version) shouldBe true
    receipt.ctasRowsIntact(spark, path, version + 1L) shouldBe false

    sql(s"INSERT INTO delta.`$path` (k, v) VALUES (3, 5)")
    sql(s"OPTIMIZE delta.`$path`")
    receipt.ctasRowsIntact(spark, path, log.update().version) shouldBe false
  }
}
