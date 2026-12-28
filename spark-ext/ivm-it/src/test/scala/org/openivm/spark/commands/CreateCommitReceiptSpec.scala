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
}
