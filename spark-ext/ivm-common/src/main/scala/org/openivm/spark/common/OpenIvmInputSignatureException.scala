package org.openivm.spark.common

/** The current reader cannot prove that it can continue the recorded input subscription. */
final class OpenIvmInputSignatureException(reason: String)
    extends IllegalArgumentException(
      s"[${OpenIvmInputSignatureException.Condition}] $reason Restore the original Spark runtime, SQL settings " +
        "and query, then retry on the same state root. A fresh CREATE is a new baseline, not a migration: " +
        "it discards retained history and can include previously skipped corrections."
    )
    with org.apache.spark.SparkThrowable {
  def condition: String              = OpenIvmInputSignatureException.Condition
  def getCondition: String           = condition
  override def getErrorClass: String = condition
  override def getSqlState: String   = "55000"
}

object OpenIvmInputSignatureException {
  val Condition = "OPENIVM_INPUT_SIGNATURE_MISMATCH"
}
