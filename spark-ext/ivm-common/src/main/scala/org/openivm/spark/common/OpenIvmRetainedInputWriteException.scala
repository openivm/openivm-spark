package org.openivm.spark.common

/** A producer write was refused before its Delta commit; approving it never approves a consumer's reset. */
final class OpenIvmRetainedInputWriteException(
    val table: String,
    val dependentViews: Seq[String],
    val operation: String,
    val schemaChanges: Seq[String],
    val definitionHash: String,
    val approval: String,
    val emptyDelete: Boolean
) extends IllegalStateException(
      s"[${OpenIvmRetainedInputWriteException.Condition}] Refused $operation on retained skipping input $table, " +
        s"read by materialized views ${dependentViews.mkString(", ")}. " +
        (if (schemaChanges.isEmpty) "" else schemaChanges.mkString("", "; ", ". ")) +
        (if (emptyDelete)
           "An emptying DELETE is not a subscription reset. Use an empty overwrite and explicitly approve that reset. "
         else
           s"For this one reset only, SET spark.openivm.deltaInputs.writeGuard.approvedReset=$approval and retry. ") +
        s"Proposed definition hash: $definitionHash. No Delta commit was written. This producer approval does not " +
        "approve loss of accepted input rows: consumer reset guards and RESUME INPUTS FROM CURRENT SNAPSHOT still apply."
    )
    with org.apache.spark.SparkThrowable {
  def condition: String              = OpenIvmRetainedInputWriteException.Condition
  def getCondition: String           = condition
  override def getErrorClass: String = condition
  override def getSqlState: String   = "55000"
}

object OpenIvmRetainedInputWriteException {
  val Condition = "OPENIVM_RETAINED_INPUT_WRITE_REFUSED"
}
