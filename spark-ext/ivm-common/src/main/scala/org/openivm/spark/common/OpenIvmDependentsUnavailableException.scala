package org.openivm.spark.common

/** OpenIVM refused a write to `table` because it could not determine which materialized views read it, so it could
  * not capture the changes those views need. The write changed nothing; rerun it once the cause is fixed. A state
  * store held by another application is reported as the retryable
  * [[org.openivm.spark.common.rocksdb.OpenIvmStateLockedException]] instead.
  */
final class OpenIvmDependentsUnavailableException(val table: String, cause: Throwable)
    extends IllegalStateException(
      s"[${OpenIvmDependentsUnavailableException.Condition}] OpenIVM could not determine which materialized views " +
        s"read $table, so it refused this write before it changed anything: running it without capturing its " +
        s"changes would leave those views silently stale. Fix the cause and rerun the statement. Cause: $cause",
      cause
    ) {
  def condition: String = OpenIvmDependentsUnavailableException.Condition
}

object OpenIvmDependentsUnavailableException {
  val Condition = "OPENIVM_DEPENDENTS_UNAVAILABLE"
}
