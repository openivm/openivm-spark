package org.openivm.spark.common

/** Keep the exception types used by subscription recovery while exposing one condition to Spark clients. */
private[spark] trait InputRebaselineRequired extends org.apache.spark.SparkThrowable {
  def getCondition: String           = OpenIvmInputRebaselineRequiredException.Condition
  override def getErrorClass: String = getCondition
  override def getSqlState: String   = "55000"
}

/** A view cannot continue from its recorded input cut. The statement names its recovery action.
  *
  * @param view the view, as SQL
  */
final class OpenIvmInputRebaselineRequiredException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmInputRebaselineRequiredException.Condition}] $message")
    with InputRebaselineRequired {
  def condition: String = OpenIvmInputRebaselineRequiredException.Condition
}

object OpenIvmInputRebaselineRequiredException {
  val Condition = "OPENIVM_INPUT_REBASELINE_REQUIRED"

  /** Proof-gated recovery from a current snapshot when it still preserves the accepted input rows. */
  def remedy(view: String): String = s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT"

  def resumeAdvice(view: String): String =
    s"Use ${remedy(view)} to rebuild once without changing the refresh policy."

  /** Starts a new baseline when the missing accepted input history cannot be restored. */
  def rebaselineRemedy(view: String): String =
    s"DROP MATERIALIZED VIEW $view and CREATE it again to accept its current input snapshots as a new baseline"

  /** What a dbt run already issues that resumes a view's inputs where no row is lost. */
  val Restating: String =
    "A CREATE IF NOT EXISTS that restates the view, which a dbt run issues before its refresh, does the same where " +
      "that loses no row."

}
