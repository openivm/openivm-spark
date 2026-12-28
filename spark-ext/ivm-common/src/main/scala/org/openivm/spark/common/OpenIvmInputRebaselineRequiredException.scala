package org.openivm.spark.common

/** A materialized view's skip-listed Delta inputs cannot continue from the cut its state records, and rebuilding the
  * view from its inputs' current snapshots cannot prove which rows the skipped change commits removed. The statement
  * refuses before it changes anything and names [[OpenIvmInputRebaselineRequiredException.remedy]].
  *
  * @param view the view, as SQL
  */
final class OpenIvmInputRebaselineRequiredException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmInputRebaselineRequiredException.Condition}] $message") {
  def condition: String = OpenIvmInputRebaselineRequiredException.Condition
}

object OpenIvmInputRebaselineRequiredException {
  val Condition = "OPENIVM_INPUT_REBASELINE_REQUIRED"

  /** Explicitly starts a new baseline when the missing source history cannot be restored. */
  def remedy(view: String): String =
    s"DROP MATERIALIZED VIEW $view and CREATE it again to accept its current input snapshots as a new baseline"

  /** What a dbt run already issues that resumes a view's inputs where no row is lost. */
  val Restating: String =
    "A CREATE IF NOT EXISTS that restates the view, which a dbt run issues before its refresh, does the same where " +
      "that loses no row."

}
