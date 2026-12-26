package org.openivm.spark.common

/** A materialized view's skip-listed Delta inputs cannot continue from the cut its state records, and rebuilding the
  * view from its inputs' current snapshots would lose the history it keeps: the rows that the change commits it
  * skipped removed from its inputs. The statement refuses before it changes anything and names
  * [[OpenIvmInputRebaselineRequiredException.remedy]], which keeps the view's rows and resumes each input from its
  * current snapshot.
  *
  * @param view the view, as SQL
  */
final class OpenIvmInputRebaselineRequiredException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmInputRebaselineRequiredException.Condition}] $message") {
  def condition: String = OpenIvmInputRebaselineRequiredException.Condition
}

object OpenIvmInputRebaselineRequiredException {
  val Condition = "OPENIVM_INPUT_REBASELINE_REQUIRED"

  /** The statement that re-baselines the inputs of `view`, as SQL. */
  def remedy(view: String): String = s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT"

  /** What a dbt run already issues that resumes a view's inputs where no row is lost. */
  val Restating: String =
    "A CREATE IF NOT EXISTS that restates the view, which a dbt run issues before its refresh, does the same where " +
      "that loses no row."

  /** Why a loss needs the statement itself. */
  val Explicit: String =
    "A CREATE IF NOT EXISTS never accepts a loss, so issue the statement directly, for example through a dbt " +
      "run-operation."
}
