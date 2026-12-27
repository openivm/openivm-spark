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
    "A REFRESH after a CREATE IF NOT EXISTS that restates the view in the same session, as a dbt run issues them, " +
      "does the same where that loses no row; a CREATE IF NOT EXISTS alone does not."

  /** Why a loss needs the statement itself. */
  val Explicit: String =
    "A dbt run's CREATE IF NOT EXISTS and REFRESH never accept a loss, so issue the statement directly, for example " +
      "through a dbt run-operation."
}
