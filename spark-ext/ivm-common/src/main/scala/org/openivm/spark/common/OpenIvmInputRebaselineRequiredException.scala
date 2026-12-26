package org.openivm.spark.common

/** A materialized view's skip-listed Delta inputs cannot continue from the cut its state records, and rebuilding the
  * view from its inputs' current snapshots would lose the history it keeps: the rows that the change commits it
  * skipped removed from its inputs. The statement refuses before it changes anything.
  *
  * @param view the view, as SQL
  */
final class OpenIvmInputRebaselineRequiredException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmInputRebaselineRequiredException.Condition}] $message") {
  def condition: String = OpenIvmInputRebaselineRequiredException.Condition
}

object OpenIvmInputRebaselineRequiredException {
  val Condition = "OPENIVM_INPUT_REBASELINE_REQUIRED"
}
