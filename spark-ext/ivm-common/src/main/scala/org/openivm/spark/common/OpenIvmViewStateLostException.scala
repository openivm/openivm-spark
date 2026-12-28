package org.openivm.spark.common

/** A materialized view whose relation and Delta table remain, but whose OpenIVM state an earlier Spark application
  * kept: one that sets no `spark.openivm.stateSync.uri` keeps the state of a view outside every lakehouse only on its
  * driver, so a new driver finds the view and none of its state. A statement that would maintain the view refuses
  * before it changes anything; DROP MATERIALIZED VIEW removes what OpenIVM left of it, and CREATE then creates it again.
  *
  * @param view the view, as SQL
  */
final class OpenIvmViewStateLostException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmViewStateLostException.Condition}] $message") {
  def condition: String = OpenIvmViewStateLostException.Condition
}

object OpenIvmViewStateLostException {
  val Condition = "OPENIVM_VIEW_STATE_LOST"
}
