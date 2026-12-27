package org.openivm.spark.common

/** CREATE found what an interrupted CREATE left at the view's storage, a Delta log without a committed version that a
  * managed lakehouse registers as a table, and cannot prove the leftover is its own. It refuses before it changes
  * anything and keeps the location and its registration; the message names what it found.
  *
  * @param view the view, as SQL
  * @param location the leftover's location
  */
final class OpenIvmUncommittedCreateException(val view: String, val location: String, message: String)
    extends IllegalStateException(s"[${OpenIvmUncommittedCreateException.Condition}] $message") {
  def condition: String = OpenIvmUncommittedCreateException.Condition
}

object OpenIvmUncommittedCreateException {
  val Condition = "OPENIVM_UNCOMMITTED_CREATE"
}
