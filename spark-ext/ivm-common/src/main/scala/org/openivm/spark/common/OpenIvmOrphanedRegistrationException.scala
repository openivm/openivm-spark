package org.openivm.spark.common

/** A materialized view is still registered with OpenIVM, but its public relation, and its backing table, no longer
  * exist: DDL outside OpenIVM, such as DROP VIEW and DROP TABLE, removed them, or a DROP stopped after removing them.
  * A statement that would act on the view, or refresh a view that reads it, refuses before it changes anything; DROP
  * MATERIALIZED VIEW removes the registration, together with the views that read it, and CREATE then works again.
  *
  * @param view the registered view, as SQL
  */
final class OpenIvmOrphanedRegistrationException(val view: String, message: String)
    extends IllegalStateException(s"[${OpenIvmOrphanedRegistrationException.Condition}] $message") {
  def condition: String = OpenIvmOrphanedRegistrationException.Condition
}

object OpenIvmOrphanedRegistrationException {
  val Condition = "OPENIVM_ORPHANED_REGISTRATION"
}
