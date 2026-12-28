package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate

/** A new materialized view, or a replacement with another definition, reads `input`, which may lie in `database`: a
  * database that [[FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey]] lists but this session's catalog could not
  * find, even after looking again. Whether the input skips change commits depends on that database, so OpenIVM refused
  * the statement before it recorded anything. A lakehouse catalog can miss a schema that exists for a moment: run the
  * statement again.
  */
final class ListedDatabaseUnresolvedException private (
    val view: String,
    val database: String,
    val input: String,
    message: String,
    cause: Throwable
) extends IllegalStateException(message, cause) {
  def condition: String  = ListedDatabaseUnresolvedException.Condition
  def retryable: Boolean = true
}

object ListedDatabaseUnresolvedException {
  val Condition = "OPENIVM_LISTED_DATABASE_UNRESOLVED"

  private[commands] def apply(
      view: String,
      database: String,
      input: String,
      cause: Option[Throwable]
  ): ListedDatabaseUnresolvedException = {
    val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    new ListedDatabaseUnresolvedException(
      view,
      database,
      input,
      s"[$Condition] Materialized view $view reads $input, which may lie in $database, a database $key lists, but " +
        s"this session's catalog could not find $database, even after looking again. Whether the input skips change " +
        "commits depends on that database, so OpenIVM stopped before it recorded anything rather than read the input " +
        s"exactly. Run the statement again. If this environment has no database $database, remove it from $key, or " +
        s"set the table property ${DeltaInputs.SkipChangeCommitsProperty} on $input.",
      cause.orNull
    )
  }
}
