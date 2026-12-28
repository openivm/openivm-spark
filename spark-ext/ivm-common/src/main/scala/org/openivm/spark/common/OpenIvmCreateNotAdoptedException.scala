package org.openivm.spark.common

/** CREATE found committed Delta data at the view's storage that no registered view claims, and will not adopt it as
  * the view: nothing proves that this statement's declaration wrote it, or an earlier view published it. It refuses
  * before it changes anything and leaves the data in place.
  *
  * @param view the view, as SQL
  * @param location the data's location
  * @param mismatch what differs from the statement, such as `query_hash` or `definition`
  */
final class OpenIvmCreateNotAdoptedException(
    val view: String,
    val location: String,
    val mismatch: String,
    message: String
) extends IllegalStateException(s"[${OpenIvmCreateNotAdoptedException.Condition}] $message") {
  def condition: String = OpenIvmCreateNotAdoptedException.Condition
}

object OpenIvmCreateNotAdoptedException {
  val Condition = "OPENIVM_CREATE_NOT_ADOPTED"

  /** What a client can do about it, which each message ends with. */
  val Remedy: String =
    "If no other relation uses that location, drop any table registered there, remove the location " +
      "and run CREATE again"
}
