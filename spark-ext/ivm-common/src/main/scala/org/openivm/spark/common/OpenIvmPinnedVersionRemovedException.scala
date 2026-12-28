package org.openivm.spark.common

import org.apache.spark.sql.AnalysisException

/** A HAVING or Top-K materialized view's refresh policy change stopped after it rewrote the view's Delta table and
  * left the public view on the version it pinned, and VACUUM or log cleanup has since removed that version's files.
  * The view cannot be read or refreshed in either layout; DROP MATERIALIZED VIEW and CREATE, or CREATE OR REPLACE,
  * rebuild it. Reads refuse before any file is scanned; Spark reports a refused read as its own analysis exception
  * with this message, so the condition in the message identifies it.
  *
  * @param view    the view, as SQL
  * @param version the version of its Delta table that the stopped change pinned
  */
final class OpenIvmPinnedVersionRemovedException(val view: String, val version: Long, message: String)
    extends AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map("message" -> s"[${OpenIvmPinnedVersionRemovedException.Condition}] $message")
    ) {
  def condition: String = OpenIvmPinnedVersionRemovedException.Condition
}

object OpenIvmPinnedVersionRemovedException {
  val Condition = "OPENIVM_PINNED_VERSION_REMOVED"
}
