package org.openivm.spark.common

import org.apache.hadoop.fs.Path

import java.util.concurrent.ConcurrentHashMap

/** Table IDs that a Delta log proved its table had at a version a view last read, before a whole-table replacement
  * that continued the log gave the table the ID it has at a later version, as CREATE OR REPLACE TABLE does when it
  * mints a new ID (#503). A refresh that reads such an input at that version reads it under the earlier ID. A log keeps
  * its history, so a proof stays true; one this JVM no longer holds is proven again by the next refresh that needs it.
  */
object ReplacedTableIds {
  private val Limit  = 65536
  private val proven = new ConcurrentHashMap[(String, String, Long), String]()

  private def location(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")

  /** Records that the table at `path` that has the ID `id` had the ID `earlier` at `version`. */
  def prove(path: String, id: String, version: Long, earlier: String): Unit = {
    if (proven.size() >= Limit) proven.clear()
    proven.put((location(path), id, version), earlier)
    ()
  }

  /** The ID the table at `path` that has the ID `id` had at `version`, when its log proved a replacement since. */
  def earlier(path: String, id: String, version: Long): Option[String] =
    Option(proven.get((location(path), id, version)))

  /** Whether a snapshot at `version` of the table at `path` with the ID `found` belongs to the table with the ID `id`:
    * the same ID, or the one its log proved that table had there before a replacement gave it `id`.
    */
  def matches(path: String, id: String, version: Long, found: String): Boolean =
    found == id || earlier(path, id, version).contains(found)
}
