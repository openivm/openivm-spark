package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Metadata

import java.util.Locale

/** How a view reads one raw Delta input. `mode` is `cdf` or `log`; a definition may also write `auto`, which the
  * view resolves at CREATE to `cdf` when the input enables its change data feed and `log` otherwise.
  */
final case class DeltaSourcePolicy(mode: String, skip: Boolean) {
  require(
    mode == "cdf" || mode == "log" || mode == DeltaSourcePolicy.Auto,
    "changeFeedMode must be 'cdf' or 'log'"
  )
}

object DeltaSourcePolicy {
  val Property = "_ivm_delta_inputs_v1"
  val Auto     = "auto"

  /** The options a definition declares for one relation. `defaulted` marks options CREATE derived from the session's
    * defaults rather than read from the definition; every check treats both alike.
    */
  final case class Declaration(identifier: Seq[String], policy: DeltaSourcePolicy, defaulted: Boolean = false)

  /** Options of one relation. With `inferMode`, as a materialized view's inputs allow, an input pinned exact by
    * `skipChangeCommits='false'` may omit `changeFeedMode`, and the view picks the mode.
    */
  def parse(options: Map[String, String], inferMode: Boolean = false): DeltaSourcePolicy = {
    val normalized = options.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v.toLowerCase(Locale.ROOT) }
    require(normalized.size == options.size, "Duplicate Delta source option")
    val unknown = normalized.keySet -- Set("changefeedmode", "skipchangecommits")
    require(unknown.isEmpty, s"Unsupported Delta source options: ${unknown.toSeq.sorted.mkString(", ")}")
    val mode = normalized.get("changefeedmode") match {
      case Some(value)                                                                => value
      case None if inferMode && normalized.get("skipchangecommits").contains("false") => Auto
      case None => throw new IllegalArgumentException("Missing changeFeedMode")
    }
    require(mode != Auto || !normalized.contains("changefeedmode"), "changeFeedMode must be 'cdf' or 'log'")
    val skip = normalized.getOrElse("skipchangecommits", "false")
    require(skip == "true" || skip == "false", "skipChangeCommits must be 'true' or 'false'")
    DeltaSourcePolicy(mode, skip == "true")
  }

  /** Inspect the physical log, not catalog properties or the spelling of an alias. */
  def isManaged(spark: SparkSession, path: String, tableId: String): Boolean =
    isManaged(DeltaLog.forTable(spark, new Path(path)).update().metadata, tableId, managedTargets(spark))

  /** Whether the table whose current `metadata` belongs to `tableId` is a view or streaming table OpenIVM maintains.
    * `targets` are the table IDs [[managedTargets]] lists, which a statement reads once for all of its inputs.
    */
  def isManaged(metadata: Metadata, tableId: String, targets: => Set[String]): Boolean = {
    require(metadata.id == tableId, "Delta source changed identity while resolving change-feed options")
    val keys = metadata.configuration.keySet
    keys.contains("_ivm_create_watermarks_v1") || keys.exists(_.startsWith("openivm.streaming.")) || targets(tableId)
  }

  /** The Delta table IDs of the materialized views the catalog lists. */
  def managedTargets(spark: SparkSession): Set[String] =
    MvCatalog.listReadOnly(spark).flatMap(_.properties.get(MvMetadata.TargetDeltaTableIdKey)).toSet
}
