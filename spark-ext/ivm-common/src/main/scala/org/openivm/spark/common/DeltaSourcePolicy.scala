package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog

import java.util.Locale

final case class DeltaSourcePolicy(mode: String, skip: Boolean) {
  require(mode == "cdf" || mode == "log", "changeFeedMode must be 'cdf' or 'log'")
}

object DeltaSourcePolicy {
  val Property = "_ivm_delta_inputs_v1"
  final case class Declaration(identifier: Seq[String], policy: DeltaSourcePolicy)

  def parse(options: Map[String, String]): DeltaSourcePolicy = {
    val normalized = options.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v.toLowerCase(Locale.ROOT) }
    require(normalized.size == options.size, "Duplicate Delta source option")
    val unknown = normalized.keySet -- Set("changefeedmode", "skipchangecommits")
    require(unknown.isEmpty, s"Unsupported Delta source options: ${unknown.toSeq.sorted.mkString(", ")}")
    val mode = normalized.getOrElse("changefeedmode", throw new IllegalArgumentException("Missing changeFeedMode"))
    val skip = normalized.getOrElse("skipchangecommits", "false")
    require(skip == "true" || skip == "false", "skipChangeCommits must be 'true' or 'false'")
    DeltaSourcePolicy(mode, skip == "true")
  }

  /** Inspect the physical log, not catalog properties or the spelling of an alias. */
  def isManaged(spark: SparkSession, path: String, tableId: String): Boolean = {
    val metadata = DeltaLog.forTable(spark, new Path(path)).update().metadata
    require(metadata.id == tableId, "Delta source changed identity while resolving change-feed options")
    val keys = metadata.configuration.keySet
    keys.contains("_ivm_create_watermarks_v1") || keys.exists(_.startsWith("openivm.streaming.")) ||
    MvCatalog.list(spark).exists(_.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(tableId))
  }
}
