package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.openivm.spark.common.{MvMetadata, RefreshPolicy}

/** Compare scan and copy bytes at the captured cut using Delta file metadata, not data scans. */
private[commands] object RefreshCostGuard {
  val RatioKey = "spark.openivm.refresh.costGuard.ratio"
  val Reason   = "refresh_cost_guard"

  def configured(spark: SparkSession): Boolean =
    spark.conf.getOption(RatioKey).orElse(spark.sparkContext.getConf.getOption(RatioKey)).exists(_.toDouble != 0)

  def chooseFull(
      spark: SparkSession,
      meta: MvMetadata,
      profile: RefreshProfile,
      sources: => Seq[Snapshot],
      target: => Snapshot,
      domains: Int,
      terminal: => Boolean
  ): Boolean = {
    val ratio =
      spark.conf.getOption(RatioKey).orElse(spark.sparkContext.getConf.getOption(RatioKey)).fold(0.0)(_.toDouble)
    require(ratio >= 0 && java.lang.Double.isFinite(ratio), s"$RatioKey must be finite and non-negative")
    if (ratio == 0 || domains == 0) return false
    val inputs = sources
    val head   = target
    if (inputs.isEmpty || inputs.size != meta.sourceTables.distinct.size) {
      profile.appendStep(Reason, "path=incremental;reason=missing_stats", 0L)
      return false
    }
    def bytes(s: Snapshot) = BigInt(s.checksumOpt.fold(s.sizeInBytes)(_.tableSizeBytes))
    val read               = inputs.map(bytes).sum
    val stored             = bytes(head)
    val files              = head.checksumOpt.fold(head.numOfFiles)(_.numFiles)
    // Estimate one mixed file per domain, capped at the target.
    val touched   = stored * math.min(domains.toLong, files) / math.max(1L, files)
    val survivors = if (DeletionVectorUtils.deletionVectorsWritable(head)) BigInt(0) else touched
    // Domain staging, selection and comparison have a fixed startup cost even for a single changed row.
    val jobs        = domains.toLong + 2
    val incremental = read + touched + survivors * 2 + BigInt(jobs) * spark.sessionState.conf.filesOpenCostInBytes
    val full        = read + stored
    // An overwrite has the right signed net, but replaces an append-only child feed with all old and new rows.
    val allowed = meta.refreshPolicy == RefreshPolicy.Auto && terminal
    val chosen  = allowed && full > 0 && incremental.toDouble > full.toDouble * ratio
    val path    = if (chosen) "full" else "incremental"
    profile.appendStep(
      Reason,
      s"path=$path;incremental_bytes=$incremental;full_bytes=$full;domains=$domains;survivor_bytes=$survivors;staging_jobs=$jobs;ratio=$ratio;allowed=$allowed",
      0L
    )
    chosen
  }
}
