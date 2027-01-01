package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.actions.Action
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, lit, min, row_number, struct}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.{CollectedChangeFeed, MvMetadata, MvProjectionSource, PublicOutputNames}

private[commands] object PublishedChanges {
  import DistinctPresence.SignColumn
  import LocatedReplace.{File, Position}

  /** A filter or a projection commutes with signed images. A global limit does not: compare its bounded
    * public rows instead. An unavailable feed must never be interpreted as an empty change set.
    */
  def actions(
      spark: SparkSession,
      meta: MvMetadata,
      source: Snapshot,
      previous: Long,
      txn: OptimisticTransaction,
      schema: StructType,
      rows: => DataFrame
  ): Seq[Action] = {
    if (previous >= 0L && DeltaInputRefresh.provesMaintenance(source.deltaLog, previous, source)) return Nil
    val reserved = Set(File, Position, SignColumn, "_metadata", "_change_type")
    if (!RecomputeDiff.supports(schema) || schema.exists(f => reserved.exists(_.equalsIgnoreCase(f.name))))
      return PublishedTable.replace(txn, rows)
    val head        = txn.snapshot
    lazy val stored = LocatedReplace.read(spark, head.deltaLog.dataPath.toString, head)
    val signed =
      if (previous < 0L || meta.backingViewSuffix.nonEmpty || !CDCReader.isCDCEnabledOnTable(source.metadata, spark))
        rows.withColumn(SignColumn, lit(1L)).unionByName(stored.withColumn(SignColumn, lit(-1L)))
      else {
        val feed    = CollectedChangeFeed.read(spark, meta.location, previous + 1L, source)
        val visible = meta.properties.get("_ivm_having_pred").fold(feed)(p => feed.where(p))
        MvProjectionSource
          .project(visible, schema, Seq("_change_type"), PublicOutputNames.of(meta.properties))
          .withColumn(SignColumn, NetProjection.changeWeight)
          .drop("_change_type")
      }
    val net = NetProjection.cacheWithAdaptivePartitioning(NetProjection.consolidated(signed))
    try {
      val stats = net.agg(min(col(SignColumn))).head()
      if (stats.isNullAt(0)) Nil
      else if (stats.getLong(0) > 0) txn.writeFiles(NetProjection.expand(net))
      else {
        DeltaLog.assertRemovable(head)
        val canVectorize =
          spark.sessionState.conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX) &&
            spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
            DeletionVectorUtils.deletionVectorsWritable(head) && !CDCReader.isCDCEnabledOnTable(head.metadata, spark)
        // filterFiles drops the row counts required to distinguish partial from complete file retirement.
        val files = if (canVectorize) {
          val tracked = head.allFiles.collect().toSeq
          txn.trackFilesRead(tracked)
          tracked
        } else txn.filterFiles()
        val vectors = canVectorize && files.forall(_.numPhysicalRecords.nonEmpty)
        val key     = struct(schema.fields.toSeq.map(CdfNetChangeGrouping.key): _*)
        val removed = net.filter(col(SignColumn) < 0).select(key.as("removedKey"), (-col(SignColumn)).as("copies"))
        val located = stored.select(
          key.as("storedKey"),
          col("_metadata.file_path").as(File),
          (if (vectors) col("_metadata.row_index") else lit(0L)).as(Position)
        )
        val rank = Window.partitionBy(col("storedKey")).orderBy(col(File), col(Position))
        val selected = located
          .join(removed, col("storedKey") <=> col("removedKey"))
          .withColumn("ordinal", row_number().over(rank))
          .filter(col("ordinal") <= col("copies"))
        if (vectors) {
          val (actions, deleted, _) = LocatedReplace.retire(spark, head.deltaLog, txn, files, selected)
          require(
            deleted == removed.agg(org.apache.spark.sql.functions.sum("copies")).head().getLong(0),
            "Published row multiplicity changed"
          )
          actions ++ txn.writeFiles(NetProjection.expand(net.filter(col(SignColumn) > 0)))
        } else {
          // Without deletion vectors, rewrite only files holding the requested copies, not the whole table.
          val paths = selected
            .select(File)
            .distinct()
            .collect()
            .map(r => new Path(java.net.URI.create(r.getString(0))).toUri.getPath)
            .toSet
          val touched = files.filter(f =>
            paths(new Path(head.deltaLog.dataPath, new Path(java.net.URI.create(f.path))).toUri.getPath)
          )
          require(paths.nonEmpty && paths.size == touched.size, "Cannot locate published rows")
          val existing = head.deltaLog.createDataFrame(head, touched, isStreaming = false)
          touched.map(_.remove) ++ txn.writeFiles(NetProjection.replacement(existing, net))
        }
      }
    } finally net.unpersist()
  }
}
