package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.commands.{
  DeletionVectorBitmapGenerator,
  DeletionVectorUtils,
  DMLWithDeletionVectorsHelper
}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.functions.{array, col, explode, lit}

/** Replaces stored rows whose positions a refresh already knows.
  *
  * A keyed MERGE scans every file of the view for the stored rows of the changed keys, then each file that holds one
  * twice more: for the change feed, and for the deletion vectors. The refresh has read those same rows to find which
  * keys changed. If it keeps their file and row index, the same commit (deletion vectors on the touched files, the new
  * rows, and both sides of the change feed) needs no scan of the view at all.
  */
private[commands] object LocatedReplace {
  private val File     = "openivm_stored_file"
  private val Position = "openivm_stored_position"

  // The stored rows of the keys are kept beside the recomputed ones, and the file list is collected on the driver.
  // Beyond these sizes the scans are a small part of the MERGE.
  private val MaxRows  = 1L << 20
  private val MaxFiles = 10000L

  private final case class TargetMarker(appId: String, version: Long)
  final case class IndexedCommitReceipt(
      tableId: String,
      committedVersion: Long,
      removedPhysicalPaths: Set[String],
      addedFiles: Seq[AddFile]
  )

  // Only refresh-owned markers for the next target version are safe on the direct writer. It must register the same
  // SetTransaction action as Delta's normal writer so the outer refresh fence can prove this commit.
  private def targetMarker(spark: SparkSession, head: Snapshot): Option[Option[TargetMarker]] = {
    val conf    = spark.sessionState.conf
    val appId   = conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID)
    val version = conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION)
    (appId, version) match {
      case (None, None) => Some(None)
      case (Some(id), Some(v)) =>
        val next  = head.version + 1L
        val owned = id == s"openivm.inputs.${head.metadata.id}" || id == s"openivm.projection.${head.metadata.id}"
        if (
          owned && next >= 0L && next < (1L << 31) && (v >>> 32) == next &&
          head.transactions.get(id).forall(_ < v)
        ) Some(Some(TargetMarker(id, v)))
        else None
      case _ => None
    }
  }

  /** The rows of `stored`, the table at `head`, with their positions, or None where only a MERGE may replace them. */
  def canLocate(
      spark: SparkSession,
      head: Snapshot,
      recomputed: Long,
      allowDistributed: Boolean,
      columns: Seq[String]
  ): Boolean = {
    val conf  = spark.sessionState.conf
    val names = Set(File, Position, "_metadata", CDCReader.CDC_TYPE_COLUMN_NAME)
    (allowDistributed || spark.sparkContext.isLocal) && recomputed <= MaxRows &&
    head.checksumOpt.fold(head.numOfFiles)(_.numFiles) <= MaxFiles &&
    conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
    conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX) &&
    targetMarker(spark, head).isDefined &&
    DeletionVectorUtils.deletionVectorsWritable(head) && CDCReader.isCDCEnabledOnTable(head.metadata, spark) &&
    head.protocol.writerFeatures.exists(
      _.subsetOf(Set("appendOnly", "invariants", "changeDataFeed", "deletionVectors"))
    ) &&
    head.metadata.partitionColumns.isEmpty && !columns.exists(c => names.exists(_.equalsIgnoreCase(c))) &&
    head.metadata.schema.forall(f => CharVarcharUtils.getRawType(f.metadata).isEmpty)
  }

  def locate(
      stored: DataFrame,
      head: Snapshot,
      recomputed: Long,
      allowDistributed: Boolean = false
  ): Option[DataFrame] = {
    val spark = stored.sparkSession
    if (!canLocate(spark, head, recomputed, allowDistributed, stored.columns.toSeq)) None
    else
      Some(
        stored.select(
          stored.columns.toSeq.map(c => stored.col(DistinctPresence.quote(c))) :+
            col("_metadata.file_path").as(File) :+ col("_metadata.row_index").as(Position): _*
        )
      )
  }

  def rows(located: DataFrame): DataFrame = located.drop(File, Position)

  /** The rows of the table at `location` as of `head`. A missing or corrupt file fails the read. */
  def read(spark: SparkSession, location: String, head: Snapshot): DataFrame = {
    val rows = spark.read
      .format("delta")
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .option("versionAsOf", head.version)
      .load(location)
    if (spark.sparkContext.isLocal) LockedDeltaScan.pinned(rows, head.version) else rows
  }

  /** The stored rows that a refresh read, with their positions, and the version it read them from. */
  final class Held(log: DeltaLog, head: Snapshot, val located: DataFrame) {
    def rows: DataFrame = LocatedReplace.rows(located)

    /** Whether the rows of `current` and the columns of `keys` have the names and types of the stored ones. */
    def matches(keys: DataFrame, current: DataFrame): Boolean = UnionRepairKeys.matches(keys, current, rows.schema)

    /** [[commit]]s the removal of the held rows `removed` and the insertion of `current`, about `bytes` large. Returns
      * a description of the commit, or None, with nothing written, where the caller must MERGE.
      */
    def replace(removed: DataFrame, current: DataFrame, bytes: Long): Option[String] =
      if (log.update().version != head.version) None
      else {
        val spark = current.sparkSession
        val writers =
          if (bytes <= spark.sessionState.conf.filesOpenCostInBytes) 1
          else current.rdd.getNumPartitions.min(spark.sparkContext.defaultParallelism).max(1)
        commit(log, head, removed, current, writers).map(files => s"files=$files;writers=$writers")
      }
  }

  /** Runs `use` with the rows that `select` keeps of the table at `location`, read once, or with None where only a MERGE
    * may replace them. `select` returns its argument where it can't narrow it.
    */
  def hold(spark: SparkSession, location: String, recomputed: Long, allowDistributed: Boolean = false)(
      select: DataFrame => DataFrame
  )(use: Option[Held] => Unit): Unit = {
    val log  = DeltaLog.forTable(spark, new Path(location))
    val head = log.update()
    val selected =
      if (head.version < 0L) None
      else locate(read(spark, location, head), head, recomputed, allowDistributed).map(all => all -> select(all))
    selected match {
      case Some((all, some)) if all ne some =>
        WindowRankOne.withStagedChanges(some)(rows => use(Some(new Held(log, head, rows))))
      case _ => use(None)
    }
  }

  /** Commits, on top of `head`, the removal of the `removed` located rows and the insertion of `rows`. Returns the
    * number of files that lost rows, or None, with nothing written, if a file does not record its row count.
    */
  def commit(log: DeltaLog, head: Snapshot, removed: DataFrame, rows: DataFrame, writers: Int): Option[Int] = {
    val spark = rows.sparkSession
    val touched = log.withNewTransaction(None) { txn =>
      require(
        txn.snapshot.version == head.version && txn.metadata.id == head.metadata.id,
        "The target changed after its rows were located"
      )
      val files = txn.snapshot.allFiles.collect().toSeq
      if (files.exists(_.numPhysicalRecords.isEmpty)) None
      else {
        DeltaLog.assertRemovable(txn.snapshot)
        txn.readWholeTable()
        txn.trackFilesRead(files)
        val (retired, deleted, count) = retire(spark, log, txn, files, removed)
        // Delta routes tagged rows to change files and untagged rows to the new snapshot. Without a removed row the
        // feed reads the new files themselves.
        val kind = CDCReader.CDC_TYPE_COLUMN_NAME
        val output =
          if (count == 0) rows
          else {
            val inserted =
              rows.withColumn(kind, explode(array(lit(null).cast("string"), lit(CDCReader.CDC_TYPE_INSERT))))
            this.rows(removed).withColumn(kind, lit(CDCReader.CDC_TYPE_DELETE_STRING)).unionByName(inserted)
          }
        val written  = txn.writeFiles(output.coalesce(writers))
        val inserted = written.collect { case f: AddFile => f.numLogicalRecords.getOrElse(0L) }.sum
        // Readers of the log tell an insert-only MERGE, and one without an effect, by the target metrics. Delta fails
        // the commit of a MERGE that counts no source rows.
        val metrics = Map(
          "operationNumSourceRows" -> inserted,
          "numSourceRows"          -> inserted,
          "numTargetRowsInserted"  -> inserted,
          "numTargetRowsUpdated"   -> 0L,
          "numTargetRowsDeleted"   -> deleted
        ).map { case (name, value) =>
          val metric = SQLMetrics.createMetric(spark.sparkContext, name)
          metric.set(value)
          name -> metric
        }
        txn.registerSQLMetrics(spark, metrics)
        val operation = DeltaOperations.Merge(
          None,
          None,
          None,
          None,
          Seq(DeltaOperations.MergePredicate(None, "delete")),
          Seq(DeltaOperations.MergePredicate(None, "insert")),
          Nil
        )
        txn.commitIfNeeded(retired ++ written, operation)
        Some(count)
      }
    }
    // Direct commits bypass Delta's normal cache refresh after a write.
    touched.foreach(_ => spark.catalog.refreshByPath(log.dataPath.toString))
    touched
  }

  /** Commits located target rows without broadening the transaction-marker support of the normal writer. */
  def commitIndexed(
      log: DeltaLog,
      head: Snapshot,
      removed: DataFrame,
      rows: DataFrame,
      writers: Int,
      physicalRows: Map[String, Long]
  ): Option[IndexedCommitReceipt] = {
    val spark  = rows.sparkSession
    val marker = targetMarker(spark, head).getOrElse(return None)
    val touched = log.withNewTransaction(None) { txn =>
      if (txn.snapshot.version != head.version || txn.metadata.id != head.metadata.id) None
      else if (marker.exists(m => txn.snapshot.transactions.get(m.appId).exists(_ >= m.version))) None
      else {
        marker.foreach(m => txn.updateSetTransaction(m.appId, m.version, None))
        val files = txn.snapshot.allFiles.collect().toSeq
        DeltaLog.assertRemovable(txn.snapshot)
        txn.readWholeTable()
        txn.trackFilesRead(files)
        retireWithCounts(spark, log, txn, files, removed, physicalRows).flatMap { case (retired, deleted, count) =>
          val kind = CDCReader.CDC_TYPE_COLUMN_NAME
          val output =
            if (count == 0) rows
            else {
              val inserted =
                rows.withColumn(kind, explode(array(lit(null).cast("string"), lit(CDCReader.CDC_TYPE_INSERT))))
              this.rows(removed).withColumn(kind, lit(CDCReader.CDC_TYPE_DELETE_STRING)).unionByName(inserted)
            }
          val written = txn.writeFiles(output.coalesce(writers))
          val added   = written.collect { case f: AddFile => f }
          val actions = retired ++ written
          if (actions.isEmpty) None
          else {
            val inserted = added.map(_.numLogicalRecords.getOrElse(0L)).sum
            val metrics = Map(
              "operationNumSourceRows" -> inserted,
              "numSourceRows"          -> inserted,
              "numTargetRowsInserted"  -> inserted,
              "numTargetRowsUpdated"   -> 0L,
              "numTargetRowsDeleted"   -> deleted
            ).map { case (name, value) =>
              val metric = SQLMetrics.createMetric(spark.sparkContext, name)
              metric.set(value)
              name -> metric
            }
            txn.registerSQLMetrics(spark, metrics)
            val operation = DeltaOperations.Merge(
              None,
              None,
              None,
              None,
              Seq(DeltaOperations.MergePredicate(None, "delete")),
              Seq(DeltaOperations.MergePredicate(None, "insert")),
              Nil
            )
            val committedVersion      = txn.commit(actions, operation)
            val transactionAddedPaths = actions.collect { case file: AddFile => file.path }.toSet
            val removedPaths = actions.collect { case file: RemoveFile => file.path }.toSet -- transactionAddedPaths
            Some(IndexedCommitReceipt(head.metadata.id, committedVersion, removedPaths, added))
          }
        }
      }
    }
    touched.foreach(_ => spark.catalog.refreshByPath(log.dataPath.toString))
    touched
  }

  // The file actions that remove the located rows, how many rows that is, and from how many files.
  private def retire(
      spark: SparkSession,
      log: DeltaLog,
      txn: org.apache.spark.sql.delta.OptimisticTransaction,
      files: Seq[AddFile],
      removed: DataFrame
  ) = {
    val vectors = DeletionVectorBitmapGenerator.buildRowIndexSetsForFilesMatchingCondition(
      spark,
      txn,
      files.exists(_.deletionVector != null),
      removed.select(File, Position),
      files,
      TrueLiteral,
      Some(col(File)),
      Some(col(Position))
    )
    val byName  = DMLWithDeletionVectorsHelper.generateCandidateFileMap(log.dataPath, files)
    val touched = DMLWithDeletionVectorsHelper.findFilesWithMatchingRows(txn, byName, vectors)
    val deleted = vectors.map(_.matchedRowCount).sum
    // Each vector must keep the rows its file had already lost, and none of them may be among the located ones.
    val gained = touched.map { t =>
      t.newDeletionVector.cardinality - Option(t.fileLogEntry.deletionVector).fold(0L)(_.cardinality)
    }.sum
    require(gained == deleted, s"Located $deleted stored rows but removed $gained")
    val actions = touched.flatMap { t =>
      if (t.isFullyReplaced()) Seq(t.fileLogEntry.remove)
      else {
        val (kept, old) = t.fileLogEntry.removeRows(t.newDeletionVector, updateStats = true)
        Seq(kept, old)
      }
    }
    (actions, deleted, touched.size)
  }

  private def retireWithCounts(
      spark: SparkSession,
      log: DeltaLog,
      txn: org.apache.spark.sql.delta.OptimisticTransaction,
      files: Seq[AddFile],
      removed: DataFrame,
      physicalRows: Map[String, Long]
  ): Option[(Seq[org.apache.spark.sql.delta.actions.Action], Long, Int)] = {
    val vectors = DeletionVectorBitmapGenerator.buildRowIndexSetsForFilesMatchingCondition(
      spark,
      txn,
      files.exists(_.deletionVector != null),
      removed.select(File, Position),
      files,
      TrueLiteral,
      Some(col(File)),
      Some(col(Position))
    )
    val byName  = DMLWithDeletionVectorsHelper.generateCandidateFileMap(log.dataPath, files)
    val touched = DMLWithDeletionVectorsHelper.findFilesWithMatchingRows(txn, byName, vectors)
    val deleted = vectors.map(_.matchedRowCount).sum
    val gained = touched.map { t =>
      t.newDeletionVector.cardinality - Option(t.fileLogEntry.deletionVector).fold(0L)(_.cardinality)
    }.sum
    require(gained == deleted, s"Located $deleted stored rows but removed $gained")
    val actions = Vector.newBuilder[org.apache.spark.sql.delta.actions.Action]
    var valid   = true
    touched.foreach { t =>
      if (t.isFullyReplaced()) actions += t.fileLogEntry.remove
      else {
        val (kept, old) = t.fileLogEntry.removeRows(t.newDeletionVector, updateStats = true)
        val path        = new Path(log.dataPath.toString, kept.path).toString
        val counted =
          if (kept.numPhysicalRecords.isDefined) Some(kept)
          else physicalRows.get(path).map(addNumRecords(kept, _))
        counted match {
          case Some(file) => actions += file; actions += old
          case None       => valid = false
        }
      }
    }
    if (valid) Some((actions.result(), deleted, touched.size)) else None
  }

  private def addNumRecords(file: AddFile, physicalRows: Long): AddFile = {
    val mapper = new ObjectMapper()
    val stats =
      if (file.stats == null || file.stats.isEmpty) mapper.createObjectNode()
      else mapper.readTree(file.stats).asInstanceOf[ObjectNode]
    stats.put("numRecords", physicalRows)
    stats.put("tightBounds", false)
    file.copy(stats = mapper.writeValueAsString(stats))
  }

}
