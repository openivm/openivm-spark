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

private[commands] object IndexedLocatedReplace {
  import LocatedReplace.{File, MaxFiles, MaxRows, Position}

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
              LocatedReplace.rows(removed).withColumn(kind, lit(CDCReader.CDC_TYPE_DELETE_STRING)).unionByName(inserted)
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
