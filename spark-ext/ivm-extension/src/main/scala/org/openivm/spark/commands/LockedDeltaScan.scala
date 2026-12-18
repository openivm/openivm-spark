package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource

import scala.util.control.NonFatal

/** Bind a small upstream MV to the files at its locked Delta version. Avoid submitting both
  * the planning and execution file-listing jobs on each read. An unlocked source must be version-pinned.
  */
private[commands] object LockedDeltaScan {
  def bind(source: ResolvedSource): DataFrame = scan(source.rows, source.version, Some(source.log))
  def pinned(rows: DataFrame, version: Long, selective: Boolean = false): DataFrame =
    scan(rows, version, None, selective = selective)

  // A full clock rewrite reads every file regardless of its data size. The
  // log budget still bounds the descriptor list and the scan keeps its splits.
  def wholeTarget(rows: DataFrame, version: Long): DataFrame =
    scan(rows, version, None, whole = rows.sparkSession.sparkContext.isLocal)

  private def scan(
      rows: DataFrame,
      version: Long,
      lock: Option[DeltaLog],
      whole: Boolean = false,
      selective: Boolean = false
  ): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val plan  = rows.queryExecution.analyzed
    if (plan.collectLeaves().size != 1) return rows
    val updated = plan.transformUp {
      case leaf: LogicalRelation if !leaf.isStreaming =>
        val data = for {
          relation <- Option(leaf.relation).collect { case r: HadoopFsRelation => r }
          index    <- Option(relation.location).collect { case t: TahoeLogFileIndex => t }
          if index.partitionFilters.isEmpty &&
            lock.fold(index.versionToUse.contains(version))(log =>
              (index.deltaLog eq log) && index.versionToUse.isEmpty
            )
          snap = index.getSnapshot
          if snap.version == version && index.metadata.id == snap.metadata.id
          files <- committedFiles(snap, conf, whole)
        } yield {
          val skip = selective && files.size > 1 && files.exists(_.stats != null)
          val local = new TahoeBatchFileIndex(spark, "openivm_locked_source", files, index.deltaLog, index.path, snap) {
            override def matchingFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[AddFile] =
              // Only predicates Spark actually pushed to this leaf can skip files. Let Delta
              // interpret missing stats, mapped columns and deletion vectors at the same cut.
              if (skip && dataFilters.nonEmpty) snap.filesForScan(partitionFilters ++ dataFilters).files
              else if (partitionFilters.isEmpty) addFiles
              else super.matchingFiles(partitionFilters, dataFilters)
          }
          leaf.copy(relation = relation.copy(location = local)(spark))
        }
        data.getOrElse(leaf)
    }
    if (updated eq plan) rows else StreamingDatasetAccess.ofRows(spark, updated)
  } catch { case NonFatal(_) => rows }

  // A checksum may omit its file list. Replay only small, contiguous logs
  // starting at version zero, and cross-check the result against the CRC.
  private[commands] def committedFiles(snapshot: Snapshot, conf: SQLConf, whole: Boolean): Option[Seq[AddFile]] = {
    val log = snapshot.deltaLog
    if (snapshot.version < 0 || snapshot.version >= log.checkpointInterval(snapshot.metadata)) return None
    val crc = snapshot.checksumOpt
      .filter(crc => whole || crc.tableSizeBytes <= conf.filesMaxPartitionBytes)
      .getOrElse(return None)
    val deltas = snapshot.logSegment.deltas
    if (deltas.size != snapshot.version + 1L || deltas.iterator.map(_.getLen).sum > conf.filesOpenCostInBytes)
      return None
    val active   = scala.collection.mutable.LinkedHashMap.empty[String, AddFile]
    var expected = 0L
    log.getChanges(0L, failOnDataLoss = true).takeWhile(_._1 <= snapshot.version).foreach { case (version, actions) =>
      if (version != expected) return None
      expected += 1
      // A deletion-vector update removes and adds the same data path in
      // one commit. Match the old descriptor before installing the new one.
      val files = actions.toVector
      files.foreach {
        case r: RemoveFile =>
          if (!active.remove(r.path).exists(_.deletionVector == r.deletionVector)) return None
        case _ => ()
      }
      files.foreach {
        case f: AddFile => if (active.put(f.path, f).isDefined) return None
        case _          => ()
      }
    }
    val complete = expected == snapshot.version + 1L && active.size == crc.numFiles &&
      active.valuesIterator.map(_.size).sum == crc.tableSizeBytes
    val consistent = crc.allFiles.forall { files =>
      files.size == crc.numFiles && active.keySet == files.map(_.path).toSet &&
      files.forall(f => active(f.path).deletionVector == f.deletionVector)
    }
    if (complete && consistent) Some(active.values.toVector) else None
  }
}
