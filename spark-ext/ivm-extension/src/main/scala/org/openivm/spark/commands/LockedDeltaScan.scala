package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource

import scala.util.control.NonFatal

/** Bind a small upstream MV to the files at its locked Delta version. Avoid submitting both
  * the planning and execution file-listing jobs on each read. An unlocked source must be version-pinned.
  */
private[commands] object LockedDeltaScan {
  def bind(source: ResolvedSource): DataFrame           = scan(source.rows, source.version, Some(source.log))
  def pinned(rows: DataFrame, version: Long): DataFrame = scan(rows, version, None)

  private def scan(rows: DataFrame, version: Long, lock: Option[DeltaLog]): DataFrame = try {
    val spark = rows.sparkSession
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
          files <- committedFiles(snap, spark.sessionState.conf.filesMaxPartitionBytes)
        } yield {
          val local = new TahoeBatchFileIndex(spark, "openivm_locked_source", files, index.deltaLog, index.path, snap) {
            override def matchingFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[AddFile] =
              if (partitionFilters.isEmpty) addFiles else super.matchingFiles(partitionFilters, dataFilters)
          }
          leaf.copy(relation = relation.copy(location = local)(spark))
        }
        data.getOrElse(leaf)
    }
    if (updated eq plan) rows else StreamingDatasetAccess.ofRows(spark, updated)
  } catch { case NonFatal(_) => rows }

  // The checksum only bounds the work. Derive the actual scan from a complete, contiguous
  // transaction log. Leave checkpointed histories and deletion vectors to Delta.
  private def committedFiles(snapshot: Snapshot, maxBytes: Long): Option[Seq[AddFile]] = {
    val log = snapshot.deltaLog
    if (snapshot.version < 0 || snapshot.version >= log.checkpointInterval(snapshot.metadata)) return None
    val crc   = snapshot.checksumOpt.filter(_.tableSizeBytes <= maxBytes).getOrElse(return None)
    val known = crc.allFiles.filter(_.size == crc.numFiles).getOrElse(return None)
    if (known.exists(_.deletionVector != null)) return None
    val active   = scala.collection.mutable.LinkedHashMap.empty[String, AddFile]
    var expected = 0L
    log.getChanges(0L, failOnDataLoss = true).takeWhile(_._1 <= snapshot.version).foreach { case (version, actions) =>
      if (version != expected) return None
      expected += 1
      actions.foreach {
        case f: AddFile =>
          if (f.deletionVector != null || active.put(f.path, f).isDefined) return None
        case r: RemoveFile =>
          if (r.deletionVector != null || active.remove(r.path).isEmpty) return None
        case _ => ()
      }
    }
    if (
      expected == snapshot.version + 1 && active.keySet == known.map(_.path).toSet &&
      active.valuesIterator.map(_.size).sum == crc.tableSizeBytes
    )
      Some(active.values.toVector)
    else None
  }
}
