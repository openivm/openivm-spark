package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddFile, RemoveFile}
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource
import org.openivm.spark.common.DeltaCommits._
import org.openivm.spark.common.StatementSnapshots

import scala.util.control.NonFatal

/** Bind a small upstream MV to the files at its locked Delta version. Avoid submitting both
  * the planning and execution file-listing jobs on each read. An unlocked source must be version-pinned.
  */
private[commands] object LockedDeltaScan {
  def bind(source: ResolvedSource): DataFrame           = bind(Seq(source)).head
  def pinned(rows: DataFrame, version: Long): DataFrame = scan(rows, version, None)

  /** [[bind]] of each of `sources`. */
  def bind(sources: Seq[ResolvedSource]): Seq[DataFrame] = {
    val plans = sources.map(source => scanned(source.rows, source.version, Some(source.log)))
    val frames = sources.headOption.toSeq.flatMap { first =>
      StatementSnapshots.framesOf(first.rows.sparkSession, plans.flatten)
    }.iterator
    sources.zip(plans).map { case (source, plan) => plan.fold(source.rows)(_ => frames.next()) }
  }

  // A full clock rewrite reads every file regardless of its data size. The
  // log budget still bounds the descriptor list and the scan keeps its splits.
  def wholeTarget(rows: DataFrame, version: Long): DataFrame =
    scan(rows, version, None, whole = rows.sparkSession.sparkContext.isLocal)

  private def scan(rows: DataFrame, version: Long, lock: Option[DeltaLog], whole: Boolean = false): DataFrame =
    scanned(rows, version, lock, whole).fold(rows)(StreamingDatasetAccess.ofRows(rows.sparkSession, _))

  private def scanned(
      rows: DataFrame,
      version: Long,
      lock: Option[DeltaLog],
      whole: Boolean = false
  ): Option[LogicalPlan] = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val plan  = rows.queryExecution.analyzed
    if (plan.collectLeaves().size != 1) return None
    val updated = plan.transformUp {
      case leaf: LogicalRelation if !leaf.isStreaming =>
        val data = for {
          relation <- Option(leaf.relation).collect { case r: HadoopFsRelation => r }
          index    <- Option(relation.location).collect { case t: TahoeLogFileIndex => t }
          if index.partitionFilters.isEmpty &&
            lock.fold(index.versionToUse.contains(version))(log =>
              (index.deltaLog eq log) && index.versionToUse.isEmpty && !lacksChecksum(log, version)
            )
          snap = lock.fold(index.getSnapshot)(StatementSnapshots.latest)
          if snap.version == version && index.metadata.id == snap.metadata.id
          files <- committedFiles(snap, conf, whole)
        } yield {
          val local = new TahoeBatchFileIndex(spark, "openivm_locked_source", files, index.deltaLog, index.path, snap) {
            override def matchingFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[AddFile] =
              if (partitionFilters.isEmpty) addFiles else super.matchingFiles(partitionFilters, dataFilters)
          }
          leaf.copy(relation = relation.copy(location = local)(spark))
        }
        data.getOrElse(leaf)
    }
    if (updated eq plan) None else Some(updated)
  } catch { case NonFatal(_) => None }

  // Declining leaves the stock scan in place, so only a loaded snapshot at the
  // locked version without a checksum may skip the log refresh that cannot bind.
  private def lacksChecksum(log: DeltaLog, version: Long): Boolean = {
    val loaded = log.unsafeVolatileSnapshot
    loaded.version == version && loaded.checksumOpt.isEmpty
  }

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
    val active = scala.collection.mutable.LinkedHashMap.empty[String, AddFile]
    val paths  = deltas.map(_.getPath)
    if (!paths.zipWithIndex.forall { case (p, v) => FileNames.isDeltaFile(p) && FileNames.deltaVersion(p) == v.toLong })
      return None
    // The pinned snapshot already lists these commits. Re-listing the live
    // table here adds a directory scan per input and can see a later head. With the lookup cache the listing is the one
    // the refresh has, or the only call, and a commit that it does not have leaves the stock scan in place below.
    lazy val hadoopConf = log.newDeltaHadoopConf()
    val commits =
      if (StatementSnapshots.remembers) log.commits(0L, snapshot.version).map(_._2)
      else paths.iterator.map(path => log.store.read(path, hadoopConf).map(Action.fromJson))
    commits.foreach { files =>
      // A deletion-vector update removes and adds the same data path in
      // one commit. Match the old descriptor before installing the new one.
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
    val complete = active.size == crc.numFiles &&
      active.valuesIterator.map(_.size).sum == crc.tableSizeBytes
    val consistent = crc.allFiles.forall { files =>
      files.size == crc.numFiles && active.keySet == files.map(_.path).toSet &&
      files.forall(f => active(f.path).deletionVector == f.deletionVector)
    }
    if (complete && consistent) Some(active.values.toVector) else None
  }
}
