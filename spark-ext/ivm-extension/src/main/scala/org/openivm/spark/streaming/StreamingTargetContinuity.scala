package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, SetTransaction}
import org.openivm.spark.common.DeltaCommitClassifier

import java.util.UUID
import scala.util.Try

/** A streaming table's target must stay continuous after the stream's last batch. Delta RESTORE keeps the writer
  * epoch, so the stream recovers only from a storage-level copy of its target or a rebuild. A batch written on top of
  * the restored rows would hide the loss, and a reader that consumed them would be ahead of a recovered copy, whose
  * resumed stream reuses those Delta versions for the rows it writes again.
  */
private[spark] object StreamingTargetContinuity {

  /** Whether the snapshot carries the OpenIVM streaming-table ownership marker. */
  def owned(snapshot: Snapshot): Boolean =
    snapshot.metadata.configuration
      .get(StreamingTableMetadata.OwnerMarkerKey)
      .contains(StreamingTableMetadata.OwnerMarkerValue)

  /** Refuses `reader` when the OpenIVM streaming target at `log`, as of `snapshot`, has a commit that the stream's
    * resume, or its check of its newest batch, refuses: a RESTORE, or a row change the stream did not write. Other
    * Delta tables pass.
    */
  def requireReadable(spark: SparkSession, log: DeltaLog, snapshot: Snapshot, table: String, reader: String): Unit =
    if (owned(snapshot)) {
      val query = writerQuery(spark, log)
      // Resume's rule after the newest batch, then that batch's own check: a change that landed while the batch was
      // written precedes its commit, and the stream stopped right after it.
      val newestBatch = newest(log, writer(query, _), snapshot.version)._1.map(_._2)
      unproven(log, snapshot.version, query, Long.MaxValue)
        .orElse(newestBatch.flatMap(unproven(log, snapshot.version, query, _)))
        .foreach { after =>
          StreamingTableErrors.invalid(
            s"Cannot read $table for $reader: cannot prove target continuity through Delta version " +
              s"${snapshot.version}. Its history $after contains a RESTORE or a row change that the stream did " +
              "not write, so the stream cannot resume, and its readers wait until it is recovered. " +
              StreamingCheckpointProgress.RecoveryHint +
              " DROP STREAMING TABLE also drops the materialized views and streaming tables that read it."
          )
        }
    }

  /** Refuses `batch` of `query` on the OpenIVM streaming target at `log` under the rule that resume applies, from the
    * stream's last batch before this one through `snapshot`. Only `batch`'s own commit may join the row-neutral ones,
    * so the same check passes a replayed batch, and after the write it catches a change that landed during it.
    */
  def requireWritable(
      spark: SparkSession,
      log: DeltaLog,
      snapshot: Snapshot,
      query: Option[String],
      table: String,
      batch: Long
  ): Unit =
    if (owned(snapshot))
      unproven(log, snapshot.version, query.orElse(writerQuery(spark, log)), batch).foreach { after =>
        StreamingTableErrors.invalid(
          s"Cannot write batch $batch to $table: cannot prove target continuity through Delta version " +
            s"${snapshot.version}. Its history $after contains a RESTORE or a row change that the stream did not " +
            "write, so the stream stops. " + StreamingCheckpointProgress.RecoveryHint
        )
      }

  // Where the unproven history starts, or None when every commit through `end` after the writer's newest batch before
  // `batch` is `batch`'s own or changes no rows, and none is a RESTORE back to that batch.
  private def unproven(log: DeltaLog, end: Long, query: Option[String], batch: Long): Option[String] = {
    val (last, oldest) = newest(log, txn => writer(query, txn) && txn.version < batch, end)
    val base           = last.fold(oldest - 1L)(_._1)
    def own(actions: Seq[Action]): Boolean =
      actions.exists { case txn: SetTransaction => writer(query, txn) && txn.version == batch; case _ => false }
    val continuous = Try(DeltaCommitClassifier.unchangedSuffixStart(log, base, end, own)).toOption.flatten
    if (continuous.contains(base)) None
    else Some(last.fold(s"from Delta version $oldest")(v => s"after its stream's batch at Delta version ${v._1}"))
  }

  // Without a query ID, any streaming query ID is the writer's.
  private def writer(query: Option[String], txn: SetTransaction): Boolean =
    query.fold(Try(UUID.fromString(txn.appId)).toOption.exists(_.toString == txn.appId))(_ == txn.appId)

  private def writerQuery(spark: SparkSession, log: DeltaLog): Option[String] = {
    val metadata = new Path(new Path(log.dataPath, StreamingTableMetadata.CheckpointDirectory), "metadata")
    Try(StreamingReplayCheckpointLog.queryId(metadata, spark.sessionState.newHadoopConf())).toOption.flatten
  }

  // The newest commit through `end` with a SetTransaction that `last` accepts, as its version and that transaction's
  // epoch, read backwards in growing windows, and the oldest retained version read.
  private def newest(log: DeltaLog, last: SetTransaction => Boolean, end: Long): (Option[(Long, Long)], Long) = {
    var upper  = end
    var width  = 4L
    var oldest = end + 1L
    while (upper >= 0L) {
      val lower = math.max(0L, upper - width + 1L)
      var found = Option.empty[(Long, Long)]
      log.getChanges(lower, failOnDataLoss = false).takeWhile(_._1 <= upper).foreach { case (version, actions) =>
        oldest = math.min(oldest, version)
        actions.collectFirst { case txn: SetTransaction if last(txn) => txn.version }.foreach { epoch =>
          found = Some(version -> epoch)
        }
      }
      if (found.nonEmpty || lower == 0L || oldest > lower) return (found, oldest)
      upper = lower - 1L
      width *= 8L
    }
    (None, oldest)
  }
}
