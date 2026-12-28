package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.streaming.checkpointing.{CommitLog, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.StreamMetadata

private[streaming] object StreamingReplayCheckpointLog {
  type Offsets = OffsetSeqLog
  type Commits = CommitLog

  def queryId(path: Path, conf: Configuration): Option[String] = StreamMetadata.read(path, conf).map(_.id)

  def committedFirstOffsets(spark: SparkSession, checkpoint: String): Option[Seq[String]] = {
    val offsets = new OffsetSeqLog(spark, new Path(checkpoint, "offsets").toString)
    val commits = new CommitLog(spark, new Path(checkpoint, "commits").toString)
    for {
      (0L, first) <- offsets.getLatest()
      if first.offsets.nonEmpty && first.offsets.forall(_.isDefined)
      if commits.getLatest().exists(_._1 == 0L)
    } yield first.offsets.flatten.map(_.json)
  }

  def latestCommitted(spark: SparkSession, checkpoint: String): Option[CommittedReplayBatch] = {
    val offsets = new OffsetSeqLog(spark, new Path(checkpoint, "offsets").toString)
    val commits = new CommitLog(spark, new Path(checkpoint, "commits").toString)
    for {
      latest <- offsets.getLatest()
      (batchId, current) = latest
      if batchId >= 0L && batchId < Long.MaxValue
      committed <- commits.getLatest()
      if committed._1 == batchId
      // The first batch has no start offset.
      previous <-
        if (batchId == 0L) Some(Seq.fill(current.offsets.size)(Option.empty[String]))
        else offsets.get(batchId - 1L).map(_.offsets.map(_.map(_.json)))
    } yield CommittedReplayBatch(
      batchId,
      previous,
      current.offsets.map(_.map(_.json)),
      () => {
        // Do not overwrite a concurrent writer. If interrupted between adds, Spark sees an
        // uncommitted empty batch, which is safe to execute normally on the next restart.
        if (!offsets.add(batchId + 1L, current))
          throw new IllegalStateException(s"Committed replay repair offset batch ${batchId + 1L} already exists")
        if (!commits.add(batchId + 1L, committed._2))
          throw new IllegalStateException(s"Committed replay repair commit batch ${batchId + 1L} already exists")
      }
    )
  }
}
