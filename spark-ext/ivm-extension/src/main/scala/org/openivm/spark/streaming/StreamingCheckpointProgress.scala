package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog

import java.util.UUID
import scala.util.Try

private[streaming] object StreamingCheckpointProgress {

  /** Under the lifecycle lock, after stopping the old writer and before binding lookups or repairing replay. */
  def verify(spark: SparkSession, target: StreamingTableTarget): Unit = {
    def refuse(reason: String): Nothing =
      StreamingTableErrors.invalid(
        s"Cannot resume ${target.sqlIdentifier}: $reason. Restore the matching checkpoint and Delta target together."
      )

    val root    = new Path(target.checkpointLocation)
    val conf    = spark.sessionState.newHadoopConf()
    val manager = StreamingCheckpointFileManager.create(root, conf)
    val writer  = StreamingReplayCheckpointLog.queryId(new Path(root, "metadata"), conf)
    if (writer.exists(id => id == null || !Try(UUID.fromString(id)).toOption.exists(_.toString == id)))
      refuse("invalid checkpoint query ID")

    // Constructing a Spark log creates its directory, even when it is only used for reads.
    val offsetPath   = new Path(root, "offsets")
    val commitPath   = new Path(root, "commits")
    lazy val offsets = new StreamingReplayCheckpointLog.Offsets(spark, offsetPath.toString)
    lazy val commits = new StreamingReplayCheckpointLog.Commits(spark, commitPath.toString)
    val latest       = if (manager.exists(offsetPath)) offsets.getLatest() else None
    val committed    = if (manager.exists(commitPath)) commits.getLatest() else None
    val sink         = DeltaLog.forTable(spark, new Path(target.dataPath)).update()
    if (sink.metadata.id != target.deltaTableId) refuse("Delta target identity changed")
    def pristine: Boolean = sink.transactions.isEmpty && sink.numOfFiles == 0L

    if (latest.isEmpty) {
      if (committed.nonEmpty || !pristine) refuse("missing checkpoint offsets for an existing stream")
      return
    }
    val (batch, end) = latest.get
    val query        = writer.getOrElse(refuse("missing checkpoint query ID"))
    val previous     = if (batch > 0L) Some(batch - 1L) else None
    val commit       = committed.map(_._1)
    val progress     = s"offset $batch, commit ${commit.fold("missing")(_.toString)}"
    if (batch < 0L || batch == Long.MaxValue || (!commit.contains(batch) && commit != previous))
      refuse(s"inconsistent checkpoint progress ($progress)")
    if (
      end.offsets.forall(_.isEmpty) ||
      previous.exists(id => offsets.get(id).forall(_.offsets.size != end.offsets.size))
    ) refuse(s"incomplete checkpoint range ($progress)")

    // Spark persists the end first, Delta commits the epoch, then Spark publishes the commit.
    if (batch == 0L && commit.isEmpty && pristine) return
    val epoch =
      sink.transactions.getOrElse(query, refuse(s"no Delta transaction for the checkpoint query ID ($progress)"))
    if (epoch == batch || commit.contains(epoch)) return

    // Committed replay repair copies both native records without running a sink batch.
    val repaired = committed.exists { case (id, record) =>
      id >= 2L && epoch == id - 1L && !manager.exists(new Path(root, "state")) &&
      offsets.get(epoch).exists(original => offsets.get(id).contains(original)) &&
      commits.get(epoch).contains(record)
    }
    if (!repaired) refuse(s"checkpoint ($progress) disagrees with Delta query epoch $epoch")
  }
}
