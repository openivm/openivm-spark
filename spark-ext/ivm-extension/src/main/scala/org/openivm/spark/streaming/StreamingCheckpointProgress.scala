package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.util.Try

private[streaming] object StreamingCheckpointProgress {
  private def isQueryId(id: String): Boolean =
    id != null && Try(UUID.fromString(id)).toOption.exists(_.toString == id)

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
    if (writer.exists(id => !isQueryId(id))) refuse("invalid checkpoint query ID")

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
    // Delta retains transactions per application. A retained older writer must not re-consume a successor's rows.
    if (sink.transactions.keysIterator.exists(id => id != query && isQueryId(id)))
      refuse(s"conflicting Delta streaming query IDs ($progress)")
    if (end.offsets.forall(_.isEmpty)) refuse(s"incomplete checkpoint range ($progress)")
    previous.foreach { id =>
      val start = offsets.get(id).getOrElse(refuse(s"missing checkpoint start ($progress)")).offsets
      if (
        start.size != end.offsets.size || start.forall(_.isEmpty) ||
        start.indices.exists(i => start(i).isDefined && end.offsets(i).isEmpty)
      )
        refuse(s"incomplete checkpoint range ($progress)")
      // An idle UNION branch may have no start, but an established position cannot disappear.
      val absent  = start.indices.filter(i => start(i).isEmpty)
      var earlier = id
      while (absent.nonEmpty && earlier > 0L) {
        earlier -= 1L
        val prior = offsets.get(earlier).getOrElse(refuse(s"cannot prove absent source positions ($progress)")).offsets
        if (prior.size != start.size || prior.forall(_.isEmpty) || absent.exists(i => prior(i).isDefined))
          refuse(s"lost checkpoint source position ($progress)")
      }
    }

    // Spark persists the end first, Delta commits the epoch, then Spark publishes the commit.
    if (batch == 0L && commit.isEmpty && pristine) return
    val epoch =
      sink.transactions.getOrElse(query, refuse(s"no Delta transaction for the checkpoint query ID ($progress)"))
    if (epoch == batch || commit.contains(epoch)) return

    // Only a verified, stateless copy may advance Spark's commit without a sink batch.
    def mismatch(): Nothing = refuse(s"checkpoint ($progress) disagrees with Delta query epoch $epoch")
    val (id, record)        = committed.getOrElse(mismatch())
    if (id < 2L || epoch != id - 1L || manager.exists(new Path(root, "state"))) mismatch()
    val copy = offsets.get(id).getOrElse(mismatch())
    if (copy.offsets.exists(_.isEmpty)) mismatch()
    val original       = offsets.get(epoch)
    val originalCommit = commits.get(epoch)
    if (original.exists(_ != copy) || originalCommit.exists(_ != record)) mismatch()

    // With one retained batch Spark can purge both originals before the next sink write.
    // Keep one receipt outside the purged logs, never derive it from the surviving copy alone.
    val proof      = new Path(StreamingTableMetadata.definitionPath(target).getParent, "committed-replay-v1")
    val fs         = proof.getFileSystem(conf)
    val positions  = copy.offsets.flatten.map(_.json).mkString("\n")
    val generation = StreamingDeltaReset.generation(target)
    val metadata   = copy.metadata.fold("")(_.json)
    val digest  = StreamingTableDefinition.sha256(s"$generation\n$query\n$epoch\n$metadata\n$positions\n${record.json}")
    val exists  = fs.exists(proof)
    val matches = exists && StreamingTableMetadata.readText(fs, proof) == digest
    if (original.isEmpty || originalCommit.isEmpty) {
      if (batch == id || !matches) mismatch()
    } else if (batch == id && !matches) {
      if (exists) StreamingTableMetadata.writeReplacingAtomically(spark, proof, digest.getBytes(UTF_8))
      else StreamingTableMetadata.writeNewAtomically(fs, proof, digest.getBytes(UTF_8))
    }
  }
}
