package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.connector.read.streaming.Offset
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSink}
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.sources.StreamSinkProvider
import org.apache.spark.sql.streaming.OutputMode
import org.openivm.spark.streaming.StreamingTableDefinition.sha256

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.util.Try

private[streaming] object StreamingCheckpointProgress {
  val InputBinding = "openivm.inputbinding"
  val InputCount   = "openivm.inputcount"
  val CommittedEnd = "openivm.committedend"

  def binding(target: StreamingTableTarget, semanticJson: String): Option[String] =
    StreamingTableDefinition
      .inputOrder(semanticJson)
      .map(order => sha256(s"${StreamingDeltaReset.generation(target)}\n$order"))

  private type Positions = Seq[Option[Offset]]

  private def receipt(root: Path): Path =
    new Path(root, s"${StreamingTableMetadata.OpenIvmDirectory}/idle-sources-v1")

  private def incomplete(start: Positions, end: Positions): Boolean =
    start.size != end.size || start.forall(_.isEmpty) ||
      start.indices.exists(i => start(i).isDefined && end(i).isEmpty)

  // Spark assigns offsets in analyzed source order, before CTE inlining. A streaming CTE
  // reference consumes its definition's inputs, not another set of checkpoint slots.
  def inputCount(frame: DataFrame): Int =
    frame.queryExecution.analyzed.collectLeaves().count {
      case _: CTERelationRef => false
      case leaf              => leaf.isStreaming
    }

  private def stateless(node: LogicalPlan): Boolean =
    !node.isStreaming || (node match {
      case j: Join if j.left.isStreaming && j.right.isStreaming => false
      case _: Project | _: Filter | _: SubqueryAlias | _: View | _: Union | _: Join | _: Generate | _: Expand |
          _: RepartitionOperation | _: RebalancePartitions | _: ResolvedHint | _: WithCTE | _: CTERelationDef =>
        node.children.forall(stateless)
      case other => other.children.isEmpty
    })

  // One sealed window per multi-input query. Its end authenticates the next start even if
  // Spark purges the prefix and stops before invoking the sink for that next batch.
  private final class Window(
      spark: SparkSession,
      root: Path,
      owner: String,
      query: String,
      batch: Long,
      start: Option[Positions],
      end: Positions
  ) {
    private val file  = receipt(root)
    private val fs    = file.getFileSystem(spark.sessionState.newHadoopConf())
    private val saved = if (fs.exists(file)) Some(StreamingTableMetadata.readText(fs, file)) else None
    val missing       = saved.isEmpty
    val waiting       = end.exists(_.isEmpty)
    val partial       = waiting || start.exists(_.exists(_.isEmpty))

    private def row(positions: Positions): String =
      sha256(positions.map(_.fold("-")(o => "+" + o.json)).mkString("\n"))
    private def seal(value: String): String = sha256(s"$owner\n$query\n${end.size}\n$value")
    private lazy val prior                  = start.fold("-")(row)
    private lazy val body                   = s"$batch\n$waiting\n$prior\n${row(end)}"
    lazy val digest                         = seal(body)
    private lazy val current                = s"$body\n$digest"

    def matches(beforeSink: Boolean): Boolean = saved.forall { value =>
      value == current || (value.split("\n", -1) match {
        case Array(id, open, _, last, digest) if digest == seal(value.take(value.lastIndexOf('\n'))) =>
          val adjacent = id == (batch - 1L).toString
          // After the last input starts, all subsequent batches must have every position.
          if (open == "true") beforeSink && adjacent && last == prior
          else
            open == "false" && !partial && Try(id.toLong).toOption.exists(n => n >= 0 && n < batch) &&
            (!adjacent || last == prior)
        case _ => false
      })
    }

    def publish(): Unit =
      if (missing) StreamingTableMetadata.writeNewAtomically(fs, file, current.getBytes(UTF_8))
      else if (!saved.contains(current))
        StreamingTableMetadata.writeReplacingAtomically(spark, file, current.getBytes(UTF_8))
  }

  def record(
      spark: SparkSession,
      root: Path,
      owner: String,
      width: Int,
      delta: DeltaSink,
      batch: Long,
      committedEnd: Option[String]
  ): Unit = {
    def invalid(): Nothing = StreamingTableErrors.invalid(s"Cannot verify streaming input positions at batch $batch")
    val query              = delta.queryId
    val offsets            = new StreamingReplayCheckpointLog.Offsets(spark, new Path(root, "offsets").toString)
    def at(id: Long): Positions = offsets.get(id).getOrElse(invalid()).offsets
    val end                     = at(batch)
    val start                   = if (batch == 0L) None else Some(at(batch - 1L))
    if (!isQueryId(query) || end.size != width || end.forall(_.isEmpty) || start.exists(incomplete(_, end))) invalid()
    val window = new Window(spark, root, owner, query, batch, start, end)
    if (!window.matches(beforeSink = true)) invalid()
    if (batch > 0L && window.partial && window.missing) {
      // Only the exact retry admitted as already written may reach Delta's duplicate-epoch check.
      if (
        window.waiting || !committedEnd.contains(window.digest) ||
        !DeltaLog.forTable(spark, delta.path).update().transactions.get(query).contains(batch)
      ) invalid()
    } else if (batch == 0L || window.partial) window.publish()
  }

  private def isQueryId(id: String): Boolean =
    id != null && Try(UUID.fromString(id)).toOption.exists(_.toString == id)

  def verifyUnstarted(spark: SparkSession, target: StreamingTableTarget): Unit =
    verify(spark, target, None)

  /** Under the lifecycle lock. A returned digest is valid only for this run's discarded legacy replay. */
  def verify(
      spark: SparkSession,
      target: StreamingTableTarget,
      semanticJson: String,
      frame: DataFrame
  ): Option[String] = verify(spark, target, Some(semanticJson -> frame))

  private def verify(
      spark: SparkSession,
      target: StreamingTableTarget,
      resume: Option[(String, DataFrame)]
  ): Option[String] = {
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
      if (committed.nonEmpty || !pristine || manager.exists(receipt(root)))
        refuse("missing checkpoint offsets for an existing stream")
      return None
    }
    // First CREATE persists its manifest before starting Spark, even for a zero-row batch.
    val (semanticJson, frame) = resume.getOrElse(refuse("native offsets require the original streaming manifest"))
    val width                 = inputCount(frame)
    val (batch, end)          = latest.get
    val query                 = writer.getOrElse(refuse("missing checkpoint query ID"))
    val previous              = if (batch > 0L) Some(batch - 1L) else None
    val commit                = committed.map(_._1)
    val progress              = s"offset $batch, commit ${commit.fold("missing")(_.toString)}"
    if (batch < 0L || batch == Long.MaxValue || (!commit.contains(batch) && commit != previous))
      refuse(s"inconsistent checkpoint progress ($progress)")
    // Delta retains transactions per application. A retained older writer must not re-consume a successor's rows.
    if (sink.transactions.keysIterator.exists(id => id != query && isQueryId(id)))
      refuse(s"conflicting Delta streaming query IDs ($progress)")
    if (end.offsets.size != width)
      refuse(s"checkpoint input count ${end.offsets.size} does not match $width streaming sources ($progress)")
    if (end.offsets.forall(_.isEmpty)) refuse(s"incomplete checkpoint range ($progress)")
    val start = previous.map(id => offsets.get(id).getOrElse(refuse(s"missing checkpoint start ($progress)")).offsets)
    if (start.exists(incomplete(_, end.offsets))) refuse(s"incomplete checkpoint range ($progress)")
    val inputs = binding(target, semanticJson)
    if (
      inputs.isEmpty && (end.offsets.exists(_.isEmpty) || start
        .exists(_.exists(_.isEmpty)) || manager.exists(receipt(root)))
    )
      refuse(s"unverified input order ($progress)")
    val committedEnd = inputs.flatMap { owner =>
      val window     = new Window(spark, root, owner, query, batch, start, end.offsets)
      val txn        = sink.transactions.get(query)
      val beforeSink = commit == previous && txn == previous
      if (!window.matches(beforeSink)) refuse(s"conflicting source positions ($progress)")
      val unprovedStart = start.filter(_.exists(_.isEmpty)).exists { positions =>
        val retained = offsets.get(None, previous)
        if (
          retained.lastOption.forall(_._2.offsets != positions) ||
          retained.indices.drop(1).exists(i => incomplete(retained(i - 1)._2.offsets, retained(i)._2.offsets))
        )
          refuse(s"lost checkpoint source position ($progress)")
        window.missing && retained.head._1 != 0L
      }
      if (unprovedStart) {
        // Spark discards a completed stateless replay. Do not turn that into durable proof
        // of a missing start: a later restore might actually have to write this batch.
        if (
          window.waiting || !txn.contains(batch) || manager.exists(new Path(root, "state")) ||
          !stateless(frame.queryExecution.analyzed)
        )
          refuse(s"cannot prove absent source positions ($progress)")
        Some(window.digest)
      } else {
        if (window.missing && window.partial && (txn.contains(batch) || (beforeSink && batch > 0L))) window.publish()
        None
      }
    }

    // Spark persists the end first, Delta commits the epoch, then Spark publishes the commit.
    if (batch == 0L && commit.isEmpty && pristine) return None
    val epoch =
      sink.transactions.getOrElse(query, refuse(s"no Delta transaction for the checkpoint query ID ($progress)"))
    if (epoch == batch || commit.contains(epoch)) return committedEnd

    // Only a verified, stateless copy may advance Spark's commit without a sink batch.
    def mismatch(): Nothing = refuse(s"checkpoint ($progress) disagrees with Delta query epoch $epoch")
    val (id, record)        = committed.getOrElse(mismatch())
    if (id < 2L || epoch != id - 1L || manager.exists(new Path(root, "state"))) mismatch()
    val copy = offsets.get(id).getOrElse(mismatch())
    if (copy.offsets.size != width || copy.offsets.exists(_.isEmpty)) mismatch()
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
    None
  }
}

/** A progress listener can lag the next purge. Publish before Delta can commit the batch instead. */
final class StreamingPositionSink extends StreamSinkProvider {
  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode
  ): Sink = {
    val binding      = parameters(StreamingCheckpointProgress.InputBinding)
    val width        = parameters(StreamingCheckpointProgress.InputCount).toInt
    val checkpoint   = new Path(parameters("checkpointLocation"))
    val committedEnd = parameters.get(StreamingCheckpointProgress.CommittedEnd)
    val options = parameters - StreamingCheckpointProgress.InputBinding - StreamingCheckpointProgress.InputCount -
      StreamingCheckpointProgress.CommittedEnd
    val delta = new DeltaDataSource().createSink(sqlContext, options, partitionColumns, outputMode) match {
      case sink: DeltaSink => sink
      case _               => StreamingTableErrors.invalid("Cannot identify the Delta streaming writer")
    }
    new Sink {
      override def addBatch(batchId: Long, data: DataFrame): Unit = {
        StreamingCheckpointProgress.record(
          sqlContext.sparkSession,
          checkpoint,
          binding,
          width,
          delta,
          batchId,
          committedEnd
        )
        delta.addBatch(batchId, data)
      }
      override def toString: String = delta.toString
    }
  }
}
