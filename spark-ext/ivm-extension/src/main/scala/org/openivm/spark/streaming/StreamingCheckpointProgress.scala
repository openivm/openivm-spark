package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.connector.read.streaming.Offset
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sources.DeltaSink
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate}
import org.openivm.spark.streaming.StreamingTableDefinition.sha256

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.util.Try

private[streaming] object StreamingCheckpointProgress extends Logging {
  val InputBinding = "openivm.inputbinding"
  val InputCount   = "openivm.inputcount"
  val CommittedEnd = "openivm.committedend"

  /** SQL cannot restore a matching pair: RESTORE TABLE rolls back rows but keeps the writer epoch. */
  private[streaming] val RecoveryHint =
    "Restore the whole target directory, including its _openivm-checkpoint, from one storage-level copy, or " +
      "DROP STREAMING TABLE and CREATE it again to rebuild it from its sources. RESTORE TABLE does not restore " +
      "the checkpoint or the Delta writer epoch."

  private val AdoptionHint =
    "If this target and its checkpoint come from one copy, as after an upgrade from a release that predates range " +
      s"proofs, set ${FeatureGate.StreamingAdoptLegacyCheckpointsKey}=true to adopt that epoch once."

  // A state store's file for one version: HDFS-backed `.delta` or `.snapshot`, RocksDB `.zip` or `.changelog`, the
  // latter two optionally with a checkpoint ID after the version.
  private val StateVersion = """([0-9]{1,18})(?:_[^.]+)?\.(?:delta|snapshot|zip|changelog)""".r

  /** The checkpoint's state-store directories, relative to its `state` directory, without a file for `version`. */
  private def stateGaps(root: Path, conf: Configuration, version: Long): Seq[String] = {
    val state = new Path(root, "state")
    val fs    = state.getFileSystem(conf)
    if (version == 0L || !fs.exists(state)) return Nil
    val held  = scala.collection.mutable.Map.empty[Path, Set[Long]]
    val files = fs.listFiles(state, true)
    while (files.hasNext) {
      val file = files.next().getPath
      file.getName match {
        case StateVersion(number) => held(file.getParent) = held.getOrElse(file.getParent, Set.empty) + number.toLong
        case _                    =>
      }
    }
    val prefix = state.toUri.getPath.stripSuffix("/") + "/"
    held
      .collect { case (store, versions) if !versions.contains(version) => store.toUri.getPath.stripPrefix(prefix) }
      .toSeq
      .sorted
  }

  def binding(target: StreamingTableTarget, semanticJson: String): Option[String] =
    StreamingTableDefinition
      .inputOrder(semanticJson)
      .map(order => sha256(s"${StreamingDeltaReset.generation(target)}\n$order"))

  private type Positions = Seq[Option[Offset]]

  private def idleSources(root: Path): Path =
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
    private val file  = idleSources(root)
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

  /** Called by the proving sink before a multi-input batch reaches Delta, ahead of its range tag and receipt. */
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

  private val FirstOffsetTemp = """\.0\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.tmp""".r

  def verifyUnstarted(spark: SparkSession, target: StreamingTableTarget): Unit =
    verify(spark, target, None)

  /** Under the lifecycle lock, after stopping the old writer and before binding lookups or repairing replay.
    * A returned digest is valid only for this run's discarded legacy replay.
    */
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
      StreamingTableErrors.invalid(s"Cannot resume ${target.sqlIdentifier}: $reason. $RecoveryHint")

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
    val log          = DeltaLog.forTable(spark, new Path(target.dataPath))
    val sink         = log.update()
    if (sink.metadata.id != target.deltaTableId) refuse("Delta target identity changed")
    def pristine: Boolean = sink.transactions.isEmpty && sink.numOfFiles == 0L

    if (latest.isEmpty) {
      if (committed.nonEmpty || !pristine || manager.exists(idleSources(root)))
        refuse("missing checkpoint offsets for an existing stream")
      // Spark ignores failed atomic writes in getLatest, but 4.1 rejects even an empty temp on first start.
      if (resume.nonEmpty && writer.nonEmpty && manager.exists(offsetPath)) {
        val files                      = manager.list(offsetPath)
        val state                      = new Path(root, "state")
        def empty(path: Path): Boolean = !manager.exists(path) || manager.list(path).isEmpty
        val abandoned = files.nonEmpty && files.forall { file =>
          file.isFile && file.getLen == 0L && FirstOffsetTemp.pattern.matcher(file.getPath.getName).matches()
        }
        if (abandoned && empty(commitPath) && empty(state)) {
          val fs = offsetPath.getFileSystem(conf)
          files.foreach { file =>
            if (!fs.delete(file.getPath, false)) refuse("could not remove an abandoned first offset temporary file")
          }
        }
      }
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
        .exists(_.exists(_.isEmpty)) || manager.exists(idleSources(root)))
    )
      refuse(s"unverified input order ($progress)")
    // A refusal must leave the checkpoint unchanged, so receipts are written only once every check passes.
    val (committedEnd, unsealed) = inputs.fold((Option.empty[String], Option.empty[Window])) { owner =>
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
        (Some(window.digest), None)
      } else if (window.missing && window.partial && (txn.contains(batch) || (beforeSink && batch > 0L)))
        (None, Some(window))
      else (None, None)
    }

    // Spark persists the end first, Delta commits the epoch, then Spark publishes the commit.
    if (batch == 0L && commit.isEmpty && pristine) {
      unsealed.foreach(_.publish())
      return None
    }
    val owned = StreamingSinkProof.latestOwned(log, query, sink.version)
    // An expired SetTransaction still has its retained commit as proof of the epoch, but the
    // native sink no longer skips that epoch, so a pending batch it wrote would be duplicated.
    val epoch = sink.transactions.getOrElse(
      query, {
        val expired = owned
          .filter(StreamingSinkProof.expired(log, sink, _))
          .getOrElse(refuse(s"no Delta transaction for the checkpoint query ID ($progress)"))
        if (expired.epoch == batch && !commit.contains(batch))
          refuse(s"Delta expired the writer transaction of written pending batch $batch ($progress)")
        expired.epoch
      }
    )
    // A target and checkpoint restored from different recovery points can share the query and
    // epoch. The epoch's tagged Delta commit, or the receipt the sink left in this checkpoint after
    // that commit, proves which end offsets it wrote. The receipt names that exact commit by its
    // version, writer time and added data files, so it still proves the pairing after Delta log
    // cleanup while the target holds those files.
    val written  = owned.filter(_.epoch == epoch)
    val original = offsets.get(epoch)
    val receipt = StreamingSinkProof.readReceipt(spark, root, epoch).map { text =>
      val value = StreamingSinkProof.Receipt
        .decode(text)
        .getOrElse(refuse(s"unreadable sink receipt for batch $epoch ($progress)"))
      if (value.query != query || value.epoch != epoch)
        refuse(s"sink receipt for batch $epoch belongs to another query or batch ($progress)")
      value
    }
    def verifyRange(ends: Seq[Option[String]]): Unit = {
      val range = StreamingSinkProof.range(query, epoch, ends)
      if (written.flatMap(_.tag).exists(_.range != range) || receipt.exists(_.range != range))
        refuse(s"checkpoint source range of batch $epoch differs from the Delta commit that wrote it ($progress)")
    }
    original.foreach(end => verifyRange(end.offsets.map(_.map(_.json))))
    // A commit written before range proofs carries no OpenIVM tag, and its checkpoint has no receipt, or only the one
    // an earlier adoption recorded. Only the operator can attest that such a pair comes from one copy.
    val legacy   = written.forall(value => value.tag.isEmpty && !value.marked) && receipt.forall(_.adopted)
    val adopting = legacy && StreamingLifecycleSettings.fromSpark(spark).adoptLegacyCheckpoints
    def unproven(reason: String): Nothing =
      StreamingTableErrors.invalid(
        s"Cannot resume ${target.sqlIdentifier}: cannot prove that Delta query epoch $epoch wrote the checkpoint " +
          s"source range of that batch ($progress). $reason ${if (legacy) s"$AdoptionHint " else ""}$RecoveryHint"
      )
    val wrongCommit = s"the Delta commit of batch $epoch is not the commit this checkpoint recorded ($progress)"
    val transaction = sink.setTransactions.find(_.appId == query)
    (written, receipt) match {
      case (_, Some(value)) if value.adopted =>
        // Adoption recorded the writer transaction and the target version through which it checked continuity.
        if (
          !transaction.exists(_.version == epoch) || !transaction.flatMap(_.lastUpdated).contains(value.updated) ||
          sink.version < value.version
        ) refuse(wrongCommit)
      case (Some(commit), Some(value)) if !StreamingSinkProof.recorded(value, commit) => refuse(wrongCommit)
      case (None, Some(value)) =>
        if (
          !transaction.exists(_.version == epoch) || !transaction.flatMap(_.lastUpdated).contains(value.updated) ||
          sink.version < value.version || StreamingSinkProof.retained(log, value.version)
        ) refuse(wrongCommit)
        if (value.files.isEmpty)
          unproven("Delta log cleanup removed its commit, which added no data files to identify it.")
        val missing = StreamingSinkProof.missingFiles(sink, value)
        if (missing.nonEmpty)
          unproven(
            s"Delta log cleanup removed its commit, and the target no longer holds ${missing.size} of the " +
              s"${value.files.size} data files that commit added, for example ${missing.head}."
          )
      case _ =>
    }

    val atEpoch = epoch == batch || commit.contains(epoch)
    val replayProof: Option[() => Unit] =
      if (atEpoch) {
        if (original.isEmpty) refuse(s"missing checkpoint offsets for Delta query epoch $epoch ($progress)")
        None
      } else {
        // Only a verified, stateless copy may advance Spark's commit without a sink batch.
        def mismatch(): Nothing = refuse(s"checkpoint ($progress) disagrees with Delta query epoch $epoch")
        val (id, record)        = committed.getOrElse(mismatch())
        if (id < 1L || epoch != id - 1L || manager.exists(new Path(root, "state"))) mismatch()
        val copy = offsets.get(id).getOrElse(mismatch())
        if (copy.offsets.size != width || copy.offsets.exists(_.isEmpty)) mismatch()
        val originalCommit = commits.get(epoch)
        if (original.exists(_ != copy) || originalCommit.exists(_ != record)) mismatch()

        // With one retained batch Spark can purge both originals before the next sink write.
        // Keep one receipt outside the purged logs, never derive it from the surviving copy alone.
        val proof      = new Path(StreamingTableMetadata.definitionPath(target).getParent, "committed-replay-v1")
        val fs         = proof.getFileSystem(conf)
        val positions  = copy.offsets.flatten.map(_.json).mkString("\n")
        val generation = StreamingDeltaReset.generation(target)
        val metadata   = copy.metadata.fold("")(_.json)
        val digest     = sha256(s"$generation\n$query\n$epoch\n$metadata\n$positions\n${record.json}")
        val exists     = fs.exists(proof)
        val matches    = exists && StreamingTableMetadata.readText(fs, proof) == digest
        val saveProof: () => Unit = () =>
          if (exists) StreamingTableMetadata.writeReplacingAtomically(spark, proof, digest.getBytes(UTF_8))
          else StreamingTableMetadata.writeNewAtomically(fs, proof, digest.getBytes(UTF_8))
        if (batch > id) {
          if (matches) {
            // The replay receipt proves the copy, not the sink write. Check its ordered offsets at the writer epoch.
            if (original.isEmpty) verifyRange(copy.offsets.map(_.map(_.json)))
            None
          } else if (legacy && original.nonEmpty && originalCommit.nonEmpty) {
            // A release before replay receipts repaired the replay, then planned the next batch. Spark purges only
            // batches more than its retained minimum below the one it plans, so the originals still prove the copy, as
            // before that plan. Only an adoption gets as far as recording the receipt they prove.
            Some(saveProof)
          } else mismatch()
        } else if (original.isEmpty || originalCommit.isEmpty) mismatch()
        else if (!matches) Some(saveProof)
        else None
      }

    // The operator attests that the pair comes from one copy. Everything else that can refuse such a pair still does:
    // the plan times Spark and Delta recorded, unloadable state, and target continuity after the writer commit.
    def adopt(): (Long, StreamingSinkProof.Receipt) = {
      def decline(reason: String): Nothing =
        refuse(s"cannot adopt Delta query epoch $epoch, which predates range proofs ($progress): $reason")
      // Past the writer epoch, the checkpoint holds the replay copy of that batch verified above, with the same end.
      val end = original
        .orElse(if (atEpoch) None else offsets.get(epoch + 1L))
        .getOrElse(decline("the checkpoint is not at that writer epoch"))
      val updated = transaction
        .filter(_.version == epoch)
        .flatMap(_.lastUpdated)
        .getOrElse(decline("the target no longer records the writer transaction"))
      // Spark plans a batch before the sink commits it, and plans the next batch only after that commit. A replay
      // repair copies the batch with its plan time, so the next plan is the one after that copy.
      if (end.metadata.forall(_.batchTimestampMs > updated))
        decline("the checkpoint planned that batch after the Delta commit that wrote it")
      val next = if (offsets.get(epoch + 1L).contains(end)) epoch + 2L else epoch + 1L
      if (offsets.get(next).flatMap(_.metadata).exists(_.batchTimestampMs < updated))
        decline("the checkpoint planned the next batch before the Delta commit of that one")
      val loads = commit.fold(0L)(_ + 1L)
      stateGaps(root, conf, loads).headOption.foreach { store =>
        decline(s"state store $store has no version $loads, which the next batch loads")
      }
      // Once Delta log cleanup removed the writer commit, continuity starts at the oldest retained commit, as in the
      // check a running stream applies around each batch.
      val from = written.map(_.version).getOrElse {
        log
          .getChanges(0L, failOnDataLoss = false)
          .map(_._1)
          .take(1)
          .toList
          .headOption
          .filter(_ > 0L)
          .map(_ - 1L)
          .getOrElse(decline("no retained Delta commit records the writer transaction"))
      }
      val range = StreamingSinkProof.range(query, epoch, end.offsets.map(_.map(_.json)))
      from -> StreamingSinkProof.Receipt(query, epoch, sink.version, updated, range, Nil, adopted = true)
    }
    val (writerVersion, adoption) =
      if (adopting) {
        val (from, adopted) = adopt()
        (from, Some(adopted))
      } else {
        val proven = written.filter(_.tag.nonEmpty).map(_.version).orElse(receipt.map(_.version)).getOrElse {
          unproven(
            "Its commit predates OpenIVM range proofs or was removed by Delta log cleanup, and the checkpoint has " +
              "no sink receipt for it."
          )
        }
        (proven, None)
      }
    // RESTORE preserves SetTransaction. Even a RESTORE back to the writer starts a new suffix;
    // require neutral commits all the way from the proven write to the snapshot we checked.
    val continuous = writerVersion >= 0L && Try(
      DeltaCommitClassifier.unchangedSuffixStart(log, writerVersion, sink.version)
    ).toOption.flatten.contains(writerVersion)
    if (!continuous)
      refuse(
        s"cannot prove target continuity from Delta version $writerVersion through ${sink.version} ($progress): " +
          "the history is incomplete or contains changes not owned by this query" +
          // Log cleanup can remove the history an earlier adoption checked continuity from.
          (if (legacy && !adopting && receipt.nonEmpty) s". ${AdoptionHint.stripSuffix(".")}" else "")
      )
    unsealed.foreach(_.publish())
    replayProof.foreach(_())
    // The check after a replay repair adopts the epoch again in the same run, to the receipt it already holds.
    adoption.filterNot(adopted => receipt.contains(adopted)).foreach { adopted =>
      StreamingSinkProof.writeReceipt(spark, root, adopted)
      logWarning(
        s"Adopted ${target.sqlIdentifier} Delta query epoch $epoch, which predates range proofs, under " +
          s"${FeatureGate.StreamingAdoptLegacyCheckpointsKey}: checked continuity from Delta version $writerVersion " +
          s"through ${sink.version} ($progress)."
      )
    }
    committedEnd
  }
}
