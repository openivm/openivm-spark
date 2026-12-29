package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  FeatureGate,
  LakehouseRoots,
  RetainedDeltaRows,
  StreamingDependencyCatalog,
  StreamingDependencySource,
  StreamingDependencyTarget
}

import java.nio.charset.StandardCharsets
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** The checkpoint archive is independent of both the catalog and a restored dependency snapshot.
  * Keep the exact reverse edges outside the deletion root until their witnesses have been retired.
  */
private[streaming] object StreamingDropRecovery extends Logging {
  import StreamingTableDefinition.sha256
  import StreamingTableErrors.invalid
  import StreamingTableMetadata._

  private val json = new ObjectMapper()

  final case class RebuildArchive(root: String, destination: Path, eventHash: String, delayed: Boolean) {
    // A legacy event names the failed move. Bind the actual directory too, even after journal clearance.
    val binding: String = if (delayed) sha256(s"${destination.getName}\n$eventHash") else eventHash
  }

  final case class Drop(
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      record: StreamingDependencyTarget,
      registered: Boolean,
      archived: Option[Path],
      archiveRoot: String,
      retiring: Boolean,
      reset: Option[String],
      rebuildArchive: Option[RebuildArchive],
      journal: Option[StreamingTableResetIntent],
      legacyReset: Option[String]
  ) {
    // The legacy journal attachment must not change a pre-existing DROP event or parking slot.
    lazy val receipt: String = encode(record, archiveRoot, retiring, reset, rebuildArchive.map(_.binding), legacyReset)
    lazy val binding: String = sha256(encode(record, archiveRoot, false, reset, rebuildArchive.map(_.binding)))
    val data: Path           = new Path(target.dataPath)
    def parked: Path         = new Path(data.getParent, s"_openivm-streaming-retire-$binding")
  }

  def directory(spark: SparkSession): Path =
    new Path(LakehouseRoots.workRoot(spark), "_openivm-streaming-drops-v1")

  private def pendingPath(spark: SparkSession, identity: String): Path =
    new Path(directory(spark), s"${sha256(identity)}.json")

  def pendingDrop(spark: SparkSession, identity: String): Boolean = {
    val path = pendingPath(spark, identity)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  /** True only when the catalog binding, checkpoint and data are gone and just marker retirement remains. */
  def onlyRetirementPending(spark: SparkSession, name: Seq[String]): Boolean =
    pendingDrop(spark, canonicalIdentity(spark, name)) && (try
      resolve(spark, name).exists { drop =>
        val fs = drop.data.getFileSystem(spark.sessionState.newHadoopConf())
        // A DROP bound to a reset journal is finished only by an explicit DROP retry.
        !drop.registered && drop.archived.nonEmpty && !fs.exists(drop.data) && !fs.exists(drop.parked) &&
        drop.journal.isEmpty && drop.reset.isEmpty && drop.legacyReset.isEmpty && drop.rebuildArchive.isEmpty
      }
    catch { case NonFatal(_) => false })

  /** True when the live record's checkpoint is gone and an archive event names that exact generation. */
  def archivedGenerationPending(spark: SparkSession, name: Seq[String]): Boolean =
    FeatureGate.streamingCheckpointArchiveUri(spark).nonEmpty &&
      StreamingDependencyCatalog.lookup(spark, canonicalIdentity(spark, name)).exists { record =>
        val target     = targetOf(spark, record)
        val checkpoint = new Path(target.checkpointLocation)
        !checkpoint.getFileSystem(spark.sessionState.newHadoopConf()).exists(checkpoint) &&
        uniqueGenerationArchive(spark, target, archiveRoot(spark, target.name)).nonEmpty
      }

  def requireNoPendingDrop(spark: SparkSession, identity: String): Unit =
    if (pendingDrop(spark, identity))
      invalid(s"A streaming DROP for '$identity' is pending; retry DROP STREAMING TABLE before CREATE")

  private def encode(
      record: StreamingDependencyTarget,
      archiveRoot: String,
      retiring: Boolean,
      reset: Option[String],
      rebuildEvent: Option[String],
      legacyReset: Option[String] = None
  ): String = {
    val root = json.createObjectNode()
    root.put("format", "openivm-streaming-drop-v1")
    root.put("retiring", retiring)
    root.put("archiveRoot", archiveRoot)
    reset.foreach(root.put("resetBinding", _))
    rebuildEvent.foreach(root.put("rebuildEventHash", _))
    legacyReset.foreach(root.put("legacyResetBinding", _))
    root.set[JsonNode]("dependency", json.readTree(StreamingDependencyCatalog.targetJson(record)))
    root.toString
  }

  private def parse(content: String, path: Path): JsonNode = {
    val value =
      try json.readTree(content)
      catch { case NonFatal(error) => invalid(s"Cannot read DROP metadata at $path: ${error.getMessage}") }
    if (value == null || !value.isObject) invalid(s"Invalid DROP metadata at $path")
    value
  }

  private final case class Pending(
      record: StreamingDependencyTarget,
      retiring: Boolean,
      reset: Option[String],
      rebuildEvent: Option[String],
      legacyReset: Option[String]
  )

  // RocksDB retirement is published by the enclosing command. Its previous snapshot can
  // outlive both journal copies and the ticket, including for an already archived child.
  private val RetirementFile = "_openivm-drop-retirement-v1.json"

  private def readPending(root: JsonNode, record: StreamingDependencyTarget): Pending = {
    val reset  = Option(root.get("resetBinding")).map(_.asText())
    val event  = Option(root.get("rebuildEventHash")).map(_.asText())
    val legacy = Option(root.get("legacyResetBinding")).map(_.asText())
    if (
      (reset ++ event ++ legacy).exists(!_.matches("[0-9a-f]{64}")) ||
      (legacy.nonEmpty && (reset.nonEmpty || event.nonEmpty))
    )
      invalid(s"Invalid DROP bindings for '${record.identity}'")
    Pending(record, root.path("retiring").asBoolean(), reset, event, legacy)
  }

  private def retirementProof(spark: SparkSession, dir: Path, pending: Pending): String = {
    val fs = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val receipt =
      encode(
        pending.record,
        archiveRoot(spark, pending.record.name),
        false,
        pending.reset,
        pending.rebuildEvent,
        pending.legacyReset
      )
    val event      = sha256(readText(fs, new Path(dir, ArchiveEventFile)))
    val definition = sha256(readText(fs, new Path(dir, s"$OpenIvmDirectory/$DefinitionFile")))
    val proof      = json.createObjectNode()
    pending.reset.foreach(proof.put("resetBinding", _))
    pending.rebuildEvent.foreach(proof.put("rebuildEventHash", _))
    pending.legacyReset.foreach(proof.put("legacyResetBinding", _))
    proof.put("retired", sha256(s"$receipt\n${dir.getName}\n$event\n$definition"))
    proof.toString
  }

  private def retiredReceipt(spark: SparkSession, dir: Path, record: StreamingDependencyTarget): Option[Pending] = {
    val fs   = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val path = new Path(dir, RetirementFile)
    if (!fs.exists(path)) return None
    if (!fs.getFileLinkStatus(path).isFile) invalid(s"Invalid DROP retirement proof at $path")
    val text    = readText(fs, path)
    val receipt = readPending(parse(text, path), record)
    if (text != retirementProof(spark, dir, receipt))
      invalid(s"DROP retirement proof changed at $path")
    Some(receipt)
  }

  private def pending(spark: SparkSession, identity: String): Option[Pending] = {
    val path = pendingPath(spark, identity)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) None
    else {
      val content = readText(fs, path)
      val root    = parse(content, path)
      val record  = StreamingDependencyCatalog.parseTarget(root.path("dependency").toString, identity)
      val receipt = readPending(root, record)
      if (
        record.identity != identity ||
        content != encode(
          record,
          archiveRoot(spark, record.name),
          receipt.retiring,
          receipt.reset,
          receipt.rebuildEvent,
          receipt.legacyReset
        )
      )
        invalid(s"Pending DROP for '$identity' does not match its original archive root or dependency metadata")
      Some(receipt)
    }
  }

  private def archiveRoot(spark: SparkSession, name: Seq[String]): String =
    normalizePath(
      spark,
      FeatureGate
        .streamingCheckpointArchiveUri(spark)
        .getOrElse(
          invalid(
            s"${FeatureGate.StreamingCheckpointArchiveUriKey} is not configured; " +
              s"required by streaming table ${quoteMultipart(name)}"
          )
        )
    )

  private def targetOf(spark: SparkSession, record: StreamingDependencyTarget): StreamingTableTarget = {
    if (
      record.name.size < 3 || canonicalIdentity(spark, record.name) != record.identity ||
      normalizePath(spark, record.dataPath) != record.dataPath
    )
      invalid(s"Invalid streaming DROP binding for '${record.identity}'")
    StreamingTableTarget(
      record.name,
      record.identity,
      quoteMultipart(record.name),
      record.dataPath,
      record.deltaTableId,
      record.tableId
    )
  }

  def resolve(spark: SparkSession, name: Seq[String]): Option[Drop] = {
    val identity   = canonicalIdentity(spark, name)
    val ticket     = pending(spark, identity)
    val local      = StreamingDependencyCatalog.lookup(spark, identity)
    val registered = catalogTableExists(spark, qualifiedNameParts(spark, name))
    if (!registered && ticket.isEmpty && local.isEmpty) {
      if (pendingResetIntent(spark, identity).nonEmpty)
        invalid(s"No verified DROP generation for ${quoteMultipart(name)}; resubmit the exact pending rebuild")
      return None
    }
    if (ticket.exists(r => local.exists(_ != r.record)))
      invalid(s"Streaming dependency generation changed during DROP of ${quoteMultipart(name)}")
    if (local.exists(r => !StreamingDependencyCatalog.isCurrent(spark, r)))
      invalid(s"Incomplete reverse dependencies for ${quoteMultipart(name)}")
    val known  = ticket.map(_.record).orElse(local)
    val target = known.map(targetOf(spark, _)).getOrElse(registeredTarget(spark, name))
    if (registered && registeredTarget(spark, target.name) != target)
      invalid(s"Streaming dependency metadata for ${target.sqlIdentifier} does not match its owned target generation")
    if (
      known.isEmpty && (StreamingDependencyWitness.configured(spark) ||
        StreamingDependencyWitness.witnessed(spark, target.dataPath))
    )
      invalid(s"Missing streaming dependencies for ${target.sqlIdentifier}; resubmit its declaration before cleanup")
    val root = archiveRoot(spark, target.name)
    checkArchiveRoot(spark, Seq(target.dataPath), required = true)
    val checkpoint = new Path(target.checkpointLocation)
    val fs         = checkpoint.getFileSystem(spark.sessionState.newHadoopConf())
    if (new Path(root).getFileSystem(spark.sessionState.newHadoopConf()).getUri != fs.getUri)
      invalid(s"${FeatureGate.StreamingCheckpointArchiveUriKey} must share a filesystem with ${target.sqlIdentifier}")
    val archived =
      if (fs.exists(checkpoint)) {
        if (!registered) invalid(s"Unlinked target ${target.sqlIdentifier} has no verified DROP archive")
        None
      } else Some(findArchive(spark, target, root))
    val manifest = archived.fold(readManifest(spark, target))(readArchived(spark, target, _))
    verifyOwned(spark, target, manifest)
    val record = known.getOrElse(
      StreamingDependencyTarget(
        identity,
        target.name,
        target.dataPath,
        target.deltaTableId,
        target.tableId,
        manifest.definitionHash,
        manifest.formatVersion,
        Seq.empty
      )
    )
    val semantic = json.readTree(manifest.semanticJson)
    val inputs   = semantic.path("sources").elements().asScala.toVector
    val paths    = inputs.filter(_.hasNonNull("deltaPath")).map(_.get("deltaPath").asText()).toSet
    if (
      record.definitionHash != manifest.definitionHash || record.formatVersion != manifest.formatVersion ||
      semantic.path("targetIdentity").asText() != identity || paths != manifest.sourcePaths.toSet ||
      record.sources.exists(s =>
        !inputs.exists(i =>
          i.path("deltaPath").asText() == s.parentPath &&
            i.path("deltaTableId").asText() == s.parentDeltaTableId
        )
      )
    )
      invalid(s"Streaming DROP dependency metadata does not match the definition for ${target.sqlIdentifier}")
    val journal = pendingResetIntent(spark, target)
    val retired = archived.flatMap(retiredReceipt(spark, _, record))
    if (
      retired.exists(proof =>
        registered || journal.nonEmpty || fs.exists(new Path(target.dataPath)) ||
          ticket.exists(_.copy(retiring = false) != proof)
      )
    )
      invalid(s"Conflicting retired DROP generation for ${target.sqlIdentifier}")
    val saved = ticket.orElse(retired)
    val reset = journal.map { intent =>
      val original = intent.original(target) && intent.sourcePaths == manifest.sourcePaths.distinct.sorted &&
        !intent.rebuildDecision.exists(_.previousFingerprint != manifest.definitionHash)
      val replacement = publishedReplacement(
        spark,
        intent,
        target,
        manifest
      ) && intent.replacementDefinitionHash == manifest.definitionHash
      if (!original && !replacement)
        invalid(s"Reset journal does not belong to the DROP generation of ${target.sqlIdentifier}")
      val binding = resetBinding(intent)
      saved.foreach { ticket =>
        val matches = ticket.reset match {
          case Some(id) => id == binding
          case None => intent.legacySamePath && ticket.rebuildEvent.isEmpty && ticket.legacyReset.forall(_ == binding)
        }
        if (!matches) invalid(s"Reset journal changed during DROP of ${target.sqlIdentifier}")
      }
      binding
    }
    val prior = rebuildArchive(spark, target, manifest, archived, root, journal, saved, retired.nonEmpty)
    // A v1 DROP removed the ticket before its reverse edges, but left the reset untouched.
    val ticketless = !registered && saved.isEmpty && prior.isEmpty && journal.exists(_.legacySamePath)
    val legacyReset =
      if (ticketless) reset else saved.filter(_.reset.isEmpty).flatMap(ticket => ticket.legacyReset.orElse(reset))
    if (
      (legacyReset.nonEmpty && prior.nonEmpty) || saved
        .flatMap(_.rebuildEvent)
        .exists(hash => !prior.exists(_.binding == hash))
    )
      invalid(s"Rebuild archive changed during DROP of ${target.sqlIdentifier}")
    if (
      legacyReset.nonEmpty && archived.isEmpty &&
      uniqueGenerationArchive(spark, target, root).nonEmpty
    )
      invalid(s"Conflicting live and archived DROP generation for ${target.sqlIdentifier}")
    val drop = Drop(
      target,
      manifest,
      record,
      registered,
      archived,
      root,
      saved.exists(_.retiring),
      if (ticketless) None else saved.fold(reset)(_.reset),
      prior,
      journal,
      legacyReset
    )
    StreamingDependencyWitness.checkParents(spark, record)
    assertSafeForDeletion(spark, target, manifest.sourcePaths)
    checkArchiveRoot(spark, Seq(drop.parked.toString), required = true)
    if ((retired.nonEmpty || ticketless) && (fs.exists(drop.data) || fs.exists(drop.parked)))
      invalid(s"Retired location for ${target.sqlIdentifier} is occupied")
    if ((drop.retiring || fs.exists(drop.parked)) && (saved.isEmpty || registered || fs.exists(drop.data)))
      invalid(s"Conflicting retirement paths for ${target.sqlIdentifier}; refusing deletion")
    if (legacyReset.nonEmpty && journal.isEmpty && (registered || fs.exists(drop.data) || fs.exists(drop.parked)))
      invalid(s"Reset journal disappeared during DROP of ${target.sqlIdentifier}")
    if (prior.isEmpty) archived.foreach(verifyArchive(spark, drop, _))
    if (!registered) {
      if (StreamingTableRegistry.activeQueries(spark).exists(q => Option(q.name).exists(target.matchesQueryName)))
        invalid(s"Cannot verify an active writer for unlinked target ${target.sqlIdentifier}")
      verifyResidue(spark, drop)
    }
    Some(drop)
  }

  // A rebuild can leave its event on either side of the directory rename. Ownership
  // of the table alone does not authorize taking over another operation's archive.
  private def rebuildArchive(
      spark: SparkSession,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      archived: Option[Path],
      root: String,
      journal: Option[StreamingTableResetIntent],
      saved: Option[Pending],
      retired: Boolean
  ): Option[RebuildArchive] = {
    val file = new Path(archived.getOrElse(new Path(target.checkpointLocation)), ArchiveEventFile)
    val fs   = file.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(file)) return None
    val text              = readText(fs, file)
    val event             = parse(text, file)
    def refuse(): Nothing = invalid(s"Archive event does not prove a DROP or rebuild of ${target.sqlIdentifier}")
    val owner             = event.path("rootTarget").asText()
    if (!event.has("decision") && event.path("action").asText() != "rebuild") {
      if (
        event.path("action").asText() == "cascade" && owner.nonEmpty &&
        pendingResetIntent(spark, owner).exists(_.operationId == event.path("operationId").asText())
      ) refuse()
      return None
    }
    val time = event.path("archivedAtUtcEpochMillis")
    if (!time.isIntegralNumber || !time.canConvertToLong || time.asLong() <= 0L) refuse()
    val dir      = archivePath(spark, target, root)
    val proposed = new Path(dir, s"$CheckpointDirectory-${time.asLong()}")
    val dest     = archived.getOrElse(proposed)
    val prior    = RebuildArchive(owner, dest, sha256(text), dest != proposed)
    checkArchiveDestination(spark, dest.toString, Seq(target.dataPath))
    if (
      !sameGeneration(event, target) ||
      (archived.isEmpty && (fs.exists(dest) || uniqueGenerationArchive(spark, target, root).nonEmpty))
    ) refuse()

    // Clearing the last journal copy precedes retiring the DROP ticket. Even in that
    // window only the exact previously verified event can finish the handoff.
    val handedOff = archived.nonEmpty && journal.isEmpty &&
      saved.exists(ticket =>
        (retired || (owner == target.identity && ticket.reset.isDefined)) && ticket.rebuildEvent.contains(prior.binding)
      ) &&
      !catalogTableExists(spark, target.name)
    if (!handedOff) {
      val intent =
        if (owner == target.identity) journal.getOrElse(refuse())
        else pendingResetIntent(spark, owner).getOrElse(refuse())
      if (
        intent.upstreamDropped || intent.operationId.isEmpty ||
        !intent.rebuildDecision.exists(_.requestedFingerprint == intent.replacementDefinitionHash) ||
        (prior.delayed && (!intent.legacySamePath || !legacyArchiveTime(dest, event)))
      ) refuse()
      // A pre-upgrade retry resumed the journal but stamped its events with its own operation.
      val operation =
        if (intent.replacementTableId.nonEmpty) intent.operationId
        else
          Some(event.path("operationId"))
            .filter(id => id.isTextual && id.asText().trim.nonEmpty)
            .map(_.asText())
            .getOrElse(refuse())
      val next = intent.descendants.lift(intent.completedDescendantIdentities.size)
      val context =
        if (owner == target.identity) {
          if (!intent.original(target) || next.nonEmpty) refuse()
          StreamingArchiveContext("rebuild", operation, owner, rebuildDecision = intent.rebuildDecision)
        } else {
          val child    = next.getOrElse(refuse())
          val parent   = StreamingDependencyCatalog.lookup(spark, owner).getOrElse(refuse())
          val original = targetOf(spark, parent)
          val previous = readOwnedManifest(spark, parent.name)
          verifyOwned(spark, original, previous)
          if (
            journal.nonEmpty || !intent.original(original) || registeredTarget(spark, parent.name) != original ||
            !StreamingDependencyCatalog.isCurrent(spark, parent) || previous.definitionHash != parent.definitionHash ||
            intent.sourcePaths != previous.sourcePaths.distinct.sorted ||
            !intent.rebuildDecision.exists(_.previousFingerprint == parent.definitionHash) ||
            child.kind != "streaming" || child.name != target.name || child.identity != target.identity ||
            child.dataPath != target.dataPath || child.deltaTableId != target.deltaTableId || child.tableId != target.tableId ||
            child.sourcePaths.distinct.sorted != manifest.sourcePaths.distinct.sorted
          ) refuse()
          StreamingArchiveContext(
            "cascade",
            operation,
            owner,
            child.causedBy.orElse(Some(owner)),
            intent.rebuildDecision
          )
        }
      if (!matchesRebuildEvent(event, target, context)) refuse()
    }
    Some(prior)
  }

  def verifyRebuildArchive(spark: SparkSession, target: StreamingTableTarget, root: String): Option[Drop] = {
    val checkpoint = new Path(target.checkpointLocation)
    val fs         = checkpoint.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(checkpoint) && !fs.exists(new Path(checkpoint, ArchiveEventFile))) None
    else {
      requireNoPendingDrop(spark, target.identity)
      val verified = resolve(spark, target.name).filter(d =>
        d.registered && d.target == target && d.rebuildArchive.exists(_.root == root)
      )
      if (verified.isEmpty) invalid(s"Cannot verify the interrupted rebuild of ${target.sqlIdentifier}")
      verified
    }
  }

  def rebuildManifest(spark: SparkSession, target: StreamingTableTarget, root: String): StreamingTableManifest =
    verifyRebuildArchive(spark, target, root).fold(readManifest(spark, target))(_.manifest)

  def archiveForRebuild(
      spark: SparkSession,
      target: StreamingTableTarget,
      context: StreamingArchiveContext
  ): Option[String] =
    verifyRebuildArchive(spark, target, context.rootTarget) match {
      case Some(drop) =>
        val archived = finishRebuildArchive(spark, drop, drop.rebuildArchive.get)
        pruneArchives(spark, target, archived)
        Some(archived.toString)
      case None => archiveCheckpoint(spark, target, context)
    }

  private def finishRebuildArchive(spark: SparkSession, drop: Drop, prior: RebuildArchive): Path = {
    val checkpoint = new Path(drop.target.checkpointLocation)
    val fs         = checkpoint.getFileSystem(spark.sessionState.newHadoopConf())
    def matches(dir: Path): Boolean =
      sha256(readText(fs, new Path(dir, ArchiveEventFile))) == prior.eventHash &&
        readArchived(spark, drop.target, dir) == drop.manifest
    val dest = prior.destination
    if (drop.archived.isEmpty && (!matches(checkpoint) || fs.exists(dest) || !fs.rename(checkpoint, dest)))
      invalid(s"Cannot finish rebuild checkpoint move for ${drop.target.sqlIdentifier}")
    if (fs.exists(checkpoint) || !matches(dest))
      invalid(s"Rebuild archive changed for ${drop.target.sqlIdentifier}")
    pruneArchives(spark, drop.target, dest)
    dest
  }

  private def uniqueArchive(
      spark: SparkSession,
      dir: Path,
      unrelated: Path => Boolean = _ => false
  )(matches: (JsonNode, Path) => Boolean): Option[Path] = {
    val fs = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(dir)) return None
    val found = fs
      .listStatus(dir)
      .iterator
      .filter(s => s.isDirectory && s.getPath.getName.matches(s"$CheckpointDirectory-[0-9]+"))
      .map(_.getPath)
      .filter { candidate =>
        val file = new Path(candidate, ArchiveEventFile)
        fs.exists(file) && {
          val text = readText(fs, file)
          val event =
            try Some(parse(text, file))
            catch {
              case NonFatal(_) if unrelated(candidate) =>
                logWarning(s"Keeping malformed archive event $file for a different verified streaming generation")
                None
            }
          event.exists(matches(_, candidate))
        }
      }
      .take(2)
      .toVector
    if (found.size > 1) invalid(s"Ambiguous DROP archive under '$dir'")
    found.headOption
  }

  private def uniqueGenerationArchive(
      spark: SparkSession,
      target: StreamingTableTarget,
      root: String
  ): Option[Path] =
    uniqueArchive(
      spark,
      archivePath(spark, target, root),
      candidate => {
        val path = new Path(candidate, s"$OpenIvmDirectory/$DefinitionFile")
        val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
        if (fs.getFileLinkStatus(candidate).isSymlink || !fs.exists(path) || !fs.getFileLinkStatus(path).isFile) false
        else {
          val text = readText(fs, path)
          json.reader().withFeatures(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(text)
          val manifest = parseManifest(text, target.sqlIdentifier)
          val owner    = manifest.target
          // Only an intact definition of another physical generation can exclude a malformed event.
          manifest.formatVersion == StreamingTableDefinition.FormatVersion &&
          json.readTree(manifest.semanticJson).path("targetIdentity").asText() == target.identity &&
          owner.identity == target.identity && owner.dataPath == target.dataPath &&
          owner.deltaTableId != target.deltaTableId && owner.tableId != target.tableId
        }
      }
    )((event, _) => sameGeneration(event, target))

  private def findArchive(spark: SparkSession, target: StreamingTableTarget, root: String): Path =
    uniqueGenerationArchive(spark, target, root)
      .getOrElse(invalid(s"Missing $DefinitionFile and no unique DROP archive for ${target.sqlIdentifier}"))

  // A v1 retry chose a fresh timestamp for the move, but kept the failed attempt's event.
  private def legacyArchiveTime(archived: Path, event: JsonNode): Boolean = {
    val time = event.path("archivedAtUtcEpochMillis")
    scala.util.Try(archived.getName.stripPrefix(s"$CheckpointDirectory-").toLong).toOption.exists { moved =>
      archived.getName == s"$CheckpointDirectory-$moved" && moved >= time.asLong()
    }
  }

  // A v1 ordinary DROP could finish without noticing a same-path reset. Its receipt
  // includes the physical parent edges, not the journal or the replacement's inputs.
  private def verifyLegacyDrop(
      spark: SparkSession,
      old: StreamingTableTarget,
      manifest: StreamingTableManifest,
      event: JsonNode,
      dir: Path
  ): Unit = {
    def refuse(): Nothing = invalid(s"Cannot verify legacy DROP predecessor for ${old.sqlIdentifier}")
    val root              = archiveRoot(spark, old.name)
    val owner             = event.path("rootTarget").asText()
    val cause             = Option(event.get("causedBy")).filter(_.isTextual).map(_.asText())
    val direct            = event.path("action").asText() == "drop" && owner == old.identity && !event.has("causedBy")
    val cascade = event.path("action").asText() == "cascade" && owner != old.identity &&
      owner.trim.nonEmpty && cause.exists(id => id.trim.nonEmpty && id != old.identity)
    val receipt  = event.path("dropReceipt").asText()
    val semantic = json.readTree(manifest.semanticJson)
    val inputs   = semantic.path("sources").elements().asScala.filter(_.hasNonNull("deltaPath")).toVector
    if (
      (!direct && !cascade) || !validEvent(event, dir, "openivm-streaming-checkpoint-archive") ||
      event.path("eventId").asText().trim.isEmpty || !event.path("archivedAtUtcEpochMillis").canConvertToLong ||
      event.path("archivedAtUtcEpochMillis").asLong() <= 0L ||
      event.path("target") != archiveTarget("streaming", old.identity, old.dataPath, old.deltaTableId, old.tableId) ||
      !receipt.matches("[0-9a-f]{64}") || semantic.path("targetIdentity").asText() != old.identity ||
      inputs.map(_.path("deltaPath").asText()).toSet != manifest.sourcePaths.toSet
    ) refuse()
    val record = StreamingDependencyTarget(
      old.identity,
      old.name,
      old.dataPath,
      old.deltaTableId,
      old.tableId,
      manifest.definitionHash,
      manifest.formatVersion,
      Seq.empty
    )
    def matches(r: StreamingDependencyTarget): Boolean = sha256(encode(r, root, false, None, None)) == receipt
    val previous = StreamingDependencyCatalog.lookup(spark, old.identity).filter(_.deltaTableId == old.deltaTableId)
    if (previous.exists(r => !StreamingDependencyCatalog.isCurrent(spark, r))) refuse()
    val original = previous.getOrElse {
      if (direct && matches(record)) record
      else {
        val sources = inputs.flatMap { input =>
          val path     = input.path("deltaPath").asText()
          val deltaId  = input.path("deltaTableId").asText()
          val identity = input.path("identity").asText().stripSuffix(s"|delta:$path#$deltaId")
          (Seq(identity) ++ cause).distinct.flatMap { id =>
            StreamingDependencyCatalog
              .lookup(spark, id)
              .filter(r => r.dataPath == path && r.deltaTableId == deltaId)
              .map(r => StreamingDependencySource(id, path, deltaId, r.tableId, r.formatVersion))
              .orElse(archivedParent(spark, root, id, path, deltaId))
          }
        }.distinct
        record.copy(sources = sources)
      }
    }
    if (!matches(original) || cause.exists(id => !original.sources.exists(_.parentIdentity == id))) refuse()
    val data = new Path(old.dataPath)
    val fs   = data.getFileSystem(spark.sessionState.newHadoopConf())
    // Only a separately ticketed DROP can still have external replacement data after
    // unlink. Its record and physical generation are checked by resolve and verifyResidue.
    if (
      (!catalogTableExists(spark, old.name) && fs.exists(data) && pending(spark, old.identity).isEmpty) ||
      fs.exists(new Path(data.getParent, s"_openivm-streaming-retire-$receipt")) ||
      fs.exists(new Path(dir, RetirementFile))
    ) refuse()
  }

  private def archivedParent(
      spark: SparkSession,
      root: String,
      id: String,
      path: String,
      deltaId: String
  ): Option[StreamingDependencySource] = {
    // Only a round-tripping canonical identity can locate an archive. A name alone is never an edge.
    val parts = id.split("/", -1).toSeq.map(p => p.drop(p.indexOf(':') + 1))
    if (parts.size < 3 || parts.exists(_.trim.isEmpty) || canonicalIdentity(spark, parts) != id) return None
    uniqueArchive(spark, archivePath(spark, parts, id, root)) { (e, _) =>
      val t = e.path("target")
      t.path("identity").asText() == id && t.path("path").asText() == path && t.path("deltaTableId").asText() == deltaId
    }.map { dir =>
      val file  = new Path(dir, ArchiveEventFile)
      val event = parse(readText(file.getFileSystem(spark.sessionState.newHadoopConf()), file), file)
      val parent = StreamingTableTarget(
        parts,
        id,
        quoteMultipart(parts),
        path,
        deltaId,
        event.path("target").path("tableId").asText()
      )
      if (!sameGeneration(event, parent) || parent.tableId.trim.isEmpty)
        invalid(s"Cannot verify archived parent '$id'")
      val manifest = readArchived(spark, parent, dir)
      verifyOwned(spark, parent, manifest)
      StreamingDependencySource(id, path, deltaId, parent.tableId, manifest.formatVersion)
    }
  }

  // A pre-reservation journal identifies the retired Delta generation, not its streaming ID.
  // Recover that ID only from that generation's unique archived checkpoint and owned definition.
  // A resumed pre-upgrade retry stamped the archive with its own operation, not the journal's.
  def legacyOriginalId(spark: SparkSession, name: Seq[String], intent: StreamingTableResetIntent): String = {
    def refuse(): Nothing = invalid(s"Cannot verify original generation of legacy rebuild for ${quoteMultipart(name)}")
    val decision          = intent.rebuildDecision.getOrElse(refuse())
    if (
      !intent.legacySamePath || intent.completedDescendantIdentities != intent.descendants.map(_.identity) ||
      canonicalIdentity(spark, name) != intent.targetIdentity
    ) refuse()
    val dir = archivePath(spark, name, intent.targetIdentity, archiveRoot(spark, name))
    val archived = uniqueArchive(spark, dir) { (event, _) =>
      event.path("target").path("deltaTableId").asText() == intent.oldDeltaTableId
    }.getOrElse(refuse())
    val path  = new Path(archived, ArchiveEventFile)
    val event = parse(readText(path.getFileSystem(spark.sessionState.newHadoopConf()), path), path)
    val id    = event.path("target").path("tableId").asText()
    val old = StreamingTableTarget(
      name,
      intent.targetIdentity,
      quoteMultipart(name),
      intent.targetPath,
      intent.oldDeltaTableId,
      id
    )
    val action    = event.path("action").asText()
    val operation = event.path("operationId")
    if (id.trim.isEmpty || !operation.isTextual || operation.asText().trim.isEmpty) refuse()
    val manifest = readArchived(spark, old, archived)
    verifyOwned(spark, old, manifest)
    if (
      decision.previousFingerprint != manifest.definitionHash || intent.sourcePaths != manifest.sourcePaths.distinct.sorted
    ) refuse()
    action match {
      case "drop" | "cascade" => verifyLegacyDrop(spark, old, manifest, event, archived)
      case "rebuild" | "reset-recovery" =>
        val context =
          StreamingArchiveContext(action, operation.asText(), old.identity, rebuildDecision = Some(decision))
        if (!legacyArchiveTime(archived, event) || !matchesRebuildEvent(event, old, context)) refuse()
      case _ => refuse()
    }
    id
  }

  def publishedReplacement(
      spark: SparkSession,
      intent: StreamingTableResetIntent,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest
  ): Boolean = {
    if (intent.replacementTableId.isDefined) return intent.replacement(target)
    if (!intent.newGeneration(target) || intent.replacementDefinitionHash != manifest.definitionHash) return false
    val oldId  = legacyOriginalId(spark, target.name, intent)
    val record = StreamingDependencyCatalog.lookup(spark, target.identity)
    verifyOwned(spark, target, manifest)
    // A pre-upgrade replacement has a random ID, and its manifest was written before the
    // dependency record. Until CREATE publishes it, the record is missing or the retired one.
    if (
      target.tableId == oldId || record.exists(r =>
        !retiredOriginal(intent, target, oldId)(r) && (targetOf(spark, r) != target ||
          r.definitionHash != manifest.definitionHash || r.formatVersion != manifest.formatVersion ||
          !StreamingDependencyCatalog.isCurrent(spark, r))
      )
    ) invalid(s"Cannot verify replacement generation of legacy rebuild for ${target.sqlIdentifier}")
    true
  }

  // A pre-upgrade retry registered its replacement before staging a manifest. Adopt that
  // physical generation only while it is exactly as created after the proven original.
  def baseReplacement(spark: SparkSession, intent: StreamingTableResetIntent, target: StreamingTableTarget): Boolean = {
    if (!intent.baseCreated(target)) return false
    def refuse(reason: String): Nothing =
      invalid(s"Cannot verify replacement generation of legacy rebuild for ${target.sqlIdentifier}: $reason")
    val oldId = legacyOriginalId(spark, target.name, intent)
    if (
      target.tableId == oldId ||
      StreamingDependencyCatalog.lookup(spark, target.identity).exists(!retiredOriginal(intent, target, oldId)(_)) ||
      StreamingDependencyCatalog.directChildren(spark, target.identity).nonEmpty
    ) refuse("a different generation or dependent is registered")
    pristineGeneration(spark, target, refuse)
    true
  }

  private def retiredOriginal(intent: StreamingTableResetIntent, target: StreamingTableTarget, oldId: String)(
      r: StreamingDependencyTarget
  ): Boolean =
    r.identity == target.identity && r.name == target.name && r.dataPath == intent.targetPath &&
      r.deltaTableId == intent.oldDeltaTableId && r.tableId == oldId &&
      intent.rebuildDecision.exists(_.previousFingerprint == r.definitionHash)

  def generation(target: StreamingTableCascadeTarget): String =
    sha256(s"${target.identity}\n${target.tableId}\n${target.deltaTableId}\n${target.dataPath}")

  def materializedArchive(
      spark: SparkSession,
      target: StreamingTableCascadeTarget,
      parent: StreamingTableCascadeTarget
  ): Option[Path] = materializedArchive(spark, target, Seq(parent))

  def materializedArchive(
      spark: SparkSession,
      target: StreamingTableCascadeTarget,
      parents: Seq[StreamingTableCascadeTarget]
  ): Option[Path] = {
    if (parents.isEmpty) return None
    val dir = archivePath(spark, target.name, target.identity, materializedArchiveRoot(spark))
    uniqueArchive(spark, dir) { (event, path) =>
      val t = event.path("target")
      val matches = validEvent(event, path, "openivm-materialized-view-archive") &&
        event.path("action").asText() == "cascade" && parents.exists(hasParentGeneration(event, _)) &&
        target.deltaTableId.nonEmpty &&
        t.path("kind").asText() == "materialized" && t.path("identity").asText() == target.identity &&
        t.path("path").asText() == target.dataPath && t.path("deltaTableId").asText() == target.deltaTableId &&
        t.path("tableId").asText() == target.tableId
      if (matches && !parents.forall(hasParentGeneration(event, _)))
        invalid(s"Partial parent generation proof for '${target.identity}'; retry the original narrower DROP")
      matches
    }
  }

  def materializedRootArchive(spark: SparkSession, target: StreamingTableCascadeTarget): Option[Path] = {
    val dir = archivePath(spark, target.name, target.identity, materializedArchiveRoot(spark))
    uniqueArchive(spark, dir) { (event, path) =>
      val t       = event.path("target")
      val parents = event.path("parentGenerations")
      validEvent(event, path, "openivm-materialized-view-archive") &&
      event.path("action").asText() == "cascade" && event.path("rootTarget").asText() == target.identity &&
      target.deltaTableId.nonEmpty && !event.has("causedBy") && !event.has(
        "parentGeneration"
      ) && (!parents.isArray || parents.isEmpty) &&
      t.path("kind").asText() == "materialized" && t.path("identity").asText() == target.identity &&
      t.path("path").asText() == target.dataPath && t.path("deltaTableId").asText() == target.deltaTableId &&
      t.path("tableId").asText() == target.tableId
    }
  }

  /** Whether a DROP archived this exact materialized generation, as the root of its cascade or as a dependent. */
  def materializedArchived(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean = {
    val dir = archivePath(spark, target.name, target.identity, materializedArchiveRoot(spark))
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(dir) && fs.listStatus(dir).exists { status =>
      val file = new Path(status.getPath, ArchiveEventFile)
      status.isDirectory && status.getPath.getName.matches(s"$CheckpointDirectory-[0-9]+") && fs.exists(file) && {
        val event = parse(readText(fs, file), file)
        val t     = event.path("target")
        validEvent(event, status.getPath, "openivm-materialized-view-archive") &&
        t.path("kind").asText() == "materialized" && t.path("identity").asText() == target.identity &&
        t.path("path").asText() == target.dataPath && t.path("deltaTableId").asText() == target.deltaTableId &&
        t.path("tableId").asText() == target.tableId
      }
    }
  }

  def previousMaterializedProofs(spark: SparkSession, root: StreamingTableCascadeTarget): Seq[String] = {
    if (FeatureGate.streamingCheckpointArchiveUri(spark).nonEmpty) return Nil
    materializedRootArchive(spark, root).toSeq.flatMap { dir =>
      val file  = new Path(dir, ArchiveEventFile)
      val event = parse(readText(file.getFileSystem(spark.sessionState.newHadoopConf()), file), file)
      val members = event.path("dependentProofs").elements().asScala.toVector.flatMap { entry =>
        val name   = entry.path("name").elements().asScala.map(_.asText()).toVector
        val target = entry.path("target")
        if (name.size != 3 || target.path("kind").asText() != "materialized")
          invalid(s"Invalid materialized DROP member in '$file'")
        val slot = archivePath(spark, name, target.path("identity").asText(), materializedArchiveRoot(spark))
        uniqueArchive(spark, slot) { (child, path) =>
          validEvent(child, path, "openivm-materialized-view-archive") &&
          child.path("action").asText() == "cascade" && child.has("causedBy") &&
          child.path("rootTarget").asText() == root.identity &&
          child.path("operationId") == event.path("operationId") && child.path("target") == target
        }.map(_.toString)
      }
      members :+ dir.toString
    }
  }

  private def hasParentGeneration(event: JsonNode, parent: StreamingTableCascadeTarget): Boolean = {
    val entries = event.path("parentGenerations")
    if (!entries.isArray) {
      event.path("causedBy").asText() == parent.identity &&
      event.path("parentGeneration").asText() == generation(parent)
    } else {
      var index = 0
      var found = false
      while (index < entries.size() && !found) {
        val entry = entries.get(index)
        found = entry.path("identity").asText() == parent.identity &&
          entry.path("generation").asText() == generation(parent)
        index += 1
      }
      found
    }
  }

  private def readArchived(spark: SparkSession, target: StreamingTableTarget, dir: Path): StreamingTableManifest = {
    val path = new Path(dir, s"$OpenIvmDirectory/$DefinitionFile")
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) invalid(s"Missing archived $DefinitionFile for ${target.sqlIdentifier}")
    parseManifest(readText(fs, path), target.sqlIdentifier)
  }

  private def sameGeneration(event: JsonNode, target: StreamingTableTarget): Boolean = {
    val t = event.path("target")
    t.path("kind").asText() == "streaming" && t.path("identity").asText() == target.identity &&
    t.path("path").asText() == target.dataPath && t.path("deltaTableId").asText() == target.deltaTableId &&
    t.path("tableId").asText() == target.tableId
  }

  private def validHeader(event: JsonNode, format: String): Boolean =
    event.path("format").asText() == format && event.path("formatVersion").isInt &&
      event.get("formatVersion").asInt() == 1 && !event.has("decision") &&
      Seq("eventId", "operationId", "rootTarget").forall(k =>
        event.path(k).isTextual && event.get(k).asText().nonEmpty
      ) &&
      event.path("archivedAtUtcEpochMillis").isIntegralNumber

  private def validEvent(event: JsonNode, dir: Path, format: String): Boolean =
    validHeader(event, format) &&
      dir.getName == s"$CheckpointDirectory-${event.get("archivedAtUtcEpochMillis").asLong()}"

  def verifyLiveEvent(
      spark: SparkSession,
      target: StreamingTableTarget,
      binding: String,
      action: String,
      root: String,
      cause: Option[String]
  ): Unit = {
    val path = new Path(target.checkpointLocation, ArchiveEventFile)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path)) {
      val prior     = parse(readText(fs, path), path)
      val sameCause = Option(prior.get("causedBy")).map(_.textValue()) == cause
      // Receipt-less v1 cascades recorded the root even for a nested child.
      val compatible =
        if (prior.has("dropReceipt")) sameCause && prior.path("dropReceipt").textValue() == binding
        else
          sameCause || (action == "cascade" && root != target.identity && cause.exists(_.nonEmpty) &&
            prior.path("causedBy").textValue() == root)
      val expected = archiveTarget("streaming", target.identity, target.dataPath, target.deltaTableId, target.tableId)
      if (
        !validHeader(prior, "openivm-streaming-checkpoint-archive") || prior.path("target") != expected ||
        prior.path("action").textValue() != action || prior.path("rootTarget").textValue() != root || !compatible
      )
        invalid(s"Conflicting archive event for ${target.sqlIdentifier}")
    }
  }

  // rebuildArchive binds a rebuild handoff to its exact event digest instead.
  def verifyLiveEvent(spark: SparkSession, drop: Drop, action: String, root: String, cause: Option[String]): Unit =
    if (drop.rebuildArchive.isEmpty) verifyLiveEvent(spark, drop.target, drop.binding, action, root, cause)

  private def verifyArchive(spark: SparkSession, drop: Drop, dir: Path): Unit = {
    val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val path   = new Path(dir, ArchiveEventFile)
    val event  = parse(readText(fs, path), path)
    val root   = event.path("rootTarget").asText()
    val action = event.path("action").asText()
    if (
      !sameGeneration(event, drop.target) || !validEvent(event, dir, "openivm-streaming-checkpoint-archive") ||
      !(action == "drop" && root == drop.target.identity ||
        action == "cascade" && root != drop.target.identity && event.path("causedBy").isTextual &&
        event.get("causedBy").asText().nonEmpty) ||
      (drop.legacyReset.nonEmpty && (event.path("operationId").asText().trim.isEmpty ||
        event.path("eventId").asText().trim.isEmpty ||
        (if (action == "drop") event.has("causedBy")
         else !drop.record.sources.exists(_.parentIdentity == event.path("causedBy").asText())))) ||
      ((event.has("dropReceipt") || drop.reset.nonEmpty || drop.legacyReset.nonEmpty) &&
        event.path("dropReceipt").asText() != drop.binding)
    )
      invalid(s"Archive event does not prove a DROP of ${drop.target.sqlIdentifier}")
  }

  private def verifyResidue(spark: SparkSession, drop: Drop): Unit = {
    val target = drop.target
    val fs     = drop.data.getFileSystem(spark.sessionState.newHadoopConf())
    if (verifyUnlinkedData(spark, target) && (fs.exists(drop.parked) || drop.retiring))
      invalid(s"Residual streaming target ${target.sqlIdentifier} changed generation; refusing deletion")
    if (fs.exists(drop.parked)) {
      val path = drop.parked
      if (fs.getFileLinkStatus(path).isSymlink) invalid(s"Cannot retire a linked path '$path'")
      // Once deletion starts, it can remove the log before failing on a different file.
      // Only the private slot attested before that delete is eligible for this retry.
      if (!drop.retiring || fs.exists(new Path(path, "_delta_log"))) {
        DeltaLog.invalidateCache(spark, path)
        val snapshot = DeltaLog.forTable(spark, path).update()
        val props    = snapshot.metadata.configuration
        if (
          (snapshot.version < 0 && !drop.retiring) || (snapshot.version >= 0 &&
            (snapshot.metadata.id != target.deltaTableId || !props.get(OwnerMarkerKey).contains(OwnerMarkerValue) ||
              !props.get(TargetIdentityMarkerKey).contains(target.identity) ||
              !props.get(TableIdMarkerKey).contains(target.tableId) ||
              !props.get(DeltaIdMarkerKey).contains(target.deltaTableId) ||
              !props.get(TargetPathMarkerKey).contains(target.dataPath)))
        )
          invalid(s"Unverified retirement generation for ${target.sqlIdentifier}")
      }
    }
  }

  private def removeData(spark: SparkSession, drop: Drop, ticket: Path): Unit = {
    val fs = drop.data.getFileSystem(spark.sessionState.newHadoopConf())
    verifyResidue(spark, drop)
    // Catalog-managed tables may already be gone. Move external data out of the reusable
    // LOCATION before recursive deletion so a partial delete never licenses that path.
    if (fs.exists(drop.data)) {
      if (!fs.rename(drop.data, drop.parked) || fs.exists(drop.data) || !fs.exists(drop.parked))
        invalid(s"Cannot isolate owned streaming target '${drop.data}' for retirement")
      DeltaLog.invalidateCache(spark, drop.data)
      verifyResidue(spark, drop)
    }
    if (fs.exists(drop.parked)) {
      if (!drop.retiring)
        writeReplacingAtomically(spark, ticket, drop.copy(retiring = true).receipt.getBytes(StandardCharsets.UTF_8))
      if (!fs.delete(drop.parked, true) || fs.exists(drop.parked))
        invalid(s"Failed to retire owned streaming-table target '${drop.data}'")
    }
    if (fs.exists(drop.data) || catalogTableExists(spark, drop.target.name))
      invalid(s"Streaming target ${drop.target.sqlIdentifier} reappeared during retirement")
  }

  def finish(
      spark: SparkSession,
      drop: Drop,
      context: StreamingArchiveContext,
      onCatalogRemoved: () => Unit
  ): String = {
    val target = drop.target
    val ticket = pendingPath(spark, target.identity)
    val store  = ticket.getFileSystem(spark.sessionState.newHadoopConf())
    if (resolve(spark, target.name) != Some(drop))
      invalid(s"Target ${target.sqlIdentifier} changed during DROP cleanup")
    verifyLiveEvent(spark, drop, context.action, context.rootTarget, context.causedBy)
    val bytes = drop.receipt.getBytes(StandardCharsets.UTF_8)
    if (bytes.length > MaxJsonBytes) invalid(s"DROP receipt for ${target.sqlIdentifier} exceeds $MaxJsonBytes bytes")
    if (!store.exists(ticket)) writeNewAtomically(store, ticket, bytes)
    else if (
      (drop.legacyReset.nonEmpty || (drop.rebuildArchive.nonEmpty && drop.registered && !drop.retiring)) &&
      readText(store, ticket) == encode(drop.record, drop.archiveRoot, drop.retiring, drop.reset, None)
    ) {
      // Upgrade only the exact predecessor. Pin a legacy journal separately from the original DROP binding.
      writeReplacingAtomically(spark, ticket, bytes)
    }
    if (readText(store, ticket) != drop.receipt)
      invalid(s"Pending DROP receipt changed for ${target.sqlIdentifier}")
    val dir = drop.rebuildArchive match {
      case Some(prior) => finishRebuildArchive(spark, drop, prior)
      case None =>
        val location = drop.archived.getOrElse {
          val moved = archiveCheckpoint(spark, target, context, Some(drop.binding))
            .getOrElse(invalid(s"Checkpoint disappeared before archiving ${target.sqlIdentifier}"))
          val path = new Path(moved)
          if (readArchived(spark, target, path) != drop.manifest)
            invalid(s"Archived definition changed for ${target.sqlIdentifier}")
          path
        }
        verifyArchive(spark, drop, location)
        pruneArchives(spark, target, location)
        location
    }
    val handoff = if (drop.reset.nonEmpty || drop.rebuildArchive.nonEmpty || drop.legacyReset.nonEmpty) {
      val expected = Pending(drop.record, false, drop.reset, drop.rebuildArchive.map(_.binding), drop.legacyReset)
      Some(expected -> retirementProof(spark, dir, expected))
    } else None
    // The lower layer's generation receipt must exist before the catalog binding is removed.
    if (drop.registered) {
      StreamingDependencyWitness.beforeStreamingDeletion(spark, target)
      unlink(spark, target)
    }
    if (catalogTableExists(spark, target.name))
      invalid(s"Catalog binding reappeared for ${target.sqlIdentifier}; refusing deletion")
    removeData(spark, drop, ticket)
    StreamingTableRegistry.forget(spark, StreamingTableRegistry.targetKey(target))
    RetainedDeltaRows.retire(spark, RetainedDeltaRows.streamOwner(target.identity))
    StreamingDependencyWitness.retire(spark, drop.record, onCatalogRemoved) {
      // The ticket and exact reverse edges must outlive both deletes, even if only the index survives.
      val current = pendingResetIntent(spark, target)
      if (
        current != drop.journal || current.exists(i => !drop.reset.orElse(drop.legacyReset).contains(resetBinding(i)))
      )
        invalid(s"Reset journal changed during DROP of ${target.sqlIdentifier}")
      handoff.foreach { case (expected, proof) =>
        if (
          !pending(spark, target.identity).exists(_.copy(retiring = false) == expected) ||
          retirementProof(spark, dir, expected) != proof || readArchived(spark, target, dir) != drop.manifest
        )
          invalid(s"DROP evidence changed during retirement of ${target.sqlIdentifier}")
      }
      current.foreach(clearResetIntent(spark, _))
      handoff.foreach { case (expected, proof) =>
        val file = new Path(dir, RetirementFile)
        val fs   = file.getFileSystem(spark.sessionState.newHadoopConf())
        if (!fs.exists(file)) writeNewAtomically(fs, file, proof.getBytes(StandardCharsets.UTF_8))
        if (!retiredReceipt(spark, dir, drop.record).contains(expected))
          invalid(s"Cannot verify DROP retirement for ${target.sqlIdentifier}")
      }
      if (!store.delete(ticket, false) || store.exists(ticket))
        invalid(s"Could not retire the DROP receipt for ${target.sqlIdentifier}")
    }
    dir.toString
  }
}
