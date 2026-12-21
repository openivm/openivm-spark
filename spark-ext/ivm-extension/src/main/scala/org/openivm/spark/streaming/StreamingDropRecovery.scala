package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, RetainedDeltaRows, StreamingDependencyCatalog, StreamingDependencyTarget}

import java.nio.charset.StandardCharsets
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** The checkpoint archive is independent of both the catalog and a restored dependency snapshot.
  * Keep the exact reverse edges outside the deletion root until their witnesses have been retired.
  */
private[streaming] object StreamingDropRecovery {
  import StreamingTableDefinition.sha256
  import StreamingTableErrors.invalid
  import StreamingTableMetadata._

  private val json = new ObjectMapper()

  final case class Drop(
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      record: StreamingDependencyTarget,
      registered: Boolean,
      archived: Option[Path],
      archiveRoot: String,
      retiring: Boolean
  ) {
    lazy val receipt: String = encode(record, archiveRoot, retiring)
    lazy val binding: String = sha256(encode(record, archiveRoot, retiring = false))
    val data: Path           = new Path(target.dataPath)
    def parked: Path         = new Path(data.getParent, s"_openivm-streaming-retire-$binding")
  }

  def directory(spark: SparkSession): Path =
    new Path(spark.conf.get("spark.sql.warehouse.dir"), "_openivm-streaming-drops-v1")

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
        !drop.registered && drop.archived.nonEmpty && !fs.exists(drop.data) && !fs.exists(drop.parked)
      }
    catch { case NonFatal(_) => false })

  def requireNoPendingDrop(spark: SparkSession, identity: String): Unit =
    if (pendingDrop(spark, identity))
      invalid(s"A streaming DROP for '$identity' is pending; retry DROP STREAMING TABLE before CREATE")

  private def encode(record: StreamingDependencyTarget, archiveRoot: String, retiring: Boolean): String = {
    val root = json.createObjectNode()
    root.put("format", "openivm-streaming-drop-v1")
    root.put("retiring", retiring)
    root.put("archiveRoot", archiveRoot)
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

  private def pending(spark: SparkSession, identity: String): Option[(StreamingDependencyTarget, Boolean)] = {
    val path = pendingPath(spark, identity)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) None
    else {
      val content  = readText(fs, path)
      val root     = parse(content, path)
      val record   = StreamingDependencyCatalog.parseTarget(root.path("dependency").toString, identity)
      val retiring = root.path("retiring").asBoolean()
      if (record.identity != identity || content != encode(record, archiveRoot(spark), retiring))
        invalid(s"Pending DROP for '$identity' does not match its original archive root or dependency metadata")
      Some(record -> retiring)
    }
  }

  private def archiveRoot(spark: SparkSession): String =
    normalizePath(
      spark,
      FeatureGate
        .streamingCheckpointArchiveUri(spark)
        .getOrElse(
          invalid(s"${FeatureGate.StreamingCheckpointArchiveUriKey} is not configured")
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
    val saved      = pending(spark, identity)
    val local      = StreamingDependencyCatalog.lookup(spark, identity)
    val registered = catalogTableExists(spark, qualifiedNameParts(spark, name))
    if (!registered && saved.isEmpty && local.isEmpty) return None
    if (saved.exists(r => local.exists(_ != r._1)))
      invalid(s"Streaming dependency generation changed during DROP of ${quoteMultipart(name)}")
    if (local.exists(r => !StreamingDependencyCatalog.isCurrent(spark, r)))
      invalid(s"Incomplete reverse dependencies for ${quoteMultipart(name)}")
    val known  = saved.map(_._1).orElse(local)
    val target = known.map(targetOf(spark, _)).getOrElse(registeredTarget(spark, name))
    if (registered && registeredTarget(spark, target.name) != target)
      invalid(s"Streaming dependency metadata for ${target.sqlIdentifier} does not match its owned target generation")
    if (
      known.isEmpty && (StreamingDependencyWitness.configured(spark) ||
        StreamingDependencyWitness.witnessed(spark, target.dataPath))
    )
      invalid(s"Missing streaming dependencies for ${target.sqlIdentifier}; resubmit its declaration before cleanup")
    val root = archiveRoot(spark)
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
    val drop = Drop(target, manifest, record, registered, archived, root, saved.exists(_._2))
    StreamingDependencyWitness.checkParents(spark, record)
    assertSafeForDeletion(spark, target, manifest.sourcePaths)
    checkArchiveRoot(spark, Seq(drop.parked.toString), required = true)
    if ((drop.retiring || fs.exists(drop.parked)) && (saved.isEmpty || registered || fs.exists(drop.data)))
      invalid(s"Conflicting retirement paths for ${target.sqlIdentifier}; refusing deletion")
    archived.foreach(verifyArchive(spark, drop, _))
    if (!registered) {
      if (spark.streams.active.exists(q => Option(q.name).exists(target.matchesQueryName)))
        invalid(s"Cannot verify an active writer for unlinked target ${target.sqlIdentifier}")
      verifyResidue(spark, drop)
    }
    Some(drop)
  }

  private def uniqueArchive(spark: SparkSession, dir: Path)(matches: (JsonNode, Path) => Boolean): Option[Path] = {
    val fs = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(dir)) return None
    val found = fs
      .listStatus(dir)
      .iterator
      .filter(s => s.isDirectory && s.getPath.getName.matches(s"$CheckpointDirectory-[0-9]+"))
      .map(_.getPath)
      .filter { candidate =>
        val file = new Path(candidate, ArchiveEventFile)
        fs.exists(file) && matches(parse(readText(fs, file), file), candidate)
      }
      .take(2)
      .toVector
    if (found.size > 1) invalid(s"Ambiguous DROP archive under '$dir'")
    found.headOption
  }

  private def findArchive(spark: SparkSession, target: StreamingTableTarget, root: String): Path =
    uniqueArchive(spark, archivePath(spark, target, root))((event, _) => sameGeneration(event, target))
      .getOrElse(invalid(s"Missing $DefinitionFile and no unique DROP archive for ${target.sqlIdentifier}"))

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
    if (parents.isEmpty || FeatureGate.streamingCheckpointArchiveUri(spark).isEmpty) return None
    val dir = archivePath(spark, target.name, target.identity, archiveRoot(spark))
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
    if (FeatureGate.streamingCheckpointArchiveUri(spark).isEmpty) return None
    val dir = archivePath(spark, target.name, target.identity, archiveRoot(spark))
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
      (event.has("dropReceipt") && event.path("dropReceipt").asText() != drop.binding)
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
    verifyLiveEvent(spark, target, drop.binding, context.action, context.rootTarget, context.causedBy)
    if (!store.exists(ticket)) {
      val bytes = drop.receipt.getBytes(StandardCharsets.UTF_8)
      if (bytes.length > MaxJsonBytes) invalid(s"DROP receipt for ${target.sqlIdentifier} exceeds $MaxJsonBytes bytes")
      writeNewAtomically(store, ticket, bytes)
    }
    if (readText(store, ticket) != drop.receipt)
      invalid(s"Pending DROP receipt changed for ${target.sqlIdentifier}")
    val dir = drop.archived.getOrElse {
      val location = archiveCheckpoint(spark, target, context, Some(drop.binding))
        .getOrElse(invalid(s"Checkpoint disappeared before archiving ${target.sqlIdentifier}"))
      val moved = new Path(location)
      if (readArchived(spark, target, moved) != drop.manifest)
        invalid(s"Archived definition changed for ${target.sqlIdentifier}")
      moved
    }
    verifyArchive(spark, drop, dir)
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
      if (!store.delete(ticket, false) || store.exists(ticket))
        invalid(s"Could not retire the DROP receipt for ${target.sqlIdentifier}")
    }
    dir.toString
  }
}
