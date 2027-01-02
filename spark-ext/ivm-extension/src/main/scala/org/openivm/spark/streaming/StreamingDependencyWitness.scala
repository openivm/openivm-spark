package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  ChangeFeedMode,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  StatementSnapshots,
  StreamingDependencyCatalog,
  StreamingDependencySource,
  StreamingDependencyTarget
}
import org.openivm.spark.commands.MaterializedViewReplacement
import org.openivm.spark.common.rocksdb.{OpenIvmStateBarrier, OpenIvmStateSync}
import java.nio.charset.StandardCharsets

/** A valid archive can predate an entire child, including both sides of its RocksDB edge.
  * Keep an independent set of generation markers with the owned parent, outside that archive.
  */
private[spark] object StreamingDependencyWitness extends Logging {
  import StreamingTableDefinition.sha256

  @volatile private var beforeMarkerRetirementForTesting: () => Unit    = () => ()
  @volatile private var beforeMarkerCreationForTesting: () => Unit      = () => ()
  @volatile private var beforeMaterializedPublishForTesting: () => Unit = () => ()
  val SourcesKey                                                        = "_ivm_managed_parent_generations_v1"
  val CreateKey                                                         = "_ivm_pending_generation_v1"

  private[spark] def setBeforeMarkerCreationHookForTesting(hook: () => Unit): Unit =
    beforeMarkerCreationForTesting = Option(hook).getOrElse(() => ())

  private[spark] def setBeforeMaterializedPublishHookForTesting(hook: () => Unit): Unit =
    beforeMaterializedPublishForTesting = Option(hook).getOrElse(() => ())

  def configured(spark: SparkSession): Boolean =
    FeatureGate.stateSyncUri(spark).isDefined || OpenIvmStateSync.guardedSqlEnabled(spark)

  private def directory(path: String): Path     = new Path(path, "_openivm-streaming-children-v1")
  private def owner(deltaId: String): String    = s"owner-${sha256(deltaId)}"
  private def upgraded(deltaId: String): String = s"upgraded-${sha256(deltaId)}"
  private def child(identity: String, tableId: String, deltaId: String): String =
    "child-" + sha256(s"$identity\n$tableId\n$deltaId")

  private def firstCreationMarkers(spark: SparkSession, path: String, deltaId: String): Seq[FileStatus] = {
    val dir = directory(path)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(dir)) Seq.empty
    else {
      require(fs.getFileLinkStatus(dir).isDirectory, s"Invalid dependency witness directory at '$path'")
      val prefix = s".${owner(deltaId)}."
      fs.listStatus(dir)
        .iterator
        .filterNot { entry =>
          val name = entry.getPath.getName
          name.startsWith(prefix) && name
            .substring(prefix.length)
            .matches(
              "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\\.tmp"
            ) && {
            val status = fs.getFileLinkStatus(entry.getPath)
            status.isFile && status.getLen == 0L
          }
        }
        .toVector
    }
  }

  private def mark(fs: FileSystem, path: Path): Unit =
    if (!fs.exists(path)) StreamingTableMetadata.writeNewAtomically(fs, path, Array.emptyByteArray)

  private def retireMarker(fs: FileSystem, marker: Path, identity: String): Unit =
    if (fs.exists(marker)) {
      beforeMarkerRetirementForTesting()
      if (!fs.delete(marker, false))
        StreamingTableErrors.invalid(s"Cannot retire streaming dependency for '$identity'")
    }

  // Only materialized views have an offline adoption path; streaming tables are adopted as a child registers again.
  private def missingGenerationWitness(identity: String, adoptable: Boolean): Nothing =
    StreamingTableErrors.invalid(
      s"Cannot prove complete streaming dependencies for '$identity': missing generation witness; " +
        "verify legacy dependents before manual cleanup" + (
          if (identity.startsWith("materialized:"))
            ". For completed MVs created before dependency witnesses or before enabling sync, use " +
              "LegacyMvMigration: see \"Offline upgrade for legacy CDF materialized views\" in STREAMING_TABLES.md"
          else if (adoptable)
            ". If a release that predates dependency witnesses created that streaming table, or it was created " +
              s"before state synchronization was enabled, set ${FeatureGate.StreamingAdoptLegacyCheckpointsKey}=true " +
              "to adopt it once"
          else ""
        )
    )

  private def requireOwner(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      tableId: Option[String] = None,
      adoptable: Boolean = false
  ): Unit = {
    if (!configured(spark)) return
    val dir    = directory(path)
    val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val marker = new Path(dir, owner(deltaId))
    val valid =
      if (fs.exists(marker)) fs.getFileStatus(marker).isFile && fs.getFileStatus(marker).getLen == 0L
      else validUpgrade(spark, identity, path, deltaId, tableId)
    if (!valid) missingGenerationWitness(identity, adoptable)
  }

  /** A streaming generation without a witness directory, because a release that predates witnesses created it or state
    * synchronization was off, is adopted under the operator's legacy attestation when it or a reader registers again.
    * Its owner marker starts the set each reader fills as it registers again.
    */
  private def adoptLegacy(spark: SparkSession, source: StreamingDependencySource): Unit =
    if (
      configured(spark) && !source.parentIdentity.startsWith("materialized:") &&
      StreamingLifecycleSettings.fromSpark(spark).adoptLegacyCheckpoints
    ) {
      val dir = directory(source.parentPath)
      if (!dir.getFileSystem(spark.sessionState.newHadoopConf()).exists(dir)) {
        val snapshot   = DeltaLog.forTable(spark, new Path(source.parentPath)).update()
        val properties = snapshot.metadata.configuration
        if (
          snapshot.version >= 0L && snapshot.metadata.id == source.parentDeltaTableId &&
          properties.get(StreamingTableMetadata.OwnerMarkerKey).contains(StreamingTableMetadata.OwnerMarkerValue) &&
          properties.get(StreamingTableMetadata.TargetIdentityMarkerKey).contains(source.parentIdentity) &&
          properties.get(StreamingTableMetadata.TableIdMarkerKey).contains(source.parentTableId)
        ) {
          initialize(spark, source.parentPath, source.parentDeltaTableId)
          logWarning(
            s"Adopted the dependency witness of '${source.parentIdentity}', which had none, under " +
              s"${FeatureGate.StreamingAdoptLegacyCheckpointsKey}."
          )
        }
      }
    }

  private def requireParent(
      spark: SparkSession,
      source: StreamingDependencySource,
      registering: Boolean = false
  ): Unit = {
    if (registering) adoptLegacy(spark, source)
    requireOwner(
      spark,
      source.parentIdentity,
      source.parentPath,
      source.parentDeltaTableId,
      Some(source.parentTableId),
      registering
    )
  }

  private[streaming] def hasOwnerWitness(spark: SparkSession, path: String, deltaId: String): Boolean = {
    val dir = directory(path)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(new Path(dir, owner(deltaId))) || fs.exists(new Path(dir, upgraded(deltaId)))
  }

  def witnessed(spark: SparkSession, path: String): Boolean = {
    val dir = directory(path)
    dir.getFileSystem(spark.sessionState.newHadoopConf()).exists(dir)
  }

  // Only a fresh generation can attest an initially empty set. Never infer it from restored rows.
  def initialize(spark: SparkSession, path: String, deltaId: String): Unit =
    if (configured(spark)) {
      val marker = new Path(directory(path), owner(deltaId))
      mark(marker.getFileSystem(spark.sessionState.newHadoopConf()), marker)
    }

  private def retiredDirectory(path: String, deltaId: String): Path =
    new Path(path, "_openivm-retired-children-" + sha256(deltaId))

  def requireNativeGeneration(spark: SparkSession, path: String, deltaId: String): Unit = if (configured(spark)) {
    val marker = new Path(directory(path), owner(deltaId))
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    require(
      fs.exists(marker) && fs.getFileStatus(marker).isFile && fs.getFileStatus(marker).getLen == 0L,
      s"Cannot replace '$path' without its native generation witness"
    )
  }

  /** A foreign replacement can retire only a generation with a complete, empty incoming-edge witness. */
  def requireUnreadGeneration(spark: SparkSession, path: String, deltaId: String): Unit = {
    requireNativeGeneration(spark, path, deltaId)
    verifyMarkers(spark, path, path, deltaId, Set.empty, Set.empty, complete = true)
  }

  /** Keep old incoming-edge proofs until those readers are dropped. New children register only in the live directory. */
  def installReplacement(spark: SparkSession, path: String, oldId: String, stage: String, id: String): Unit =
    if (configured(spark)) {
      val live     = directory(path)
      val fs       = live.getFileSystem(spark.sessionState.newHadoopConf())
      val archived = retiredDirectory(path, oldId)
      if (!fs.exists(archived)) {
        requireNativeGeneration(spark, path, oldId)
        require(fs.rename(live, archived), s"Cannot archive dependency witnesses at '$path'")
      }
      require(fs.exists(new Path(archived, owner(oldId))), s"Missing retired generation witness at '$path'")
      installPlainTarget(spark, path, stage, id)
    }

  def installPlainTarget(spark: SparkSession, path: String, stage: String, id: String): Unit =
    if (configured(spark)) {
      val live   = directory(path)
      val fs     = live.getFileSystem(spark.sessionState.newHadoopConf())
      val staged = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, stage))
      val dest   = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
      val digest = StreamingTableMetadata.readText(staged.getFileSystem(spark.sessionState.newHadoopConf()), staged)
      require(digest.matches("[0-9a-f]{64}"), "Invalid staged CREATE receipt")
      if (!fs.exists(new Path(live, owner(id)))) {
        requireNativeGeneration(spark, stage, id)
        require(
          firstCreationMarkers(spark, path, id).isEmpty,
          s"Unexpected replacement dependency witnesses at '$path'"
        )
        initialize(spark, path, id)
      }
      requireNativeGeneration(spark, path, id)
      if (!matches(spark, dest, digest)) {
        val snapshot = DeltaTableVersion.requireSnapshot(spark, path)
        require(snapshot.metadata.id == id, "Replacement snapshot does not match its generation")
        writeReceipt(spark, dest, digest)
        snapshot.metadata.configuration.get(CreateKey).foreach { nonce =>
          MaterializedCreateWriter.record(
            spark,
            dest,
            StreamingTableMetadata.normalizePath(spark, path),
            digest,
            nonce,
            Some(id -> snapshot.version)
          )
        }
      }
    }

  private def movedDirectory(spark: SparkSession, identity: String, path: String, id: String): Path =
    receipt(spark, "mv-replaced-children", s"$identity\n${StreamingTableMetadata.normalizePath(spark, path)}\n$id")

  private def provenDirectory(spark: SparkSession, dir: Path, id: String): Boolean = {
    val marker = new Path(dir, owner(id))
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(marker) && fs.getFileStatus(marker).isFile && fs.getFileStatus(marker).getLen == 0L
  }

  def hasMovedGeneration(spark: SparkSession, identity: String, original: String, id: String): Boolean =
    provenDirectory(spark, movedDirectory(spark, identity, original, id), id)

  /** Move the actual native owner and child markers together; no catalog row can recreate these proofs. */
  def preserveQuarantinedChildren(
      spark: SparkSession,
      identity: String,
      original: String,
      quarantine: String,
      id: String,
      ancestors: Seq[String]
  ): Unit = if (configured(spark)) {
    val conf = spark.sessionState.newHadoopConf()
    def move(source: Path, generation: String, required: Boolean): Unit = {
      val dest = movedDirectory(spark, identity, original, generation)
      val fs   = source.getFileSystem(conf)
      if (fs.exists(source)) {
        require(provenDirectory(spark, source, generation), s"Unverified native dependency markers at $source")
        fs.mkdirs(dest.getParent)
        org.apache.hadoop.fs.FileContext
          .getFileContext(fs.getUri, conf)
          .rename(fs.makeQualified(source), fs.makeQualified(dest), org.apache.hadoop.fs.Options.Rename.NONE)
      }
      if (required || fs.exists(dest))
        require(provenDirectory(spark, dest, generation), s"Missing dependency proof at $dest")
    }
    ancestors.filterNot(_ == id).foreach(g => move(retiredDirectory(quarantine, g), g, required = false))
    move(directory(quarantine), id, required = true)
  }

  private def archivedEdge(spark: SparkSession, source: StreamingDependencySource, marker: String): Option[Path] = {
    if (
      configured(spark) && source.parentIdentity.startsWith("materialized:") && hasMovedGeneration(
        spark,
        source.parentIdentity,
        source.parentPath,
        source.parentDeltaTableId
      )
    )
      return Some(
        new Path(movedDirectory(spark, source.parentIdentity, source.parentPath, source.parentDeltaTableId), marker)
      )
    val dir = retiredDirectory(source.parentPath, source.parentDeltaTableId)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    Option(dir)
      .filter(_ =>
        source.parentIdentity.startsWith("materialized:") &&
          fs.exists(new Path(dir, owner(source.parentDeltaTableId))) &&
          DeltaLog.forTable(spark, new Path(source.parentPath)).update().metadata.id != source.parentDeltaTableId
      )
      .map(new Path(_, marker))
  }

  private def receipt(spark: SparkSession, kind: String, identity: String): Path = {
    val index = StreamingTableMetadata.resetIndexPath(spark, identity)
    new Path(index.getParent, s"$kind-${index.getName}")
  }

  private def writeReceipt(spark: SparkSession, path: Path, digest: String): Unit = {
    val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
    val bytes = digest.getBytes(StandardCharsets.UTF_8)
    if (fs.exists(path)) StreamingTableMetadata.writeReplacingAtomically(spark, path, bytes)
    else StreamingTableMetadata.writeNewAtomically(fs, path, bytes)
  }

  private def matches(spark: SparkSession, path: Path, digest: String): Boolean = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(path) && StreamingTableMetadata.readText(fs, path) == digest
  }

  private def upgradeReceipt(spark: SparkSession, phase: String): Path =
    receipt(spark, s"mv-upgrade-v1-$phase", "warehouse")

  private def upgradeDigest(meta: MvMetadata): String =
    sha256(
      Seq(
        meta.name.table,
        meta.location,
        meta.properties(MvMetadata.TargetDeltaTableIdKey),
        MvCatalog.mvIdentity(meta),
        meta.querySql,
        meta.properties(SourcesKey)
      ).map(v => s"${v.length}:$v").mkString
    )

  // A restored pre-upgrade row must not use an activated marker with different or missing parents.
  private def validUpgrade(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      parentId: Option[String] = None
  ): Boolean = {
    val proof = new Path(directory(path), upgraded(deltaId))
    val fs    = proof.getFileSystem(spark.sessionState.newHadoopConf())
    if (!identity.startsWith("materialized:") || !fs.exists(proof)) return false
    val committed = upgradeReceipt(spark, "active")
    fs.exists(committed) && MvCatalog
      .lookupStored(spark, TableIdentifier(identity.stripPrefix("materialized:")))
      .exists { meta =>
        meta.name.database.isEmpty && meta.properties.contains(SourcesKey) && parentId.forall(
          _ == MvCatalog.mvIdentity(meta)
        ) &&
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(deltaId) &&
        StreamingTableMetadata.normalizePath(spark, meta.location) == path &&
        matches(spark, proof, sha256(StreamingTableMetadata.readText(fs, committed) + upgradeDigest(meta)))
      }
  }

  /** One offline upgrade per warehouse. The only authorization is the last, single-file rename. */
  private[spark] def publishUpgrade(
      spark: SparkSession,
      rows: Seq[MvMetadata],
      destination: String,
      wrappers: Seq[String]
  )(
      publishAndRecheck: => Unit
  ): Unit = {
    val pending = upgradeReceipt(spark, "pending")
    val active  = upgradeReceipt(spark, "active")
    val fs      = pending.getFileSystem(spark.sessionState.newHadoopConf())
    val batch   = sha256(sha256(destination) + rows.map(upgradeDigest).mkString + wrappers.map(sha256).mkString)
    require(!fs.exists(active), "This warehouse already has an activated MV upgrade")
    val retry = fs.exists(pending)
    if (retry) require(matches(spark, pending, batch), "Interrupted MV upgrade inventory or destination changed")
    val children = rows
      .flatMap { meta =>
        val marker = child(
          StreamingDependencyCatalog.materializedIdentity(meta.name.table),
          MvCatalog.mvIdentity(meta),
          meta.properties(MvMetadata.TargetDeltaTableIdKey)
        )
        storedSources(meta).get.map(_.parentPath -> marker)
      }
      .groupBy(_._1)
    val plans = rows.map { meta =>
      val path = StreamingTableMetadata.normalizePath(spark, meta.location)
      val dir  = directory(path)
      require(!fs.exists(receipt(spark, "create", path)), s"Cannot upgrade a synchronized CREATE at $path")
      require(retry || !fs.exists(dir), s"Existing dependency evidence at $path")
      val proof = new Path(dir, upgraded(meta.properties(MvMetadata.TargetDeltaTableIdKey)))
      (proof, sha256(batch + upgradeDigest(meta)), children.getOrElse(path, Seq.empty).map(_._2).toSet)
    }
    def check(complete: Boolean): Unit = plans.foreach { case (proof, digest, edges) =>
      val dir = proof.getParent
      val files =
        if (fs.exists(dir)) fs.listStatus(dir).filterNot(_.getPath.getName.startsWith(".")).toSeq else Seq.empty
      files.foreach { file =>
        val name = file.getPath.getName
        require(
          file.isFile && (if (name == proof.getName) matches(spark, proof, digest)
                          else edges.contains(name) && file.getLen == 0L),
          s"Unrecognized MV upgrade witness at ${file.getPath}"
        )
      }
      require(
        !complete || files.map(_.getPath.getName).toSet == edges + proof.getName,
        s"Incomplete MV upgrade at $dir"
      )
    }
    check(complete = false)
    if (!retry) StreamingTableMetadata.writeNewAtomically(fs, pending, batch.getBytes(StandardCharsets.UTF_8))
    plans.foreach { case (proof, digest, edges) =>
      if (!fs.exists(proof))
        StreamingTableMetadata.writeNewAtomically(fs, proof, digest.getBytes(StandardCharsets.UTF_8))
      edges.foreach(name => mark(fs, new Path(proof.getParent, name)))
    }
    publishAndRecheck
    check(complete = true)
    require(
      matches(spark, pending, batch) && !fs.exists(active) && fs.rename(pending, active) && matches(
        spark,
        active,
        batch
      ),
      "Could not activate MV upgrade"
    )
  }

  // The fresh CTAS commits a one-use nonce with its Delta metadata. Recovery requires both halves.
  def beginMaterializedCreate(spark: SparkSession, path: String, binding: String, nonce: String): Unit = {
    val normalized = StreamingTableMetadata.normalizePath(spark, path)
    val pending    = receipt(spark, "create", normalized)
    val digest     = sha256(s"$binding\n$nonce")
    writeReceipt(spark, pending, digest)
    MaterializedCreateWriter.record(spark, pending, normalized, digest, nonce, None)
  }

  def pendingMaterializedReceipt(spark: SparkSession, path: String): Option[String] =
    if (!configured(spark)) None
    else {
      val pending = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
      val fs      = pending.getFileSystem(spark.sessionState.newHadoopConf())
      require(fs.getFileStatus(pending).getLen == 64, "Invalid pending materialized CREATE receipt")
      Some(StreamingTableMetadata.readText(fs, pending))
    }

  /** Whether the CREATE receipt at `path` admits `binding` for this generation, as certification requires. */
  def certifiesMaterializedCreate(
      spark: SparkSession,
      path: String,
      binding: String,
      deltaId: String,
      properties: Map[String, String]
  ): Boolean =
    properties.get(CreateKey).exists { nonce =>
      val pending = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
      val initial = sha256(s"$binding\n$nonce")
      matches(spark, pending, initial) || matches(spark, pending, sha256(s"$initial\n$deltaId"))
    }

  /** The load of a CREATE that never reached certification: its receipt and nonce exist, and no owner or child
    * marker does. Registration, publication and every reader follow certification, so none can use this load.
    */
  def uncertifiedMaterializedCreate(
      spark: SparkSession,
      path: String,
      deltaId: String,
      properties: Map[String, String]
  ): Boolean =
    configured(spark) && properties.contains(CreateKey) && {
      val pending = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
      pending.getFileSystem(spark.sessionState.newHadoopConf()).exists(pending) &&
      firstCreationMarkers(spark, path, deltaId).isEmpty
    }

  def discardMaterializedCreate(spark: SparkSession, path: String): Unit = {
    val pending = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
    val fs      = pending.getFileSystem(spark.sessionState.newHadoopConf())
    Seq(pending, MaterializedCreateWriter.companion(pending)).foreach { file =>
      if (fs.exists(file) && !fs.delete(file, false) && fs.exists(file))
        throw new java.io.IOException(s"Could not remove the CREATE receipt for '$path'")
    }
  }

  def finishMaterializedCreate(
      spark: SparkSession,
      path: String,
      binding: String,
      deltaId: String,
      deltaVersion: Long,
      properties: Map[String, String]
  ): Unit = if (configured(spark)) {
    val pending = receipt(spark, "create", StreamingTableMetadata.normalizePath(spark, path))
    val nonce = properties.getOrElse(
      CreateKey,
      StreamingTableErrors.invalid(s"Cannot certify interrupted materialized CREATE at '$path'")
    )
    val initial   = sha256(s"$binding\n$nonce")
    val committed = sha256(s"$initial\n$deltaId")
    val certified = matches(spark, pending, initial)
    if (!certified && !matches(spark, pending, committed))
      throw new IllegalStateException(
        s"Cannot reuse the data of an interrupted materialized view CREATE at '$path': it belongs to another " +
          "declaration or generation. Run CREATE with the original definition and then CREATE OR REPLACE, or, " +
          "if no other relation uses that location, remove it and run CREATE again"
      )
    if (!hasOwnerWitness(spark, path, deltaId)) {
      if (!certified || firstCreationMarkers(spark, path, deltaId).nonEmpty)
        StreamingTableErrors.invalid(s"Cannot certify interrupted materialized CREATE at '$path'")
      initialize(spark, path, deltaId)
    }
    requireOwner(spark, binding, path, deltaId)
    // Only the initial receipt can mint an owner. The sealed receipt can reattach that exact generation.
    if (certified) {
      writeReceipt(spark, pending, committed)
      MaterializedCreateWriter.record(
        spark,
        pending,
        StreamingTableMetadata.normalizePath(spark, path),
        committed,
        nonce,
        Some(deltaId -> deltaVersion)
      )
    }
  }

  private[spark] def setBeforeMarkerRetirementHookForTesting(hook: () => Unit): Unit =
    beforeMarkerRetirementForTesting = Option(hook).getOrElse(() => ())

  private[streaming] def verifyFirstCreation(
      spark: SparkSession,
      target: StreamingTableTarget,
      bound: Boolean
  ): Unit = {
    val expected = firstCreationMarkers(spark, target.dataPath, target.deltaTableId) match {
      case Seq() => !bound
      case Seq(marker) =>
        marker.isFile && marker.getLen == 0L && marker.getPath.getName == owner(target.deltaTableId)
      case _ => false
    }
    if (!expected)
      StreamingTableErrors.invalid(
        s"Cannot finish first CREATE of ${target.sqlIdentifier}: restore the original dependency markers"
      )
  }

  private def sourceForStreaming(spark: SparkSession, path: String, deltaId: String): StreamingDependencySource = {
    val log      = DeltaLog.forTable(spark, new Path(path))
    val snapshot = log.update()
    val props    = snapshot.metadata.configuration
    val identity = props.getOrElse(
      StreamingTableMetadata.TargetIdentityMarkerKey,
      StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its target identity")
    )
    val tableId = props.getOrElse(
      StreamingTableMetadata.TableIdMarkerKey,
      StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its table identity")
    )
    val parentPath = props.getOrElse(
      StreamingTableMetadata.TargetPathMarkerKey,
      StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its target path")
    )
    val recordedDelta = props.getOrElse(
      StreamingTableMetadata.DeltaIdMarkerKey,
      StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its Delta identity")
    )
    val normalized = StreamingTableMetadata.normalizePath(spark, path)
    if (
      snapshot.metadata.id != deltaId || recordedDelta != deltaId ||
      StreamingTableMetadata.normalizePath(spark, parentPath) != normalized
    )
      StreamingTableErrors.invalid(s"Owned streaming source '$path' changed generation during dependency resolution")
    val record = StreamingDependencyCatalog.lookup(spark, identity)
    if (configured(spark) && record.isEmpty)
      StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing durable dependency metadata")
    record.foreach { value =>
      if (value.dataPath != normalized || value.deltaTableId != deltaId || value.tableId != tableId)
        StreamingTableErrors.invalid(s"Owned streaming source '$path' does not match its durable dependency metadata")
    }
    StreamingDependencySource(identity, normalized, deltaId, tableId, record.map(_.formatVersion).getOrElse(1))
  }

  private def tableIdentifier(spark: SparkSession, source: String): TableIdentifier = {
    val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(source)
    parts match {
      case Seq(table)                    => TableIdentifier(table)
      case Seq(database, table)          => TableIdentifier(table, Some(database))
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case _ =>
        StreamingTableErrors.invalid(s"Unsupported managed table name '${source}'")
    }
  }

  private def sourceForMaterialized(
      spark: SparkSession,
      meta: MvMetadata,
      verify: Boolean
  ): StreamingDependencySource = {
    val path          = StreamingTableMetadata.normalizePath(spark, meta.location)
    lazy val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
    val deltaId = meta.properties.getOrElse(
      MvMetadata.TargetDeltaTableIdKey,
      if (!configured(spark)) snapshot.metadata.id
      else StreamingTableErrors.invalid(s"Materialized view '${meta.name}' is missing its Delta identity")
    )
    if (verify && (snapshot.version < 0L || snapshot.metadata.id != deltaId))
      StreamingTableErrors.invalid(s"Materialized view '${meta.name}' changed generation during dependency resolution")
    val identity = StreamingDependencyCatalog.materializedIdentity(
      meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
    )
    val tableId = MvCatalog.mvIdentity(meta)
    requireOwner(spark, identity, path, deltaId, Some(tableId))
    StreamingDependencySource(identity, path, deltaId, tableId, formatVersion = 1)
  }

  private def sourceForName(spark: SparkSession, source: String): Option[StreamingDependencySource] = {
    val name = tableIdentifier(spark, source)
    val exactRef = StreamingTableMetadata.quoteMultipart(
      spark.sessionState.sqlParser.parseMultipartIdentifier(source)
    )
    lazy val tryShort =
      (name.database.isDefined || name.catalog.isDefined) && !MvCatalog.relationExists(spark, exactRef)
    val materialized = MvCatalog.lookupForRelation(spark, name).orElse {
      if (tryShort) MvCatalog.lookupForRelation(spark, TableIdentifier(name.table))
      else None
    }
    materialized match {
      case Some(meta) => Some(sourceForMaterialized(spark, meta, verify = configured(spark)))
      case None =>
        val shortRef = StreamingTableMetadata.quoteMultipart(Seq(name.table))
        val log = DeltaTableVersion
          .registeredDeltaLogOption(spark, exactRef)
          .orElse {
            if (tryShort) DeltaTableVersion.registeredDeltaLogOption(spark, shortRef) else None
          }
        log.flatMap { value =>
          val snapshot = value.update()
          val path     = StreamingTableMetadata.normalizePath(spark, value.dataPath.toString)
          if (
            snapshot.metadata.configuration
              .get(StreamingTableMetadata.OwnerMarkerKey)
              .contains(StreamingTableMetadata.OwnerMarkerValue)
          ) {
            Some(sourceForStreaming(spark, path, snapshot.metadata.id))
          } else if (hasOwnerWitness(spark, path, snapshot.metadata.id))
            StreamingTableErrors.invalid(
              s"Managed materialized source '$source' is missing its restored OpenIVM catalog row"
            )
          else None
        }
    }
  }

  private def foreignHome(spark: SparkSession, path: String): Option[String] =
    for {
      local <- LakehouseRoots.home(spark)
      owner <- LakehouseRoots.lakehouseOf(path)
      if LakehouseRoots
        .differentOnOneLake(local, owner)
        .getOrElse(
          StreamingTableMetadata.normalizePath(spark, local) != StreamingTableMetadata.normalizePath(spark, owner)
        )
    } yield owner

  private def publishedForeignSource(
      spark: SparkSession,
      path: String,
      deltaId: String,
      version: Long
  ): StreamingDependencySource = {
    val home =
      LakehouseRoots.lakehouseOf(path).getOrElse(StreamingTableErrors.invalid(s"No owning lakehouse for '$path'"))
    if (ChangeFeedMode.fromSession(spark) != ChangeFeedMode.Cdf)
      StreamingTableErrors.invalid(s"Reading managed Delta source $path from another state home requires CDF mode")
    val catalog = OpenIvmStateSync.publishedMvCatalog(spark, s"$home/${LakehouseRoots.StateSyncFolder}")
    val conf    = spark.sessionState.newHadoopConf()
    val matches = catalog.filter(meta => StreamingTableMetadata.normalizePath(conf, new Path(meta.location)) == path)
    if (
      catalog.exists(meta =>
        MaterializedViewReplacement
          .pendingPaths(meta)
          .exists(location => StreamingTableMetadata.normalizePath(conf, new Path(location)) == path)
      )
    )
      StreamingTableErrors.invalid(s"Managed Delta source '$path' has an unpublished replacement in '$home'")
    matches match {
      case Seq(meta)
          if meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(deltaId) &&
            (meta.lastVersion >= version || DeltaCommitClassifier.maintenanceCovers(
              DeltaLog.forTable(spark, new Path(path)),
              meta.lastVersion,
              version
            )) =>
        sourceForMaterialized(spark, meta, verify = true).copy(ownerHome = Some(home))
      case _ =>
        StreamingTableErrors.invalid(
          s"Cannot uniquely bind managed Delta source '$path' at version $version to a published generation in '$home'"
        )
    }
  }

  def verifyForeignCut(
      spark: SparkSession,
      sources: Seq[StreamingDependencySource],
      path: String,
      deltaId: String,
      version: Long
  ): Unit =
    if (sources.nonEmpty) {
      val normalized = StreamingTableMetadata.normalizePath(spark, path)
      sources.filter(_.parentPath == normalized).foreach { source =>
        if (publishedForeignSource(spark, normalized, deltaId, version) != source)
          StreamingTableErrors.invalid(s"Managed Delta source '$normalized' no longer has its recorded owner")
      }
    }

  def analyzedSources(
      spark: SparkSession,
      paths: Set[String],
      catalog: => Seq[MvMetadata]
  ): Seq[StreamingDependencySource] = {
    if (paths.isEmpty) return Seq.empty
    val conf    = spark.sessionState.newHadoopConf()
    val managed = catalog.groupBy(meta => StreamingTableMetadata.normalizePath(conf, new Path(meta.location)))
    val sources = paths.toSeq.sorted
      .flatMap { path =>
        // `path` is a normalized Delta path, a URI string: decode it, or a location with a space names no table (#463).
        val location   = new Path(java.net.URI.create(path))
        val normalized = StreamingTableMetadata.normalizePath(spark, location)
        val snapshot   = StatementSnapshots.latest(DeltaLog.forTable(spark, location))
        if (snapshot.version < 0L)
          StreamingTableErrors.invalid(s"Cannot resolve Delta generation at '$path' before MV creation")
        val streaming = snapshot.metadata.configuration
          .get(StreamingTableMetadata.OwnerMarkerKey)
          .contains(StreamingTableMetadata.OwnerMarkerValue)
        managed.getOrElse(normalized, Seq.empty) match {
          case Seq(meta) if !streaming => Some(sourceForMaterialized(spark, meta, verify = true))
          case Seq() if streaming      => Some(sourceForStreaming(spark, normalized, snapshot.metadata.id))
          case Seq() if !hasOwnerWitness(spark, normalized, snapshot.metadata.id) => None
          case Seq() if foreignHome(spark, normalized).nonEmpty =>
            Some(publishedForeignSource(spark, normalized, snapshot.metadata.id, snapshot.version))
          case _ =>
            StreamingTableErrors.invalid(s"Cannot uniquely bind managed Delta source '$path' before MV creation")
        }
      }
      .distinct
      .sortBy(_.parentIdentity)
    if (sources.map(_.parentIdentity).distinct.size != sources.size)
      StreamingTableErrors.invalid("Ambiguous managed source generations before MV creation")
    requireParents(spark, sources)
    sources
  }

  def sourceProperties(sources: Seq[StreamingDependencySource]): Map[String, String] =
    Map(SourcesKey -> StreamingTableMetadata.dependencyEdges(sources).toString)

  def storedSources(meta: MvMetadata): Option[Seq[StreamingDependencySource]] =
    meta.properties.get(SourcesKey).map(json => StreamingTableMetadata.parseDependencyEdges(json, meta.name.toString))

  def materializedSources(spark: SparkSession, meta: MvMetadata): Seq[StreamingDependencySource] =
    storedSources(meta).getOrElse(
      meta.sourceTables
        .flatMap(sourceForName(spark, _))
        .groupBy(_.parentIdentity)
        .map(_._2.head)
        .toSeq
        .sortBy(_.parentIdentity)
    )

  def recordMaterialized(spark: SparkSession, meta: MvMetadata): Unit =
    if (configured(spark)) {
      val deltaId = meta.properties.getOrElse(
        MvMetadata.TargetDeltaTableIdKey,
        StreamingTableErrors.invalid(s"Materialized view '${meta.name}' is missing its Delta identity")
      )
      val path = StreamingTableMetadata.normalizePath(spark, meta.location)
      val identity = StreamingDependencyCatalog.materializedIdentity(
        meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
      )
      val tableId = MvCatalog.mvIdentity(meta)
      requireOwner(spark, identity, path, deltaId, Some(tableId))
      materializedSources(spark, meta).foreach { source =>
        requireParent(spark, source, registering = true)
        val dir    = directory(source.parentPath)
        val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
        val marker = new Path(dir, child(identity, tableId, deltaId))
        if (!fs.exists(marker)) {
          beforeMarkerCreationForTesting()
          StreamingTableMetadata.writeNewAtomically(fs, marker, Array.emptyByteArray)
        } else if (!fs.getFileStatus(marker).isFile || fs.getFileStatus(marker).getLen != 0L)
          StreamingTableErrors.invalid(s"Invalid child marker for '$identity'")
      }
    }

  def beforeMaterializedPublish(): Unit = beforeMaterializedPublishForTesting()

  // A retained child marker is evidence only while the exact owned parent generation still holds it.
  private def edgeMarker(
      spark: SparkSession,
      childIdentity: String,
      source: StreamingDependencySource,
      childMarker: String,
      remove: Boolean
  ): Unit = {
    val parentIdentity = source.parentIdentity
    val path           = new Path(source.parentPath)
    archivedEdge(spark, source, childMarker).foreach { ref =>
      val fs = ref.getFileSystem(spark.sessionState.newHadoopConf())
      if (fs.exists(ref)) {
        require(fs.getFileStatus(ref).isFile && fs.getFileStatus(ref).getLen == 0L, "Invalid retired child marker")
        if (remove) retireMarker(fs, ref, childIdentity)
      }
      return
    }
    if (!path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)) return
    val dir         = directory(source.parentPath)
    val fs          = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val ownerMarker = new Path(dir, owner(source.parentDeltaTableId))
    val marker      = new Path(dir, childMarker)
    val native      = fs.exists(ownerMarker)
    val owned = native || validUpgrade(
      spark,
      parentIdentity,
      source.parentPath,
      source.parentDeltaTableId,
      Some(source.parentTableId)
    )
    val recorded = fs.exists(marker)
    if (!owned && !configured(spark)) {
      if (recorded) StreamingTableErrors.invalid(s"Unverified streaming dependency owner '$parentIdentity'")
      return
    }
    val snapshot = DeltaLog.forTable(spark, path).update()
    if (snapshot.version < 0L)
      StreamingTableErrors.invalid(s"Cannot prove parent generation '$parentIdentity' during dependency retirement")
    val foreignParent = childIdentity.startsWith("materialized:") &&
      org.openivm.spark.commands.StaleMaterializedRegistration.provenParent(spark, source)
    if (foreignParent) requireNativeGeneration(spark, source.parentPath, source.parentDeltaTableId)
    if (snapshot.metadata.id != source.parentDeltaTableId && !foreignParent) {
      if (recorded) StreamingTableErrors.invalid(s"Unverified streaming dependency for '$childIdentity'")
      return
    }
    if (!owned)
      StreamingTableErrors.invalid(s"Cannot prove parent generation '$parentIdentity' during dependency retirement")
    if (native && (!fs.getFileStatus(ownerMarker).isFile || fs.getFileStatus(ownerMarker).getLen != 0L))
      StreamingTableErrors.invalid(s"Invalid generation witness for '$parentIdentity'")
    if (recorded) {
      val status     = fs.getFileStatus(marker)
      val properties = snapshot.metadata.configuration
      val streaming  = !parentIdentity.startsWith("materialized:")
      if (
        !status.isFile || status.getLen != 0L ||
        (streaming && (!properties.get(StreamingTableMetadata.TargetIdentityMarkerKey).contains(parentIdentity) ||
          !properties.get(StreamingTableMetadata.TableIdMarkerKey).contains(source.parentTableId)))
      )
        StreamingTableErrors.invalid(s"Unverified streaming dependency for '$childIdentity'")
      if (remove) {
        retireMarker(fs, marker, childIdentity)
        if (fs.exists(marker))
          StreamingTableErrors.invalid(s"Cannot retire streaming dependency for '$childIdentity'")
      }
    }
  }

  private def retireEdges(
      spark: SparkSession,
      identity: String,
      sources: Seq[StreamingDependencySource],
      marker: String
  ): Unit = {
    // Keep the reverse edges until every parent has acknowledged this exact child generation.
    sources.foreach(edgeMarker(spark, identity, _, marker, remove = false))
    sources.foreach(edgeMarker(spark, identity, _, marker, remove = true))
  }

  def checkParents(spark: SparkSession, target: StreamingDependencyTarget): Unit = {
    val marker = child(target.identity, target.tableId, target.deltaTableId)
    target.sources.foreach(edgeMarker(spark, target.identity, _, marker, remove = false))
  }

  /** Requires every parent's generation witness before a child registers with it. */
  def requireParents(spark: SparkSession, sources: Seq[StreamingDependencySource]): Unit =
    sources.foreach(requireParent(spark, _, registering = true))

  def record(spark: SparkSession, target: StreamingDependencyTarget): Unit =
    if (configured(spark)) {
      // A stream without a witness adopts its own generation as it registers again, so that it can later be dropped
      // or rebuilt even if no child ever registers with it.
      adoptLegacy(
        spark,
        StreamingDependencySource(
          target.identity,
          target.dataPath,
          target.deltaTableId,
          target.tableId,
          target.formatVersion
        )
      )
      val existing = StreamingDependencyCatalog.lookup(spark, target.identity)
      existing.foreach { previous =>
        if (
          !previous.matchesName(
            spark,
            target.name
          ) || previous.deltaTableId != target.deltaTableId || previous.tableId != target.tableId ||
          previous.dataPath != target.dataPath || previous.sources != target.sources
        )
          StreamingTableErrors.invalid(s"Cannot overwrite unretired dependency generation '${target.identity}'")
      }
      // An admitted resume may migrate the definition hash without creating a single new edge.
      if (
        !existing.exists(previous =>
          previous.formatVersion == target.formatVersion && StreamingDependencyCatalog.isCurrent(spark, previous)
        )
      ) {
        requireParents(spark, target.sources)
        target.sources.foreach { source =>
          val marker =
            new Path(directory(source.parentPath), child(target.identity, target.tableId, target.deltaTableId))
          mark(marker.getFileSystem(spark.sessionState.newHadoopConf()), marker)
        }
      }
    }

  private def fromRecord(record: StreamingDependencyTarget): StreamingTableCascadeTarget =
    StreamingTableCascadeTarget(
      "streaming",
      record.name,
      record.identity,
      record.dataPath,
      record.deltaTableId,
      record.tableId,
      Seq.empty,
      dependencySources = record.sources
    )

  private def retirementDigest(target: StreamingTableCascadeTarget): String =
    sha256(
      Seq(
        target.kind,
        target.identity,
        target.dataPath,
        target.deltaTableId,
        target.tableId,
        StreamingTableMetadata.dependencyEdges(target.dependencySources).toString
      ).map(v => s"${v.length}:$v").mkString
    )

  private def absent(spark: SparkSession, path: String): Boolean = {
    val ref = new Path(path)
    !ref.getFileSystem(spark.sessionState.newHadoopConf()).exists(ref)
  }

  private def retired(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean =
    configured(spark) && absent(spark, target.dataPath) &&
      matches(spark, receipt(spark, "retire", target.identity), retirementDigest(target)) && released(spark, target)

  /** Whether `target`'s name holds no relation, or only what the view it names left over its deleted storage (#438). */
  private def released(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean =
    !StreamingTableMetadata.catalogTableExists(spark, target.name) ||
      ownRow(spark, target).exists(meta => MvCatalog.keptOverDeletedStorage(spark, meta.name, meta))

  /** The row of the view `target` names, while it still names exactly that generation, with no replacement in flight. */
  private def ownRow(spark: SparkSession, target: StreamingTableCascadeTarget): Option[MvMetadata] =
    if (target.kind != "materialized") None
    else
      target.name.lastOption.flatMap { table =>
        MvCatalog.lookupStored(spark, TableIdentifier(table, target.name.dropRight(1).lastOption)).filter { meta =>
          identityOf(meta) == target.identity && nameParts(meta) == target.name &&
          meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.deltaTableId) &&
          MvCatalog.mvIdentity(meta) == target.tableId &&
          StreamingTableMetadata.normalizePath(spark, meta.location) == target.dataPath &&
          !meta.properties.contains(org.openivm.spark.commands.MaterializedViewReplacement.JournalKey)
        }
      }

  def requireRetired(spark: SparkSession, target: StreamingTableCascadeTarget): Unit = {
    val proven = if (configured(spark)) retired(spark, target) else absent(spark, target.dataPath)
    if (!proven)
      StreamingTableErrors.invalid(
        s"Missing registration for '${target.identity}' without proven generation retirement"
      )
  }

  private def identityOf(meta: MvMetadata): String =
    StreamingDependencyCatalog.materializedIdentity(
      meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
    )

  private def nameParts(meta: MvMetadata): Seq[String] =
    meta.name.catalog.toSeq ++ meta.name.database.toSeq :+ meta.name.table

  /** A view whose storage was removed outside OpenIVM, by DDL or with a lakehouse's managed table, with or without its
    * relations (#433, #438). Its own row still names exactly this generation, with no replacement in flight, its name
    * holds nothing but what the view left over that storage, and no DROP archived it or recorded deleting it: a DROP
    * whose publication was lost leaves those, and its receipt must prove it instead. The reverse edges went with the
    * storage, so only that row proves the generation, and its DROP drops the readers the catalog records.
    */
  private[streaming] def orphaned(spark: SparkSession, target: StreamingTableCascadeTarget): Boolean =
    absent(spark, target.dataPath) && ownRow(spark, target).nonEmpty && released(spark, target) &&
      !StreamingDropRecovery.materializedArchived(spark, target) &&
      !org.openivm.spark.commands.MaterializedViewLifecycle
        .deletionRecorded(spark, target.dataPath, target.deltaTableId, target.tableId)

  /** Whether `source` binds the generation of an [[orphaned]] view, which took this reader's edge with its storage. */
  private def orphanedParent(spark: SparkSession, source: StreamingDependencySource): Boolean =
    source.parentIdentity.startsWith("materialized:") && absent(spark, source.parentPath) && {
      val key = source.parentIdentity.stripPrefix("materialized:")
      val names =
        if (!key.contains('.')) Seq(TableIdentifier(key))
        else
          Seq(key.indexOf('.'), key.lastIndexOf('.')).distinct.map { dot =>
            TableIdentifier(key.substring(dot + 1), Some(key.substring(0, dot)))
          }
      names.flatMap(MvCatalog.lookupStored(spark, _)).exists { meta =>
        identityOf(meta) == source.parentIdentity && orphaned(
          spark,
          StreamingTableCascadeTarget(
            "materialized",
            nameParts(meta),
            source.parentIdentity,
            source.parentPath,
            source.parentDeltaTableId,
            source.parentTableId,
            Seq.empty
          )
        )
      }
    }

  // The receipt that a DROP deleting this storage itself would have written first.
  private def retireOrphaned(spark: SparkSession, target: StreamingTableCascadeTarget): Unit =
    if (configured(spark) && orphaned(spark, target) && !retired(spark, target))
      writeReceipt(spark, receipt(spark, "retire", target.identity), retirementDigest(target))

  /** Records the retirement of the [[orphaned]] generation `meta` registers, before its DROP releases the rest. */
  def retireOrphaned(spark: SparkSession, meta: MvMetadata): Unit =
    if (configured(spark) && meta.properties.contains(MvMetadata.TargetDeltaTableIdKey) && absent(spark, meta.location))
      retireOrphaned(spark, materializedTarget(spark, meta))

  /** Whether a DROP retired this view and deleted its data before it stopped, so that only the registration is left. */
  def retiredUnderRegistration(spark: SparkSession, meta: MvMetadata): Boolean =
    !configured(spark) || meta.properties.contains(MvMetadata.TargetDeltaTableIdKey) && {
      val target = materializedTarget(spark, meta)
      absent(spark, target.dataPath) && matches(
        spark,
        receipt(spark, "retire", target.identity),
        retirementDigest(target)
      )
    }

  def interruptedRetirement(spark: SparkSession, intent: StreamingTableResetIntent): StreamingTableResetIntent = {
    if (!configured(spark) || intent.upstreamDropped) return intent
    val record = liveRecord(spark, intent.targetIdentity, intent.targetPath, intent.oldDeltaTableId, intent.oldTableId)
    requireRetired(spark, fromRecord(record))
    val updated = intent.copy(upstreamDropped = true)
    StreamingTableMetadata.updateResetIntent(spark, intent, updated)
    updated
  }

  def finishMissing(spark: SparkSession, record: StreamingDependencyTarget, onRemoved: () => Unit): Unit = {
    requireRetired(spark, fromRecord(record))
    StreamingTableMetadata.pendingResetIntent(spark, record.identity).foreach { intent =>
      if (
        intent.oldDeltaTableId != record.deltaTableId || intent.oldTableId != record.tableId ||
        intent.targetPath != record.dataPath
      )
        StreamingTableErrors.invalid(s"Pending reset for '${record.identity}' belongs to a different generation")
      interruptedRetirement(spark, intent)
    }
    retire(spark, record.identity, record.deltaTableId, onRemoved)
  }

  def prepareNameReuse(spark: SparkSession, identity: String): Unit = if (configured(spark)) {
    val pending = receipt(spark, "retire", identity)
    val prior   = StreamingDependencyCatalog.lookup(spark, identity)
    if (prior.isDefined || pending.getFileSystem(spark.sessionState.newHadoopConf()).exists(pending)) {
      val binding = OpenIvmStateSync.publicationBinding(spark)
      prior.foreach { record =>
        val (onRemoved, _) = OpenIvmStateSync.prepareDropBackup(spark)
        finishMissing(spark, record, onRemoved)
      }
      // An earlier async DROP may have removed the row only locally. Fence reuse before staging any files.
      OpenIvmStateSync.backupNowBound(spark, binding)
    }
  }

  private def verifyIncoming(spark: SparkSession, target: StreamingTableCascadeTarget): Unit = {
    val marker = child(target.identity, target.tableId, target.deltaTableId)
    target.dependencySources.filterNot(orphanedParent(spark, _)).foreach { source =>
      val ref = archivedEdge(spark, source, marker).getOrElse {
        if (
          target.kind == "materialized" &&
          org.openivm.spark.commands.StaleMaterializedRegistration.provenParent(spark, source)
        )
          requireNativeGeneration(spark, source.parentPath, source.parentDeltaTableId)
        else {
          requireParent(spark, source)
          val snapshot = DeltaLog.forTable(spark, new Path(source.parentPath)).update()
          if (snapshot.version < 0L || snapshot.metadata.id != source.parentDeltaTableId)
            StreamingTableErrors.invalid(s"Changed parent generation '${source.parentIdentity}' before retirement")
        }
        new Path(directory(source.parentPath), marker)
      }
      val fs = ref.getFileSystem(spark.sessionState.newHadoopConf())
      if (!fs.exists(ref) || !fs.getFileStatus(ref).isFile || fs.getFileStatus(ref).getLen != 0L)
        StreamingTableErrors.invalid(s"Missing child marker before retirement of '${target.identity}'")
    }
  }

  private def beforeDeletion(spark: SparkSession, target: StreamingTableCascadeTarget): Unit = {
    verifyIncoming(spark, target)
    val path   = receipt(spark, "retire", target.identity)
    val digest = retirementDigest(target)
    if (target.kind != "materialized" || !matches(spark, path, digest)) writeReceipt(spark, path, digest)
  }

  private def liveRecord(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      tableId: String
  ): StreamingDependencyTarget =
    StreamingDependencyCatalog
      .lookup(spark, identity)
      .filter(r =>
        r.dataPath == path && r.deltaTableId == deltaId && r.tableId == tableId &&
          StreamingDependencyCatalog.isCurrent(spark, r)
      )
      .getOrElse(StreamingTableErrors.invalid(s"Missing streaming dependencies for live generation '$identity'"))

  def beforeStreamingDeletion(spark: SparkSession, target: StreamingTableTarget): Unit =
    if (configured(spark)) {
      val record = liveRecord(spark, target.identity, target.dataPath, target.deltaTableId, target.tableId)
      beforeDeletion(spark, fromRecord(record))
    }

  private def materializedTarget(spark: SparkSession, meta: MvMetadata): StreamingTableCascadeTarget = {
    val deltaId = meta.properties(MvMetadata.TargetDeltaTableIdKey)
    val identity = StreamingDependencyCatalog.materializedIdentity(
      meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
    )
    StreamingTableCascadeTarget(
      "materialized",
      meta.name.catalog.toSeq ++ meta.name.database.toSeq ++ Seq(meta.name.table),
      identity,
      StreamingTableMetadata.normalizePath(spark, meta.location),
      deltaId,
      MvCatalog.mvIdentity(meta),
      Seq.empty,
      dependencySources = materializedSources(spark, meta)
    )
  }

  def sealRegistration(spark: SparkSession, binding: String, previous: Option[MvMetadata]): Unit = {
    val before = previous.map(m => retirementDigest(materializedTarget(spark, m))).getOrElse("create")
    writeReceipt(spark, receipt(spark, "mv-registration-v1", binding), before)
  }

  /** Whether a CREATE sealed exactly this registration, whichever predecessor it named. */
  def registrationSealed(spark: SparkSession, binding: String): Boolean = {
    val seal = receipt(spark, "mv-registration-v1", binding)
    seal.getFileSystem(spark.sessionState.newHadoopConf()).exists(seal)
  }

  /** Whether a CREATE that replaced no view sealed exactly this registration. */
  def freshRegistration(spark: SparkSession, binding: String): Boolean =
    matches(spark, receipt(spark, "mv-registration-v1", binding), "create")

  // A same-path re-CREATE requires the old DROP proof. A different path requires the producer to have
  // named that exact predecessor at the swap. Neither is evidence of retirement for a child or reset.
  def staleRegistration(
      spark: SparkSession,
      meta: MvMetadata,
      path: String,
      binding: String
  ): Option[StreamingTableCascadeTarget] = {
    val old   = materializedTarget(spark, meta)
    val seal  = receipt(spark, "mv-registration-v1", binding)
    val prior = retirementDigest(old)
    if (path == old.dataPath) {
      if (matches(spark, receipt(spark, "retire", old.identity), prior) && matches(spark, seal, "create"))
        Some(old)
      else None
    } else if (!matches(spark, seal, prior)) {
      // A bare legacy key may belong to an unrelated database. Let ordinary qualified lookup decide.
      if (meta.name.database.nonEmpty)
        StreamingTableErrors.invalid(s"Unproven replacement of '${old.identity}'")
      None
    } else {
      if (!absent(spark, old.dataPath)) {
        val original = DeltaTableVersion.requireSnapshot(spark, old.dataPath)
        if (original.metadata.id != old.deltaTableId)
          StreamingTableErrors.invalid(s"Original generation of '${old.identity}' changed during replacement")
        verify(spark, old, Nil, Nil)
      }
      Some(old)
    }
  }

  def archiveRegistration(
      spark: SparkSession,
      old: StreamingTableCascadeTarget,
      path: String,
      id: String,
      entry: String,
      predecessor: String,
      wrapper: Option[String]
  ): Unit = {
    verifyMarkers(spark, old.identity, path, id, Set.empty, Set.empty, complete = true)
    def preserve(location: String, record: String, kind: String = "mv-orphan-v1"): Unit = {
      val index = receipt(spark, kind, location)
      if (!matches(spark, index, record))
        StreamingTableMetadata.writeNewAtomically(
          index.getFileSystem(spark.sessionState.newHadoopConf()),
          index,
          record.getBytes(StandardCharsets.UTF_8)
        )
    }
    if (old.dataPath != path) preserve(old.dataPath, predecessor)
    wrapper.foreach(digest => preserve(path, digest, "mv-orphan-wrapper-v1"))
    preserve(path, entry)
  }

  def archivedPath(spark: SparkSession, path: String): Boolean = {
    val index = receipt(spark, "mv-orphan-v1", path)
    index.getFileSystem(spark.sessionState.newHadoopConf()).exists(index)
  }

  def archivedRegistration(
      spark: SparkSession,
      path: String,
      id: String,
      entry: String,
      wrapper: Option[String]
  ): Boolean = {
    val archived = matches(spark, receipt(spark, "mv-orphan-v1", path), entry) &&
      wrapper.forall(digest => matches(spark, receipt(spark, "mv-orphan-wrapper-v1", path), digest))
    if (archived) verifyMarkers(spark, path, path, id, Set.empty, Set.empty, complete = true)
    archived
  }

  def dropLookup(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    MvCatalog.lookupForRelation(spark, name).orElse {
      if (name.database.isDefined) None
      else {
        val retiredRow =
          if (!configured(spark)) None
          else
            MvCatalog.lookupStored(spark, name).filter { meta =>
              MvCatalog.legacyMatches(spark, MvCatalog.qualifiedName(spark, name), meta).isEmpty &&
              meta.properties.contains(MvMetadata.TargetDeltaTableIdKey) &&
              retired(spark, materializedTarget(spark, meta))
            }
        // A bare row whose relations DDL outside OpenIVM dropped (#377).
        retiredRow.orElse(org.openivm.spark.commands.MaterializedViewLifecycle.detachedBareRow(spark, name))
      }
    }

  private[streaming] def prepareMaterializedDeletion(spark: SparkSession, target: StreamingTableCascadeTarget): Unit =
    if (configured(spark)) {
      val marker = child(target.identity, target.tableId, target.deltaTableId)
      target.dependencySources.foreach(edgeMarker(spark, target.identity, _, marker, remove = false))
      beforeMaterializedDeletion(spark, target)
    }

  private def beforeMaterializedDeletion(spark: SparkSession, target: StreamingTableCascadeTarget): Unit =
    if (absent(spark, target.dataPath)) {
      retireOrphaned(spark, target)
      requireRetired(spark, target)
    } else beforeDeletion(spark, target)

  def beforeMaterializedDeletion(spark: SparkSession, meta: MvMetadata): Unit =
    if (configured(spark)) beforeMaterializedDeletion(spark, materializedTarget(spark, meta))

  def retire(
      spark: SparkSession,
      identity: String,
      deltaId: String,
      onCatalogRemoved: () => Unit = () => ()
  ): Unit =
    StreamingDependencyCatalog
      .lookup(spark, identity)
      .filter(_.deltaTableId == deltaId)
      .foreach(target => retire(spark, target, onCatalogRemoved)(()))

  def retire(spark: SparkSession, target: StreamingDependencyTarget, onCatalogRemoved: () => Unit)(
      afterMarkers: => Unit
  ): Unit = {
    if (StreamingDependencyCatalog.lookup(spark, target.identity).exists(_ != target))
      StreamingTableErrors.invalid(s"Streaming dependency generation changed for '${target.identity}'")
    retireEdges(spark, target.identity, target.sources, child(target.identity, target.tableId, target.deltaTableId))
    afterMarkers
    OpenIvmStateBarrier.withMutation(spark) {
      StreamingDependencyCatalog.removeLocal(spark, target.identity, Some(target)).foreach(_ => onCatalogRemoved())
    }
  }

  def retireMaterializedEdges(spark: SparkSession, meta: MvMetadata): Unit =
    if (configured(spark)) {
      val deltaId = meta.properties.getOrElse(
        MvMetadata.TargetDeltaTableIdKey,
        StreamingTableErrors.invalid(s"Materialized view '${meta.name}' is missing its Delta identity")
      )
      val identity = StreamingDependencyCatalog.materializedIdentity(
        meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
      )
      val tableId = MvCatalog.mvIdentity(meta)
      retireEdges(spark, identity, materializedSources(spark, meta), child(identity, tableId, deltaId))
    }

  private def retireMaterialized(spark: SparkSession, target: StreamingTableCascadeTarget): Unit = {
    if (configured(spark) && target.dependencySources.isEmpty)
      StreamingTableErrors.invalid(
        s"Cannot safely retire legacy materialized dependency '${target.identity}': reset journal has no parent bindings"
      )
    val name = target.name match {
      case Seq(table)                    => TableIdentifier(table)
      case Seq(database, table)          => TableIdentifier(table, Some(database))
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case _ => StreamingTableErrors.invalid(s"Unsupported materialized target '${target.name.mkString(".")}'")
    }
    val stored = MvCatalog.lookupStored(spark, name)
    stored.foreach { meta =>
      val currentPath = StreamingTableMetadata.normalizePath(spark, meta.location)
      val currentDeltaId = meta.properties.getOrElse(
        MvMetadata.TargetDeltaTableIdKey,
        StreamingTableErrors.invalid(s"Materialized view '${meta.name}' is missing its Delta identity")
      )
      if (
        StreamingDependencyCatalog.materializedIdentity(
          meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
        ) != target.identity ||
        MvCatalog.mvIdentity(meta) != target.tableId || currentPath != target.dataPath ||
        currentDeltaId != target.deltaTableId
      )
        StreamingTableErrors.invalid(
          s"Materialized view '${meta.name}' changed generation before reset recovery; refusing retirement"
        )
    }
    retireEdges(
      spark,
      target.identity,
      target.dependencySources,
      child(target.identity, target.tableId, target.deltaTableId)
    )
    stored.foreach(_ => MvCatalog.removeStored(spark, name))
  }

  // The last published archive can still contain rows retired before the replacement failed.
  def retireCompleted(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    intent.descendants.foreach { target =>
      if (completed.contains(target.identity)) {
        if (configured(spark)) requireRetired(spark, target)
        target.kind match {
          case "streaming"    => retire(spark, target.identity, target.deltaTableId)
          case "materialized" => retireMaterialized(spark, target)
        }
      }
    }
    if (intent.upstreamDropped) retire(spark, intent.targetIdentity, intent.oldDeltaTableId)
  }

  def verify(
      spark: SparkSession,
      parent: StreamingTableCascadeTarget,
      streamingChildren: Seq[StreamingDependencyTarget],
      materializedChildren: Seq[StreamingTableCascadeTarget],
      archivedChildren: Set[String] = Set.empty
  ): Unit = {
    val children = streamingChildren.map(fromRecord) ++ materializedChildren
    if (configured(spark) && absent(spark, parent.dataPath)) {
      // The live readers of a view whose storage was removed outside OpenIVM are dropped next, as in any cascade.
      if (orphaned(spark, parent)) return
      requireRetired(spark, parent)
      children.foreach(requireRetired(spark, _))
      return
    }
    def marker(c: StreamingTableCascadeTarget): String = child(c.identity, c.tableId, c.deltaTableId)
    // A DROP archive proves an already-processed child; a receipt proves an interrupted retirement.
    verifyMarkers(
      spark,
      parent.identity,
      parent.dataPath,
      parent.deltaTableId,
      children.map(marker).toSet,
      children.filterNot(c => archivedChildren.contains(c.identity) || retired(spark, c)).map(marker).toSet,
      complete = true
    )
    if (configured(spark)) {
      if (parent.kind == "streaming")
        liveRecord(spark, parent.identity, parent.dataPath, parent.deltaTableId, parent.tableId)
      verifyIncoming(spark, parent)
    }
  }

  // Completed descendants may already have lost their markers; every remaining edge must still be present.
  def verifyReset(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    val remaining = intent.descendants.filterNot(t => completed.contains(t.identity))
    if (configured(spark) && remaining.exists(t => t.kind == "materialized" && t.dependencySources.isEmpty))
      StreamingTableErrors.invalid(
        "Cannot safely replay a legacy reset journal with materialized descendants but no parent bindings"
      )
    val allEdges = intent.descendants.flatMap(target => target.dependencySources.map(target -> _))
    val live     = remaining.filterNot(target => retired(spark, target))
    if (configured(spark)) {
      val root = liveRecord(spark, intent.targetIdentity, intent.targetPath, intent.oldDeltaTableId, intent.oldTableId)
      verifyIncoming(spark, fromRecord(root))
      live.filter(_.kind == "streaming").foreach { target =>
        val current = liveRecord(spark, target.identity, target.dataPath, target.deltaTableId, target.tableId)
        if (
          current.sources != target.dependencySources ||
          !StreamingTableMetadata.catalogTableExists(spark, target.name)
        )
          StreamingTableErrors.invalid(s"Unverified live streaming descendant '${target.identity}'")
      }
    }
    val liveEdges     = live.flatMap(target => target.dependencySources.map(target -> _))
    val liveParentIds = liveEdges.iterator.map(_._2.parentIdentity).toSet
    val parents = allEdges.map(_._2).groupBy(_.parentIdentity).map { case (identity, edges) =>
      val distinct = edges.map(s => (s.parentPath, s.parentDeltaTableId, s.parentTableId)).distinct
      if (distinct.size != 1)
        StreamingTableErrors.invalid(s"Reset journal has inconsistent parent bindings for '$identity'")
      identity -> edges.head
    }
    val rootSources = allEdges.map(_._2).filter(_.parentIdentity == intent.targetIdentity)
    if (rootSources.nonEmpty) {
      if (configured(spark) && intent.oldTableId.isEmpty)
        StreamingTableErrors.invalid("Reset journal does not bind the original streaming table identity")
      if (
        rootSources.exists(s =>
          s.parentPath != intent.targetPath || s.parentDeltaTableId != intent.oldDeltaTableId ||
            (intent.oldTableId.nonEmpty && s.parentTableId != intent.oldTableId)
        )
      )
        StreamingTableErrors.invalid("Reset journal materialized edge does not match the original streaming generation")
    }
    val knownTargets = intent.descendants.map(target => target.identity -> target).toMap
    parents.foreach { case (identity, source) =>
      val expected = if (identity == intent.targetIdentity) {
        Some((intent.targetPath, intent.oldDeltaTableId, intent.oldTableId))
      } else {
        knownTargets.get(identity).map(target => (target.dataPath, target.deltaTableId, target.tableId))
      }
      expected.foreach { case (path, deltaId, tableId) =>
        val matchesGeneration = source.parentDeltaTableId == deltaId || knownTargets.get(identity).exists { target =>
          // A completed local MV no longer has a row from which to recover its original managed Delta ID.
          target.kind == "materialized" && !configured(spark) &&
          !allEdges.exists { case (child, edge) =>
            edge.parentIdentity == identity && child.kind != "materialized"
          } &&
          ((completed.contains(identity) && !liveParentIds.contains(identity)) ||
            StreamingTableManager.matchesReplacedParent(spark, target, source.parentDeltaTableId))
        }
        if (
          source.parentPath != path || !matchesGeneration ||
          (tableId.nonEmpty && source.parentTableId != tableId)
        )
          StreamingTableErrors.invalid(s"Reset journal has a stale parent generation for '$identity'")
      }
    }
    // Surviving co-parents are not reset targets. Only a live synchronized edge still needs their proof.
    val requiredParents = if (configured(spark)) liveParentIds else liveParentIds.intersect(knownTargets.keySet)
    val parentIds       = requiredParents ++ live.map(_.identity) + intent.targetIdentity
    parentIds.foreach { identity =>
      val (path, deltaId) = if (identity == intent.targetIdentity) {
        (intent.targetPath, intent.oldDeltaTableId)
      } else if (knownTargets.contains(identity)) {
        val target = knownTargets(identity)
        (target.dataPath, target.deltaTableId)
      } else {
        val source = parents(identity)
        (source.parentPath, source.parentDeltaTableId)
      }
      val pathRef = new Path(path)
      val pathFs  = pathRef.getFileSystem(spark.sessionState.newHadoopConf())
      val exists  = pathFs.exists(pathRef)
      val expected = allEdges.collect {
        case (target, source) if source.parentIdentity == identity =>
          child(target.identity, target.tableId, target.deltaTableId)
      }.toSet
      val required = liveEdges.collect {
        case (target, source) if source.parentIdentity == identity =>
          child(target.identity, target.tableId, target.deltaTableId)
      }.toSet
      // A view whose own storage delete stopped partway retired its children first; that delete can take its witness.
      val deleting =
        required.isEmpty && knownTargets.get(identity).exists(StreamingTableManager.deletingMaterialized(spark, _))
      if (exists && !deleting)
        verifyMarkers(
          spark,
          identity,
          path,
          deltaId,
          expected,
          required,
          complete = identity == intent.targetIdentity || knownTargets.contains(identity)
        )
      else if (required.nonEmpty)
        StreamingTableErrors.invalid(s"Cannot prove reset descendants of '$identity': parent generation is missing")
    }
    if (configured(spark)) live.foreach(verifyIncoming(spark, _))
  }

  private def verifyMarkers(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      expected: Set[String],
      required: Set[String],
      complete: Boolean
  ): Unit = {
    val dir      = directory(path)
    val fs       = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val migrated = upgraded(deltaId)
    val markers =
      if (fs.exists(dir))
        fs.listStatus(dir)
          .iterator
          .filterNot(_.getPath.getName.startsWith("."))
          .map { status =>
            val name  = status.getPath.getName
            val valid = if (name == migrated) validUpgrade(spark, identity, path, deltaId) else status.getLen == 0L
            if (!status.isFile || !valid)
              StreamingTableErrors.invalid(s"Invalid streaming dependency witness for '$identity'")
            name
          }
          .toSet
      else Set.empty[String]
    if (markers.isEmpty && !configured(spark)) return
    val generation = if (markers.contains(migrated)) migrated else owner(deltaId)
    if (!markers.contains(generation)) missingGenerationWitness(identity, adoptable = false)
    val recorded = markers - generation
    if (!required.subsetOf(recorded) || (complete && !recorded.subsetOf(expected)))
      StreamingTableErrors.invalid(
        s"Incomplete streaming dependencies for '$identity': ${recorded.size} durable children, " +
          s"${expected.size} planned; generations do not match. " +
          "Restore the complete state or resubmit the missing declarations"
      )
  }
}
