package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  StreamingDependencyCatalog,
  StreamingDependencySource,
  StreamingDependencyTarget
}
import org.openivm.spark.common.rocksdb.{OpenIvmStateBarrier, OpenIvmStateSync}

/** A valid archive can predate an entire child, including both sides of its RocksDB edge.
  * Keep an independent set of generation markers with the owned parent, outside that archive.
  */
private[spark] object StreamingDependencyWitness {
  import StreamingTableDefinition.sha256

  @volatile private var beforeMarkerRetirementForTesting: () => Unit = () => ()

  def configured(spark: SparkSession): Boolean =
    FeatureGate.stateSyncUri(spark).isDefined || OpenIvmStateSync.guardedSqlEnabled(spark)

  private def directory(path: String): Path  = new Path(path, "_openivm-streaming-children-v1")
  private def owner(deltaId: String): String = s"owner-${sha256(deltaId)}"
  private def child(identity: String, tableId: String, deltaId: String): String =
    "child-" + sha256(s"$identity\n$tableId\n$deltaId")

  private def mark(fs: FileSystem, path: Path): Unit =
    if (!fs.exists(path)) StreamingTableMetadata.writeNewAtomically(fs, path, Array.emptyByteArray)

  private def retireMarker(fs: FileSystem, marker: Path, identity: String): Unit =
    if (fs.exists(marker)) {
      beforeMarkerRetirementForTesting()
      if (!fs.delete(marker, false))
        StreamingTableErrors.invalid(s"Cannot retire streaming dependency for '$identity'")
    }

  private def requireOwner(spark: SparkSession, identity: String, path: String, deltaId: String): Unit = {
    if (!configured(spark)) return
    val dir    = directory(path)
    val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val marker = new Path(dir, owner(deltaId))
    if (!fs.exists(marker) || !fs.getFileStatus(marker).isFile || fs.getFileStatus(marker).getLen != 0L)
      StreamingTableErrors.invalid(
        s"Cannot prove complete streaming dependencies for '$identity': missing generation witness; " +
          "verify legacy dependents before manual cleanup"
      )
  }

  private[streaming] def hasOwnerWitness(spark: SparkSession, path: String, deltaId: String): Boolean = {
    val dir = directory(path)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(new Path(dir, owner(deltaId)))
  }

  // Only a fresh generation can attest an initially empty set. Never infer it from restored rows.
  def initialize(spark: SparkSession, path: String, deltaId: String): Unit =
    if (configured(spark)) {
      val marker = new Path(directory(path), owner(deltaId))
      mark(marker.getFileSystem(spark.sessionState.newHadoopConf()), marker)
    }

  private[spark] def setBeforeMarkerRetirementHookForTesting(hook: () => Unit): Unit =
    beforeMarkerRetirementForTesting = Option(hook).getOrElse(() => ())

  private[streaming] def verifyFirstCreation(
      spark: SparkSession,
      target: StreamingTableTarget,
      bound: Boolean
  ): Unit = {
    val dir     = directory(target.dataPath)
    val fs      = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val entries = if (fs.exists(dir)) fs.listStatus(dir).toSeq else Seq.empty
    val expected = entries match {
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

  def requireMaterializedOwner(spark: SparkSession, meta: MvMetadata): Unit = {
    sourceForMaterialized(spark, meta)
    ()
  }

  private def sourceForMaterialized(spark: SparkSession, meta: MvMetadata): StreamingDependencySource = {
    val deltaId = meta.properties.getOrElse(
      MvMetadata.TargetDeltaTableIdKey,
      StreamingTableErrors.invalid(s"Materialized view '${meta.name}' is missing its Delta identity")
    )
    val path     = StreamingTableMetadata.normalizePath(spark, meta.location)
    val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
    if (snapshot.version < 0L || snapshot.metadata.id != deltaId)
      StreamingTableErrors.invalid(s"Materialized view '${meta.name}' changed generation during dependency resolution")
    val identity = StreamingDependencyCatalog.materializedIdentity(
      meta.name.database.fold(meta.name.table)(database => s"$database.${meta.name.table}")
    )
    val tableId = MvCatalog.mvIdentity(meta)
    requireOwner(spark, identity, path, deltaId)
    StreamingDependencySource(identity, path, deltaId, tableId, formatVersion = 1)
  }

  private def sourceForName(spark: SparkSession, source: String): Option[StreamingDependencySource] = {
    val name = tableIdentifier(spark, source)
    val materialized = MvCatalog.lookupForRelation(spark, name).orElse {
      if (name.database.isDefined || name.catalog.isDefined)
        MvCatalog.lookupForRelation(spark, TableIdentifier(name.table))
      else None
    }
    materialized match {
      case Some(meta) => Some(sourceForMaterialized(spark, meta))
      case None =>
        val exactRef = StreamingTableMetadata.quoteMultipart(
          spark.sessionState.sqlParser.parseMultipartIdentifier(source)
        )
        val shortRef = StreamingTableMetadata.quoteMultipart(Seq(name.table))
        val log = DeltaTableVersion
          .registeredDeltaLogOption(spark, exactRef)
          .orElse {
            if (exactRef != shortRef) DeltaTableVersion.registeredDeltaLogOption(spark, shortRef) else None
          }
        log.flatMap { value =>
          val snapshot = value.update()
          val path     = StreamingTableMetadata.normalizePath(spark, value.dataPath.toString)
          if (
            snapshot.metadata.configuration
              .get(StreamingTableMetadata.OwnerMarkerKey)
              .contains(StreamingTableMetadata.OwnerMarkerValue)
          ) {
            val identity = snapshot.metadata.configuration.getOrElse(
              StreamingTableMetadata.TargetIdentityMarkerKey,
              StreamingTableErrors.invalid(s"Owned streaming source '$path' is missing its target identity")
            )
            Some(sourceForStreaming(spark, path, snapshot.metadata.id))
          } else if (hasOwnerWitness(spark, path, snapshot.metadata.id))
            StreamingTableErrors.invalid(
              s"Managed materialized source '$source' is missing its restored OpenIVM catalog row"
            )
          else None
        }
    }
  }

  def materializedSources(spark: SparkSession, meta: MvMetadata): Seq[StreamingDependencySource] =
    meta.sourceTables
      .flatMap(sourceForName(spark, _))
      .groupBy(_.parentIdentity)
      .map(_._2.head)
      .toSeq
      .sortBy(_.parentIdentity)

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
      requireOwner(spark, identity, path, deltaId)
      materializedSources(spark, meta).foreach { source =>
        requireOwner(spark, source.parentIdentity, source.parentPath, source.parentDeltaTableId)
        val dir = directory(source.parentPath)
        val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
        mark(fs, new Path(dir, child(identity, tableId, deltaId)))
      }
    }

  private def retireEdgeMarker(
      spark: SparkSession,
      parentIdentity: String,
      parentPath: String,
      parentDeltaId: String,
      childMarker: String
  ): Unit = {
    if (!configured(spark)) return
    val path        = new Path(parentPath)
    val pathFs      = path.getFileSystem(spark.sessionState.newHadoopConf())
    val dir         = directory(parentPath)
    val fs          = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val ownerMarker = new Path(dir, owner(parentDeltaId))
    if (pathFs.exists(path)) {
      val snapshot = DeltaLog.forTable(spark, path).update()
      if (snapshot.version < 0L)
        StreamingTableErrors.invalid(s"Cannot prove parent generation '$parentIdentity' during dependency retirement")
      if (snapshot.metadata.id == parentDeltaId) {
        if (!fs.exists(ownerMarker))
          StreamingTableErrors.invalid(s"Cannot prove parent generation '$parentIdentity' during dependency retirement")
        if (!fs.getFileStatus(ownerMarker).isFile || fs.getFileStatus(ownerMarker).getLen != 0L)
          StreamingTableErrors.invalid(s"Invalid generation witness for '$parentIdentity'")
        retireMarker(fs, new Path(dir, childMarker), parentIdentity)
      }
    }
  }

  private def withMarkers(spark: SparkSession, target: StreamingDependencyTarget)(
      action: (FileSystem, Path) => Unit
  ): Unit =
    target.sources.foreach { source =>
      val dir         = directory(source.parentPath)
      val fs          = dir.getFileSystem(spark.sessionState.newHadoopConf())
      val ownerMarker = new Path(dir, owner(source.parentDeltaTableId))
      if (!fs.exists(ownerMarker))
        StreamingTableErrors.invalid(
          s"Cannot prove complete streaming dependencies for '${source.parentIdentity}': missing generation witness"
        )
      action(fs, new Path(dir, child(target.identity, target.tableId, target.deltaTableId)))
    }

  def record(spark: SparkSession, target: StreamingDependencyTarget): Unit =
    if (configured(spark)) withMarkers(spark, target)(mark)

  def retire(
      spark: SparkSession,
      identity: String,
      deltaId: String,
      onCatalogRemoved: () => Unit = () => ()
  ): Unit =
    StreamingDependencyCatalog
      .lookup(spark, identity)
      .filter(_.deltaTableId == deltaId)
      .foreach { target =>
        target.sources.foreach { source =>
          retireEdgeMarker(
            spark,
            source.parentIdentity,
            source.parentPath,
            source.parentDeltaTableId,
            child(target.identity, target.tableId, target.deltaTableId)
          )
        }
        OpenIvmStateBarrier.withMutation(spark) {
          StreamingDependencyCatalog.removeLocal(spark, identity, Some(deltaId)).foreach(_ => onCatalogRemoved())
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
      materializedSources(spark, meta).foreach { source =>
        retireEdgeMarker(
          spark,
          source.parentIdentity,
          source.parentPath,
          source.parentDeltaTableId,
          child(identity, tableId, deltaId)
        )
      }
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
    target.dependencySources.foreach { source =>
      retireEdgeMarker(
        spark,
        source.parentIdentity,
        source.parentPath,
        source.parentDeltaTableId,
        child(target.identity, target.tableId, target.deltaTableId)
      )
    }
    stored.foreach(_ => MvCatalog.removeStored(spark, name))
  }

  // The last published archive can still contain rows retired before the replacement failed.
  def retireCompleted(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    intent.descendants.foreach { target =>
      if (completed.contains(target.identity))
        target.kind match {
          case "streaming"    => retire(spark, target.identity, target.deltaTableId)
          case "materialized" => retireMaterialized(spark, target)
        }
    }
    if (intent.upstreamDropped) retire(spark, intent.targetIdentity, intent.oldDeltaTableId)
  }

  def verify(
      spark: SparkSession,
      parent: StreamingTableCascadeTarget,
      streamingChildren: Seq[StreamingDependencyTarget],
      materializedChildren: Seq[StreamingTableCascadeTarget]
  ): Unit = {
    val children = streamingChildren.map(c => child(c.identity, c.tableId, c.deltaTableId)) ++
      materializedChildren.map(c => child(c.identity, c.tableId, c.deltaTableId))
    verifyMarkers(
      spark,
      parent.identity,
      parent.dataPath,
      parent.deltaTableId,
      children.toSet,
      children.toSet,
      resuming = false
    )
  }

  // Completed descendants may already have lost their markers; every remaining edge must still be present.
  def verifyReset(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    val remaining = intent.descendants.filterNot(t => completed.contains(t.identity))
    if (configured(spark) && remaining.exists(t => t.kind == "materialized" && t.dependencySources.isEmpty))
      StreamingTableErrors.invalid(
        "Cannot safely replay a legacy reset journal with materialized descendants but no parent bindings"
      )
    val allEdges  = intent.descendants.flatMap(target => target.dependencySources.map(target -> _))
    val liveEdges = remaining.flatMap(target => target.dependencySources.map(target -> _))
    val parents = (allEdges.map(_._2) ++ liveEdges.map(_._2)).groupBy(_.parentIdentity).map { case (identity, edges) =>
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
        if (
          source.parentPath != path || source.parentDeltaTableId != deltaId ||
          (tableId.nonEmpty && source.parentTableId != tableId)
        )
          StreamingTableErrors.invalid(s"Reset journal has a stale parent generation for '$identity'")
      }
    }
    val parentIds = parents.keySet + intent.targetIdentity
    parentIds.foreach { identity =>
      val (path, deltaId) = if (identity == intent.targetIdentity) {
        (intent.targetPath, intent.oldDeltaTableId)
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
      if (exists)
        verifyMarkers(spark, identity, path, deltaId, expected, required, resuming = true)
      else if (required.nonEmpty)
        StreamingTableErrors.invalid(s"Cannot prove reset descendants of '$identity': parent generation is missing")
    }
  }

  private def verifyMarkers(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      expected: Set[String],
      required: Set[String],
      resuming: Boolean
  ): Unit = {
    val dir = directory(path)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val markers =
      if (fs.exists(dir))
        fs.listStatus(dir)
          .iterator
          .filterNot(_.getPath.getName.startsWith("."))
          .map { status =>
            if (!status.isFile || status.getLen != 0L)
              StreamingTableErrors.invalid(s"Invalid streaming dependency witness for '$identity'")
            status.getPath.getName
          }
          .toSet
      else Set.empty[String]
    if (markers.isEmpty && !configured(spark)) return
    val generation = owner(deltaId)
    if (!markers.contains(generation))
      StreamingTableErrors.invalid(
        s"Cannot prove complete streaming dependencies for '$identity': missing generation witness; " +
          "verify legacy dependents before manual cleanup"
      )
    val recorded = markers - generation
    if (!required.subsetOf(recorded) || !recorded.subsetOf(expected) || (!resuming && recorded != expected))
      StreamingTableErrors.invalid(
        s"Incomplete streaming dependencies for '$identity': ${recorded.size} durable children, " +
          s"${expected.size} planned; generations do not match. " +
          "Restore the complete state or resubmit the missing declarations"
      )
  }
}
