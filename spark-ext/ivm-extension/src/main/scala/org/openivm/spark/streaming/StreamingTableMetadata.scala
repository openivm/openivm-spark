package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{QueryPlanningTracker, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Metadata, Protocol}
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.apache.spark.sql.delta.skipping.clustering.{ClusteredTableUtils, ClusteringColumnInfo}
import org.apache.spark.sql.delta.skipping.clustering.temp.ClusterBySpec
import org.apache.spark.sql.delta.stats.SkippingEligibleDataType
import org.apache.spark.sql.connector.expressions.Expressions
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  StreamingDependencyCatalog,
  StreamingDependencySource
}

import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final case class StreamingTableTarget(
    name: Seq[String],
    identity: String,
    sqlIdentifier: String,
    dataPath: String,
    deltaTableId: String,
    tableId: String
) {

  def checkpointLocation: String =
    new Path(new Path(dataPath), StreamingTableMetadata.CheckpointDirectory).toString

  private def queryNameSuffix: String =
    StreamingTableDefinition.sha256(identity).take(16)

  def queryName(displayName: Option[String] = None): String = {
    val requested = displayName.getOrElse(name.lastOption.getOrElse("streaming_table"))
    val safe = requested
      .map { character =>
        if (
          (character >= 'a' && character <= 'z') ||
          (character >= 'A' && character <= 'Z') ||
          (character >= '0' && character <= '9') ||
          character == '.' ||
          character == '_' ||
          character == '-'
        ) character
        else '_'
      }
      .mkString
      .replaceAll("_+", "_")
      .stripPrefix("_")
      .stripSuffix("_")
      .take(160)
    val friendly = if (safe.nonEmpty) safe else "streaming_table"
    s"openivm_streaming_${friendly}_$queryNameSuffix"
  }

  def matchesQueryName(candidate: String): Boolean =
    StreamingTableTarget.matchesQueryName(identity, dataPath, candidate)
}

object StreamingTableTarget {

  private[streaming] def matchesQueryName(identity: String, path: String, candidate: String): Boolean = {
    val legacy = s"openivm_streaming_${StreamingTableDefinition.sha256(s"$identity\n$path").take(32)}"
    val suffix = StreamingTableDefinition.sha256(identity).take(16)
    candidate == legacy || (candidate.startsWith("openivm_streaming_") && candidate.endsWith(s"_$suffix"))
  }
}

final case class StreamingTableManifest(
    formatVersion: Int,
    target: StreamingTableTarget,
    definitionHash: String,
    semanticJson: String,
    diagnosticJson: String,
    operationalJson: String,
    operationalHash: String,
    sourcePaths: Seq[String],
    lookupVersions: Map[String, Long] = Map.empty,
    inputScopeDigest: Option[String] = None,
    readSignature: Option[String] = None,
    inputReadScopeDigest: Option[String] = None,
    inputScopePortableDigest: Option[String] = None,
    inputReadScopePortableDigest: Option[String] = None
)

final case class StreamingTableResetIntent(
    targetIdentity: String,
    targetPath: String,
    oldDeltaTableId: String,
    replacementDefinitionHash: String,
    sourcePaths: Seq[String],
    operationId: String = "",
    rebuildDecision: Option[StreamingRebuildDecision] = None,
    descendants: Seq[StreamingTableCascadeTarget] = Seq.empty,
    completedDescendantIdentities: Seq[String] = Seq.empty,
    upstreamDropped: Boolean = false,
    oldTableId: String = "",
    replacementPath: Option[String] = None,
    replacementTableId: Option[String] = None
) {
  def destination: String = replacementPath.getOrElse(targetPath)

  def original(target: StreamingTableTarget): Boolean =
    !upstreamDropped && target.identity == targetIdentity && target.dataPath == targetPath &&
      target.deltaTableId == oldDeltaTableId && target.tableId.nonEmpty &&
      (oldTableId.isEmpty || oldTableId == target.tableId)

  // A reset predating ID reservations must choose the same ID on every retry, even
  // across a torn journal write. Do not change the immutable binding of either copy.
  private[streaming] lazy val reservedReplacementId: String = replacementTableId.getOrElse {
    UUID.nameUUIDFromBytes(StreamingTableMetadata.resetBinding(this).getBytes(StandardCharsets.UTF_8)).toString
  }

  // Both v1 journals and base-layer journals that record only the old table ID reserve nothing.
  private[streaming] def legacySamePath: Boolean =
    replacementTableId.isEmpty && replacementPath.isEmpty && operationId.trim.nonEmpty &&
      oldDeltaTableId.trim.nonEmpty && replacementDefinitionHash.matches("[0-9a-f]{64}") &&
      rebuildDecision.exists(_.requestedFingerprint == replacementDefinitionHash)

  // The old catalog-absent retry could create a random-ID replacement without advancing the journal.
  // This only identifies a candidate; both legacy recovery paths must prove the archived predecessor.
  private[streaming] def newGeneration(target: StreamingTableTarget): Boolean =
    target.identity == targetIdentity && target.dataPath == destination &&
      target.deltaTableId.trim.nonEmpty && target.deltaTableId != oldDeltaTableId && target.tableId.trim.nonEmpty &&
      target.tableId != oldTableId &&
      (upstreamDropped || (legacySamePath && completedDescendantIdentities == descendants.map(_.identity) &&
        target.tableId != reservedReplacementId))

  def replacement(target: StreamingTableTarget): Boolean =
    newGeneration(target) && target.tableId == reservedReplacementId

  // A pre-upgrade retry created its replacement under a random ID and staged it like a first CREATE.
  private[streaming] def baseCreated(target: StreamingTableTarget): Boolean =
    replacementTableId.isEmpty && newGeneration(target) && target.tableId != reservedReplacementId

}

final case class StreamingArchiveContext(
    action: String,
    operationId: String,
    rootTarget: String,
    causedBy: Option[String] = None,
    rebuildDecision: Option[StreamingRebuildDecision] = None
)

final case class StreamingTableCascadeTarget(
    kind: String = "streaming",
    name: Seq[String],
    identity: String,
    dataPath: String,
    deltaTableId: String,
    tableId: String,
    sourcePaths: Seq[String],
    causedBy: Option[String] = None,
    dependencySources: Seq[StreamingDependencySource] = Seq.empty
)

/** Catalog and Hadoop-filesystem ownership contract for one streaming table. */
object StreamingTableMetadata {

  val CheckpointDirectory: String = "_openivm-checkpoint"
  val ArchiveDirectory: String    = "_openivm-archive"
  val ArchiveEventFile: String    = "_openivm-archive-event.json"
  val OpenIvmDirectory: String    = "_openivm"
  val DefinitionFile: String      = "definition-v1.json"
  val ResetIndexDirectory: String = "_openivm-streaming-reset-index"

  val OwnerMarkerKey: String          = "openivm.streaming.owner"
  val OwnerMarkerValue: String        = "v1"
  val TableIdMarkerKey: String        = "openivm.streaming.table-id"
  val TargetIdentityMarkerKey: String = "openivm.streaming.target-identity"
  val TargetPathMarkerKey: String     = "openivm.streaming.target-path"
  val DeltaIdMarkerKey: String        = "openivm.streaming.delta-id"

  private val ReservedProperties = Set(
    OwnerMarkerKey,
    TableIdMarkerKey,
    TargetIdentityMarkerKey,
    TargetPathMarkerKey,
    DeltaIdMarkerKey,
    StreamingRawDelta.Mode,
    StreamingRawDelta.Skip
  )
  private val Mapper                       = new ObjectMapper()
  private[streaming] val MaxJsonBytes: Int = 16 * 1024 * 1024
  private[streaming] val ManifestReadRetryTimeoutMsKey =
    "spark.openivm.streaming.manifestReadRetryTimeoutMs"
  private[streaming] val ManifestReadRetryIntervalMsKey =
    "spark.openivm.streaming.manifestReadRetryIntervalMs"
  private val DefaultManifestReadRetryTimeoutMs  = 15000L
  private val DefaultManifestReadRetryIntervalMs = 250L
  private[streaming] val TargetReadRetryTimeoutMsKey =
    "spark.openivm.streaming.targetReadRetryTimeoutMs"
  private[streaming] val TargetReadRetryIntervalMsKey =
    "spark.openivm.streaming.targetReadRetryIntervalMs"
  private val DefaultTargetReadRetryTimeoutMs  = 15000L
  private val DefaultTargetReadRetryIntervalMs = 250L

  @volatile private var afterTargetCreatedHookForTesting: Seq[String] => Unit = (_: Seq[String]) => ()
  @volatile private var afterTargetBoundHookForTesting: Seq[String] => Unit   = (_: Seq[String]) => ()
  @volatile private var beforeReplaceForTesting: Path => Unit                 = (_: Path) => ()

  private[spark] def setBeforeReplaceHookForTesting(hook: Path => Unit): Unit =
    beforeReplaceForTesting = hook

  private[streaming] def setAfterTargetCreatedHookForTesting(hook: Seq[String] => Unit): Unit =
    afterTargetCreatedHookForTesting = hook

  private[spark] def setAfterTargetBoundHookForTesting(hook: Seq[String] => Unit): Unit =
    afterTargetBoundHookForTesting = hook

  def canonicalIdentity(spark: SparkSession, name: Seq[String]): String = {
    if (name.isEmpty || name.exists(part => Option(part).forall(_.trim.isEmpty)))
      StreamingTableErrors.invalid("Streaming-table names must contain at least one non-empty identifier")
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    qualifiedNameParts(spark, name)
      .map(_.trim)
      .map(part => if (caseSensitive) part else part.toLowerCase(Locale.ROOT))
      .map(part => s"${part.length}:$part")
      .mkString("/")
  }

  /** The name a command addresses the streaming table `name` by: `name` itself, or the name its target's ownership
    * marker was written with when both resolve to the same catalog entry. A managed lakehouse (Fabric) reports every
    * entry under an internal database, so a statement may spell the table's database that way, or qualify a bare
    * name with that current database, while CREATE recorded the name it was given.
    */
  def publishedName(spark: SparkSession, name: Seq[String]): Seq[String] =
    try {
      val typed = qualifiedNameParts(spark, name)
      val sql   = quoteMultipart(typed)
      DeltaTableVersion
        .analyzedDeltaLogOption(spark, sql)
        .flatMap(_.update().metadata.configuration.get(TargetIdentityMarkerKey))
        .filter(_ != canonicalIdentity(spark, typed))
        .flatMap(identityParts)
        .filter { marked =>
          val entry = MvCatalog.catalogEntry(spark, sql)
          entry.nonEmpty && MvCatalog.catalogEntry(spark, quoteMultipart(marked)) == entry
        }
        .getOrElse(name)
    } catch { case NonFatal(_) => name }

  /** The name parts of a [[canonicalIdentity]]: each part is its length, a colon and the part, separated by `/`. */
  private def identityParts(identity: String): Option[Seq[String]] = {
    @scala.annotation.tailrec
    def parts(at: Int, found: Vector[String]): Option[Seq[String]] = {
      val colon = identity.indexOf(':', at)
      val size  = Some(identity.substring(at, math.max(at, colon))).filter(n => n.nonEmpty && n.forall(_.isDigit))
      size.map(_.toInt).filter(n => colon > at && colon + 1 + n <= identity.length) match {
        case None => None
        case Some(n) =>
          val end  = colon + 1 + n
          val next = found :+ identity.substring(colon + 1, end)
          if (end == identity.length) Some(next)
          else if (identity.charAt(end) == '/') parts(end + 1, next)
          else None
      }
    }
    if (identity.isEmpty) None else parts(0, Vector.empty)
  }

  def qualifiedNameParts(spark: SparkSession, name: Seq[String]): Seq[String] = {
    if (name.isEmpty || name.exists(part => Option(part).forall(_.trim.isEmpty)))
      StreamingTableErrors.invalid("Streaming-table names must contain at least one non-empty identifier")
    name.map(_.trim) match {
      // Resolve against the caller's live catalog without starting a Spark
      // job for each name during CREATE and each streaming status poll.
      case Seq(table)            => Seq(spark.catalog.currentCatalog(), spark.catalog.currentDatabase, table)
      case Seq(namespace, table) => Seq(spark.catalog.currentCatalog(), namespace, table)
      case parts                 => parts
    }
  }

  def quoteMultipart(name: Seq[String]): String =
    name.map(part => s"`${part.replace("`", "``")}`").mkString(".")

  def normalizePath(spark: SparkSession, path: Path): String = normalizePath(spark.sessionState.newHadoopConf(), path)

  /** [[normalizePath]] with a configuration the caller made, for many paths: making one copies every setting. */
  def normalizePath(conf: Configuration, path: Path): String = {
    val fs        = path.getFileSystem(conf)
    val qualified = fs.makeQualified(path)
    val uri       = qualified.toUri.normalize()
    val scheme    = Option(uri.getScheme).getOrElse("")
    val authority = Option(uri.getAuthority).filter(_.nonEmpty)
    val rawPath   = Option(uri.getPath).getOrElse("")
    val pathPart  = if (rawPath == "/") rawPath else rawPath.stripSuffix("/")
    authority match {
      case Some(value)             => s"$scheme://$value$pathPart"
      case None if scheme.nonEmpty => s"$scheme:$pathPart"
      case None                    => pathPart
    }
  }

  def normalizePath(spark: SparkSession, path: String): String = normalizePath(spark, new Path(path))

  def isWithinWarehouse(spark: SparkSession, path: String): Boolean =
    pathIsWithin(
      normalizePath(spark, spark.conf.get("spark.sql.warehouse.dir")),
      normalizePath(spark, path)
    )

  def validateRequestedLocation(spark: SparkSession, location: String, name: Seq[String]): Unit = {
    val path       = new Path(location)
    val fs         = path.getFileSystem(spark.sessionState.newHadoopConf())
    val normalized = normalizePath(spark, fs.makeQualified(path))
    if (isUnsafeTargetRoot(spark, fs.makeQualified(path)))
      StreamingTableErrors.invalid(
        s"LOCATION '$location' is a filesystem or warehouse root and cannot be a streaming-table target"
      )
    val qualified = qualifiedNameParts(spark, name)
    if (qualified.size >= 2) {
      val namespace         = qualified.dropRight(1).mkString(".")
      val namespaceLocation = spark.catalog.getDatabase(namespace).locationUri
      if (normalized == normalizePath(spark, namespaceLocation))
        StreamingTableErrors.invalid(
          s"LOCATION '$location' is the catalog namespace root '$namespaceLocation' and cannot be deleted safely"
        )
    }
  }

  def plannedTargetPath(
      spark: SparkSession,
      name: Seq[String],
      location: Option[String]
  ): Option[String] =
    location.map(value => normalizePath(spark, value)).orElse {
      val qualified = qualifiedNameParts(spark, name)
      if (qualified.size == 3 && qualified.head.equalsIgnoreCase("spark_catalog")) {
        val identifier = new TableIdentifier(
          qualified.last,
          Some(qualified(1)),
          Some(qualified.head)
        )
        val path =
          try new Path(spark.sessionState.catalog.defaultTablePath(identifier))
          catch {
            // A managed lakehouse refuses a schema's own name in that lookup, while SQL reports its location (#430).
            case refused: Throwable if NonFatal(refused) && !LakehouseRoots.missingDatabase(refused) =>
              val table =
                if (spark.sessionState.conf.caseSensitiveAnalysis) qualified.last
                else qualified.last.toLowerCase(Locale.ROOT)
              new Path(new Path(LakehouseRoots.databaseLocation(spark, qualified(1)).get), table)
          }
        Some(normalizePath(spark, path))
      } else
        LakehouseRoots
          .managedTablesRoot(spark, qualified.dropRight(1).lastOption)
          .map(root => normalizePath(spark, new Path(new Path(root), qualified.takeRight(2).mkString("/"))))
    }

  def validateTargetPath(spark: SparkSession, path: String): Unit = {
    val hadoopPath = new Path(path)
    val fs         = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
    if (isUnsafeTargetRoot(spark, fs.makeQualified(hadoopPath)))
      StreamingTableErrors.invalid(s"Unsafe streaming-table target path '$path'")
  }

  def validateProvider(spec: StreamingTableSpec): Unit =
    spec.provider.foreach { provider =>
      if (!provider.equalsIgnoreCase("delta"))
        StreamingTableErrors.invalid(
          s"Only USING DELTA is supported for streaming tables; found '${provider.trim}'"
        )
    }

  def validateOutputSchema(schema: StructType, partitions: Seq[String], spark: SparkSession): Unit = {
    if (schema.isEmpty) StreamingTableErrors.invalid("Streaming-table queries must produce at least one column")
    val resolver = spark.sessionState.analyzer.resolver
    val duplicates = schema.fieldNames.indices.exists { index =>
      schema.fieldNames.take(index).exists(resolver(_, schema.fieldNames(index)))
    }
    if (duplicates) StreamingTableErrors.invalid("Streaming-table output has duplicate column names")

    val normalizedPartitions = partitions.map(_.trim)
    if (normalizedPartitions.exists(_.isEmpty))
      StreamingTableErrors.invalid("PARTITIONED BY contains an empty column name")
    if (
      normalizedPartitions.indices.exists { index =>
        normalizedPartitions.take(index).exists(resolver(_, normalizedPartitions(index)))
      }
    )
      StreamingTableErrors.invalid("PARTITIONED BY contains duplicate columns")
    normalizedPartitions.foreach { partition =>
      if (!schema.fieldNames.exists(resolver(_, partition)))
        StreamingTableErrors.invalid(
          s"PARTITIONED BY column '$partition' is not present in the streaming query output"
        )
    }
  }

  def validateDestinationLayout(
      schema: StructType,
      partitions: Seq[String],
      clusterColumns: Seq[Seq[String]],
      tableProperties: Map[String, String],
      spark: SparkSession
  ): Unit = {
    validateOutputSchema(schema, partitions, spark)
    if (tableProperties.keys.exists(_.equalsIgnoreCase(ClusteredTableUtils.PROP_CLUSTERING_COLUMNS)))
      StreamingTableErrors.invalid(
        s"TBLPROPERTIES may not set Delta-managed ${ClusteredTableUtils.PROP_CLUSTERING_COLUMNS}"
      )
    ClusteredTableUtils.validateExistingTableFeatureProperties(tableProperties)
    if (partitions.nonEmpty && clusterColumns.nonEmpty)
      StreamingTableErrors.invalid("PARTITIONED BY and CLUSTER BY cannot be used together on one destination")
    if (clusterColumns.nonEmpty) {
      ClusteredTableUtils.validateNumClusteringColumns(clusterColumns)
      val duplicates = clusterColumns.indices.exists { index =>
        clusterColumns.take(index).exists(sameColumnReference(_, clusterColumns(index), spark))
      }
      if (duplicates)
        StreamingTableErrors.invalid("CLUSTER BY contains duplicate column references")
      clusterColumns.foreach { reference =>
        if (reference.isEmpty || reference.exists(part => Option(part).forall(_.trim.isEmpty)))
          StreamingTableErrors.invalid("CLUSTER BY contains an empty column reference")
        val dataType = resolveColumnReference(schema, reference, spark)
        if (!SkippingEligibleDataType(dataType))
          StreamingTableErrors.invalid(
            s"CLUSTER BY column ${renderColumnReference(reference)} has unsupported datatype ${dataType.catalogString}"
          )
      }
      val nativeProperties = tableProperties ++ ClusteredTableUtils.getTableFeatureProperties(tableProperties)
      val metadata = Metadata(
        schemaString = schema.json,
        partitionColumns = partitions,
        configuration = nativeProperties
      )
      val protocol = Protocol.forNewTable(spark, Some(metadata))
      ClusteredTableUtils.validateClusteringColumnsInStatsSchema(
        protocol,
        metadata,
        ClusterBySpec(clusterColumns.map(parts => Expressions.column(renderColumnReference(parts))))
      )
    }
  }

  def validateUserProperties(properties: Map[String, String]): Unit = {
    val normalized = properties.keys.map(_.toLowerCase(Locale.ROOT)).toSeq
    if (normalized.distinct.size != normalized.size)
      StreamingTableErrors.invalid("TBLPROPERTIES contains duplicate keys that differ only by case")
    val attempted = normalized.toSet.intersect(ReservedProperties)
    if (attempted.nonEmpty)
      StreamingTableErrors.invalid(
        s"TBLPROPERTIES may not set extension-reserved keys: ${attempted.toSeq.sorted.mkString(", ")}"
      )
  }

  private def resolveColumnReference(
      schema: StructType,
      reference: Seq[String],
      spark: SparkSession
  ): DataType = {
    val resolver = spark.sessionState.analyzer.resolver
    reference.foldLeft[DataType](schema) { case (current, part) =>
      current match {
        case struct: StructType =>
          struct
            .find(field => resolver(field.name, part))
            .map(_.dataType)
            .getOrElse(
              StreamingTableErrors.invalid(
                s"CLUSTER BY column ${renderColumnReference(reference)} is not present in the query output"
              )
            )
        case _ =>
          StreamingTableErrors.invalid(
            s"CLUSTER BY reference ${renderColumnReference(reference)} descends through a non-struct output column"
          )
      }
    }
  }

  private def sameColumnReference(
      left: Seq[String],
      right: Seq[String],
      spark: SparkSession
  ): Boolean =
    left.size == right.size &&
      left.zip(right).forall { case (a, b) => spark.sessionState.analyzer.resolver(a, b) }

  def renderColumnReference(reference: Seq[String]): String =
    reference.map(part => s"`${part.replace("`", "``")}`").mkString(".")

  def catalogTableExists(spark: SparkSession, name: Seq[String]): Boolean =
    MvCatalog.relationExists(spark, quoteMultipart(name))

  def resolveDeltaTarget(
      spark: SparkSession,
      name: Seq[String],
      requireTableIdMarker: Boolean,
      preserveResolutionFailure: Boolean = false
  ): StreamingTableTarget = {
    val sqlIdentifier = quoteMultipart(name)
    val resolvedLog =
      if (preserveResolutionFailure) {
        // Spark 4 reports failed Dataset analysis as a SQL execution, even for a missing status target.
        val plan = spark.sessionState.analyzer.executeAndCheck(UnresolvedRelation(name), new QueryPlanningTracker)
        DeltaTableVersion.deltaLogFromPlan(plan).filter(_.tableExists)
      } else DeltaTableVersion.deltaLogOption(spark, sqlIdentifier)
    val log = resolvedLog
      .getOrElse(
        StreamingTableErrors.invalid(
          s"Target $sqlIdentifier is not a readable Delta table; refusing to adopt or overwrite it"
        )
      )
    targetFromLog(spark, name, log, requireTableIdMarker)
  }

  def verifyOwned(
      spark: SparkSession,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest
  ): Unit = {
    if (manifest.formatVersion != StreamingTableDefinition.FormatVersion)
      StreamingTableErrors.invalid(
        s"Unsupported streaming-table definition format ${manifest.formatVersion} for ${target.sqlIdentifier}"
      )
    if (
      manifest.target.identity != target.identity ||
      manifest.target.dataPath != target.dataPath ||
      manifest.target.deltaTableId != target.deltaTableId ||
      manifest.target.tableId != target.tableId
    )
      StreamingTableErrors.invalid(
        s"Streaming-table ownership metadata for ${target.sqlIdentifier} does not match its catalog/path/Delta identity"
      )
  }

  def readOwnedManifest(spark: SparkSession, name: Seq[String]): StreamingTableManifest = {
    val target   = resolveDeltaTarget(spark, name, requireTableIdMarker = true)
    val manifest = readManifest(spark, target)
    verifyOwned(spark, target, manifest)
    manifest
  }

  /** Returns the owned target left by a creation that stopped before its manifest was written.
    *
    * Creation commits `CREATE TABLE`, binds the Delta identity, then writes the manifest. A failure between
    * those steps can leave a candidate with no data files or manifest. This alone does not prove
    * that a synchronized target is safe to bind; see [[verifyFirstCreation]].
    *
    * @param spark
    *   The active session.
    * @param name
    *   The requested streaming-table name.
    */
  def interruptedCreation(spark: SparkSession, name: Seq[String]): Option[StreamingTableTarget] =
    try {
      if (!catalogTableExists(spark, name)) None
      else
        DeltaTableVersion.deltaLogOption(spark, quoteMultipart(name)).flatMap { log =>
          val snapshot      = log.update()
          val configuration = snapshot.metadata.configuration
          val resolvedName  = qualifiedNameParts(spark, name)
          val identity      = canonicalIdentity(spark, resolvedName)
          val dataPath      = normalizePath(spark, log.dataPath)
          val pristineOwned =
            snapshot.version >= 0L &&
              snapshot.numOfFiles == 0L &&
              configuration.get(OwnerMarkerKey).contains(OwnerMarkerValue) &&
              configuration.get(TargetIdentityMarkerKey).contains(identity) &&
              configuration.get(DeltaIdMarkerKey).forall(_ == snapshot.metadata.id) &&
              configuration.get(TargetPathMarkerKey).forall(_ == dataPath)
          configuration
            .get(TableIdMarkerKey)
            .filter(tableId => pristineOwned && tableId.nonEmpty)
            .map { tableId =>
              StreamingTableTarget(
                name = resolvedName,
                identity = identity,
                sqlIdentifier = quoteMultipart(resolvedName),
                dataPath = dataPath,
                deltaTableId = snapshot.metadata.id,
                tableId = tableId
              )
            }
            .filterNot { target =>
              val path = definitionPath(target)
              path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
            }
        }
    } catch {
      case NonFatal(_) => None
    }

  /** Returns the OpenIVM-owned residue a creation left at a target path without a catalog table.
    *
    * A first CREATE can stop after Delta wrote the target's log, manifest or checkpoint but before the
    * catalog committed the table, for example when its session is cancelled. No catalog object names that
    * residue, so every retry would otherwise fail on the non-empty location. The residue is owned when its
    * Delta log carries this target's ownership markers, its manifest names this target and path, or it holds
    * nothing but OpenIVM's own directories and an empty Delta log.
    *
    * @param spark
    *   The active session.
    * @param name
    *   The requested streaming-table name.
    * @param identity
    *   The canonical identity of the requested target.
    * @param path
    *   The normalized path the creation uses.
    * @return
    *   The residue as a target, or None when a catalog object exists or the path holds nothing. Fails when
    *   the path holds data OpenIVM cannot prove it wrote for this target.
    */
  def uncommittedCreationResidue(
      spark: SparkSession,
      name: Seq[String],
      identity: String,
      path: String
  ): Option[StreamingTableTarget] = {
    val root = new Path(path)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (catalogTableExists(spark, name) || !fs.exists(root) || fs.listStatus(root).isEmpty) None
    else {
      val resolvedName = qualifiedNameParts(spark, name)
      def residue(deltaTableId: String, tableId: String): StreamingTableTarget =
        StreamingTableTarget(
          name = resolvedName,
          identity = identity,
          sqlIdentifier = quoteMultipart(resolvedName),
          dataPath = path,
          deltaTableId = deltaTableId,
          tableId = tableId
        )
      val log         = new Path(root, "_delta_log")
      val logCommits  = fs.exists(log) && fs.listStatus(log).exists(_.getPath.getName.endsWith(".json"))
      val provisional = residue(deltaTableId = "", tableId = "")
      val markedLog =
        if (!logCommits) None
        else {
          val snapshot      = DeltaLog.forTable(spark, root).update()
          val configuration = snapshot.metadata.configuration
          val owned =
            snapshot.version >= 0L &&
              configuration.get(OwnerMarkerKey).contains(OwnerMarkerValue) &&
              configuration.get(TargetIdentityMarkerKey).contains(identity) &&
              configuration.get(TargetPathMarkerKey).forall(_ == path)
          if (!owned)
            StreamingTableErrors.invalid(
              s"Target path '$path' for ${quoteMultipart(resolvedName)} holds a Delta table OpenIVM did not create " +
                "for this streaming table; refusing to replace it"
            )
          Some(residue(snapshot.metadata.id, configuration.getOrElse(TableIdMarkerKey, "")))
        }
      markedLog.orElse {
        val manifestPath = definitionPath(provisional)
        if (fs.exists(manifestPath)) {
          val manifest = readManifest(spark, provisional)
          if (manifest.target.identity != identity || manifest.target.dataPath != path)
            StreamingTableErrors.invalid(
              s"Target path '$path' holds the streaming-table definition of '${manifest.target.identity}'; " +
                s"refusing to replace it for ${quoteMultipart(resolvedName)}"
            )
          Some(residue(manifest.target.deltaTableId, manifest.target.tableId))
        } else {
          val ownedOnly = fs.listStatus(root).forall { status =>
            val entry = status.getPath.getName
            entry.startsWith(OpenIvmDirectory) || entry == "_delta_log"
          }
          if (!ownedOnly)
            StreamingTableErrors.invalid(
              s"Target path '$path' for ${quoteMultipart(resolvedName)} holds data OpenIVM cannot prove it " +
                "wrote; refusing to replace it"
            )
          Some(provisional)
        }
      }
    }
  }

  /** Archives the checkpoint of uncommitted creation residue, then deletes the residue.
    *
    * @param spark
    *   The active session.
    * @param residue
    *   Residue returned by [[uncommittedCreationResidue]].
    * @param sourcePaths
    *   Source paths the deletion must not overlap.
    * @param context
    *   Archive provenance.
    * @return
    *   The archived checkpoint location, when a checkpoint existed.
    */
  def discardUncommittedCreation(
      spark: SparkSession,
      residue: StreamingTableTarget,
      sourcePaths: Seq[String],
      context: StreamingArchiveContext
  ): Option[String] = {
    if (pendingResetIntent(spark, residue).nonEmpty)
      StreamingTableErrors.invalid(
        s"Cannot discard a pending rebuild as an interrupted CREATE of ${residue.sqlIdentifier}"
      )
    assertSafeForDeletion(spark, residue, sourcePaths)
    val archived = archiveCheckpoint(spark, residue, context)
    val path     = new Path(residue.dataPath)
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path) && !fs.delete(path, true))
      StreamingTableErrors.invalid(s"Failed to delete interrupted-creation residue '${residue.dataPath}'")
    if (fs.exists(path))
      StreamingTableErrors.invalid(s"Interrupted-creation residue '${residue.dataPath}' still exists after deletion")
    DeltaLog.invalidateCache(spark, path)
    archived
  }

  // A reserved replacement must never supply first-CREATE evidence if its reset journal becomes
  // unavailable. Only a pre-upgrade retry staged its random-ID replacement there.
  private def pendingDefinition(target: StreamingTableTarget, reset: Option[StreamingTableResetIntent]): Path =
    reset.filterNot(_.baseCreated(target)) match {
      case None         => new Path(target.dataPath, "_openivm-pending-definition-v1.json")
      case Some(intent) => new Path(target.dataPath, s"_openivm-pending-rebuild-${resetBinding(intent)}.json")
    }

  // A copied unbound table can have the same properties and version zero, but a different Delta ID.
  // Only the creator stages this definition. Publishing it as the manifest consumes the proof.
  private[streaming] def verifyFirstCreation(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition
  ): Unit = {
    if (!StreamingDependencyWitness.configured(spark)) return
    requirePendingDefinition(spark, target, definition, None)
    if (
      StreamingDependencyCatalog.lookup(spark, target.identity).nonEmpty ||
      StreamingDependencyCatalog.directChildren(spark, target.identity).nonEmpty
    )
      StreamingTableErrors.invalid(
        s"Cannot finish first CREATE of ${target.sqlIdentifier}: a target or dependent is already registered. " +
          "Verify the original generation before manual recovery."
      )
  }

  private def verifiedPendingManifest(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition,
      pending: Path
  ): StreamingTableManifest = {
    val fs = pending.getFileSystem(spark.sessionState.newHadoopConf())
    def refuse(): Nothing = StreamingTableErrors.invalid(
      s"Cannot finish rebuild of ${target.sqlIdentifier}: missing or mismatched pending definition"
    )
    if (!fs.exists(pending) || !fs.getFileStatus(pending).isFile) refuse()
    val raw      = readText(fs, pending)
    val staged   = parseManifest(raw, target.sqlIdentifier)
    val versions = staged.lookupVersions
    val expected = manifestFor(target, definition).copy(lookupVersions = versions)
    // A definition staged before read signatures (#297), or before location-free scopes (#511), lacks what they derive.
    val comparable = expected.copy(
      readSignature = expected.readSignature.filter(_ => staged.readSignature.nonEmpty),
      inputReadScopeDigest = expected.inputReadScopeDigest.filter(_ => staged.inputReadScopeDigest.nonEmpty),
      inputScopePortableDigest =
        expected.inputScopePortableDigest.filter(_ => staged.inputScopePortableDigest.nonEmpty),
      inputReadScopePortableDigest =
        expected.inputReadScopePortableDigest.filter(_ => staged.inputReadScopePortableDigest.nonEmpty)
    )
    if (
      versions.keySet != definition.lookupVersions.keySet ||
      versions.exists { case (key, version) => version > definition.lookupVersions(key) } ||
      raw != manifestJson(comparable)
    ) refuse()
    expected
  }

  private[streaming] def verifyStagedReplacement(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition,
      intent: StreamingTableResetIntent
  ): StreamingTableDefinition = {
    val synced = StreamingDependencyWitness.configured(spark)
    if (intent.baseCreated(target)) {
      // The v1 journal fingerprints the request, not the registered Delta table.
      validateExistingTargetAgainstManifest(spark, target, manifestFor(target, definition))
      val pending = pendingDefinition(target, Some(intent))
      if (
        !synced && (pending.getFileSystem(spark.sessionState.newHadoopConf()).exists(pending) ||
          StreamingDependencyWitness.witnessed(spark, target.dataPath))
      )
        StreamingTableErrors.invalid(
          s"Cannot finish legacy rebuild of ${target.sqlIdentifier} with synchronization disabled; restore the original settings"
        )
    }
    if (synced) {
      // Lookup versions are observations, not part of the declaration. Pin the original
      // cut once so binding, publication and the first batch all validate the same bytes.
      val staged = verifiedPendingManifest(spark, target, definition, pendingDefinition(target, Some(intent)))
      val pinned = definition.copy(lookupVersions = staged.lookupVersions)
      requirePendingDefinition(spark, target, pinned, Some(intent))
      pinned
    } else definition
  }

  private def requirePendingDefinition(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition,
      reset: Option[StreamingTableResetIntent]
  ): Boolean = {
    val operation = if (reset.isDefined) "rebuild" else "first CREATE"
    def refuse(reason: String): Nothing =
      StreamingTableErrors.invalid(
        s"Cannot finish $operation of ${target.sqlIdentifier}: $reason. " +
          "Retry the original declaration or restore matching ownership metadata before manual recovery."
      )

    val pending = pendingDefinition(target, reset)
    val fs      = pending.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(pending) || !fs.getFileStatus(pending).isFile)
      refuse("missing pending definition")
    val stagedJson         = readText(fs, pending)
    val staged             = parseManifest(stagedJson, target.sqlIdentifier)
    val expected           = manifestFor(target, definition)
    val stagedNode         = Mapper.readTree(stagedJson)
    val expectedNode       = Mapper.readTree(manifestJson(expected))
    val stagedDefinition   = stagedNode.path("definition")
    val expectedDefinition = expectedNode.path("definition")
    if (
      staged.lookupVersions.keySet != expected.lookupVersions.keySet ||
      !stagedDefinition.isObject || !expectedDefinition.isObject
    )
      refuse("mismatched pending definition")
    val stagedDefinitionObject   = stagedDefinition.asInstanceOf[ObjectNode]
    val expectedDefinitionObject = expectedDefinition.asInstanceOf[ObjectNode]
    stagedDefinitionObject.remove("lookupVersions")
    stagedDefinitionObject.remove("lookupVersionsHash")
    expectedDefinitionObject.remove("lookupVersions")
    expectedDefinitionObject.remove("lookupVersionsHash")
    Seq("readSignature", "inputReadScopeDigest", "inputScopePortableDigest", "inputReadScopePortableDigest")
      .filterNot(stagedDefinitionObject.has)
      .foreach(field => expectedDefinitionObject.remove(field))
    if (stagedNode != expectedNode) refuse("mismatched pending definition")
    val bound = pristineGeneration(spark, target, refuse)
    StreamingDependencyWitness.verifyFirstCreation(spark, target, bound)
    bound
  }

  /** Verifies a generation is exactly as its creator left it and returns whether it is bound. */
  private[streaming] def pristineGeneration(
      spark: SparkSession,
      target: StreamingTableTarget,
      refuse: String => Nothing
  ): Boolean = {
    val log = DeltaTableVersion
      .registeredDeltaLogOption(spark, target.sqlIdentifier)
      .getOrElse(refuse("unverified Delta registration"))
    val current    = targetFromLog(spark, target.name, log, requireTableIdMarker = false)
    val snapshot   = log.update()
    val properties = snapshot.metadata.configuration
    val unbound    = !properties.contains(DeltaIdMarkerKey) && !properties.contains(TargetPathMarkerKey)
    val bound = properties.get(DeltaIdMarkerKey).contains(target.deltaTableId) &&
      properties.get(TargetPathMarkerKey).contains(target.dataPath)
    val checkpoint = new Path(target.checkpointLocation)
    val fs         = checkpoint.getFileSystem(spark.sessionState.newHadoopConf())
    // A failed rename can leave just the empty manifest directory.
    val priorCheckpoint = fs.exists(checkpoint) && fs.listStatus(checkpoint).exists { entry =>
      !entry.isDirectory || entry.getPath.getName != OpenIvmDirectory || fs.listStatus(entry.getPath).nonEmpty
    }
    if (
      current != target || snapshot.metadata.id != target.deltaTableId ||
      !((unbound && snapshot.version == 0L) || (bound && snapshot.version == 1L)) ||
      priorCheckpoint
    ) refuse("generation changed or has prior history")
    bound
  }

  /** Creates and binds an owned streaming target, or finishes binding an interrupted creation.
    *
    * @param spark
    *   The active session.
    * @param spec
    *   The requested streaming table.
    * @param schema
    *   The streaming query's output schema.
    * @param definition
    *   The declaration to bind to this physical generation.
    * @param interrupted
    *   A target returned by [[interruptedCreation]] to finish instead of creating a new one.
    * @param reset
    *   The journal reserving this replacement's identity and destination; absent for first CREATE.
    */
  def createOwnedTarget(
      spark: SparkSession,
      spec: StreamingTableSpec,
      schema: StructType,
      definition: StreamingTableDefinition,
      interrupted: Option[StreamingTableTarget] = None,
      reset: Option[StreamingTableResetIntent] = None
  ): StreamingTableTarget = {
    validateProvider(spec)
    validateUserProperties(spec.tableProperties)
    validateDestinationLayout(
      schema,
      spec.partitionColumns,
      spec.clusterColumns,
      spec.tableProperties,
      spark
    )
    val synced             = StreamingDependencyWitness.configured(spark)
    val replacementTableId = reset.filterNot(r => interrupted.exists(r.baseCreated)).map(_.reservedReplacementId)
    val tableId = interrupted match {
      case Some(existing) =>
        spec.location.foreach { location =>
          validateRequestedLocation(spark, location, spec.name)
          if (normalizePath(spark, location) != existing.dataPath)
            StreamingTableErrors.invalid(
              s"Interrupted target ${existing.sqlIdentifier} is at '${existing.dataPath}', not the requested " +
                s"LOCATION '$location'"
            )
        }
        existing.tableId
      case None =>
        if (catalogTableExists(spark, spec.name))
          StreamingTableErrors.invalid(
            s"Target ${quoteMultipart(spec.name)} already exists and cannot be adopted as a streaming table"
          )
        spec.location.foreach { location =>
          validateRequestedLocation(spark, location, spec.name)
          assertLocationAbsent(spark, location)
        }
        val createdTableId = replacementTableId.getOrElse(UUID.randomUUID().toString)
        val properties = spec.tableProperties ++ Map(
          OwnerMarkerKey          -> OwnerMarkerValue,
          TableIdMarkerKey        -> createdTableId,
          TargetIdentityMarkerKey -> canonicalIdentity(spark, spec.name)
        )
        spark.sql(createTableSql(spec, schema, properties)).collect()
        if (synced) {
          val created = awaitReadableTarget(spark, spec.name, requireTableIdMarker = false)
          if (
            created.tableId != createdTableId ||
            !plannedTargetPath(spark, spec.name, spec.location).contains(created.dataPath)
          )
            StreamingTableErrors.invalid(s"Target ${created.sqlIdentifier} changed during creation")
          val pending = pendingDefinition(created, reset)
          writeNewAtomically(
            pending.getFileSystem(spark.sessionState.newHadoopConf()),
            pending,
            manifestJson(manifestFor(created, definition)).getBytes(StandardCharsets.UTF_8)
          )
        }
        afterTargetCreatedHookForTesting(spec.name)
        createdTableId
    }

    val initiallyCreated = awaitReadableTarget(spark, spec.name, requireTableIdMarker = false)
    if (
      initiallyCreated.tableId != tableId || replacementTableId.exists(_ != tableId) ||
      interrupted.exists(_ != initiallyCreated) || (reset.nonEmpty &&
        !plannedTargetPath(spark, spec.name, spec.location).contains(initiallyCreated.dataPath))
    )
      StreamingTableErrors.invalid(s"Target ${initiallyCreated.sqlIdentifier} changed before ownership binding")
    val bound =
      if (synced) requirePendingDefinition(spark, initiallyCreated, definition, reset)
      else
        // Rebinding a v1 replacement would advance Delta past its only provable bound version.
        reset.exists(_.baseCreated(initiallyCreated)) && pristineGeneration(
          spark,
          initiallyCreated,
          reason =>
            StreamingTableErrors.invalid(s"Cannot bind legacy rebuild of ${initiallyCreated.sqlIdentifier}: $reason")
        )
    if (!bound) {
      StreamingDependencyWitness.initialize(spark, initiallyCreated.dataPath, initiallyCreated.deltaTableId)
      val setIdentitySql =
        s"ALTER TABLE ${initiallyCreated.sqlIdentifier} SET TBLPROPERTIES " +
          s"(${sqlString(DeltaIdMarkerKey)}=${sqlString(initiallyCreated.deltaTableId)}, " +
          s"${sqlString(TargetPathMarkerKey)}=${sqlString(initiallyCreated.dataPath)})"
      spark.sql(setIdentitySql).collect()
    }

    val target = awaitReadableTarget(spark, spec.name, requireTableIdMarker = true)
    if (target != initiallyCreated)
      StreamingTableErrors.invalid(
        s"Target ${target.sqlIdentifier} changed ownership identity while it was being created"
      )
    afterTargetBoundHookForTesting(spec.name)
    target
  }

  /** Resolves a target this creation just committed, waiting out catalog and log-listing visibility lag. */
  private def awaitReadableTarget(
      spark: SparkSession,
      name: Seq[String],
      requireTableIdMarker: Boolean
  ): StreamingTableTarget = {
    val timeoutMs  = spark.conf.get(TargetReadRetryTimeoutMsKey, DefaultTargetReadRetryTimeoutMs.toString).toLong
    val intervalMs = spark.conf.get(TargetReadRetryIntervalMsKey, DefaultTargetReadRetryIntervalMs.toString).toLong
    val deadline   = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(math.max(0L, timeoutMs))

    var target: Option[StreamingTableTarget] = None
    while (target.isEmpty) {
      try target = Some(resolveDeltaTarget(spark, name, requireTableIdMarker))
      catch {
        case NonFatal(_) if System.nanoTime() < deadline => Thread.sleep(math.max(1L, intervalMs))
      }
    }
    target.get
  }

  def validateExistingTargetAgainstManifest(
      spark: SparkSession,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest
  ): Unit = {
    val log = DeltaTableVersion
      .deltaLogOption(spark, target.sqlIdentifier)
      .getOrElse(
        StreamingTableErrors.invalid(s"Target ${target.sqlIdentifier} is no longer a readable Delta table")
      )
    val snapshot = log.update()
    if (snapshot.metadata.id != target.deltaTableId)
      StreamingTableErrors.invalid(
        s"Target ${target.sqlIdentifier} was replaced after ownership verification"
      )
    val semantic       = Mapper.readTree(manifest.semanticJson)
    val expectedSchema = requiredText(semantic, "targetSchema", target.sqlIdentifier)
    if (StreamingTableDefinition.targetSchemaSignature(snapshot.metadata.schema) != expectedSchema) {
      // Columns of the target that the stored signature does not list, or lists with another type.
      def listed(entry: String): Boolean = Seq("[", ",").exists(p => expectedSchema.contains(p + entry))
      val fields                         = snapshot.metadata.schema.fields.toSeq
      def named(f: StructField): Boolean = listed(Mapper.writeValueAsString(f.name) + ":")
      def same(f: StructField): Boolean =
        Seq(",", "]").exists(s => listed(s"${Mapper.writeValueAsString(f.name)}:${f.dataType.catalogString}$s"))
      def quoted(names: Seq[String]) = names.map(name => s"`$name`").mkString(", ")
      val changes = Seq(
        "added"   -> fields.filterNot(named).map(_.name),
        "changed" -> fields.filter(f => named(f) && !same(f)).map(_.name)
      ).collect { case (kind, names) if names.nonEmpty => s"$kind ${quoted(names)}" }
      StreamingTableErrors.invalid(
        s"Target ${target.sqlIdentifier} schema drifted from its stored streaming-table definition" +
          (if (changes.isEmpty) "" else changes.mkString(" (", "; ", ")")) +
          s". DROP STREAMING TABLE ${target.sqlIdentifier} and CREATE it again to rebuild it from its sources"
      )
    }
    val partitionNode = requiredNode(semantic, "partitionColumns", target.sqlIdentifier)
    if (!partitionNode.isArray)
      StreamingTableErrors.invalid(s"Stored partition definition for ${target.sqlIdentifier} is corrupt")
    val expectedPartitions = partitionNode
      .elements()
      .asScala
      .toSeq
      .map { value =>
        if (!value.isTextual)
          StreamingTableErrors.invalid(
            s"Stored partition definition for ${target.sqlIdentifier} is corrupt"
          )
        value.asText()
      }
    val resolver = spark.sessionState.analyzer.resolver
    if (
      snapshot.metadata.partitionColumns.size != expectedPartitions.size ||
      !snapshot.metadata.partitionColumns.zip(expectedPartitions).forall { case (actual, expected) =>
        resolver(actual, expected)
      }
    )
      StreamingTableErrors.invalid(
        s"Target ${target.sqlIdentifier} partitioning drifted from its stored streaming-table definition"
      )
    validateStoredClustering(snapshot, storedClusterColumns(semantic, target.sqlIdentifier), spark, target)
    val properties = requiredNode(semantic, "tableProperties", target.sqlIdentifier)
    if (!properties.isObject)
      StreamingTableErrors.invalid(s"Stored table properties for ${target.sqlIdentifier} are corrupt")
    properties.properties().asScala.foreach { field =>
      val expected = field.getValue
      if (!expected.isTextual)
        StreamingTableErrors.invalid(s"Stored table property '${field.getKey}' is corrupt")
      val actual = snapshot.metadata.configuration.get(field.getKey)
      val matches = actual.exists { value =>
        val stored = expected.asText()
        if (stored.startsWith("[REDACTED:") && stored.endsWith("]"))
          stored == s"[REDACTED:${StreamingTableDefinition.sha256(value).take(16)}]"
        else stored == value
      }
      if (!matches)
        StreamingTableErrors.invalid(
          s"Target ${target.sqlIdentifier} no longer has stored table property '${field.getKey}'"
        )
    }
  }

  def validateNoSourceTargetOverlap(
      spark: SparkSession,
      sourcePaths: Seq[String],
      targetPath: Option[String]
  ): Unit =
    targetPath.foreach { target =>
      sourcePaths.foreach { source =>
        if (pathsOverlap(spark, source, target))
          StreamingTableErrors.invalid(
            s"Streaming source '$source' overlaps target '$target'; source and target must be disjoint"
          )
      }
    }

  private def storedClusterColumns(semantic: JsonNode, targetName: String): Seq[Seq[String]] =
    Option(semantic.get("clusterColumns")) match {
      case None => Seq.empty
      case Some(node) if !node.isArray =>
        StreamingTableErrors.invalid(s"Stored clustering definition for $targetName is corrupt")
      case Some(node) =>
        node.elements().asScala.toSeq.map { reference =>
          if (!reference.isArray)
            StreamingTableErrors.invalid(s"Stored clustering definition for $targetName is corrupt")
          val parts = reference.elements().asScala.toSeq.map { part =>
            if (!part.isTextual || part.asText().trim.isEmpty)
              StreamingTableErrors.invalid(s"Stored clustering definition for $targetName is corrupt")
            part.asText()
          }
          if (parts.isEmpty)
            StreamingTableErrors.invalid(s"Stored clustering definition for $targetName is corrupt")
          parts
        }
    }

  private def validateStoredClustering(
      snapshot: Snapshot,
      expected: Seq[Seq[String]],
      spark: SparkSession,
      target: StreamingTableTarget
  ): Unit = {
    val actualPhysical = ClusteringMetadataDomain.fromSnapshot(snapshot).map(_.clusteringColumns)
    val actual = actualPhysical
      .map { columns =>
        columns.map { physical =>
          Expressions.column(ClusteringColumnInfo(snapshot.schema, physical).logicalName).fieldNames.toSeq
        }
      }
      .getOrElse(Seq.empty)
    val protocolSupportsClustering = ClusteredTableUtils.isSupported(snapshot.protocol)
    if (expected.isEmpty) {
      if (actualPhysical.nonEmpty || protocolSupportsClustering)
        StreamingTableErrors.invalid(
          s"Target ${target.sqlIdentifier} is clustered but its stored definition is legacy-unclustered"
        )
    } else {
      if (!protocolSupportsClustering || actualPhysical.isEmpty)
        StreamingTableErrors.invalid(
          s"Target ${target.sqlIdentifier} is missing Delta clustering protocol or metadata"
        )
      val matches =
        expected.size == actual.size &&
          expected.zip(actual).forall { case (left, right) => sameColumnReference(left, right, spark) }
      if (!matches)
        StreamingTableErrors.invalid(
          s"Target ${target.sqlIdentifier} clustering drifted from its stored definition"
        )
    }
  }

  def definitionPath(target: StreamingTableTarget): Path =
    new Path(new Path(target.checkpointLocation), s"$OpenIvmDirectory/$DefinitionFile")

  def readManifest(spark: SparkSession, target: StreamingTableTarget): StreamingTableManifest = {
    val path       = definitionPath(target)
    val fs         = path.getFileSystem(spark.sessionState.newHadoopConf())
    val timeoutMs  = spark.conf.get(ManifestReadRetryTimeoutMsKey, DefaultManifestReadRetryTimeoutMs.toString).toLong
    val intervalMs = spark.conf.get(ManifestReadRetryIntervalMsKey, DefaultManifestReadRetryIntervalMs.toString).toLong
    val deadline   = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(math.max(0L, timeoutMs))

    var content: Option[String] = None
    while (content.isEmpty && System.nanoTime() <= deadline) {
      try {
        if (fs.exists(path))
          content = Some(readText(fs, path))
      } catch {
        case _: java.io.FileNotFoundException => ()
      }
      if (content.isEmpty && System.nanoTime() < deadline)
        Thread.sleep(math.max(1L, intervalMs))
    }

    content
      .map(parseManifest(_, target.sqlIdentifier))
      .getOrElse(
        StreamingTableErrors.invalid(
          s"Owned target ${target.sqlIdentifier} is missing $DefinitionFile; automatic DROP is intentionally " +
            "blocked because source-overlap safety metadata is unavailable. Restore the manifest or perform a " +
            "verified manual cleanup."
        )
      )
  }

  /** Builds the manifest that describes a target materialized for a streaming-table definition.
    *
    * @param target
    *   The owned target.
    * @param definition
    *   The streaming-table definition the target materializes.
    */
  def manifestFor(target: StreamingTableTarget, definition: StreamingTableDefinition): StreamingTableManifest =
    StreamingTableManifest(
      formatVersion = definition.formatVersion,
      target = target,
      definitionHash = definition.fingerprint,
      semanticJson = definition.semanticJson,
      diagnosticJson = definition.diagnosticJson,
      operationalJson = definition.operationalJson,
      operationalHash = definition.operationalHash,
      sourcePaths = definition.sourcePaths,
      lookupVersions = definition.lookupVersions,
      inputScopeDigest = definition.inputScopeDigest,
      readSignature = definition.readSignature,
      inputReadScopeDigest = definition.inputReadScopeDigest,
      inputScopePortableDigest = definition.inputScopePortableDigest,
      inputReadScopePortableDigest = definition.inputReadScopePortableDigest
    )

  def writeManifest(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition,
      reset: Option[StreamingTableResetIntent] = None
  ): StreamingTableManifest = {
    val manifest = manifestFor(target, definition)
    val path     = definitionPath(target)
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (StreamingDependencyWitness.configured(spark)) {
      val pending   = pendingDefinition(target, reset)
      val operation = if (reset.isDefined) "rebuild" else "first CREATE"
      if (!requirePendingDefinition(spark, target, definition, reset))
        StreamingTableErrors.invalid(s"Cannot publish an unbound $operation for ${target.sqlIdentifier}")
      if (
        (!fs.exists(path.getParent) && !fs.mkdirs(path.getParent)) ||
        fs.exists(path) || !fs.rename(pending, path) || !fs.exists(path)
      )
        StreamingTableErrors.invalid(s"Cannot publish $operation for ${target.sqlIdentifier}; check its checkpoint")
    } else writeNewAtomically(fs, path, manifestJson(manifest).getBytes(StandardCharsets.UTF_8))
    if (StreamingDependencyWitness.configured(spark)) readManifest(spark, target) else manifest
  }

  def replaceManifest(
      spark: SparkSession,
      target: StreamingTableTarget,
      definition: StreamingTableDefinition
  ): StreamingTableManifest = {
    val replacement = manifestFor(target, definition)
    val manifest =
      if (replacement.lookupVersions.isEmpty) replacement
      else {
        val original = readManifest(spark, target)
        if (
          original.inputScopeDigest != replacement.inputScopeDigest ||
          original.lookupVersions.keySet != replacement.lookupVersions.keySet
        )
          StreamingTableErrors.invalid(s"Static Delta lookup identity changed for ${target.sqlIdentifier}")
        replacement.copy(lookupVersions = original.lookupVersions)
      }
    val path = definitionPath(target)
    writeReplacingAtomically(
      spark,
      path,
      manifestJson(manifest).getBytes(StandardCharsets.UTF_8)
    )
    manifest
  }

  def resetIntentPath(spark: SparkSession, target: StreamingTableTarget): Path = {
    resetIntentPath(spark, target.identity, target.dataPath)
  }

  def resetIntentPath(spark: SparkSession, targetIdentity: String, targetPath: String): Path = {
    val dataPath = new Path(targetPath)
    val fs       = dataPath.getFileSystem(spark.sessionState.newHadoopConf())
    val root     = fs.makeQualified(dataPath)
    val parent   = root.getParent
    if (isUnsafeTargetRoot(spark, root))
      StreamingTableErrors.invalid(
        s"Refusing to create a reset journal beside unsafe target path '$targetPath'"
      )
    val digest = StreamingTableDefinition.sha256(s"$targetIdentity\n$targetPath").take(32)
    new Path(parent, s"_openivm-streaming-reset-$digest.json")
  }

  private[streaming] def resetIndexDirectory(spark: SparkSession): Path = {
    val warehouse = new Path(normalizePath(spark, LakehouseRoots.workRoot(spark)))
    val fs        = warehouse.getFileSystem(spark.sessionState.newHadoopConf())
    val root      = fs.makeQualified(warehouse)
    if (root.getParent == null || root.getParent == root || root.toUri.getPath == "/")
      StreamingTableErrors.invalid("Cannot locate a safe warehouse root for streaming reset recovery")
    new Path(root, ResetIndexDirectory)
  }

  def resetIndexPath(spark: SparkSession, targetIdentity: String): Path =
    new Path(resetIndexDirectory(spark), s"${StreamingTableDefinition.sha256(targetIdentity).take(32)}.json")

  def writeOrVerifyResetIntent(
      spark: SparkSession,
      target: StreamingTableTarget,
      replacementDefinitionHash: String,
      sourcePaths: Seq[String],
      rebuildDecision: StreamingRebuildDecision,
      descendants: Seq[StreamingTableCascadeTarget] = Seq.empty,
      operationId: String = UUID.randomUUID().toString,
      replacementPath: Option[String] = None
  ): StreamingTableResetIntent = {
    val proposed = StreamingTableResetIntent(
      targetIdentity = target.identity,
      targetPath = target.dataPath,
      oldDeltaTableId = target.deltaTableId,
      replacementDefinitionHash = replacementDefinitionHash,
      sourcePaths = sourcePaths.distinct.sorted,
      operationId = operationId,
      rebuildDecision = Some(rebuildDecision),
      descendants = descendants,
      oldTableId = target.tableId,
      replacementPath = replacementPath.filter(_ != target.dataPath),
      replacementTableId = Some(UUID.randomUUID().toString)
    )
    val pending = pendingResetIntent(spark, target)
    pending.foreach { existing =>
      if (
        existing.operationId != operationId || !existing.original(
          target
        ) || existing.destination != proposed.destination ||
        existing.replacementDefinitionHash != replacementDefinitionHash || existing.sourcePaths != proposed.sourcePaths ||
        existing.descendants != descendants || existing.rebuildDecision.exists(_ != rebuildDecision)
      )
        StreamingTableErrors.invalid("Reset journal belongs to a different target or replacement definition")
    }
    val intent = pending.getOrElse(proposed)
    persistResetCopies(spark, intent, creating = pending.isEmpty)
    intent
  }

  def updateResetIntent(
      spark: SparkSession,
      previous: StreamingTableResetIntent,
      updated: StreamingTableResetIntent
  ): Unit = {
    if (!isResetProgressPredecessor(previous, updated))
      StreamingTableErrors.invalid("Refusing to change the identity or rewind progress of a reset journal")
    persistResetCopies(spark, updated, creating = false)
  }

  private def readResetCopy(spark: SparkSession, path: Path): Option[StreamingTableResetIntent] = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) None else Some(parseResetIntent(readText(fs, path), path.toString))
  }

  def pendingResetIntent(
      spark: SparkSession,
      target: StreamingTableTarget
  ): Option[StreamingTableResetIntent] =
    pendingResetIntent(spark, target.identity, Some(target.dataPath))

  // Discovery also runs before admission. Never repair, discard or infer completion from a missing copy here.
  def pendingResetIntent(
      spark: SparkSession,
      targetIdentity: String,
      knownPath: Option[String] = None
  ): Option[StreamingTableResetIntent] = {
    val index   = resetIndexPath(spark, targetIdentity)
    val indexed = readResetCopy(spark, index)
    def validate(intent: StreamingTableResetIntent): Unit =
      if (
        intent.targetIdentity != targetIdentity ||
        normalizePath(spark, intent.targetPath) != intent.targetPath ||
        normalizePath(spark, intent.destination) != intent.destination
      )
        StreamingTableErrors.invalid(s"Reset journal for '$targetIdentity' has a mismatched identity or path")
    indexed.foreach(validate)
    // During relocation the submitted LOCATION names the destination, not the surviving old sibling.
    val recorded =
      if (indexed.isEmpty)
        StreamingDependencyCatalog.lookup(spark, targetIdentity).map(_.dataPath)
      else None
    val siblings = (knownPath.toSeq ++ indexed.map(_.targetPath) ++ recorded).distinct.flatMap { location =>
      val sibling = resetIntentPath(spark, targetIdentity, location)
      readResetCopy(spark, sibling).map { intent =>
        validate(intent)
        if (intent.targetPath != location)
          StreamingTableErrors.invalid(s"Reset journal $sibling has a mismatched target path")
        intent
      }
    }
    (siblings ++ indexed).reduceOption(mergeResetProgress)
  }

  private def resetCopies(
      spark: SparkSession,
      intent: StreamingTableResetIntent
  ): Seq[(Path, Option[StreamingTableResetIntent])] =
    Seq(resetIntentPath(spark, intent.targetIdentity, intent.targetPath), resetIndexPath(spark, intent.targetIdentity))
      .map { path =>
        val copy = readResetCopy(spark, path)
        if (copy.exists(previous => !isResetProgressPredecessor(previous, intent)))
          StreamingTableErrors.invalid(s"Reset journal $path changed during recovery")
        path -> copy
      }

  // Both copies are checked before either is changed. Repair a torn publication only under the lifecycle lock.
  private def persistResetCopies(spark: SparkSession, intent: StreamingTableResetIntent, creating: Boolean): Unit = {
    val copies = resetCopies(spark, intent)
    if (copies.forall(_._2.isEmpty) != creating)
      StreamingTableErrors.invalid(s"Reset journal for '${intent.targetIdentity}' changed during publication")
    val bytes = resetIntentJson(intent).getBytes(StandardCharsets.UTF_8)
    copies.foreach {
      case (path, None) => writeNewAtomically(path.getFileSystem(spark.sessionState.newHadoopConf()), path, bytes)
      case (path, Some(previous)) if previous != intent => writeReplacingAtomically(spark, path, bytes)
      case _                                            => ()
    }
  }

  private[streaming] def repairResetIntent(spark: SparkSession, intent: StreamingTableResetIntent): Unit =
    persistResetCopies(spark, intent, creating = false)

  private[streaming] def resetBinding(intent: StreamingTableResetIntent): String =
    StreamingTableDefinition.sha256(
      resetIntentJson(intent.copy(completedDescendantIdentities = Seq.empty, upstreamDropped = false))
    )

  def clearResetIntent(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val copies = resetCopies(spark, intent)
    // Leave the identity index until last, including for a relocation whose sibling is at the old path.
    copies.foreach {
      case (path, Some(previous)) =>
        val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
        if (!readResetCopy(spark, path).contains(previous) || !fs.delete(path, false) || fs.exists(path))
          StreamingTableErrors.invalid(s"Failed to clear the exact reset journal $path")
      case (_, None) => ()
    }
  }

  private def mergeResetProgress(
      left: StreamingTableResetIntent,
      right: StreamingTableResetIntent
  ): StreamingTableResetIntent = {
    if (!sameResetIdentity(left, right))
      StreamingTableErrors.invalid("Reset journal copies disagree on immutable recovery state")
    if (isResetProgressPredecessor(left, right)) right
    else if (isResetProgressPredecessor(right, left)) left
    else StreamingTableErrors.invalid("Reset journal copies contain incompatible recovery progress")
  }

  private def sameResetIdentity(
      left: StreamingTableResetIntent,
      right: StreamingTableResetIntent
  ): Boolean =
    left.copy(
      completedDescendantIdentities = right.completedDescendantIdentities,
      upstreamDropped = right.upstreamDropped
    ) == right

  private def isResetProgressPredecessor(
      previous: StreamingTableResetIntent,
      updated: StreamingTableResetIntent
  ): Boolean =
    sameResetIdentity(previous, updated) &&
      updated.completedDescendantIdentities.startsWith(previous.completedDescendantIdentities) &&
      (!previous.upstreamDropped || updated.upstreamDropped)

  private[streaming] def validateRebuildDestination(
      spark: SparkSession,
      oldPath: String,
      destination: String,
      mustBeAbsent: Boolean
  ): Unit = {
    checkArchiveRoot(spark, Seq(oldPath, destination), required = true)
    if (oldPath != destination && pathsOverlap(spark, oldPath, destination))
      StreamingTableErrors.invalid(s"Rebuild destination '$destination' overlaps the old generation '$oldPath'")
    if (mustBeAbsent) assertLocationAbsent(spark, destination)
  }

  // A catalog-free path is reusable by other owners. A missing manifest, a log directory, or a
  // pristine CREATE with only provisional markers is not permission to archive or delete anything.
  private[streaming] def requireOwnedResidue(spark: SparkSession, target: StreamingTableTarget): Boolean = {
    val path = new Path(target.dataPath)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    def refuse(): Nothing = StreamingTableErrors.invalid(
      s"Cannot prove the journaled generation of '${target.identity}' at '$path'; refusing to delete or reuse it"
    )
    if (!fs.exists(path)) false
    else {
      val status = fs.getFileLinkStatus(path)
      if (status.isSymlink || !status.isDirectory) refuse()
      val nonEmpty = fs.listStatus(path).nonEmpty
      if (nonEmpty) {
        val logDir = new Path(path, "_delta_log")
        if (
          target.tableId.trim.isEmpty || target.deltaTableId.trim.isEmpty || !fs.exists(logDir) ||
          !fs.getFileLinkStatus(logDir).isDirectory
        ) refuse()
        DeltaLog.invalidateCache(spark, path)
        val log  = DeltaLog.forTable(spark, path)
        val head = log.update()
        if (
          head.version < 0L || head.metadata.id != target.deltaTableId ||
          targetFromLog(spark, target.name, log, requireTableIdMarker = true) != target
        ) refuse()
        if (fs.exists(new Path(target.checkpointLocation))) verifyOwned(spark, target, readManifest(spark, target))
      }
      nonEmpty
    }
  }

  // An unfinished journal entry can outlive its catalog binding, but never owns a reused LOCATION.
  private def deleteRebuildResidue(spark: SparkSession, target: StreamingTableTarget): Unit = {
    val path = new Path(target.dataPath)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    StreamingDropRecovery.requireNoPendingDrop(spark, target.identity)
    if (catalogTableExists(spark, target.name))
      StreamingTableErrors.invalid(s"Catalog binding reappeared for ${target.sqlIdentifier}; refusing deletion")
    val recursive = requireOwnedResidue(spark, target)
    if (fs.exists(path) && (!fs.delete(path, recursive) || fs.exists(path)))
      StreamingTableErrors.invalid(s"Failed to finish reset deletion for owned target '$path'")
    DeltaLog.invalidateCache(spark, path)
  }

  private[streaming] def originalResetTarget(
      spark: SparkSession,
      name: Seq[String],
      intent: StreamingTableResetIntent
  ): StreamingTableTarget = {
    val qualified = qualifiedNameParts(spark, name)
    val identity  = canonicalIdentity(spark, qualified)
    if (intent.targetIdentity != identity) StreamingTableErrors.invalid("Reset journal identity changed")
    val oldId =
      if (intent.oldTableId.nonEmpty) intent.oldTableId
      else {
        // A restored dependency snapshot can predate a v1 ordinary DROP. Its row cannot
        // substitute for the archived predecessor when recovering the old location.
        StreamingDependencyCatalog
          .lookup(spark, identity)
          .filter(r =>
            !intent.legacySamePath && !intent.upstreamDropped && r.name == qualified && r.dataPath == intent.targetPath &&
              r.deltaTableId == intent.oldDeltaTableId && r.tableId.trim.nonEmpty &&
              intent.rebuildDecision.exists(_.previousFingerprint == r.definitionHash) &&
              StreamingDependencyCatalog.isCurrent(spark, r)
          )
          .map(_.tableId)
          .getOrElse(StreamingDropRecovery.legacyOriginalId(spark, qualified, intent))
      }
    StreamingTableTarget(
      qualified,
      identity,
      quoteMultipart(qualified),
      intent.targetPath,
      intent.oldDeltaTableId,
      oldId
    )
  }

  def deleteResetOwnedPath(
      spark: SparkSession,
      target: StreamingTableTarget,
      intent: StreamingTableResetIntent,
      sourcePaths: Seq[String],
      operationId: Option[String] = None
  ): Option[String] = {
    if (
      intent.upstreamDropped || catalogTableExists(spark, target.name) ||
      target != originalResetTarget(spark, target.name, intent) || !pendingResetIntent(spark, target).contains(intent)
    )
      StreamingTableErrors.invalid(s"Target ${target.sqlIdentifier} or its reset journal changed during recovery")
    assertSafeForDeletion(spark, target, sourcePaths)
    requireOwnedResidue(spark, target)
    val archived = archiveCheckpoint(
      spark,
      target,
      archiveContext(intent, "reset-recovery", causedBy = None)
        .copy(operationId = operationId.getOrElse(intent.operationId))
    )
    deleteRebuildResidue(spark, target)
    archived
  }

  private[streaming] def verifyResetChild(
      spark: SparkSession,
      target: StreamingTableCascadeTarget
  ): (StreamingTableTarget, Boolean) = {
    StreamingDropRecovery.requireNoPendingDrop(spark, target.identity)
    val owned = StreamingTableTarget(
      name = target.name,
      identity = target.identity,
      sqlIdentifier = quoteMultipart(target.name),
      dataPath = target.dataPath,
      deltaTableId = target.deltaTableId,
      tableId = target.tableId
    )
    assertSafeForDeletion(spark, owned, target.sourcePaths)
    val registered = catalogTableExists(spark, target.name)
    if (registered) {
      if (registeredTarget(spark, target.name) != owned)
        StreamingTableErrors.invalid(s"Downstream target ${owned.sqlIdentifier} changed during cascade cleanup")
    } else verifyUnlinkedData(spark, owned)
    owned -> registered
  }

  private[streaming] def verifyUnlinkedData(spark: SparkSession, target: StreamingTableTarget): Boolean = {
    val path = new Path(target.dataPath)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return false
    DeltaLog.invalidateCache(spark, path)
    if (
      fs.getFileLinkStatus(path).isSymlink || !fs.exists(new Path(path, "_delta_log")) ||
      targetFromLog(spark, target.name, DeltaLog.forTable(spark, path), requireTableIdMarker = true) != target
    )
      StreamingTableErrors.invalid(
        s"Residual streaming target ${target.sqlIdentifier} changed generation; refusing deletion"
      )
    true
  }

  def deleteCascadeOwnedPath(
      spark: SparkSession,
      target: StreamingTableCascadeTarget,
      context: StreamingArchiveContext
  ): Option[String] = {
    val (owned, registered) = verifyResetChild(spark, target)
    if (registered)
      StreamingTableErrors.invalid(s"Target ${owned.sqlIdentifier} reappeared during reset cleanup")
    val archived = archiveCheckpoint(spark, owned, context)
    deleteRebuildResidue(spark, owned)
    archived
  }

  def assertSafeForDeletion(
      spark: SparkSession,
      target: StreamingTableTarget,
      sourcePaths: Seq[String]
  ): Unit = {
    val path = new Path(target.dataPath)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    val root = fs.makeQualified(path)
    if (isUnsafeTargetRoot(spark, root))
      StreamingTableErrors.invalid(s"Refusing to delete unsafe target root '${target.dataPath}'")
    checkArchiveRoot(spark, Seq(target.dataPath), required = true)
    sourcePaths.foreach { source =>
      if (pathsOverlap(spark, source, target.dataPath))
        StreamingTableErrors.invalid(
          s"Refusing to delete target '${target.dataPath}' because it overlaps source '$source'"
        )
    }
  }

  // Unlike checkpoints, MV generation proofs need no move. Keep them outside both the data
  // being dropped and the state tree that a restore replaces.
  private def materializedDropDirectory(spark: SparkSession): String =
    new Path(LakehouseRoots.workRoot(spark), "_openivm-materialized-drops-v1").toString

  private[streaming] def materializedArchiveRoot(spark: SparkSession): String =
    normalizePath(spark, FeatureGate.streamingCheckpointArchiveUri(spark).getOrElse(materializedDropDirectory(spark)))

  private[streaming] def materializedProofCleanup(spark: SparkSession, staged: Seq[String]): Option[() => Unit] = {
    if (staged.isEmpty || FeatureGate.streamingCheckpointArchiveUri(spark).nonEmpty) return None
    val root = normalizePath(spark, materializedDropDirectory(spark))
    val fs   = new Path(root).getFileSystem(spark.sessionState.newHadoopConf())
    // Bind the receipt before unlinking. Publication can finish after the same names have been reused.
    val proofs = staged.distinct.map { dir =>
      val file = new Path(dir, ArchiveEventFile)
      if (!pathIsWithin(root, normalizePath(spark, file)) || !fs.getFileLinkStatus(file).isFile)
        StreamingTableErrors.invalid(s"Invalid materialized DROP proof at '$file'")
      file -> StreamingTableDefinition.sha256(readText(fs, file))
    }
    Some(() =>
      proofs.foreach { case (file, digest) =>
        if (fs.exists(file)) {
          if (!fs.getFileLinkStatus(file).isFile || StreamingTableDefinition.sha256(readText(fs, file)) != digest)
            StreamingTableErrors.invalid(s"Materialized DROP proof changed at '$file'")
          if (!fs.delete(file, false) && fs.exists(file))
            StreamingTableErrors.invalid(s"Failed to remove materialized DROP proof '$file'")
        }
        val dir = file.getParent
        if (fs.exists(dir) && fs.listStatus(dir).isEmpty && !fs.delete(dir, false) && fs.exists(dir))
          StreamingTableErrors.invalid(s"Failed to remove empty materialized DROP proof directory '$dir'")
      }
    )
  }

  private[streaming] def checkArchiveRoot(spark: SparkSession, paths: Seq[String], required: Boolean): Unit = {
    val archive = FeatureGate.streamingCheckpointArchiveUri(spark)
    if (required && archive.isEmpty)
      StreamingTableErrors.invalid(s"${FeatureGate.StreamingCheckpointArchiveUriKey} is not configured")
    paths.foreach { data =>
      archive.foreach { root =>
        if (pathsOverlap(spark, data, root))
          StreamingTableErrors.invalid(
            s"${FeatureGate.StreamingCheckpointArchiveUriKey} '$root' overlaps managed target '$data'"
          )
      }
      if (pathsOverlap(spark, data, materializedDropDirectory(spark)))
        StreamingTableErrors.invalid(s"Managed target '$data' overlaps the materialized DROP proof directory")
      if (pathsOverlap(spark, data, new Path(LakehouseRoots.workRoot(spark), ResetIndexDirectory).toString))
        StreamingTableErrors.invalid(s"Managed target '$data' overlaps the streaming reset index")
      if (pathsOverlap(spark, data, StreamingDropRecovery.directory(spark).toString))
        StreamingTableErrors.invalid(s"Managed target '$data' overlaps the streaming DROP receipt directory")
    }
  }

  private[streaming] def checkArchiveDestination(
      spark: SparkSession,
      destination: String,
      deletionPaths: Seq[String]
  ): Unit = {
    val protectedPaths = deletionPaths ++ Seq(
      new Path(FeatureGate.stateWarehouse(spark), OpenIvmDirectory).toString,
      StreamingDropRecovery.directory(spark).toString,
      new Path(LakehouseRoots.workRoot(spark), ResetIndexDirectory).toString
    )
    val label = FeatureGate
      .streamingCheckpointArchiveUri(spark)
      .fold("Materialized DROP proof")(_ => FeatureGate.StreamingCheckpointArchiveUriKey)
    protectedPaths.foreach { path =>
      if (pathsOverlap(spark, destination, path))
        StreamingTableErrors.invalid(
          s"$label archive destination '$destination' overlaps managed or recovery path '$path'"
        )
    }
    val dir = new Path(destination)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(dir) && !fs.getFileStatus(dir).isDirectory)
      StreamingTableErrors.invalid(s"$label archive destination '$destination' is not a directory")
  }

  private[streaming] def unlink(spark: SparkSession, target: StreamingTableTarget): Unit = {
    if (registeredTarget(spark, target.name) != target)
      StreamingTableErrors.invalid(s"Target ${target.sqlIdentifier} changed before catalog removal")
    spark.sql(s"DROP TABLE ${target.sqlIdentifier}").collect()
    if (catalogTableExists(spark, target.name))
      StreamingTableErrors.invalid(
        s"Catalog still reports ${target.sqlIdentifier} after DROP TABLE; refusing filesystem deletion"
      )
  }

  private[streaming] def registeredTarget(spark: SparkSession, name: Seq[String]): StreamingTableTarget = {
    val ident = quoteMultipart(qualifiedNameParts(spark, name))
    val log = DeltaTableVersion
      .registeredDeltaLogOption(spark, ident)
      .getOrElse(
        StreamingTableErrors.invalid(s"Target $ident is not a registered Delta table; refusing deletion")
      )
    targetFromLog(spark, name, log, requireTableIdMarker = true)
  }

  def dropOwnedCatalogAndData(
      spark: SparkSession,
      target: StreamingTableTarget,
      sourcePaths: Seq[String],
      archiveContext: StreamingArchiveContext
  ): Option[String] = {
    assertSafeForDeletion(spark, target, sourcePaths)
    if (registeredTarget(spark, target.name) != target)
      StreamingTableErrors.invalid(s"Target ${target.sqlIdentifier} changed before rebuild archival")
    StreamingDependencyWitness.beforeStreamingDeletion(spark, target)
    val archived = StreamingDropRecovery.archiveForRebuild(spark, target, archiveContext)
    unlink(spark, target)
    deleteRebuildResidue(spark, target)
    archived
  }

  def archiveCheckpoint(
      spark: SparkSession,
      target: StreamingTableTarget,
      context: StreamingArchiveContext,
      dropReceipt: Option[String] = None
  ): Option[String] = {
    checkArchiveRoot(spark, Seq(target.dataPath), required = true)
    val checkpoint = new Path(target.checkpointLocation)
    val archiveRoot = FeatureGate
      .streamingCheckpointArchiveUri(spark)
      .getOrElse(
        StreamingTableErrors.invalid(
          s"Cannot archive the checkpoint for ${target.sqlIdentifier}: " +
            s"${FeatureGate.StreamingCheckpointArchiveUriKey} is not configured"
        )
      )
    val fs = checkpoint.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(checkpoint)) None
    else {
      val tableArchive = archivePath(spark, target, archiveRoot)
      checkArchiveDestination(spark, tableArchive.toString, Seq(target.dataPath))
      if (!fs.exists(tableArchive) && !fs.mkdirs(tableArchive))
        StreamingTableErrors.invalid(
          s"Failed to create checkpoint archive directory '$tableArchive' for ${target.sqlIdentifier}"
        )
      var archivedAt         = System.currentTimeMillis()
      var archivedCheckpoint = new Path(tableArchive, s"$CheckpointDirectory-$archivedAt")
      while (fs.exists(archivedCheckpoint)) {
        archivedAt += 1L
        archivedCheckpoint = new Path(tableArchive, s"$CheckpointDirectory-$archivedAt")
      }
      val event = archiveEvent(
        format = "openivm-streaming-checkpoint-archive",
        targetKind = "streaming",
        identity = target.identity,
        dataPath = target.dataPath,
        deltaTableId = target.deltaTableId,
        tableId = target.tableId,
        context = context,
        archivedAt = archivedAt
      )
      dropReceipt.foreach(event.put("dropReceipt", _))
      val eventPath = new Path(checkpoint, ArchiveEventFile)
      val bytes     = Mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(event)
      // A failed rename can leave an event in the live checkpoint. Its timestamp must name
      // the destination actually used, not the failed attempt's proposed destination.
      if (!fs.exists(eventPath)) writeNewAtomically(fs, eventPath, bytes)
      else
        dropReceipt.foreach { binding =>
          StreamingDropRecovery.verifyLiveEvent(
            spark,
            target,
            binding,
            context.action,
            context.rootTarget,
            context.causedBy
          )
          writeReplacingAtomically(spark, eventPath, bytes)
        }
      if (!fs.rename(checkpoint, archivedCheckpoint))
        StreamingTableErrors.invalid(
          s"Failed to archive checkpoint '${target.checkpointLocation}' to '$archivedCheckpoint'"
        )
      if (fs.exists(checkpoint) || !fs.exists(archivedCheckpoint))
        StreamingTableErrors.invalid(
          s"Checkpoint archive move from '${target.checkpointLocation}' to '$archivedCheckpoint' was incomplete"
        )
      pruneArchives(spark, target, archivedCheckpoint)
      Some(archivedCheckpoint.toString)
    }
  }

  /** What OpenIVM deleted from an archived checkpoint, one entry per pass (see [[pruneArchives]]). */
  val ArchivePrunedFile: String = "_openivm-archive-pruned-v1.json"

  private lazy val log = org.slf4j.LoggerFactory.getLogger(getClass)

  private val CheckpointData = Set("state", "offsets", "commits", "metadata", "sources", "openivm-sink")

  private def readArchiveText(fs: FileSystem, path: Path): String = {
    val text = readText(fs, path)
    Mapper.reader().withFeatures(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(text)
    text
  }

  /** Deletes Spark's checkpoint data, its offsets, commits, state store and metadata, from each archived checkpoint of
    * the table `archived` was archived for, keeping the OpenIVM records later operations read there: the archive
    * event, the `_openivm` definition and a DROP's retirement proof (#513). A moved checkpoint is evidence for
    * cleanup, never one a writer starts or resumes from, so nothing reads that data again, while a rebuild of a stateful
    * stream would otherwise keep a full copy of its state store for good. Each pass records what it deleted, by entry,
    * in the archive's [[ArchivePrunedFile]]; archives an earlier build kept whole are pruned with the next one. The live
    * checkpoint is never touched, and a failure leaves what remains for the table's next archive.
    */
  private[streaming] def pruneArchives(spark: SparkSession, target: StreamingTableTarget, archived: Path): Unit = {
    val fs   = archived.getFileSystem(spark.sessionState.newHadoopConf())
    val live = fs.makeQualified(new Path(target.checkpointLocation))
    try
      fs.listStatus(archived.getParent)
        .iterator
        .filter(s => s.isDirectory && s.getPath.getName.matches(s"$CheckpointDirectory-[0-9]+"))
        .map(_.getPath)
        .foreach { dir =>
          try {
            val file = new Path(dir, ArchiveEventFile)
            if (
              fs.makeQualified(dir) != live && !fs.getFileLinkStatus(dir).isSymlink &&
              fs.exists(file) && fs.getFileLinkStatus(file).isFile
            ) {
              val event = Mapper.readTree(readArchiveText(fs, file))
              if (
                event.path("format").asText() == "openivm-streaming-checkpoint-archive" &&
                event.path("formatVersion").asInt() == 1 &&
                event.path("target").path("kind").asText() == "streaming" &&
                event.path("target").path("identity").asText() == target.identity &&
                dir.getName == s"$CheckpointDirectory-${event.path("archivedAtUtcEpochMillis").asLong()}"
              ) {
                val definition = new Path(dir, s"$OpenIvmDirectory/$DefinitionFile")
                if (!fs.exists(definition) || !fs.getFileLinkStatus(definition).isFile)
                  log.warn(s"openivm streaming: cannot prove archived checkpoint $dir without a regular definition")
                else {
                  val owner = parseManifest(readArchiveText(fs, definition), target.sqlIdentifier).target
                  if (
                    owner.identity == target.identity &&
                    event.path("target") == archiveTarget(
                      "streaming",
                      owner.identity,
                      owner.dataPath,
                      owner.deltaTableId,
                      owner.tableId
                    )
                  )
                    pruneArchive(spark, fs, dir)
                  else log.warn(s"openivm streaming: archive event and definition disagree for $dir; keeping payload")
                }
              }
            }
          } catch {
            case NonFatal(error) => log.warn(s"openivm streaming: could not prune archived checkpoint $dir: $error")
          }
        }
    catch {
      case NonFatal(error) =>
        log.warn(s"openivm streaming: could not prune archived checkpoints under ${archived.getParent}: $error")
    }
  }

  private def pruneArchive(spark: SparkSession, fs: FileSystem, dir: Path): Unit = {
    val data = fs
      .listStatus(dir)
      .filter { status =>
        CheckpointData(status.getPath.getName) && !fs.getFileLinkStatus(status.getPath).isSymlink
      }
      .sortBy(_.getPath.getName)
    if (data.nonEmpty) {
      val pass = Mapper.createObjectNode()
      pass.put("prunedAt", System.currentTimeMillis())
      val removed = pass.putArray("removed")
      var files   = 0L
      var bytes   = 0L
      data.foreach { status =>
        val summary = fs.getContentSummary(status.getPath)
        if (!fs.delete(status.getPath, true) && fs.exists(status.getPath))
          throw new java.io.IOException(s"Could not delete '${status.getPath}' from an archived checkpoint")
        removed
          .addObject()
          .put("name", status.getPath.getName)
          .put("files", summary.getFileCount)
          .put("bytes", summary.getLength)
        files += summary.getFileCount
        bytes += summary.getLength
      }
      pass.put("files", files).put("bytes", bytes)
      val record = new Path(dir, ArchivePrunedFile)
      val root =
        if (fs.exists(record)) Mapper.readTree(readText(fs, record)).asInstanceOf[ObjectNode]
        else Mapper.createObjectNode().put("format", "openivm-streaming-checkpoint-archive-pruned").put("version", 1)
      Option(root.get("passes"))
        .collect { case a: com.fasterxml.jackson.databind.node.ArrayNode => a }
        .getOrElse(root.putArray("passes"))
        .add(pass)
      val text = Mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(root)
      if (fs.exists(record)) writeReplacingAtomically(spark, record, text) else writeNewAtomically(fs, record, text)
      log.info(s"openivm streaming: pruned archived checkpoint $dir files=$files bytes=$bytes")
    }
  }

  def archiveMaterializedTarget(
      spark: SparkSession,
      target: StreamingTableCascadeTarget,
      context: StreamingArchiveContext,
      dropParent: Option[StreamingTableCascadeTarget] = None,
      dropParents: Seq[StreamingTableCascadeTarget] = Seq.empty,
      rootDrop: Boolean = false,
      descendants: Seq[StreamingTableCascadeTarget] = Seq.empty
  ): String = {
    checkArchiveRoot(spark, Seq(target.dataPath), required = false)
    val parents = (dropParent.toSeq ++ dropParents).groupBy(_.identity).values.map(_.head).toSeq.sortBy(_.identity)
    val previous =
      if (rootDrop) StreamingDropRecovery.materializedRootArchive(spark, target)
      else StreamingDropRecovery.materializedArchive(spark, target, parents)
    previous.foreach(path => return path.toString)
    val tableArchive = archivePath(spark, target.name, target.identity, materializedArchiveRoot(spark))
    checkArchiveDestination(spark, tableArchive.toString, Seq(target.dataPath))
    val fs = tableArchive.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(tableArchive) && !fs.mkdirs(tableArchive))
      StreamingTableErrors.invalid(
        s"Failed to create materialized-view archive directory '$tableArchive'"
      )
    var archivedAt     = System.currentTimeMillis()
    var archivedTarget = new Path(tableArchive, s"$CheckpointDirectory-$archivedAt")
    while (fs.exists(archivedTarget)) {
      archivedAt += 1L
      archivedTarget = new Path(tableArchive, s"$CheckpointDirectory-$archivedAt")
    }
    if (!fs.mkdirs(archivedTarget))
      StreamingTableErrors.invalid(
        s"Failed to create materialized-view archive '$archivedTarget'"
      )
    val primaryParent = if (rootDrop) None else dropParent.orElse(parents.headOption)
    val eventContext =
      if (rootDrop) context.copy(causedBy = None)
      else primaryParent.fold(context)(parent => context.copy(causedBy = Some(parent.identity)))
    val event = archiveEvent(
      format = "openivm-materialized-view-archive",
      targetKind = "materialized",
      identity = target.identity,
      dataPath = target.dataPath,
      deltaTableId = target.deltaTableId,
      tableId = target.tableId,
      context = eventContext,
      archivedAt = archivedAt
    )
    primaryParent.foreach(p => event.put("parentGeneration", StreamingDropRecovery.generation(p)))
    if (rootDrop && FeatureGate.streamingCheckpointArchiveUri(spark).isEmpty) {
      // A retry may see a smaller graph. Record only enough to find this operation's
      // stale proofs, never to add a target to the live DROP plan.
      val members = event.putArray("dependentProofs")
      descendants.foreach { t =>
        val entry = members.addObject()
        val name  = entry.putArray("name")
        qualifiedNameParts(spark, t.name).foreach(part => name.add(part))
        entry.set[JsonNode]("target", archiveTarget(t.kind, t.identity, t.dataPath, t.deltaTableId, t.tableId))
      }
    }
    if (parents.nonEmpty) {
      val entries = event.putArray("parentGenerations")
      parents.foreach { parent =>
        val entry = entries.addObject()
        entry.put("identity", parent.identity)
        entry.put("generation", StreamingDropRecovery.generation(parent))
      }
    }
    val eventPath = new Path(archivedTarget, ArchiveEventFile)
    try {
      writeNewAtomically(
        fs,
        eventPath,
        Mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(event)
      )
      if (!fs.exists(eventPath))
        StreamingTableErrors.invalid(
          s"Materialized-view archive event '$eventPath' was not persisted"
        )
      archivedTarget.toString
    } catch {
      case NonFatal(error) =>
        if (fs.exists(archivedTarget) && !fs.delete(archivedTarget, true))
          error.addSuppressed(
            new IllegalStateException(
              s"Failed to remove incomplete materialized-view archive '$archivedTarget'"
            )
          )
        throw error
    }
  }

  private[streaming] def archivePath(
      spark: SparkSession,
      target: StreamingTableTarget,
      archiveRoot: String
  ): Path =
    archivePath(spark, target.name, target.identity, archiveRoot)

  private[streaming] def archivePath(
      spark: SparkSession,
      nameParts: Seq[String],
      identity: String,
      archiveRoot: String
  ): Path = {
    val name =
      if (nameParts.nonEmpty) qualifiedNameParts(spark, nameParts)
      else Seq(s"unknown-${StreamingTableDefinition.sha256(identity).take(16)}")
    name.foldLeft(new Path(archiveRoot)) { case (parent, part) =>
      new Path(parent, archivePathSegment(part))
    }
  }

  private[streaming] def matchesRebuildEvent(
      event: JsonNode,
      target: StreamingTableTarget,
      context: StreamingArchiveContext
  ): Boolean = {
    val id   = event.path("eventId")
    val time = event.path("archivedAtUtcEpochMillis")
    id.isTextual && id.asText().trim.nonEmpty && time.isIntegralNumber && time.canConvertToLong &&
    time.asLong() > 0L && event == archiveEvent(
      "openivm-streaming-checkpoint-archive",
      "streaming",
      target.identity,
      target.dataPath,
      target.deltaTableId,
      target.tableId,
      context,
      time.asLong(),
      id.asText()
    )
  }

  private def archiveEvent(
      format: String,
      targetKind: String,
      identity: String,
      dataPath: String,
      deltaTableId: String,
      tableId: String,
      context: StreamingArchiveContext,
      archivedAt: Long,
      eventId: String = UUID.randomUUID().toString
  ): ObjectNode = {
    val event = Mapper.createObjectNode()
    event.put("format", format)
    event.put("formatVersion", 1)
    event.put("eventId", eventId)
    event.put("action", context.action)
    event.put("operationId", context.operationId)
    event.put("rootTarget", context.rootTarget)
    context.causedBy.foreach(event.put("causedBy", _))
    event.put("archivedAtUtcEpochMillis", archivedAt)
    event.set[JsonNode]("target", archiveTarget(targetKind, identity, dataPath, deltaTableId, tableId))
    context.rebuildDecision.foreach(decision => writeRebuildDecision(event.putObject("decision"), decision))
    event
  }

  private[streaming] def archiveTarget(
      targetKind: String,
      identity: String,
      dataPath: String,
      deltaTableId: String,
      tableId: String
  ): ObjectNode = {
    val targetNode = Mapper.createObjectNode()
    targetNode.put("kind", targetKind)
    targetNode.put("identity", identity)
    targetNode.put("path", dataPath)
    targetNode.put("deltaTableId", deltaTableId)
    targetNode.put("tableId", tableId)
    targetNode
  }

  private def archivePathSegment(value: String): String = {
    val sanitized = value.map { char =>
      if (char.isLetterOrDigit || char == '.' || char == '-' || char == '_') char else '_'
    }
    if (sanitized.nonEmpty && sanitized == value && value != "." && value != "..") sanitized
    else s"${sanitized.take(80)}-${StreamingTableDefinition.sha256(value).take(12)}"
  }

  private def archiveContext(
      intent: StreamingTableResetIntent,
      action: String,
      causedBy: Option[String]
  ): StreamingArchiveContext =
    StreamingArchiveContext(
      action = action,
      operationId = intent.operationId,
      rootTarget = intent.targetIdentity,
      causedBy = causedBy,
      rebuildDecision = intent.rebuildDecision
    )

  private[streaming] def targetFromLog(
      spark: SparkSession,
      name: Seq[String],
      log: DeltaLog,
      requireTableIdMarker: Boolean
  ): StreamingTableTarget = {
    val snapshot = log.update()
    if (snapshot.version < 0L)
      StreamingTableErrors.invalid(
        s"Target ${quoteMultipart(name)} has no committed Delta metadata and cannot be adopted"
      )
    val resolvedName  = qualifiedNameParts(spark, name)
    val identity      = canonicalIdentity(spark, resolvedName)
    val configuration = snapshot.metadata.configuration
    if (!configuration.get(OwnerMarkerKey).contains(OwnerMarkerValue))
      StreamingTableErrors.invalid(
        s"Target ${quoteMultipart(resolvedName)} is not marked as OpenIVM-owned; refusing adoption"
      )
    if (!configuration.get(TargetIdentityMarkerKey).contains(identity))
      StreamingTableErrors.invalid(
        s"Target ${quoteMultipart(resolvedName)} ownership marker is bound to another table identity"
      )
    val tableId = configuration
      .get(TableIdMarkerKey)
      .filter(_.trim.nonEmpty)
      .getOrElse(
        if (requireTableIdMarker)
          StreamingTableErrors.invalid(
            s"Target ${quoteMultipart(resolvedName)} is missing its streaming-table ownership identity"
          )
        else ""
      )
    val dataPath = normalizePath(spark, log.dataPath)
    if (requireTableIdMarker && !configuration.get(DeltaIdMarkerKey).contains(snapshot.metadata.id))
      StreamingTableErrors.invalid(
        s"Target ${quoteMultipart(resolvedName)} ownership marker does not match its current Delta table id"
      )
    if (requireTableIdMarker && !configuration.get(TargetPathMarkerKey).contains(dataPath))
      StreamingTableErrors.invalid(
        s"Target ${quoteMultipart(resolvedName)} ownership marker does not match its current Delta path"
      )
    StreamingTableTarget(
      name = resolvedName,
      identity = identity,
      sqlIdentifier = quoteMultipart(resolvedName),
      dataPath = dataPath,
      deltaTableId = snapshot.metadata.id,
      tableId = tableId
    )
  }

  private def assertLocationAbsent(spark: SparkSession, location: String): Unit = {
    val path = new Path(location)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path))
      StreamingTableErrors.invalid(
        s"LOCATION '$location' already exists; refusing to adopt data for a streaming table"
      )
  }

  private def createTableSql(
      spec: StreamingTableSpec,
      schema: StructType,
      properties: Map[String, String]
  ): String = {
    val partitionClause =
      if (spec.partitionColumns.isEmpty) ""
      else s" PARTITIONED BY (${spec.partitionColumns.map(quoteIdentifier).mkString(", ")})"
    val clusterClause =
      if (spec.clusterColumns.isEmpty) ""
      else s" CLUSTER BY (${spec.clusterColumns.map(renderColumnReference).mkString(", ")})"
    val locationClause = spec.location.map(location => s" LOCATION ${sqlString(location)}").getOrElse("")
    val propertyClause =
      if (properties.isEmpty) ""
      else {
        val entries = properties.toSeq.sortBy(_._1).map { case (key, value) =>
          s"${sqlString(key)}=${sqlString(value)}"
        }
        s" TBLPROPERTIES (${entries.mkString(", ")})"
      }
    s"CREATE TABLE ${quoteMultipart(spec.name)} (${schema.toDDL}) USING DELTA" +
      partitionClause + clusterClause + locationClause + propertyClause
  }

  private def pathsOverlap(spark: SparkSession, first: String, second: String): Boolean = {
    val firstPath  = new Path(normalizePath(spark, first))
    val secondPath = new Path(normalizePath(spark, second))
    val firstUri   = firstPath.toUri
    val secondUri  = secondPath.toUri
    val sameFs =
      Option(firstUri.getScheme).map(_.toLowerCase(Locale.ROOT)) ==
        Option(secondUri.getScheme).map(_.toLowerCase(Locale.ROOT)) &&
        Option(firstUri.getAuthority).map(_.toLowerCase(Locale.ROOT)) ==
        Option(secondUri.getAuthority).map(_.toLowerCase(Locale.ROOT))
    def contains(parent: String, child: String): Boolean =
      child == parent || child.startsWith(parent.stripSuffix("/") + "/")
    sameFs && (
      contains(firstUri.getPath, secondUri.getPath) || contains(secondUri.getPath, firstUri.getPath) ||
        (firstUri.getScheme.equalsIgnoreCase("file") && {
          val a = java.nio.file.Paths.get(firstUri).toFile.getCanonicalFile.toPath
          val b = java.nio.file.Paths.get(secondUri).toFile.getCanonicalFile.toPath
          a.startsWith(b) || b.startsWith(a)
        })
    )
  }

  private def pathIsWithin(parent: String, child: String): Boolean = {
    val parentUri = new Path(parent).toUri
    val childUri  = new Path(child).toUri
    val sameFs =
      Option(parentUri.getScheme).map(_.toLowerCase(Locale.ROOT)) ==
        Option(childUri.getScheme).map(_.toLowerCase(Locale.ROOT)) &&
        Option(parentUri.getAuthority).map(_.toLowerCase(Locale.ROOT)) ==
        Option(childUri.getAuthority).map(_.toLowerCase(Locale.ROOT))
    sameFs && (
      childUri.getPath == parentUri.getPath ||
        childUri.getPath.startsWith(parentUri.getPath.stripSuffix("/") + "/")
    )
  }

  private def isUnsafeTargetRoot(spark: SparkSession, root: Path): Boolean = {
    val raw    = Option(root.toUri.getPath).getOrElse("")
    val parent = root.getParent
    val warehouse = normalizePath(
      spark,
      spark.conf.get("spark.sql.warehouse.dir")
    )
    raw.isEmpty ||
    raw == "/" ||
    parent == null ||
    parent == root ||
    parent.toUri.getPath == "/" ||
    normalizePath(spark, root) == warehouse
  }

  private def manifestJson(manifest: StreamingTableManifest): String = {
    val root = Mapper.createObjectNode()
    root.put("format", "openivm-streaming-table")
    root.put("formatVersion", manifest.formatVersion)
    val target = root.putObject("target")
    target.put("identity", manifest.target.identity)
    target.put("path", manifest.target.dataPath)
    target.put("deltaTableId", manifest.target.deltaTableId)
    target.put("tableId", manifest.target.tableId)
    val definition = root.putObject("definition")
    definition.put("fingerprint", manifest.definitionHash)
    definition.set[JsonNode]("semantic", Mapper.readTree(manifest.semanticJson))
    definition.set[JsonNode]("diagnostic", Mapper.readTree(manifest.diagnosticJson))
    definition.set[JsonNode]("operational", Mapper.readTree(manifest.operationalJson))
    definition.put("operationalHash", manifest.operationalHash)
    val paths = definition.putArray("sourcePaths")
    manifest.sourcePaths.sorted.foreach(path => paths.add(path))
    manifest.inputScopeDigest.foreach(digest => definition.put("inputScopeDigest", digest))
    manifest.inputReadScopeDigest.foreach(digest => definition.put("inputReadScopeDigest", digest))
    manifest.inputScopePortableDigest.foreach(digest => definition.put("inputScopePortableDigest", digest))
    manifest.inputReadScopePortableDigest.foreach(digest => definition.put("inputReadScopePortableDigest", digest))
    manifest.readSignature.foreach(signature => definition.set[JsonNode]("readSignature", Mapper.readTree(signature)))
    if (manifest.lookupVersions.nonEmpty) {
      val versions = definition.putObject("lookupVersions")
      manifest.lookupVersions.toSeq.sortBy(_._1).foreach { case (key, version) => versions.put(key, version) }
      definition.put("lookupVersionsHash", StreamingTableDefinition.sha256(versions.toString))
    }
    Mapper.writeValueAsString(root)
  }

  private[streaming] def parseManifest(json: String, targetName: String): StreamingTableManifest =
    try {
      val root = Mapper.readTree(json)
      if (!Option(root.get("format")).exists(_.asText() == "openivm-streaming-table"))
        StreamingTableErrors.invalid(s"Unrecognized streaming-table manifest for $targetName")
      val formatVersion = requiredInt(root, "formatVersion", targetName)
      val targetNode    = requiredNode(root, "target", targetName)
      val target = StreamingTableTarget(
        name = Seq.empty,
        identity = requiredText(targetNode, "identity", targetName),
        sqlIdentifier = targetName,
        dataPath = requiredText(targetNode, "path", targetName),
        deltaTableId = requiredText(targetNode, "deltaTableId", targetName),
        tableId = requiredText(targetNode, "tableId", targetName)
      )
      val definition  = requiredNode(root, "definition", targetName)
      val fingerprint = requiredText(definition, "fingerprint", targetName)
      if (!fingerprint.matches("[0-9a-f]{64}"))
        StreamingTableErrors.invalid(s"Invalid definition fingerprint in manifest for $targetName")
      val semantic        = requiredNode(definition, "semantic", targetName).toString
      val diagnostic      = requiredNode(definition, "diagnostic", targetName).toString
      val operational     = requiredNode(definition, "operational", targetName).toString
      val operationalHash = requiredText(definition, "operationalHash", targetName)
      if (StreamingTableDefinition.sha256(semantic) != fingerprint)
        StreamingTableErrors.invalid(s"Manifest semantic fingerprint does not match its payload for $targetName")
      if (StreamingTableDefinition.sha256(operational) != operationalHash)
        StreamingTableErrors.invalid(s"Manifest operational hash does not match its payload for $targetName")
      val sourcePaths = Option(definition.get("sourcePaths"))
        .filter(_.isArray)
        .map(_.elements().asScala.toSeq.map { node =>
          if (!node.isTextual)
            StreamingTableErrors.invalid(s"Invalid sourcePaths entry in manifest for $targetName")
          node.asText()
        })
        .getOrElse(StreamingTableErrors.invalid(s"Missing sourcePaths in manifest for $targetName"))
      val lookupVersions = Option(definition.get("lookupVersions"))
        .map { versions =>
          if (
            !versions.isObject ||
            requiredText(definition, "lookupVersionsHash", targetName) != StreamingTableDefinition.sha256(
              versions.toString
            )
          )
            StreamingTableErrors.invalid(s"Invalid static Delta lookup baselines for $targetName")
          versions
            .fieldNames()
            .asScala
            .map { key =>
              val value = versions.get(key)
              if (!value.isIntegralNumber || !value.canConvertToLong || value.asLong() < 0L)
                StreamingTableErrors.invalid(s"Invalid static Delta lookup version for $targetName")
              key -> value.asLong()
            }
            .toMap
        }
        .getOrElse(Map.empty[String, Long])
      def scopeDigest(field: String): Option[String] = Option(definition.get(field)).map { value =>
        if (!value.isTextual || !value.asText().matches("[0-9a-f]{64}"))
          StreamingTableErrors.invalid(s"Invalid input scope digest for $targetName")
        value.asText()
      }
      val inputScopeDigest = scopeDigest("inputScopeDigest")
      StreamingTableManifest(
        formatVersion,
        target,
        fingerprint,
        semantic,
        diagnostic,
        operational,
        operationalHash,
        sourcePaths,
        lookupVersions,
        inputScopeDigest,
        Option(definition.get("readSignature")).filter(_.isObject).map(_.toString),
        scopeDigest("inputReadScopeDigest"),
        scopeDigest("inputScopePortableDigest"),
        scopeDigest("inputReadScopePortableDigest")
      )
    } catch {
      case error: org.apache.spark.sql.AnalysisException => throw error
      case NonFatal(error) =>
        StreamingTableErrors.invalid(
          s"Cannot parse streaming-table manifest for $targetName: " +
            Option(error.getMessage).getOrElse(error.toString)
        )
    }

  private[streaming] def dependencyEdges(sources: Seq[StreamingDependencySource]): JsonNode = {
    val edges = Mapper.createArrayNode()
    sources.sortBy(_.parentIdentity).foreach { source =>
      val edge = edges.addObject()
      edge.put("parentIdentity", source.parentIdentity)
      edge.put("parentPath", source.parentPath)
      edge.put("parentDeltaTableId", source.parentDeltaTableId)
      edge.put("parentTableId", source.parentTableId)
      edge.put("formatVersion", source.formatVersion)
      source.ownerHome.foreach(edge.put("ownerHome", _))
    }
    edges
  }

  private[streaming] def parseDependencyEdges(json: String, targetName: String): Seq[StreamingDependencySource] =
    parseDependencyEdges(Mapper.readTree(json), targetName)

  private def parseDependencyEdges(edges: JsonNode, targetName: String): Seq[StreamingDependencySource] = {
    if (edges == null || !edges.isArray)
      StreamingTableErrors.invalid(s"Corrupt dependencySources for $targetName")
    val sources = edges.elements().asScala.toVector.map { edge =>
      StreamingDependencySource(
        parentIdentity = requiredText(edge, "parentIdentity", targetName),
        parentPath = requiredText(edge, "parentPath", targetName),
        parentDeltaTableId = requiredText(edge, "parentDeltaTableId", targetName),
        parentTableId = requiredText(edge, "parentTableId", targetName),
        formatVersion = requiredInt(edge, "formatVersion", targetName),
        ownerHome = Option(edge.get("ownerHome")).map(_ => requiredText(edge, "ownerHome", targetName))
      )
    }
    if (sources.map(_.parentIdentity).distinct.size != sources.size)
      StreamingTableErrors.invalid(s"Duplicate dependency source for $targetName")
    sources
  }

  private def resetIntentJson(intent: StreamingTableResetIntent): String = {
    val root = Mapper.createObjectNode()
    root.put("format", "openivm-streaming-table-reset")
    root.put("formatVersion", StreamingTableDefinition.FormatVersion)
    root.put("targetIdentity", intent.targetIdentity)
    root.put("targetPath", intent.targetPath)
    root.put("oldDeltaTableId", intent.oldDeltaTableId)
    if (intent.oldTableId.nonEmpty) root.put("oldTableId", intent.oldTableId)
    root.put("replacementDefinitionHash", intent.replacementDefinitionHash)
    if (intent.operationId.nonEmpty) root.put("operationId", intent.operationId)
    intent.rebuildDecision.foreach(decision => writeRebuildDecision(root.putObject("rebuildDecision"), decision))
    val paths = root.putArray("sourcePaths")
    intent.sourcePaths.sorted.foreach(path => paths.add(path))
    val descendants = root.putArray("descendants")
    intent.descendants.foreach { descendant =>
      val node = descendants.addObject()
      node.put("kind", descendant.kind)
      val name = node.putArray("name")
      descendant.name.foreach(value => name.add(value))
      node.put("identity", descendant.identity)
      node.put("path", descendant.dataPath)
      node.put("deltaTableId", descendant.deltaTableId)
      node.put("tableId", descendant.tableId)
      descendant.causedBy.foreach(node.put("causedBy", _))
      val sourcePaths = node.putArray("sourcePaths")
      descendant.sourcePaths.sorted.foreach(sourcePaths.add)
      node.set[JsonNode]("dependencySources", dependencyEdges(descendant.dependencySources))
    }
    val completed = root.putArray("completedDescendantIdentities")
    intent.completedDescendantIdentities.foreach(completed.add)
    root.put("upstreamDropped", intent.upstreamDropped)
    intent.replacementPath.foreach(root.put("replacementPath", _))
    intent.replacementTableId.foreach(root.put("replacementTableId", _))
    Mapper.writeValueAsString(root)
  }

  private def parseResetIntent(json: String, targetName: String): StreamingTableResetIntent =
    try {
      val root = Mapper.readTree(json)
      if (!Option(root.get("format")).exists(_.asText() == "openivm-streaming-table-reset"))
        StreamingTableErrors.invalid(s"Unrecognized reset journal for $targetName")
      if (requiredInt(root, "formatVersion", targetName) != StreamingTableDefinition.FormatVersion)
        StreamingTableErrors.invalid(s"Unsupported reset journal format for $targetName")
      val sourcePaths = requiredNode(root, "sourcePaths", targetName)
      if (!sourcePaths.isArray)
        StreamingTableErrors.invalid(s"Reset journal sourcePaths is corrupt for $targetName")
      val descendants = Option(root.get("descendants")).toSeq.flatMap { node =>
        if (!node.isArray)
          StreamingTableErrors.invalid(s"Reset journal descendants is corrupt for $targetName")
        node.elements().asScala.toSeq.map { descendant =>
          val nameNode = requiredNode(descendant, "name", targetName)
          if (!nameNode.isArray)
            StreamingTableErrors.invalid(s"Reset journal descendant name is corrupt for $targetName")
          val descendantSources = requiredNode(descendant, "sourcePaths", targetName)
          if (!descendantSources.isArray)
            StreamingTableErrors.invalid(s"Reset journal descendant sourcePaths is corrupt for $targetName")
          StreamingTableCascadeTarget(
            kind = Option(descendant.get("kind")).filter(_.isTextual).map(_.asText()).getOrElse("streaming"),
            name = nameNode.elements().asScala.toSeq.map { value =>
              if (!value.isTextual || value.asText().isEmpty)
                StreamingTableErrors.invalid(s"Reset journal descendant name is corrupt for $targetName")
              value.asText()
            },
            identity = requiredText(descendant, "identity", targetName),
            dataPath = requiredText(descendant, "path", targetName),
            deltaTableId = requiredText(descendant, "deltaTableId", targetName),
            tableId = requiredText(descendant, "tableId", targetName),
            sourcePaths = descendantSources
              .elements()
              .asScala
              .toSeq
              .map { value =>
                if (!value.isTextual)
                  StreamingTableErrors.invalid(
                    s"Reset journal descendant sourcePaths is corrupt for $targetName"
                  )
                value.asText()
              }
              .distinct
              .sorted,
            causedBy = Option(descendant.get("causedBy")).filter(_.isTextual).map(_.asText()),
            dependencySources = Option(descendant.get("dependencySources"))
              .map(edges => parseDependencyEdges(edges, targetName))
              .getOrElse(Seq.empty)
          )
        }
      }
      val completed = Option(root.get("completedDescendantIdentities")).toSeq.flatMap { node =>
        if (!node.isArray)
          StreamingTableErrors.invalid(
            s"Reset journal completedDescendantIdentities is corrupt for $targetName"
          )
        node.elements().asScala.toSeq.map { value =>
          if (!value.isTextual || value.asText().isEmpty)
            StreamingTableErrors.invalid(
              s"Reset journal completedDescendantIdentities is corrupt for $targetName"
            )
          value.asText()
        }
      }
      descendants.collectFirst {
        case descendant if descendant.kind != "streaming" && descendant.kind != "materialized" =>
          StreamingTableErrors.invalid(
            s"Reset journal descendant '${descendant.identity}' has unsupported kind '${descendant.kind}'"
          )
      }
      descendants
        .groupBy(_.identity)
        .collectFirst { case (identity, entries) if entries.size > 1 => identity }
        .foreach(identity => StreamingTableErrors.invalid(s"Reset journal contains duplicate descendant '$identity'"))
      val descendantIdentities = descendants.map(_.identity).toSet
      if (
        completed != descendants.take(completed.size).map(_.identity) ||
        descendantIdentities.contains(requiredText(root, "targetIdentity", targetName))
      )
        StreamingTableErrors.invalid(
          s"Reset journal completed descendants do not belong to the planned closure for $targetName"
        )
      def optionalText(field: String): Option[String] =
        Option(root.get(field)).map(_ => requiredText(root, field, targetName))
      val oldId = optionalText("oldTableId")
      val newId = optionalText("replacementTableId")
      // A base-layer journal records only the old table ID; it reserves no replacement.
      if (
        (newId.isDefined && oldId.isEmpty) || (newId.isEmpty && root.has("replacementPath")) ||
        oldId.exists(id => id.trim.isEmpty || newId.contains(id)) ||
        newId.exists(_.trim.isEmpty)
      )
        StreamingTableErrors.invalid(s"Reset journal has invalid generation identities for $targetName")
      val upstreamDropped = Option(root.get("upstreamDropped")).exists { node =>
        if (!node.isBoolean) StreamingTableErrors.invalid(s"Invalid reset progress for $targetName")
        node.asBoolean()
      }
      if (upstreamDropped && completed.toSet != descendantIdentities)
        StreamingTableErrors.invalid(
          s"Reset journal marks the upstream dropped before every descendant completed for $targetName"
        )
      StreamingTableResetIntent(
        targetIdentity = requiredText(root, "targetIdentity", targetName),
        targetPath = requiredText(root, "targetPath", targetName),
        oldDeltaTableId = requiredText(root, "oldDeltaTableId", targetName),
        oldTableId = oldId.getOrElse(""),
        replacementDefinitionHash = requiredText(root, "replacementDefinitionHash", targetName),
        sourcePaths = sourcePaths
          .elements()
          .asScala
          .toSeq
          .map { value =>
            if (!value.isTextual)
              StreamingTableErrors.invalid(s"Reset journal sourcePaths is corrupt for $targetName")
            value.asText()
          }
          .distinct
          .sorted,
        operationId = optionalText("operationId").getOrElse(""),
        rebuildDecision = Option(root.get("rebuildDecision")).map(parseRebuildDecision(_, targetName)),
        descendants = descendants,
        completedDescendantIdentities = completed.distinct,
        upstreamDropped = upstreamDropped,
        replacementPath = optionalText("replacementPath"),
        replacementTableId = newId
      )
    } catch {
      case error: org.apache.spark.sql.AnalysisException => throw error
      case NonFatal(error) =>
        StreamingTableErrors.invalid(
          s"Cannot parse reset journal for $targetName: ${Option(error.getMessage).getOrElse(error.toString)}"
        )
    }

  private def writeRebuildDecision(node: ObjectNode, decision: StreamingRebuildDecision): Unit = {
    node.put("code", decision.code)
    node.put("summary", decision.summary)
    node.put("previousFingerprint", decision.previousFingerprint)
    node.put("requestedFingerprint", decision.requestedFingerprint)
    node.put("normalizedQueryChanged", decision.normalizedQueryChanged)
    val changes = node.putArray("changes")
    decision.changes.foreach { change =>
      val entry = changes.addObject()
      entry.put("path", change.path)
      entry.put("category", change.category)
      entry.put("previous", change.previous)
      entry.put("requested", change.requested)
    }
  }

  private def parseRebuildDecision(node: JsonNode, targetName: String): StreamingRebuildDecision = {
    if (!node.isObject)
      StreamingTableErrors.invalid(s"Reset journal rebuildDecision is corrupt for $targetName")
    val changesNode = requiredNode(node, "changes", targetName)
    if (!changesNode.isArray)
      StreamingTableErrors.invalid(s"Reset journal rebuildDecision changes are corrupt for $targetName")
    val changes = changesNode.elements().asScala.toSeq.map { change =>
      StreamingDefinitionChange(
        path = requiredText(change, "path", targetName),
        category = requiredText(change, "category", targetName),
        previous = textValue(change, "previous", targetName),
        requested = textValue(change, "requested", targetName)
      )
    }
    StreamingRebuildDecision(
      code = requiredText(node, "code", targetName),
      summary = requiredText(node, "summary", targetName),
      previousFingerprint = requiredText(node, "previousFingerprint", targetName),
      requestedFingerprint = requiredText(node, "requestedFingerprint", targetName),
      normalizedQueryChanged = Option(node.get("normalizedQueryChanged")).exists(_.asBoolean(false)),
      changes = changes
    )
  }

  private def requiredNode(node: JsonNode, field: String, targetName: String): JsonNode =
    Option(node.get(field))
      .filterNot(_.isNull)
      .getOrElse(StreamingTableErrors.invalid(s"Manifest for $targetName is missing '$field'"))

  private def requiredText(node: JsonNode, field: String, targetName: String): String =
    Option(node.get(field))
      .filter(_.isTextual)
      .map(_.asText())
      .filter(_.nonEmpty)
      .getOrElse(StreamingTableErrors.invalid(s"Manifest for $targetName has invalid '$field'"))

  private def textValue(node: JsonNode, field: String, targetName: String): String =
    Option(node.get(field))
      .filter(_.isTextual)
      .map(_.asText())
      .getOrElse(StreamingTableErrors.invalid(s"Manifest for $targetName has invalid '$field'"))

  private def requiredInt(node: JsonNode, field: String, targetName: String): Int =
    Option(node.get(field))
      .filter(_.canConvertToInt)
      .map(_.asInt())
      .getOrElse(StreamingTableErrors.invalid(s"Manifest for $targetName has invalid '$field'"))

  private[spark] def writeNewAtomically(fs: FileSystem, path: Path, bytes: Array[Byte]): Unit = {
    val parent = path.getParent
    if (parent == null)
      StreamingTableErrors.invalid(s"Cannot publish metadata without a parent directory: $path")
    if (!fs.exists(parent) && !fs.mkdirs(parent) && !fs.exists(parent))
      StreamingTableErrors.invalid(s"Cannot create metadata directory $parent")
    if (fs.exists(path))
      StreamingTableErrors.invalid(s"Refusing to overwrite existing metadata file $path")

    val temporary = new Path(parent, s".${path.getName}.${UUID.randomUUID().toString}.tmp")
    var published = false
    try {
      val output = fs.create(temporary, false)
      try {
        output.write(bytes)
        output.hflush()
      } finally output.close()
      if (!fs.rename(temporary, path))
        StreamingTableErrors.invalid(s"Atomic metadata publication failed while renaming $temporary to $path")
      published = true
      if (!fs.exists(path))
        StreamingTableErrors.invalid(s"Metadata file $path is not visible after publication")
    } finally {
      if (!published && fs.exists(temporary) && !fs.delete(temporary, false))
        StreamingTableErrors.invalid(s"Failed to clean unpublished metadata file $temporary")
    }
  }

  private[spark] def writeReplacingAtomically(spark: SparkSession, path: Path, bytes: Array[Byte]): Unit = {
    val parent = path.getParent
    if (parent == null)
      StreamingTableErrors.invalid(s"Cannot replace metadata without a parent directory: $path")
    val manager = StreamingCheckpointFileManager.create(path, spark.sessionState.newHadoopConf())
    if (!manager.exists(parent))
      StreamingTableErrors.invalid(s"Cannot replace missing metadata directory $parent")
    if (!manager.exists(path))
      StreamingTableErrors.invalid(s"Cannot replace missing metadata file $path")

    var stream: StreamingCheckpointFileManager.CancellableOutputStream = null
    var closed                                                         = false
    try {
      beforeReplaceForTesting(path)
      stream = manager.createAtomic(path, overwriteIfPossible = true)
      stream.write(bytes)
      stream.hflush()
      stream.close()
      closed = true
      if (!manager.exists(path))
        StreamingTableErrors.invalid(s"Metadata file $path is not visible after replacement")
      val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
      if (readText(fs, path) != new String(bytes, StandardCharsets.UTF_8))
        StreamingTableErrors.invalid(s"Atomic metadata replacement did not publish the requested content at $path")
    } finally {
      if (!closed && stream != null) stream.cancel()
    }
  }

  private[streaming] def readText(fs: FileSystem, path: Path): String = {
    val input  = fs.open(path)
    val buffer = new Array[Byte](8192)
    val output = new java.io.ByteArrayOutputStream()
    try {
      var total = 0
      var read  = input.read(buffer)
      while (read >= 0) {
        total += read
        if (total > MaxJsonBytes)
          StreamingTableErrors.invalid(s"Metadata file $path exceeds $MaxJsonBytes bytes")
        output.write(buffer, 0, read)
        read = input.read(buffer)
      }
      new String(output.toByteArray, StandardCharsets.UTF_8)
    } finally {
      input.close()
      output.close()
    }
  }

  private def quoteIdentifier(identifier: String): String = s"`${identifier.replace("`", "``")}`"

  private def sqlString(value: String): String = s"'${value.replace("'", "''")}'"
}
