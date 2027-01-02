package org.openivm.spark.commands

import java.util.UUID

import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.delta.{
  DeltaConfigs,
  DeltaLog,
  DeltaOperations,
  DeltaOptions,
  OptimisticTransaction,
  Snapshot
}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata}
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.skipping.clustering.{ClusteredTableUtils, ClusteringColumn, ClusteringColumnInfo}
import org.apache.spark.sql.delta.stats.StatisticsCollection
import org.apache.spark.sql.delta.openivm.DeltaOptionsAccess
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}
import org.openivm.spark.common.{
  CdfChangeAvailability,
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  PublicOutputNames,
  StatementRelations,
  StatementSnapshots
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.StreamingTableMetadata.{normalizePath, validateDestinationLayout}

/** The MV catalog records the intended destination before any publication. The destination's own Delta
  * commit acknowledges the exact backing generation and version it contains, never an intermediate write.
  */
private[commands] object PublishedTable {
  import MvCommandHelper._

  val Table                      = "openivm.publish.table"
  private val Takeover           = "openivm.publish.takeover"
  private val Previous           = "openivm.publish.previous"
  private val ReplaceRows        = "openivm.publish.replace"
  private val ClusterBy          = "openivm.publish.clusterBy"
  private val Options            = Set(Table, Takeover, Previous, ReplaceRows, ClusterBy)
  private val Prefix             = "_ivm_publish_"
  private val Destination        = Prefix + "id"
  private val OrderedBacking     = Prefix + "ordered_backing"
  private[commands] val Location = Prefix + "path"
  private val Prior              = Prefix + "prior"
  private val InitialCut         = Prefix + "initial_cut"
  private val EmptyStart         = Prefix + "initially_empty"
  private val RetiredOwner       = Prefix + "retired_owner"
  private val Owner              = "openivm.publication.generation"
  private val Cut                = "openivm.publication.version"
  val Receipt                    = "openivm.publication.commit"
  private val ExactTextTag       = ";text=exact-v1"
  private val Stamp              = "openivm.publication.refreshId"
  private val Original           = "openivm.publication.originalVersion"

  private val TextTags =
    Set(DeltaSourceChanges.NetPublication, DeltaSourceChanges.WholePublication).map(_ + ExactTextTag)

  private def exactTextAt(log: DeltaLog, receipt: Option[String]): Boolean =
    receipt.flatMap(v => scala.util.Try(v.toLong).toOption).exists { version =>
      log.getChanges(version, failOnDataLoss = false).take(1).exists { case (found, actions) =>
        found == version && actions.exists {
          case info: CommitInfo =>
            info.userMetadata.exists(tag => TextTags.exists(t => tag == t || tag.startsWith(t + ";")))
          case _ => false
        }
      }
    }

  private def strict(spark: SparkSession): Unit = {
    val conf = spark.sessionState.conf
    require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles, "Publication requires strict file reads")
  }

  def validate(spark: SparkSession, name: TableIdentifier, props: Map[String, String]): Unit = {
    props.keys.foreach { key =>
      val lower = key.toLowerCase(java.util.Locale.ROOT)
      require(
        !lower.startsWith(Prefix) && !lower.startsWith("openivm.publication.") &&
          (!lower.startsWith("openivm.publish.") || Options(key)),
        s"Invalid publication property $key"
      )
    }
    require(!(props.contains(Takeover) && props.contains(Previous)), "Specify only one publication guard")
    require(props.get(ReplaceRows).forall(v => v == "true" || v == "false"), s"$ReplaceRows must be true or false")
    require(
      !replaces(props) || !props.contains(Takeover) && !props.contains(Previous),
      s"$ReplaceRows cannot be combined with a publication guard"
    )
    require(props.contains(Table) || !props.keys.exists(Options), s"A publication guard requires $Table")
    props.get(Table).foreach { table =>
      strict(spark)
      require(
        table.matches("[a-zA-Z_][a-zA-Z_0-9]*") && !table.equalsIgnoreCase(name.table) &&
          !table.equalsIgnoreCase(dataTableId(name).table),
        s"$Table must name a distinct sibling Delta table"
      )
    }
  }

  def intendsDestination(meta: MvMetadata, path: String): Boolean =
    meta.properties.get(Location).contains(path)

  /** False for a view that a build without publications registered, although it declares one (#834). */
  def recorded(meta: MvMetadata): Boolean = meta.properties.contains(Location)

  private def requireRecorded(meta: MvMetadata): Unit =
    require(
      recorded(meta),
      s"${sqlIdent(meta.name)} declares $Table, but the build that created it did not publish it; " +
        "repeat its original CREATE MATERIALIZED VIEW IF NOT EXISTS to publish it, then refresh"
    )

  private def record(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val names      = PublicOutputNames.of(meta.properties)
    val partitions = DeltaTableVersion.requireSnapshot(spark, meta.location).metadata.partitionColumns
    val binding =
      prepare(spark, meta, None, spark.table(sqlIdent(meta.name)).schema, names, partitions) - OrderedBacking
    OpenIvmStateSync.checkWriter(spark)
    MvCatalog.updateProperties(spark, meta.name, meta.properties ++ binding)
    OpenIvmStateSync.backupNow(spark)
    meta.copy(properties = meta.properties ++ binding)
  }

  def requiresCreate(spark: SparkSession, meta: MvMetadata): Boolean = {
    val props = meta.properties
    if (!props.contains(Table)) return false
    if (!recorded(meta)) return true
    val target = sibling(spark, meta)
    if (!MvCatalog.relationExists(spark, sqlIdent(target))) return true
    if (props.contains(EmptyStart) && DeltaLog.forTable(spark, new Path(props(Location))).update().version < 0L)
      return true
    val retired            = props.contains(RetiredOwner)
    val initialReplacement = replaces(props) && props.contains(InitialCut)
    if (!retired && !initialReplacement && (!props.contains(Takeover) || props.contains(Prior))) return false

    val log      = logFor(spark, target)
    val head     = StatementSnapshots.head(log)
    val attached = head.metadata.configuration.get(Owner).contains(generation(meta))
    if (!retired) {
      require(normalizePath(spark, log.dataPath) == props(Location), "Published table moved")
      require(head.metadata.id == props(Destination), "Published table changed Delta identity")
      require(
        attached || originalTakeover(props, head) || initialReplacement && !head.metadata.configuration.contains(Owner),
        "Takeover target changed before commit"
      )
    }
    !attached
  }

  private def originalTakeover(props: Map[String, String], head: Snapshot): Boolean =
    !head.metadata.configuration.contains(Owner) && props.get(Takeover).contains(s"${head.metadata.id}@${head.version}")

  def changesDestination(meta: MvMetadata, next: Map[String, String]): Boolean =
    meta.properties.filter(kv => Options(kv._1)) != next.filter(kv => Options(kv._1))

  private def replaces(props: Map[String, String]): Boolean = props.get(ReplaceRows).contains("true")

  def enablesReplacement(meta: MvMetadata, next: Map[String, String]): Boolean =
    meta.properties.contains(Table) && !meta.properties.contains(ReplaceRows) &&
      replaces(next) && !changesDestination(meta, next - ReplaceRows)

  private[commands] def sibling(spark: SparkSession, meta: MvMetadata): TableIdentifier =
    MvCatalog.qualifiedName(spark, meta.name).copy(table = meta.properties(Table))

  private def generation(meta: MvMetadata): String = meta.properties(MvMetadata.TargetDeltaTableIdKey)

  /** Refuses to take the destination of `meta` from another registered view that owns it or declared it before it
    * published there, as a handoff or a reclaim that stopped does: that view could never publish again. A handoff
    * guard releases the owner it names, and a view whose table was handed on since declares nothing.
    */
  private def requireUnclaimed(
      spark: SparkSession,
      meta: MvMetadata,
      own: String,
      path: String,
      owner: Option[String]
  ): Unit = {
    val released = meta.properties.contains(Previous)
    require(
      MvCatalog.noneRegistered(spark) { other =>
        def is(id: String) = other.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(id)
        def waits          = owner.forall(id => Seq(Prior, RetiredOwner).exists(other.properties.get(_).contains(id)))
        !is(own) && (if (owner.exists(is)) !released else intendsDestination(other, path) && waits)
      },
      "Cannot replace another publisher's table"
    )
  }

  def schemaMatches(table: TableIdentifier, expected: StructType, actual: StructType): Unit =
    require(
      DataType.equalsIgnoreNullability(expected, actual),
      s"Publication schema mismatch for $table: expected ${expected.sql}, found ${actual.sql}"
    )

  private def projectedSchema(written: StructType, stored: StructType): StructType =
    StructType(written.fields.map { field =>
      stored
        .find(old => old.name == field.name && DataType.equalsIgnoreNullability(old.dataType, field.dataType))
        .getOrElse(StructField(field.name, field.dataType))
    })

  private def initialize(
      txn: OptimisticTransaction,
      declaration: CreateMaterializedViewCommand,
      schema: StructType,
      id: String,
      props: Map[String, String]
  ): Seq[Action] = {
    val overrideKeys = clusterOverride(declaration.properties)
    val clusters     = overrideKeys.getOrElse(declaration.clusterColumns)
    val features =
      if (clusters.nonEmpty) ClusteredTableUtils.getTableFeatureProperties(props) else Map.empty[String, String]
    val partitions =
      if (overrideKeys.isDefined) Nil
      else declaration.partitionColumns.map(c => schema.fieldNames.find(_.equalsIgnoreCase(c)).getOrElse(c))
    txn.updateMetadata(
      Metadata(id = id, schemaString = schema.json, partitionColumns = partitions, configuration = props ++ features)
    )
    if (clusters.isEmpty) Nil
    else {
      val columns = clusters.map(c => ClusteringColumn(txn.metadata.schema, s"`${c.replace("`", "``")}`").physicalName)
      Seq(ClusteringMetadataDomain(columns).toDomainMetadata[ClusteringMetadataDomain])
    }
  }

  private def clusterOverride(props: Map[String, String]): Option[Seq[String]] =
    props.get(ClusterBy).map(_.split(",", -1).toSeq.map(_.trim))

  def backingClusterKeys(meta: MvMetadata): Seq[String] =
    backingClusterKeys(meta.properties, PublicOutputNames.of(meta.properties))

  def backingClusterKeys(properties: Map[String, String], names: PublicOutputNames): Seq[String] =
    clusterOverride(properties).getOrElse(Nil).map(names.physical)

  def orderedBacking(meta: MvMetadata): Boolean = meta.properties.contains(OrderedBacking)

  private def deltaProperties(props: Map[String, String]): Map[String, String] =
    DeltaConfigs.validateConfigurations(props.filter(_._1.toLowerCase(java.util.Locale.ROOT).startsWith("delta.")))

  private def needsRewrite(schema: StructType, stored: StructType): Boolean =
    !DataType.equalsIgnoreNullability(StructType(stored.fields.flatMap(f => schema.find(_.name == f.name))), stored)

  private def takeoverLayout(
      spark: SparkSession,
      head: Snapshot,
      schema: StructType,
      state: Map[String, String]
  ): (Metadata, Seq[String]) = {
    val proposed: Metadata = head.metadata.copy(configuration = state)
    def has(path: Seq[String]): Boolean =
      SchemaUtils.findNestedFieldIgnoreCase(schema, path, includeCollections = false).nonEmpty
    val parser = spark.sessionState.sqlParser
    val stats = StatisticsCollection
      .configuredDeltaStatsColumnSpec(proposed)
      .deltaStatsColumnNamesOpt
      .toSeq
      .flatten
      .map(_.nameParts)
      .filterNot(has)
    val configuration = state.filterNot { case (key, value) =>
      key.startsWith("delta.constraints.") &&
      parser.parseExpression(value).exists {
        case attr: UnresolvedAttribute => !has(attr.nameParts)
        case _                         => false
      }
    } ++ StatisticsCollection.dropDeltaStatsColumns(proposed, stats)
    val metadata = proposed.copy(
      schemaString = schema.json,
      partitionColumns = head.metadata.partitionColumns.flatMap(c => schema.fieldNames.find(_.equalsIgnoreCase(c))),
      configuration = configuration
    )
    val keys = ClusteringMetadataDomain
      .fromSnapshot(head)
      .toSeq
      .flatMap(_.clusteringColumns)
      .map(ClusteringColumnInfo(head.schema, _).logicalName)
      .filter(name => has(parser.parseMultipartIdentifier(name)))
    metadata -> keys
  }

  private def overwriteSchema(
      spark: SparkSession,
      txn: OptimisticTransaction,
      head: Snapshot,
      schema: StructType,
      state: Map[String, String]
  ): Seq[Action] = {
    val (metadata, keys) = takeoverLayout(spark, head, schema, state)
    txn.updateMetadataForTableOverwrite(metadata)
    ClusteringMetadataDomain.fromSnapshot(head).toSeq.flatMap { old =>
      val columns = keys.map(ClusteringColumn(txn.metadata.schema, _).physicalName)
      if (columns == old.clusteringColumns) Nil
      else Seq(ClusteringMetadataDomain(columns).toDomainMetadata[ClusteringMetadataDomain])
    }
  }

  private def logFor(spark: SparkSession, target: TableIdentifier): DeltaLog =
    DeltaTableVersion
      .registeredDeltaLogOption(spark, sqlIdent(target))
      .getOrElse(throw new IllegalStateException(s"Publication requires a registered plain Delta table $target"))

  private def plain(spark: SparkSession, meta: MvMetadata, head: Snapshot): Unit = {
    val id = head.metadata.id
    require(
      !DeltaSourcePolicy.isManaged(head.metadata, id, DeltaSourcePolicy.managedTargets(spark)),
      "Cannot publish into an engine-managed table"
    )
    require(
      !meta.sourceTables.exists(source =>
        DeltaTableVersion.deltaLogOption(spark, source).exists(StatementSnapshots.head(_).metadata.id == id)
      ),
      "Cannot publish into a source of the view"
    )
  }

  private def destinationPath(spark: SparkSession, target: TableIdentifier): Path =
    LakehouseRoots.managedTablesRoot(spark, target.database) match {
      case Some(_) => new Path(mvLocation(spark, target))
      case None    => new Path(spark.sessionState.catalog.defaultTablePath(target))
    }

  def destinationLock(spark: SparkSession, name: TableIdentifier, table: String): String = {
    val target = MvCatalog.qualifiedName(spark, name).copy(table = table)
    deltaPathLockKey(normalizePath(spark, destinationPath(spark, target)))
  }

  def prepare(
      spark: SparkSession,
      meta: MvMetadata,
      old: Option[MvMetadata],
      physical: StructType,
      names: PublicOutputNames,
      partitionColumns: Seq[String]
  ): Map[String, String] = {
    if (!meta.properties.contains(Table)) return Map.empty
    val target    = sibling(spark, meta)
    val props     = meta.properties
    val expected  = StructType(physical.fields.map(f => f.copy(name = names.publicName(f.name))))
    val tablePath = destinationPath(spark, target)
    val path      = normalizePath(spark, tablePath)
    require(path != normalizePath(spark, meta.location), "Publication destination aliases its backing table")
    val binding = Map(Location -> path) ++
      (if (props.contains(ClusterBy)) Map(OrderedBacking -> "true") else Map.empty[String, String])
    if (
      old.isEmpty && !props.contains(Takeover) && !props.contains(Previous) &&
      !(replaces(props) && MvCatalog.relationExists(spark, sqlIdent(target)))
    ) {
      require(
        !MvCatalog.relationExists(spark, sqlIdent(target)) && ReservedCreate.emptyTarget(spark, tablePath),
        s"Refusing existing publication destination $target without an explicit takeover"
      )
      clusterOverride(props) match {
        case Some(keys) => validateDestinationLayout(expected, Nil, keys.map(Seq(_)), deltaProperties(props), spark)
        case None if partitionColumns.nonEmpty =>
          DeltaOptionsAccess.validatePartitions(expected, partitionColumns.map(names.publicName))
        case None => ()
      }
      val source = DeltaTableVersion.requireSnapshot(spark, meta.location)
      requireUnclaimed(spark, meta, source.metadata.id, path, None)
      binding ++ Map(
        Destination -> UUID.randomUUID().toString,
        InitialCut  -> s"${source.metadata.id}@${source.version}",
        EmptyStart  -> "true"
      )
    } else {
      val log  = logFor(spark, target)
      val head = log.update()
      require(normalizePath(spark, log.dataPath) == path, s"Unexpected publication location for $target")
      plain(spark, meta, head)
      val id    = head.metadata.id
      val owner = head.metadata.configuration.get(Owner)
      if (old.nonEmpty || !replaces(props)) schemaMatches(target, expected, head.metadata.schema)
      if (old.isEmpty)
        requireUnclaimed(spark, meta, DeltaTableVersion.requireSnapshot(spark, meta.location).metadata.id, path, owner)
      val prior = old match {
        case Some(view) =>
          requireRecorded(view)
          require(!changesDestination(view, props), "Replacement changes publication destination")
          verify(view, head, publicationVersion(head))
          Some(generation(view))
        case None if props.contains(Previous) =>
          require(owner.exists(o => props(Previous) == s"$o@$id@${head.version}"), "Publisher handoff guard differs")
          continuous(publicationVersion(head))
          owner
        case None =>
          if (!replaces(props))
            require(
              owner.isEmpty && props.get(Takeover).contains(s"$id@${head.version}"),
              "Takeover requires the original unowned Delta UUID@version"
            )
          val changing = !DataType.equalsIgnoreNullability(expected, head.metadata.schema)
          val rewrite  = changing && needsRewrite(expected, head.metadata.schema)
          val state    = head.metadata.configuration ++ deltaProperties(props)
          if (owner.nonEmpty || (changing && !rewrite))
            PublishedChanges.requireExact(spark, head.metadata.copy(configuration = state), expected)
          if (changing) {
            val (metadata, keys) = takeoverLayout(spark, head, projectedSchema(expected, head.metadata.schema), state)
            if (metadata.partitionColumns.nonEmpty)
              DeltaOptionsAccess.validatePartitions(metadata.schema, metadata.partitionColumns)
            if (keys.nonEmpty)
              validateDestinationLayout(
                metadata.schema,
                Nil,
                keys.map(spark.sessionState.sqlParser.parseMultipartIdentifier),
                metadata.configuration,
                spark
              )
          }
          val source = DeltaLog.forTable(spark, new Path(meta.location)).update()
          if (!replaces(props))
            parity(
              RefreshPolicyTransition.publicSnapshot(spark, meta, expected, names, source.version),
              LocatedReplace.read(spark, path, head)
            )
          require(
            log.update().version == head.version && log.update().metadata.id == id,
            "Takeover target changed during parity check"
          )
          return binding ++ Map(Destination -> id, InitialCut -> s"${source.metadata.id}@${source.version}") ++
            owner.map(RetiredOwner -> _)
      }
      binding + (Destination -> id) ++ prior.map(Prior -> _)
    }
  }

  private def parity(a: DataFrame, b: DataFrame): Unit = {
    // The copy must agree on the same bits that a later signed delete will look up, including signed zero.
    def keys(rows: DataFrame): DataFrame = rows.select(rows.schema.fields.toSeq.map(CdfNetChangeGrouping.key): _*)
    val expected                         = keys(a)
    val actual                           = keys(b)
    require(
      WideConstraints.planning(expected)(expected.exceptAll(actual).isEmpty && actual.exceptAll(expected).isEmpty),
      "Takeover row parity failed (EXCEPT ALL); original retained"
    )
  }

  private def displacedPublication(head: Snapshot, expected: Long): Option[Long] =
    DeltaSourceChanges.publicationAfterMaintenance(head.deltaLog, expected, head.version).collect {
      case (version, metadata)
          if metadata.id == head.metadata.id &&
            Seq(Owner, Cut, Receipt, Stamp)
              .forall(key => metadata.configuration.get(key) == head.metadata.configuration.get(key)) &&
            DeltaInputRefresh.provesMaintenance(head.deltaLog, version, head) =>
        version
    }

  private def publicationVersion(head: Snapshot): Option[Long] =
    head.metadata.configuration.get(Receipt).flatMap(v => scala.util.Try(v.toLong).toOption).flatMap { expected =>
      if (DeltaInputRefresh.provesMaintenance(head.deltaLog, expected, head)) Some(expected)
      else displacedPublication(head, expected)
    }

  private def continuous(receipt: Option[Long]): Unit =
    require(
      receipt.nonEmpty,
      "Published table changed outside OpenIVM; automatic reconciliation requires openivm.publish.replace=true"
    )

  private def verify(meta: MvMetadata, head: Snapshot, receipt: => Option[Long]): Unit = {
    require(
      head.metadata.id == meta
        .properties(Destination) && head.metadata.configuration.get(Owner).contains(generation(meta)),
      "Publication ownership differs; retry the original CREATE IF NOT EXISTS before refreshing; " +
        "automatic reconciliation requires openivm.publish.replace=true"
    )
    continuous(receipt)
  }

  private def replaceable(
      spark: SparkSession,
      meta: MvMetadata,
      head: Snapshot,
      retired: Option[String] = None
  ): Unit = {
    plain(spark, meta, head)
    val owner = head.metadata.configuration.get(Owner)
    retired.foreach { id =>
      require(
        owner.contains(id) && head.metadata.id == meta.properties(Destination),
        "Publication takeover target changed after CREATE"
      )
    }
    require(
      owner.forall(o => o == generation(meta) || retired.contains(o)),
      "Cannot replace another publisher's table"
    )
    validateCatalogRegistration(
      spark,
      sibling(spark, meta),
      meta.properties(Location),
      requireExists = true,
      expectedTableId = Some(head.metadata.id)
    )
  }

  def pendingHandoff(spark: SparkSession, meta: MvMetadata): Boolean =
    meta.properties.get(Prior).exists { prior =>
      logFor(spark, sibling(spark, meta)).update().metadata.configuration.get(Owner).contains(prior)
    }

  def beforeRefresh(spark: SparkSession, meta: MvMetadata): Unit = {
    strict(spark)
    requireRecorded(meta)
    val log = logFor(spark, sibling(spark, meta))
    require(normalizePath(spark, log.dataPath) == meta.properties(Location), "Published table moved")
    val head = StatementSnapshots.head(log)
    if (replaces(meta.properties) && meta.properties.contains(InitialCut))
      require(
        head.metadata.configuration.get(Owner).contains(generation(meta)),
        "Initial publication is incomplete; retry CREATE before REFRESH"
      )
    if (replaces(meta.properties)) replaceable(spark, meta, head) else verify(meta, head, publicationVersion(head))
    val schema =
      if (StatementSnapshots.remembers) StatementRelations.table(spark, sqlIdent(meta.name)).schema
      else spark.table(sqlIdent(meta.name)).schema
    schemaMatches(sibling(spark, meta), schema, head.metadata.schema)
  }

  def publish(
      spark: SparkSession,
      name: TableIdentifier,
      declaration: Option[CreateMaterializedViewCommand],
      refreshId: String,
      rebuild: Boolean,
      expected: Option[MvMetadata] = None
  ): Unit = {
    val creating = declaration.nonEmpty
    def registration = expected
      .orElse(MvCatalog.lookupForRelation(spark, name))
      .filter(_.properties.contains(Table))
      .getOrElse(throw new IllegalStateException(s"Missing publisher registration for $name"))
    MaterializedViewLifecycle.requireFeatureLevel(registration)
    // REFRESH refuses this view until it is published, so finish its stopped refresh here.
    if (declaration.exists(_.ifNotExists)) {
      val live = registration
      if (!recorded(live) && MvStateLag.unacknowledged(spark, live).nonEmpty)
        RefreshMaterializedViewCommand(name, onCompleted = Some(_ => ())).run(spark)
    }
    val found = registration
    if (FeatureGate.stateSyncAsyncEnabled(spark)) OpenIvmStateSync.backupNow(spark)
    val destination =
      found.properties.get(Location).fold(destinationLock(spark, name, found.properties(Table)))(deltaPathLockKey)
    RefreshMutex.withLocks(mvLockKeys(spark, name, Some(found)) :+ destination) {
      var meta = MvCatalog
        .lookupForRelation(spark, name)
        .filter(_ == found)
        .getOrElse(throw new IllegalStateException(s"Publisher $name was replaced"))
      val enabling = declaration.exists(cmd => cmd.ifNotExists && enablesReplacement(meta, cmd.properties))
      declaration.filter(_.ifNotExists).foreach { cmd =>
        val original = if (enabling) cmd.copy(properties = cmd.properties - ReplaceRows) else cmd
        require(
          MaterializedViewReplacement
            .sameStatement(spark, original, meta, declaring = false) && cmd.refreshPolicy == meta.refreshPolicy,
          "Publication retry differs from the original CREATE"
        )
        if (enabling) MaterializedViewReplacement.requireEquivalent(spark, original, meta)
        if (!recorded(meta)) meta = record(spark, meta)
      }
      val props        = if (enabling) meta.properties + (ReplaceRows -> "true") else meta.properties
      val target       = sibling(spark, meta)
      val path         = props(Location)
      val log          = DeltaLog.forTable(spark, new Path(path))
      val head         = StatementSnapshots.head(log)
      val owner        = generation(meta)
      val state        = head.metadata.configuration
      val fresh        = head.version < 0L
      val emptyStart   = props.contains(EmptyStart)
      val attached     = !fresh && state.get(Owner).contains(owner)
      val retired      = if (creating && !attached) props.get(RetiredOwner) else None
      lazy val receipt = publicationVersion(head)
      val retake = replaces(props) && !fresh &&
        !state.get(Owner).exists(o => props.get(Prior).contains(o)) &&
        (head.metadata.id != props(Destination) || !attached || receipt.isEmpty)
      val first  = !attached && props.get(Prior).isEmpty && props.contains(Takeover)
      val source = StatementSnapshots.head(DeltaLog.forTable(spark, new Path(meta.location)))
      MaterializedViewLifecycle.requireRegisteredGeneration(spark, name, meta, source)
      val acknowledged = MvStateLag.readVersion(meta, source)
      val registered =
        if (meta.usesBackingDataTable) None else DeltaTableVersion.catalogTable(spark, sqlIdent(name))
      val schema = registered
        .filter(table =>
          table.provider.exists(_.equalsIgnoreCase("delta")) &&
            normalizePath(spark, new Path(table.location)) == normalizePath(spark, source.deltaLog.dataPath)
        )
        .map(table => source.deltaLog.createRelation(Nil, Some(source), Some(table)).schema)
        .getOrElse {
          if (StatementSnapshots.remembers) StatementRelations.table(spark, sqlIdent(name)).schema
          else spark.table(sqlIdent(name)).schema
        }
      val reclaim       = creating && retake && !attached && props.contains(InitialCut)
      val schemaChange  = reclaim && !DataType.equalsIgnoreNullability(schema, head.metadata.schema)
      val rewriteSchema = schemaChange && needsRewrite(schema, head.metadata.schema)
      lazy val managed = emptyStart && LakehouseRoots.managedTablesRoot(spark, target.database).nonEmpty &&
        normalizePath(spark, new Path(mvLocation(spark, target))) == path
      def unclaimed =
        unclaimedCreateData(
          spark,
          target,
          target,
          path,
          includeNested = true,
          discovery = if (managed) discoveredFirstCommit(spark, target, path) else None
        )
      if (fresh) {
        CommandConcurrencyInjection.beforeFirstPublication.value.foreach(_())
        require(
          creating && !first && !props
            .contains(Prior) && retired.isEmpty && props.get(InitialCut).contains(s"$owner@${source.version}") &&
            unclaimed &&
            ReservedCreate
              .firstCommitTemps(spark, log.dataPath, managed, allowStagedData = emptyStart)
              .exists(count => emptyStart || count == 0),
          s"Missing publication destination $target"
        )
      } else {
        require(retake || head.metadata.id == props(Destination), "Published table changed Delta identity")
        if (schemaChange) {
          require(head.metadata.id == props(Destination), "Publication takeover target changed Delta identity")
          require(props(InitialCut) == s"$owner@${source.version}", "Publication backing cut changed after CREATE")
        } else schemaMatches(target, schema, head.metadata.schema)
        if (retake) replaceable(spark, meta, head, retired)
        else if (attached) verify(meta, head, receipt)
        else if (first)
          require(
            creating && originalTakeover(props, head) &&
              props.get(InitialCut).contains(s"$owner@${source.version}"),
            "Takeover target changed before commit"
          )
        else {
          require(
            creating && state.get(Owner).exists(o => props.get(Prior).contains(o)),
            "Publisher handoff lost ownership"
          )
          if (props.contains(Previous) && props(Previous).startsWith(props(Prior) + "@"))
            require(
              props(Previous) == s"${props(Prior)}@${head.metadata.id}@${head.version}",
              "Publisher handoff version changed"
            )
          continuous(receipt)
        }
        if (
          !attached || !creating || props.contains(Takeover) || props.contains(Prior) ||
          MvCatalog.relationExists(spark, sqlIdent(target))
        )
          validateCatalogRegistration(
            spark,
            target,
            path,
            requireExists = true,
            expectedTableId = Some(if (retake) head.metadata.id else props(Destination))
          )
      }
      if (declaration.exists(_.ifNotExists) && attached && !enabling && source.version > acknowledged) return
      require(source.version == acknowledged, "Publication requires an acknowledged backing cut")
      if (enabling) {
        require(!fresh, "Complete the original publication before enabling replacement")
        OpenIvmStateSync.checkWriter(spark)
        MvCatalog.updateProperties(spark, meta.name, props - InitialCut - EmptyStart)
        OpenIvmStateSync.backupNow(spark)
        return
      }
      if (retake && declaration.exists(_.ifNotExists) && !props.contains(InitialCut)) return
      val previous = if (attached && !retake) state(Cut).toLong else -1L
      require(previous <= source.version, "Published cut is ahead of the restored view")
      def unchanged(snapshot: Snapshot, version: Long): Boolean =
        try
          version == snapshot.version ||
            DeltaCommitClassifier.maintenanceCovers(snapshot.deltaLog, version, snapshot.version)
        catch { case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) => false }
      lazy val sourceUnchanged = unchanged(source, previous)
      def recent(snapshot: Snapshot, version: Long): Boolean =
        if (version == snapshot.version) true
        else if (snapshot.logSegment.checkpointProvider.version > version) false
        else {
          val retention = Seq(DeltaConfigs.LOG_RETENTION, DeltaConfigs.TOMBSTONE_RETENTION)
            .map(config => DeltaConfigs.getMilliSeconds(config.fromMetaData(snapshot.metadata)))
            .min
          val log  = snapshot.deltaLog
          val file = new Path(log.logPath, f"$version%020d.json")
          try
            file.getFileSystem(log.newDeltaHadoopConf()).getFileStatus(file).getModificationTime >=
              System.currentTimeMillis() - retention / 2L
          catch { case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) => false }
        }
      // Advance before retention expires or checkpoints permit cleanup, and seal displaced receipts at their own commit.
      if (
        !creating && !rebuild && attached && !retake && sourceUnchanged &&
        recent(source, previous) && receipt.exists(version =>
          state.get(Receipt).contains(version.toString) && recent(head, version) && unchanged(head, version)
        ) &&
        !((replaces(props) || emptyStart) && props.contains(InitialCut))
      ) {
        // A previous attempt can have committed the receipt but stopped before invalidating cached readers.
        spark.catalog.refreshByPath(path)
        return
      }
      if (!creating || !attached || retake || previous != source.version) {
        val text          = schema.exists(_.dataType == StringType) && PublishedChanges.comparable(schema)
        val textCertified = text && exactTextAt(log, receipt.map(_.toString))
        // A legacy refresh can leave both raw and normalized copies, so locating a matching delete proves nothing.
        val reconcileText =
          text && !textCertified && previous >= 0L && previous < source.version && !sourceUnchanged && !rebuild
        val stamp = Map(
          Owner   -> owner,
          Cut     -> source.version.toString,
          Receipt -> (head.version + 1).toString,
          Stamp   -> refreshId
        ) ++ (if (first || retake) Some(Original -> head.version.toString) else None) ++
          (if (retake) Some("openivm.publication.reason" -> "replace_takeover") else None)
        lazy val rows =
          RefreshPolicyTransition.publicSnapshot(spark, meta, schema, PublicOutputNames.of(props), source.version)
        val txn = new OptimisticTransaction(log, None, head)
        txn.readWholeTable()
        // Use the declaration, not the backing table's engine-managed properties.
        val declared = declaration.fold(Map.empty[String, String]) { cmd =>
          if (fresh || reclaim) deltaProperties(cmd.properties)
          else if (!attached)
            deltaProperties(cmd.properties.filter { case (key, _) =>
              key.equalsIgnoreCase("delta.autoOptimize.autoCompact") ||
              key.equalsIgnoreCase("delta.autoOptimize.optimizeWrite")
            })
          else Map.empty
        }
        val configuration = state ++ declared ++ stamp
        val layout =
          if (fresh) initialize(txn, declaration.get, rows.schema, props(Destination), configuration)
          else if (rewriteSchema)
            overwriteSchema(spark, txn, head, projectedSchema(rows.schema, head.metadata.schema), configuration)
          else {
            val schemaString =
              if (schemaChange) projectedSchema(rows.schema, head.metadata.schema).json
              else head.metadata.schemaString
            txn.updateMetadata(head.metadata.copy(schemaString = schemaString, configuration = configuration))
            Nil
          }
        val actions: Seq[Action] =
          if (first || sourceUnchanged) Nil
          else if (fresh) layout ++ write(txn, rows)
          else if (rewriteSchema) layout ++ replace(txn, rows)
          else if (retake)
            PublishedChanges.actions(
              spark,
              meta,
              source,
              -1L,
              txn,
              schema,
              rows,
              exactFeed = retired.nonEmpty || schemaChange
            )
          else if (!attached || rebuild) replace(txn, rows)
          else if (reconcileText)
            PublishedChanges.actions(spark, meta, source, -1L, txn, schema, rows, exactFeed = true)
          else PublishedChanges.actions(spark, meta, source, previous, txn, schema, rows)
        OpenIvmStateSync.checkWriter(spark)
        if (!fresh)
          validateCatalogRegistration(
            spark,
            target,
            path,
            requireExists = true,
            expectedTableId = Some(if (retake) head.metadata.id else props(Destination))
          )
        val current = source.deltaLog.update()
        require(
          current.metadata.id == owner && current.version == source.version,
          "Publisher backing table changed before commit"
        )
        CommandConcurrencyInjection.publicationCommit(committed = false)
        if (fresh) {
          require(unclaimed, s"Publication destination was claimed: $target")
          requireUnclaimed(spark, meta, owner, path, None)
        }
        if (creating && !fresh && !attached && (retake || first || props.contains(Previous)))
          requireUnclaimed(spark, meta, owner, path, state.get(Owner))
        if (retake) {
          val latest = log.update()
          require(
            latest.metadata.id == head.metadata.id && latest.version == head.version,
            "Publication takeover target changed before commit"
          )
          if (head.metadata.id != props(Destination)) {
            meta = meta.copy(properties = props + (Destination -> head.metadata.id))
            MvCatalog.updateProperties(spark, meta.name, meta.properties)
            OpenIvmStateSync.backupNow(spark)
          }
          replaceable(spark, meta, head, retired)
        }
        val net =
          first || fresh || PublishedChanges.comparable(schema) && attached && !retake && !rebuild
        val tag       = if (net) DeltaSourceChanges.NetPublication else DeltaSourceChanges.WholePublication
        val exactText = text && (fresh || textCertified || reconcileText)
        val operation = DeltaOperations.Write(
          SaveMode.Overwrite,
          Some(txn.metadata.partitionColumns),
          userMetadata = Some(
            (Seq(if (exactText) tag + ExactTextTag else tag) ++
              spark.conf.getOption(DeltaCommitClassifier.CommitUserMetadataKey)).mkString(";")
          )
        )
        val version = RefreshProfile.timeObservedActiveStep("publish_commit") {
          txn.commit(actions, operation)
        }
        CommandConcurrencyInjection.publicationCommit(committed = true)
        if (version != head.version + 1L) {
          val committed = log.update()
          require(
            committed.metadata.id == txn.metadata.id &&
              stamp.forall { case (key, value) => committed.metadata.configuration.get(key).contains(value) } &&
              displacedPublication(committed, head.version + 1L).contains(version),
            "Publication version changed during commit"
          )
        }
        spark.catalog.refreshByPath(path)
      }
      if (creating && !MvCatalog.relationExists(spark, sqlIdent(target)))
        spark.sql(createCatalogRegistrationSql(target, path))
      validateCatalogRegistration(
        spark,
        target,
        path,
        requireExists = true,
        expectedTableId = Some(meta.properties(Destination))
      )
      if ((replaces(props) || emptyStart) && props.contains(InitialCut)) {
        MvCatalog.updateProperties(spark, meta.name, meta.properties - InitialCut - EmptyStart - RetiredOwner)
        OpenIvmStateSync.backupNow(spark)
      }
    }
  }

  // Delta converts empty text to a NULL partition. Validate in the write plan, before the conversion, without
  // scanning the input a second time. The public table can be partitioned differently from its backing table.
  private def checkedPartitions(metadata: Metadata, rows: DataFrame): DataFrame = {
    import org.apache.spark.sql.functions.{col, encode, lit, raise_error, when}
    metadata.partitionSchema.fields.foldLeft(rows) { (data, field) =>
      if (field.dataType != StringType) data
      else {
        val value   = col(s"`${field.name.replace("`", "``")}`")
        val invalid = value.isin("", "__HIVE_DEFAULT_PARTITION__") || value.cast("binary") =!= encode(value, "UTF-8")
        data.filter(
          when(invalid, raise_error(lit(s"Cannot preserve public partition ${field.name} in Delta")))
            .otherwise(lit(true))
        )
      }
    }
  }

  def write(txn: OptimisticTransaction, rows: DataFrame): Seq[Action] =
    RefreshProfile.timeObservedActiveStep("publish_write") {
      val options = txn.metadata.configuration.get("delta.parquet.vorder.enabled").map { enabled =>
        new DeltaOptions(Map("parquet.vorder.enabled" -> enabled), rows.sparkSession.sessionState.conf)
      }
      ShuffleSizing.withSized(rows.sparkSession, ShuffleSizing.inputBytes(rows.queryExecution.analyzed)) {
        txn.writeFiles(checkedPartitions(txn.metadata, rows), options)
      }
    }

  def replace(txn: OptimisticTransaction, rows: => DataFrame): Seq[Action] = {
    DeltaLog.assertRemovable(txn.snapshot)
    txn.filterFiles().map(_.remove) ++ write(txn, rows)
  }
}
