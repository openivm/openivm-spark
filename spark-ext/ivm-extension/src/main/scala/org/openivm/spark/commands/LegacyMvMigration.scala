package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  StreamingDependencyCatalog,
  StreamingDependencySource
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

/** One-time offline adoption of a complete, independently audited legacy CDF warehouse.
  * See STREAMING_TABLES.md for the required isolation and inventory contract.
  */
object LegacyMvMigration {
  import MvCommandHelper._
  import StreamingDependencyWitness.{CreateKey, SourcesKey}

  final case class View(
      name: String,
      location: String,
      deltaId: String,
      definitionId: String,
      parents: Set[String],
      publicViewSql: Option[String] = None
  )

  def migrate(spark: SparkSession, inventory: Set[View]): Unit = {
    val binding = OpenIvmStateSync.publicationBinding(spark)
    require(
      FeatureGate.enabled(spark) && !FeatureGate.deltaCatalogEnabled(spark) &&
        binding.destination.nonEmpty && !binding.guarded && !FeatureGate.stateSyncAsyncEnabled(spark),
      "MV migration requires enabled OpenIVM with synchronous RocksDB state sync"
    )
    val expected = inventory.map(v => v.name -> v).toMap
    require(
      expected.nonEmpty && expected.size == inventory.size && inventory.forall(v =>
        v.name.matches("[a-z][a-z0-9_]*") && v.parents.subsetOf(expected.keySet) && !v.parents.contains(v.name)
      ) &&
        inventory.map(_.deltaId).size == inventory.size,
      "Supply unique legacy MV generations and all direct parents"
    )
    val keys = inventory.toSeq.flatMap { v =>
      val path      = new Path(v.location)
      val qualified = path.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(path)
      Seq(
        v.name,
        s"default.${v.name}",
        deltaPathLockKey(normalizeDeltaPath(qualified)),
        deltaPathLockKey(StreamingTableMetadata.normalizePath(spark, path))
      )
    }
    RefreshMutex.withLocks(keys) {
      OpenIvmStateSync.maybeRestore(spark)
      val rows     = verify(spark, expected)
      val wrappers = rows.map(m => expected(m.name.table).publicViewSql.getOrElse(""))
      StreamingDependencyWitness.publishUpgrade(spark, rows, binding.destination.get, wrappers) {
        rows.foreach { row =>
          val current = MvCatalog.lookupStored(spark, row.name)
          if (!current.contains(row)) {
            require(
              current.contains(row.copy(properties = row.properties - SourcesKey)),
              s"MV '${row.name}' changed during migration"
            )
            MvCatalog.upsert(spark, row)
          }
        }
        OpenIvmStateSync.backupNowBound(spark, binding)
        require(
          OpenIvmStateSync.publicationBinding(spark) == binding &&
            verify(spark, expected) == rows && rows.forall(row =>
              MvCatalog.lookupStored(spark, row.name).contains(row)
            ),
          "MV migration inventory or destination changed during checkpoint"
        )
      }
    }
  }

  private def verify(spark: SparkSession, expected: Map[String, View]): Seq[MvMetadata] = {
    def path(value: String): String = StreamingTableMetadata.normalizePath(spark, value)
    val catalog                     = spark.sharedState.externalCatalog
    require(
      spark.catalog.currentCatalog() == "spark_catalog" && spark.catalog.currentDatabase == "default" &&
        catalog.listDatabases().toSet == Set("default") && spark.sessionState.catalog.getTempViewNames().isEmpty &&
        spark.conf.getOption("spark.openivm.managedTablesRoot").forall(_.trim.isEmpty) &&
        !StreamingDependencyCatalog.exists(spark),
      "Expected an isolated default warehouse with no streaming catalog"
    )
    val rows = MvCatalog.list(spark).sortBy(_.name.table)
    require(
      rows.map(_.name) == expected.keys.toSeq.sorted.map(TableIdentifier(_)),
      "Incomplete MV catalog or inventory"
    )
    def backing(m: MvMetadata) = if (m.usesBackingDataTable) dataTableId(m.name) else m.name
    val backingNames           = rows.map(m => backing(m).table).toSet
    val warehouse              = new Path(spark.conf.get("spark.sql.warehouse.dir"))
    val root                   = new Path(warehouse, "_ivm/views")
    val fs                     = root.getFileSystem(spark.sessionState.newHadoopConf())
    require(Set("file", "hdfs").contains(fs.getUri.getScheme), "MV migration requires atomic warehouse rename")
    require(
      fs.listStatus(root).map(_.getPath.getName).toSet == backingNames && backingNames.size == rows.size,
      "Unexpected or missing physical MV backing in warehouse"
    )
    val sources = rows.flatMap(_.sourceTables).toSet
    require(
      sources.forall(_.matches("default\\.[a-z][a-z0-9_]*")) &&
        catalog.listTables("default").toSet == (expected.keySet ++ backingNames ++ sources.map(
          _.stripPrefix("default.")
        )),
      "Unexpected or missing Spark registrations"
    )

    val generations = rows.map { m =>
      val v        = expected(m.name.table)
      val location = path(m.location)
      require(
        location == path(v.location) && location == path(mvLocation(spark, backing(m))) &&
          m.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(v.deltaId) && MvCatalog.mvIdentity(
            m
          ) == v.definitionId &&
          m.properties.contains(MvMetadata.CreateRefreshIdKey) && !m.properties.contains(
            MaterializedViewReplacement.JournalKey
          ) &&
          !m.properties.contains(DeltaSourcePolicy.Property) && !m.properties.contains(
            MvMetadata.DefinitionIdentityKey
          ) &&
          !m.properties.contains(PinRebindRepairRequiredKey) && !m.properties.contains(
            RefreshPolicyTransition.ViewPinVersionKey
          ) &&
          m.timeTravelPins.isEmpty && !hasPinnedOperationGuard(spark, m.name) &&
          MvCatalog.lookupForRelation(spark, m.name).contains(m),
        s"Unproved MV generation '${v.name}'"
      )
      val live = MaterializedViewLifecycle.liveOwnership(spark, m.name, m)
      require(
        live.owned && live.dataTableId.contains(v.deltaId) &&
          catalog.getTable("default", backing(m).table).tableType == CatalogTableType.EXTERNAL &&
          m.usesBackingDataTable == v.publicViewSql.isDefined &&
          catalog.getTable("default", v.name).viewText == v.publicViewSql,
        s"Missing or replaced MV '${v.name}'"
      )
      validateCatalogRegistration(spark, backing(m), location, requireExists = true, Some(v.deltaId))
      val log     = DeltaLog.forTable(spark, new Path(location))
      val created = log.getSnapshotAt(0L).metadata
      val props   = created.configuration
      require(
        created.id == v.deltaId && props.get(CreateRecoveryWatermarksMarker).contains("true") &&
          props.contains(CdfCreateSnapshots.Property) && !props.contains(CreateKey) &&
          !log.update().metadata.configuration.contains(CreateKey) && !m.properties.contains(CreateKey),
        s"Not a completed legacy CDF CREATE for '${v.name}'"
      )
      CdfCreateSnapshots.verifyRecovered(spark, props, m.sourceTables)
      v.name -> StreamingDependencySource(
        StreamingDependencyCatalog.materializedIdentity(v.name),
        location,
        v.deltaId,
        v.definitionId,
        formatVersion = 1
      )
    }.toMap

    rows.map { m =>
      val name = m.name.table
      val plan = spark.sessionState.executePlan(spark.sessionState.sqlParser.parseQuery(m.querySql)).analyzed
      val reads =
        readDeltaPaths(plan).getOrElse(throw new IllegalArgumentException(s"Unknown Delta reads for '$name'")).map(path)
      require(
        reads.nonEmpty && collectSourceSchemas(plan)._1.toSet == m.sourceTables.toSet &&
          reads == m.sourceTables.map { source =>
            val log = DeltaTableVersion
              .deltaLogOption(spark, source)
              .getOrElse(throw new IllegalArgumentException(s"Unresolved source '$source'"))
            val location = path(log.dataPath.toString)
            val metadata = log.update().metadata
            require(
              !metadata.configuration.contains(StreamingTableMetadata.OwnerMarkerKey) &&
                generations
                  .get(source.stripPrefix("default."))
                  .fold(
                    !metadata.configuration.contains(CreateRecoveryWatermarksMarker) &&
                      location == path(new Path(warehouse, source.stripPrefix("default.")).toString)
                  )(g => g.parentDeltaTableId == metadata.id && g.parentPath == location),
              s"Unproven source '$source'"
            )
            location
          }.toSet,
        s"Source bindings changed for '$name'"
      )
      val parents = generations.filter { case (_, source) => reads.contains(source.parentPath) }
      val recorded =
        readMvDependencyMap(m.properties).fold(reason => throw new IllegalArgumentException(reason), identity)
      require(
        parents.keySet == expected(name).parents && recorded.map(_.key).toSet == parents.keySet &&
          recorded.forall(d =>
            parents(d.key).parentPath == path(d.deltaLogDataPath) &&
              parents(d.key).parentDeltaTableId == d.deltaTableMetadataId
          ),
        s"Unproved parent set for '$name'"
      )
      val properties = StreamingDependencyWitness.sourceProperties(parents.values.toSeq)
      require(
        m.properties.get(SourcesKey).forall(_ == properties(SourcesKey)),
        s"Changed dependency evidence for '$name'"
      )
      m.copy(properties = m.properties ++ properties)
    }
  }
}
