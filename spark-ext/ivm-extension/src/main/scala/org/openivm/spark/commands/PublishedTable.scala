package org.openivm.spark.commands

import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata}
import org.apache.spark.sql.types.{DataType, StringType, StructType}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  PublicOutputNames
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.StreamingTableMetadata.normalizePath

/** The MV catalog records the intended destination before any publication. The destination's own Delta
  * commit acknowledges the exact backing generation and version it contains, never an intermediate write.
  */
private[commands] object PublishedTable {
  import MvCommandHelper._

  val Table                = "openivm.publish.table"
  private val Takeover     = "openivm.publish.takeover"
  private val Previous     = "openivm.publish.previous"
  private val ReplaceRows  = "openivm.publish.replace"
  private val Options      = Set(Table, Takeover, Previous, ReplaceRows)
  private val Prefix       = "_ivm_publish_"
  private val Destination  = Prefix + "id"
  private val Location     = Prefix + "path"
  private val Prior        = Prefix + "prior"
  private val InitialCut   = Prefix + "initial_cut"
  private val RetiredOwner = Prefix + "retired_owner"
  private val Owner        = "openivm.publication.generation"
  private val Cut          = "openivm.publication.version"
  private val Receipt      = "openivm.publication.commit"
  private val ExactTextTag = ";text=exact-v1"
  private val Stamp        = "openivm.publication.refreshId"
  private val Original     = "openivm.publication.originalVersion"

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

  def requiresCreate(spark: SparkSession, meta: MvMetadata): Boolean = {
    val props = meta.properties
    if (!props.contains(Table)) return false
    val target = sibling(spark, meta)
    if (!MvCatalog.relationExists(spark, sqlIdent(target))) return true
    val retired = props.contains(RetiredOwner)
    if (!retired && (!props.contains(Takeover) || props.contains(Prior))) return false

    val log      = logFor(spark, target)
    val head     = log.update()
    val attached = head.metadata.configuration.get(Owner).contains(generation(meta))
    if (!retired) {
      require(normalizePath(spark, log.dataPath) == props(Location), "Published table moved")
      require(head.metadata.id == props(Destination), "Published table changed Delta identity")
      require(attached || originalTakeover(props, head), "Takeover target changed before commit")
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

  private def sibling(spark: SparkSession, meta: MvMetadata): TableIdentifier =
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
        DeltaTableVersion.deltaLogOption(spark, source).exists(_.update().metadata.id == id)
      ),
      "Cannot publish into a source of the view"
    )
  }

  def prepare(
      spark: SparkSession,
      meta: MvMetadata,
      old: Option[MvMetadata],
      physical: StructType,
      names: PublicOutputNames
  ): Map[String, String] = {
    if (!meta.properties.contains(Table)) return Map.empty
    val target   = sibling(spark, meta)
    val props    = meta.properties
    val expected = StructType(physical.fields.map(f => f.copy(name = names.publicName(f.name))))
    val tablePath = LakehouseRoots.managedTablesRoot(spark, target.database) match {
      case Some(_) => new Path(mvLocation(spark, target))
      case None    => new Path(spark.sessionState.catalog.defaultTablePath(target))
    }
    val path = normalizePath(spark, tablePath)
    require(path != normalizePath(spark, meta.location), "Publication destination aliases its backing table")
    val binding = Map(Location -> path)
    if (
      old.isEmpty && !props.contains(Takeover) && !props.contains(Previous) &&
      !(replaces(props) && MvCatalog.relationExists(spark, sqlIdent(target)))
    ) {
      require(
        !MvCatalog.relationExists(spark, sqlIdent(target)) && ReservedCreate.emptyTarget(spark, tablePath),
        s"Refusing existing publication destination $target without an explicit takeover"
      )
      val source = DeltaTableVersion.requireSnapshot(spark, meta.location)
      binding ++ Map(
        Destination -> UUID.randomUUID().toString,
        InitialCut  -> s"${source.metadata.id}@${source.version}"
      )
    } else {
      val log  = logFor(spark, target)
      val head = log.update()
      require(normalizePath(spark, log.dataPath) == path, s"Unexpected publication location for $target")
      schemaMatches(target, expected, head.metadata.schema)
      plain(spark, meta, head)
      val id    = head.metadata.id
      val owner = head.metadata.configuration.get(Owner)
      if (old.isEmpty)
        requireUnclaimed(spark, meta, DeltaTableVersion.requireSnapshot(spark, meta.location).metadata.id, path, owner)
      val prior = old match {
        case Some(view) =>
          require(!changesDestination(view, props), "Replacement changes publication destination")
          verify(view, head)
          Some(generation(view))
        case None if props.contains(Previous) =>
          require(owner.exists(o => props(Previous) == s"$o@$id@${head.version}"), "Publisher handoff guard differs")
          continuous(head)
          owner
        case None =>
          if (!replaces(props))
            require(
              owner.isEmpty && props.get(Takeover).contains(s"$id@${head.version}"),
              "Takeover requires the original unowned Delta UUID@version"
            )
          if (owner.nonEmpty) PublishedChanges.requireExact(spark, head, expected)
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
      expected.exceptAll(actual).isEmpty && actual.exceptAll(expected).isEmpty,
      "Takeover row parity failed (EXCEPT ALL); original retained"
    )
  }

  private def continuous(head: Snapshot): Unit = {
    val ack = head.metadata.configuration(Receipt).toLong
    require(
      DeltaInputRefresh.provesMaintenance(head.deltaLog, ack, head),
      "Published table changed outside OpenIVM; automatic reconciliation requires openivm.publish.replace=true"
    )
  }

  private def verify(meta: MvMetadata, head: Snapshot): Unit = {
    require(
      head.metadata.id == meta
        .properties(Destination) && head.metadata.configuration.get(Owner).contains(generation(meta)),
      "Publication ownership differs; retry the original CREATE IF NOT EXISTS before refreshing; " +
        "automatic reconciliation requires openivm.publish.replace=true"
    )
    continuous(head)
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
    val log = logFor(spark, sibling(spark, meta))
    require(normalizePath(spark, log.dataPath) == meta.properties(Location), "Published table moved")
    val head = log.update()
    if (replaces(meta.properties)) replaceable(spark, meta, head) else verify(meta, head)
    schemaMatches(sibling(spark, meta), spark.table(sqlIdent(meta.name)).schema, head.metadata.schema)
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
    val found = expected
      .orElse(MvCatalog.lookupForRelation(spark, name))
      .filter(_.properties.contains(Table))
      .getOrElse(throw new IllegalStateException(s"Missing publisher registration for $name"))
    if (FeatureGate.stateSyncAsyncEnabled(spark)) OpenIvmStateSync.backupNow(spark)
    RefreshMutex.withLocks(mvLockKeys(spark, name, Some(found))) {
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
      }
      val props    = if (enabling) meta.properties + (ReplaceRows -> "true") else meta.properties
      val target   = sibling(spark, meta)
      val path     = props(Location)
      val log      = DeltaLog.forTable(spark, new Path(path))
      val head     = log.update()
      val owner    = generation(meta)
      val state    = head.metadata.configuration
      val fresh    = head.version < 0L
      val attached = !fresh && state.get(Owner).contains(owner)
      val retired  = if (creating && !attached) props.get(RetiredOwner) else None
      val retake = replaces(props) && !fresh &&
        !state.get(Owner).exists(o => props.get(Prior).contains(o)) &&
        (head.metadata.id != props(Destination) || !attached ||
          !state
            .get(Receipt)
            .flatMap(v => scala.util.Try(v.toLong).toOption)
            .exists(v => DeltaInputRefresh.provesMaintenance(log, v, head)))
      val first  = !attached && props.get(Prior).isEmpty && props.contains(Takeover)
      val source = DeltaLog.forTable(spark, new Path(meta.location)).update()
      MaterializedViewLifecycle.requireRegisteredGeneration(spark, name, meta, source)
      val acknowledged = MvStateLag.readVersion(meta, source)
      val schema       = spark.table(sqlIdent(name)).schema
      if (fresh) {
        require(
          creating && !first && !props
            .contains(Prior) && retired.isEmpty && props.get(InitialCut).contains(s"$owner@${source.version}") &&
            !MvCatalog.relationExists(spark, sqlIdent(target)) &&
            ReservedCreate.emptyTarget(spark, log.dataPath),
          s"Missing publication destination $target"
        )
      } else {
        require(retake || head.metadata.id == props(Destination), "Published table changed Delta identity")
        schemaMatches(target, schema, head.metadata.schema)
        if (retake) replaceable(spark, meta, head, retired)
        else if (attached) verify(meta, head)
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
          continuous(head)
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
        MvCatalog.updateProperties(spark, meta.name, props - InitialCut)
        OpenIvmStateSync.backupNow(spark)
        return
      }
      if (retake && declaration.exists(_.ifNotExists) && !props.contains(InitialCut)) return
      val previous = if (attached && !retake) state(Cut).toLong else -1L
      require(previous <= source.version, "Published cut is ahead of the restored view")
      if (!creating || !attached || retake || previous != source.version) {
        val text          = schema.exists(_.dataType == StringType) && PublishedChanges.comparable(schema)
        val textCertified = text && exactTextAt(log, state.get(Receipt))
        // A legacy refresh can leave both raw and normalized copies, so locating a matching delete proves nothing.
        val reconcileText = text && !textCertified && previous >= 0L && previous < source.version && !rebuild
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
        if (fresh)
          txn.updateMetadata(Metadata(id = props(Destination), schemaString = rows.schema.json, configuration = stamp))
        else txn.updateMetadata(head.metadata.copy(configuration = state ++ stamp))
        val actions: Seq[Action] =
          if (first || previous == source.version) Nil
          else if (fresh) txn.writeFiles(rows)
          else if (retake)
            PublishedChanges.actions(spark, meta, source, -1L, txn, schema, rows, exactFeed = retired.nonEmpty)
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
        val version = txn.commit(actions, operation)
        CommandConcurrencyInjection.publicationCommit(committed = true)
        require(version == head.version + 1L, "Publication version changed during commit")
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
      if (replaces(props) && props.contains(InitialCut)) {
        MvCatalog.updateProperties(spark, meta.name, meta.properties - InitialCut - RetiredOwner)
        OpenIvmStateSync.backupNow(spark)
      }
    }
  }

  def replace(txn: OptimisticTransaction, rows: => DataFrame): Seq[Action] = {
    DeltaLog.assertRemovable(txn.snapshot)
    txn.filterFiles().map(_.remove) ++ txn.writeFiles(rows)
  }
}
