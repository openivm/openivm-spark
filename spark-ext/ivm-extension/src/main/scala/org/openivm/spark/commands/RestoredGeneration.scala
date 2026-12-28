package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  RewriteLineage,
  SessionCatalogLookup,
  StreamingDependencyCatalog
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableCascadeTarget, StreamingTableMetadata}

import scala.util.Try

/** Independent of the restored RocksDB generation. A receipt can release a stale row and authorize a fresh
  * external registration, never an adoption or dependency retirement. Only an explicit DROP deletes data on a
  * receipt: that of a sealed CREATE no row registers, once nothing else claims or reads it.
  */
private[commands] object RestoredGeneration {
  import MvCommandHelper._
  import StreamingTableMetadata.normalizePath

  private val json = new ObjectMapper()

  /** The session catalog as reads by a statement's or a row's name use it: a managed lakehouse refuses the schema
    * such a name spells in a direct lookup (#430).
    */
  private final class NamedLookups(spark: SparkSession) {
    def tableExists(id: TableIdentifier): Boolean           = SessionCatalogLookup.tableExists(spark, id)
    def getTableMetadata(id: TableIdentifier): CatalogTable = SessionCatalogLookup.getTableMetadata(spark, id)
    def getTempView(name: String)                           = spark.sessionState.catalog.getTempView(name)
  }

  final case class Registration(
      key: String,
      path: String,
      id: String,
      binding: String,
      backed: Boolean,
      wrapper: Option[String]
  ) {
    def seal: String = wrapper.fold(binding)(digest => s"$binding:$digest")
  }
  final case class Fresh(previous: Option[Registration])
  final case class Stale(meta: MvMetadata, old: StreamingTableCascadeTarget, live: Registration)

  private def registration(
      spark: SparkSession,
      name: TableIdentifier,
      backed: Boolean,
      except: Option[String] = None
  ): Option[Registration] = {
    val catalog = new NamedLookups(spark)
    val data    = if (backed) dataTableId(name) else name
    if (!catalog.tableExists(data)) return None
    val desc = catalog.getTableMetadata(data)
    if (desc.tableType != CatalogTableType.EXTERNAL || !desc.provider.exists(_.equalsIgnoreCase("delta"))) return None
    val path = normalizePath(spark, new Path(desc.location))
    for {
      log <- DeltaTableVersion.deltaLogOption(spark, path)
      snapshot = log.update()
      metadata = snapshot.metadata
      if !except.contains(metadata.id)
      if snapshot.version >= 0 && metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true")
      nonce       <- metadata.configuration.get(StreamingDependencyWitness.CreateKey)
      destination <- OpenIvmStateSync.publicationBinding(spark).destination
    } yield {
      val key = DeltaInputPlan.mvKey(spark, name)
      val fields = Array(
        key,
        destination,
        path,
        metadata.id,
        nonce,
        desc.owner,
        desc.createTime.toString,
        desc.identifier.unquotedString,
        backed.toString
      )
      val wrapper =
        if (!backed || !catalog.tableExists(name)) None
        else {
          val view = catalog.getTableMetadata(name)
          require(
            view.tableType == CatalogTableType.VIEW && view.viewText.nonEmpty,
            s"Changed public registration of ${sqlIdent(name)}"
          )
          val digest = CreateRecoveryProof.wrapperDigest(spark, name, view, desc, snapshot)
          Some(new String(digest, java.nio.charset.StandardCharsets.US_ASCII))
        }
      Registration(key, path, metadata.id, RewriteLineage.sha256Utf8(json.writeValueAsString(fields)), backed, wrapper)
    }
  }

  /** Only the producer knows that the new generation has no incoming edges and which row it replaced. */
  def record(
      spark: SparkSession,
      name: TableIdentifier,
      path: String,
      id: String,
      previous: Option[MvMetadata],
      select: Option[String]
  ): Unit =
    if (CreateRecoveryProof.supportsWrapper(spark, name)) {
      registration(spark, name, select.nonEmpty).foreach { live =>
        require(live.path == normalizePath(spark, path) && live.id == id, "Changed CREATE registration")
        select.foreach { sql =>
          val view = SessionCatalogLookup.getTableMetadata(spark, name)
          require(
            live.wrapper.isDefined && view.viewText.contains(sql) &&
              readDeltaPaths(spark.table(sqlIdent(name)).queryExecution.analyzed)
                .contains(Set(normalizeDeltaPath(new Path(path)))),
            "Changed public CREATE registration"
          )
        }
        StreamingDependencyWitness.sealRegistration(spark, live.seal, previous)
      }
    }

  def stale(spark: SparkSession, name: TableIdentifier): Option[Stale] = {
    if (!CreateRecoveryProof.supportsWrapper(spark, name)) return None
    val qualified = MvCatalog.qualifiedName(spark, name)
    for {
      meta <- MvCatalog
        .lookupStored(spark, qualified)
        .orElse(MvCatalog.lookupStored(spark, TableIdentifier(name.table)))
      if !meta.properties.contains(MaterializedViewReplacement.JournalKey)
      if meta.name.catalog
        .forall(_ == "spark_catalog") && StreamingDependencyWitness.storedSources(meta).exists(_.isEmpty)
      id   <- meta.properties.get(MvMetadata.TargetDeltaTableIdKey) if id.nonEmpty
      live <- registration(spark, qualified, meta.usesBackingDataTable, Some(id))
      old  <- StreamingDependencyWitness.staleRegistration(spark, meta, live.path, sealOf(spark, qualified, live))
    } yield Stale(meta, old, live)
  }

  /** The seal its CREATE recorded for `live`. A wrapper seal binds the Delta version CREATE loaded, which the
    * refreshes before a lost publication advanced with row changes only.
    */
  private def sealOf(spark: SparkSession, name: TableIdentifier, live: Registration): String =
    if (live.wrapper.isEmpty || StreamingDependencyWitness.registrationSealed(spark, live.seal)) live.seal
    else {
      def seal(digest: Array[Byte]) =
        s"${live.binding}:${new String(digest, java.nio.charset.StandardCharsets.US_ASCII)}"
      val catalog = new NamedLookups(spark)
      CreateRecoveryProof
        .refreshedWrapperDigest(
          spark,
          name,
          catalog.getTableMetadata(name),
          catalog.getTableMetadata(dataTableId(name)),
          DeltaTableVersion.requireSnapshot(spark, live.path)
        )(digest => StreamingDependencyWitness.registrationSealed(spark, seal(digest)))
        .fold(live.seal)(seal)
    }

  private def archive(live: Registration): String =
    json.writeValueAsString(Array("orphan-v1", live.key, live.path, live.id, live.binding))

  def release(spark: SparkSession, name: TableIdentifier, prior: Stale): Unit = {
    val old = prior.old
    if (
      stale(spark, name) != Some(prior) || StreamingDependencyCatalog.directChildren(spark, old.identity).nonEmpty ||
      new MaterializedCascadeSources(spark).childrenOf(old, unlinked = false).nonEmpty
    )
      throw new IllegalStateException(s"Cannot release changed or referenced materialized view ${sqlIdent(name)}")
    val live = prior.live
    val predecessor =
      json.writeValueAsString(Array("predecessor-v1", live.key, old.dataPath, old.deltaTableId, old.tableId))
    StreamingDependencyWitness.archiveRegistration(
      spark,
      old,
      live.path,
      live.id,
      archive(live),
      predecessor,
      live.wrapper
    )
    MvCatalog.removeStored(spark, prior.meta.name)
  }

  /** A name can outlive the cold driver and a second DROP. Never reopen either archived physical path. */
  def fresh(spark: SparkSession, name: TableIdentifier): Option[Fresh] = {
    if (!CreateRecoveryProof.supportsWrapper(spark, name)) return None
    val catalog = new NamedLookups(spark)
    val public  = catalog.tableExists(name)
    val backed  = !public || catalog.getTableMetadata(name).tableType == CatalogTableType.VIEW
    val data    = if (backed) dataTableId(name) else name
    if (catalog.tableExists(data)) {
      val desc = catalog.getTableMetadata(data)
      if (
        desc.storage.locationUri
          .forall(uri => !StreamingDependencyWitness.archivedPath(spark, normalizePath(spark, new Path(uri))))
      ) None
      else {
        val prior = registration(spark, name, backed)
          .filter { live =>
            StreamingDependencyWitness.archivedRegistration(spark, live.path, live.id, archive(live), live.wrapper)
          }
          .getOrElse(throw new IllegalStateException(s"Changed archived registration of ${sqlIdent(name)}"))
        Some(Fresh(Some(prior)))
      }
    } else if (
      !public && Seq(name, data)
        .exists(id => StreamingDependencyWitness.archivedPath(spark, normalizePath(spark, mvLocation(spark, id))))
    ) Some(Fresh(None))
    else None
  }

  def locks(spark: SparkSession, name: TableIdentifier, prior: Registration): Seq[String] = {
    val path = deltaPathLockKey(normalizeDeltaPath(new Path(prior.path)))
    if (prior.backed) Seq(path, metaName(dataTableId(MvCatalog.qualifiedName(spark, name)))) else Seq(path)
  }

  def requireRebind(spark: SparkSession, name: TableIdentifier, prior: Registration): Unit =
    if (!fresh(spark, name).contains(Fresh(Some(prior))) || MvCatalog.lookupForRelation(spark, name).isDefined)
      throw new IllegalStateException(s"Changed archived registration of ${sqlIdent(name)}")

  /** The stale row is durably gone before either DDL. A restart between them can still prove the external
    * backing independently; it cannot use that proof to remove a different public view.
    */
  def detachWrapper(spark: SparkSession, name: TableIdentifier, prior: Registration): Unit = {
    require(prior.backed)
    requireRebind(spark, name, prior)
    if (prior.wrapper.isDefined) spark.sql(s"DROP VIEW ${sqlIdent(name)}")
    requireRebind(spark, name, prior.copy(wrapper = None))
    spark.sql(s"DROP TABLE ${sqlIdent(dataTableId(name))}")
  }

  /** A materialized table that a fresh CREATE registered and sealed, but that no row names: its publication was
    * lost, for example with the driver, and the restored generation can even predate the DROP of the name's
    * previous view.
    */
  final case class Unpublished(name: TableIdentifier, live: Registration)

  def unpublished(spark: SparkSession, name: TableIdentifier): Option[Unpublished] = {
    if (!CreateRecoveryProof.supportsWrapper(spark, name)) return None
    val catalog   = new NamedLookups(spark)
    val qualified = MvCatalog.qualifiedName(spark, name).copy(catalog = None)
    if (name.database.isEmpty && catalog.getTempView(name.table).nonEmpty) return None
    if (!catalog.tableExists(qualified) || catalog.getTableMetadata(qualified).tableType == CatalogTableType.VIEW)
      return None
    // A row that claims this relation, or whose claim cannot be read, leaves the name to the ordinary DROP.
    if (Try(MvCatalog.lookupForRelation(spark, name).isDefined).getOrElse(true)) return None
    registration(spark, qualified, backed = false)
      .filter { live =>
        live.wrapper.isEmpty && !StreamingDependencyWitness.archivedPath(spark, live.path) &&
        Seq(qualified, TableIdentifier(qualified.table)).exists(id =>
          normalizePath(spark, mvLocation(spark, id)) == live.path
        ) && StreamingDependencyWitness.freshRegistration(spark, live.seal)
      }
      .map(Unpublished(qualified, _))
  }

  /** A restored row of the name whose own DROP deleted its data, while a relation no row claims holds the name. */
  private def shadowsRetired(spark: SparkSession, name: TableIdentifier): Boolean =
    CreateRecoveryProof.supportsWrapper(spark, name) &&
      Try(MvCatalog.lookupForRelation(spark, name).isEmpty).getOrElse(false) &&
      Seq(MvCatalog.qualifiedName(spark, name), TableIdentifier(name.table)).distinct
        .flatMap(MvCatalog.lookupStored(spark, _))
        .exists(StreamingDependencyWitness.retiredUnderRegistration(spark, _))

  /** Whether `name` can hold a lost CREATE that [[dropUnregistered]] removes. */
  def holdsUnregistered(spark: SparkSession, name: TableIdentifier): Boolean =
    unpublished(spark, name).isDefined || shadowsRetired(spark, name)

  /** Called under [[unpublishedLocks]] before a DROP resolves its root. A lost CREATE's sealed table, or its proven
    * wrapper over a restored row whose DROP completed, goes first, so that the DROP then releases that row. Any
    * other relation that a CREATE made there is refused rather than left behind a successful DROP.
    */
  def dropUnregistered(spark: SparkSession, name: TableIdentifier): Boolean =
    unpublished(spark, name) match {
      case Some(prior) =>
        dropUnpublished(spark, prior)
        true
      case None =>
        shadowsRetired(spark, name) && (CreateRecoveryProof.dropWrapper(spark, name) || {
          unregisteredData(spark, name).foreach { case (path, _) =>
            throw new IllegalStateException(
              s"Cannot prove ownership of unregistered materialized view ${sqlIdent(name)}: no seal from its CREATE " +
                "matches it. Nothing was modified. If it is the table your CREATE made, remove it with DROP TABLE " +
                s"and delete its data at $path, then run DROP MATERIALIZED VIEW IF EXISTS ${sqlIdent(name)} again"
            )
          }
          false
        })
    }

  def unpublishedLocks(spark: SparkSession, name: TableIdentifier): Seq[String] = {
    val full = MvCatalog.qualifiedName(spark, name)
    (CreateRecoveryProof.wrapperLocks(spark, name) ++ Seq(full, TableIdentifier(name.table)).flatMap { id =>
      Seq(metaName(id), deltaPathLockKey(normalizeDeltaPath(new Path(mvLocation(spark, id)))))
    }).distinct
  }

  /** Called under [[unpublishedLocks]]. Only the sealed table, unchanged while it is checked and with no reader, a
    * registered view or another relation at its location, is removed together with its data.
    */
  private def dropUnpublished(spark: SparkSession, prior: Unpublished): Unit = {
    val name = prior.name
    def check(ok: Boolean): Unit = if (!ok)
      throw new IllegalStateException(
        s"Cannot remove the unpublished materialized view ${sqlIdent(name)}: another relation, view or reader " +
          "uses its data. Remove that dependency and retry"
      )
    if (!unpublished(spark, name).contains(prior))
      throw new IllegalStateException(s"Changed unpublished registration of ${sqlIdent(name)}")
    val catalog            = new NamedLookups(spark)
    val desc               = catalog.getTableMetadata(name)
    val path               = new Path(desc.location)
    val conf               = spark.sessionState.newHadoopConf()
    def qualified(p: Path) = p.getFileSystem(conf).makeQualified(p).toUri.normalize()
    val location           = qualified(path)
    val target             = DeltaTableVersion.requireSnapshot(spark, path.toString)
    def unchanged(): Boolean = {
      val now = DeltaTableVersion.requireSnapshot(spark, path.toString)
      now.metadata.id == prior.live.id && now.version == target.version
    }
    val parent = StreamingTableCascadeTarget(
      "materialized",
      Seq(name.database.get, name.table),
      StreamingDependencyCatalog.materializedIdentity(metaName(name)),
      prior.live.path,
      prior.live.id,
      "",
      Nil
    )
    StreamingDependencyWitness.verify(spark, parent, Nil, Nil)
    val external = spark.sharedState.externalCatalog
    check(
      Seq(parent.identity, StreamingDependencyCatalog.materializedIdentity(name.table)).forall(identity =>
        StreamingDependencyCatalog.directChildren(spark, identity).isEmpty
      ) && new MaterializedCascadeSources(spark).childrenOf(parent, unlinked = false).isEmpty &&
        !MvCatalog.list(spark).exists(m => qualified(new Path(m.location)) == location) &&
        !external.listDatabases().exists { db =>
          external.listTables(db).exists { table =>
            !(db == desc.identifier.database.get && table == desc.identifier.table) &&
            external.getTable(db, table).storage.locationUri.exists(uri => qualified(new Path(uri)) == location)
          }
        }
    )
    check(catalog.getTableMetadata(name) == desc && unchanged())
    spark.sql(s"DROP TABLE ${sqlIdent(name)}")
    check(unchanged() && path.getFileSystem(conf).delete(path, true))
    DeltaLog.invalidateCache(spark, path)
    StreamingDependencyWitness.discardMaterializedCreate(spark, prior.live.path)
  }

  /** The data path of a relation at `name` that an OpenIVM CREATE made, as its CREATE marker or public-view markers
    * show, and whether a public view holds the name.
    */
  private def unregisteredData(spark: SparkSession, name: TableIdentifier): Option[(String, Boolean)] =
    if (
      !StreamingDependencyWitness.configured(spark) || spark.catalog.currentCatalog() != "spark_catalog" ||
      !name.catalog.forall(_ == "spark_catalog")
    ) None
    else
      Try {
        val catalog   = new NamedLookups(spark)
        val qualified = MvCatalog.qualifiedName(spark, name).copy(catalog = None)
        if ((name.database.isEmpty && catalog.getTempView(name.table).nonEmpty) || !catalog.tableExists(qualified)) None
        else {
          val desc = catalog.getTableMetadata(qualified)
          val view = desc.tableType == CatalogTableType.VIEW
          val data =
            if (!view) Some(desc)
            else if (
              desc.properties.contains(CreateRecoveryProof.Generation) ||
              desc.properties.contains(MvProjectionSource.CatalogProperty)
            ) Some(catalog.getTableMetadata(dataTableId(qualified)))
            else None
          data
            .map(table => normalizePath(spark, new Path(table.location)))
            .filter { path =>
              DeltaTableVersion
                .deltaLogOption(spark, path)
                .exists(_.update().metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true"))
            }
            .map(_ -> view)
        }
      }.toOption.flatten

  /** Refuses a relation at `name` that an OpenIVM CREATE made and no row registers, naming the command that recovers
    * it.
    */
  def requireRegistered(spark: SparkSession, name: TableIdentifier): Unit =
    unregisteredData(spark, name).foreach { case (path, _) => throw unregisteredError(spark, name, path) }

  private def unregisteredError(spark: SparkSession, name: TableIdentifier, path: String): IllegalStateException = {
    val ident     = sqlIdent(name)
    val published = MvCatalog.publishedName(spark, name)
    new IllegalStateException(
      // A name a managed lakehouse spells under its internal database is no lost publication.
      if (published != name)
        s"$ident names the materialized view ${sqlIdent(published)}, which OpenIVM registers under that name. " +
          s"Nothing was modified. Address it as ${sqlIdent(published)}"
      else if (StreamingDependencyWitness.archivedPath(spark, path))
        s"Materialized view $ident exists, but OpenIVM has no registration for it: DROP released the restored " +
          "registration of the view it replaced, and its own CREATE was never published, so its rows can be stale. " +
          s"Nothing was modified. Run CREATE for $ident again; it loads a fresh generation"
      else
        s"Materialized view $ident exists, but OpenIVM state has no registration for it: that state was restored " +
          "from before its CREATE was published, so its rows can be stale. Nothing was modified. Run " +
          s"DROP MATERIALIZED VIEW $ident, then CREATE it again"
    )
  }

  /** A CREATE that qualifies `name` past a bare row cannot reach a lost CREATE's relation at the bare location. */
  def requireQualifiable(spark: SparkSession, name: TableIdentifier): Unit =
    unregisteredData(spark, name).foreach { case (path, view) =>
      val full = MvCatalog.qualifiedName(spark, name)
      if (path != normalizePath(spark, mvLocation(spark, if (view) dataTableId(full) else full)))
        throw unregisteredError(spark, name, path)
    }

  /** Refuses the lookup failure of a restored row whose re-created successor [[stale]] proves, naming its remedy. */
  def releasable(spark: SparkSession, name: TableIdentifier, failure: Throwable): Throwable =
    if (Try(stale(spark, name).isDefined).getOrElse(false))
      new IllegalStateException(
        s"${String.valueOf(failure.getMessage).stripSuffix(".")}. OpenIVM state restored from before a DROP and " +
          s"re-CREATE of ${sqlIdent(name)} still registers the dropped view. Nothing was modified. Run " +
          s"DROP MATERIALIZED VIEW ${sqlIdent(name)} to release that registration, then CREATE it again",
        failure
      )
    else failure
}
