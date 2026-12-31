package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Metadata, Protocol}
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvProjectionSource,
  OpenIvmCreateNotAdoptedException,
  RewriteLineage,
  SessionCatalogLookup,
  StreamingDependencyCatalog
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableCascadeTarget, StreamingTableMetadata}

import scala.util.Try

/** A failed first publication can leave a named Delta table without its MV catalog row.
  * The client hash and source watermarks alone do not say which query produced those rows.
  */
private[commands] final class CreateRecoveryProof(
    spark: SparkSession,
    command: CreateMaterializedViewCommand,
    plan: LogicalPlan,
    fingerprint: String,
    location: String,
    backed: Boolean
) {
  private val path = new Path(location, if (backed) "_openivm-backed-create-v1" else "_openivm-direct-create-v1")
  private val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())

  private def digest(target: Snapshot, views: String): Array[Byte] = {
    val sample = target.metadata.configuration.contains(AnyRowsLimit.Property)
    val declaration =
      if (!sample) views
      else {
        val token   = target.metadata.configuration(CreateCommitReceipt.TokenKey)
        val receipt = CreateCommitReceipt.read(spark, target.deltaLog.dataPath.toString, token)
        require(receipt.tableId == target.metadata.id && receipt.commits.size.toLong == target.version + 1)
        CreateRecoveryProof.json.writeValueAsString(Array(views, receipt.commits.mkString(":")))
      }
    definitionDigest(
      if (sample) fs.makeQualified(new Path(location)).toString else target.deltaLog.dataPath.toString,
      target.metadata.id,
      target.version,
      target.metadata.configuration,
      declaration
    )
  }

  // Promote the committed sample and this declaration/commit-chain proof in the same no-overwrite rename.
  def recordStagedSample(target: Snapshot): Unit = {
    require(target.metadata.configuration.contains(AnyRowsLimit.Property))
    val views =
      RefreshEvidence.viewDefinitions(plan).getOrElse(throw new IllegalStateException("Unverifiable bounded CREATE"))
    CreateRecoveryProof.write(spark, new Path(target.deltaLog.dataPath, path.getName), digest(target, views))
  }

  def reservation(scope: String): String = {
    val views =
      RefreshEvidence.viewDefinitions(plan).getOrElse(throw new IllegalStateException("Unverifiable CREATE definition"))
    val root  = OpenIvmStateSync.publicationBinding(spark)
    val owner = root.destination.getOrElse(root.localRoot)
    val fields =
      Map("scope" -> scope, "owner" -> owner, "guarded" -> root.guarded.toString, "backed" -> backed.toString)
    new String(
      definitionDigest(StreamingTableMetadata.normalizePath(spark, location), "reservation-v1", -1L, fields, views),
      java.nio.charset.StandardCharsets.US_ASCII
    )
  }

  def recorded: Boolean = fs.exists(path)

  private def definitionDigest(
      dataPath: String,
      tableId: String,
      version: Long,
      properties: Map[String, String],
      views: String
  ): Array[Byte] = {
    import CreateRecoveryProof.sorted
    val sync =
      if (StreamingDependencyWitness.configured(spark)) Some(OpenIvmStateSync.publicationBinding(spark))
      else None
    val definition = Array(
      Array(
        DeltaInputPlan.mvKey(spark, command.name),
        sync.flatMap(_.destination).getOrElse(""),
        sync.exists(_.guarded).toString,
        FeatureGate.catalogBackend(spark),
        dataPath,
        tableId,
        version.toString,
        command.originalQueryText,
        command.refreshPolicy.sql,
        command.provider.getOrElse("delta"),
        fingerprint,
        views,
        FullSourceSnapshot.settings(
          spark,
          ignoreBinaryOutputStyle = !FullSourceSnapshot.usesBinary(plan),
          plans = Seq(plan)
        )
      ),
      sorted(command.publicOutputs.properties),
      command.clusterColumns.toArray,
      command.partitionColumns.toArray,
      sorted(command.properties),
      sorted(properties)
    )
    RewriteLineage
      .sha256Utf8(CreateRecoveryProof.json.writeValueAsString(definition))
      .getBytes(java.nio.charset.StandardCharsets.US_ASCII)
  }

  // An input view without replayable SQL cannot authorize a future recovery.
  def record(target: Snapshot): Unit =
    RefreshEvidence.viewDefinitions(plan).foreach { views =>
      CreateRecoveryProof.write(spark, path, digest(target, views))
    }

  def verify(target: Snapshot, registered: Boolean): Unit = {
    def refuse(mismatch: String, message: String): Nothing =
      throw new OpenIvmCreateNotAdoptedException(MvCommandHelper.sqlIdent(command.name), location, mismatch, message)
    CreateRecoveryProof.requireQueryHash(command, location, target.metadata.configuration)

    if (!fs.exists(path)) {
      // An unmarked legacy load can identify its declaration only through a matching client hash.
      if (
        command.properties.exists { case (key, value) =>
          key.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey) && value.trim.nonEmpty
        } && !target.metadata.configuration.contains(CreateRecoveryProof.RequiredKey) && !registered &&
        !MvCatalog.relationExists(spark, MvCommandHelper.sqlIdent(command.name))
      ) return
      refuse(
        "proof",
        s"Missing the original CREATE proof for the Delta data at $location. If no other relation uses that " +
          "location, drop any table registered there, remove the location and run CREATE again"
      )
    }
    val views = RefreshEvidence
      .viewDefinitions(plan)
      .getOrElse(
        refuse("view_definition", s"Unverifiable CREATE view definition. ${OpenIvmCreateNotAdoptedException.Remedy}")
      )
    if (!CreateRecoveryProof.matches(spark, path, digest(target, views)))
      refuse(
        "definition",
        s"CREATE definition or target differs from the original load at $location. " +
          OpenIvmCreateNotAdoptedException.Remedy
      )
  }
}

private[commands] object CreateRecoveryProof {
  import MvCommandHelper._

  val Generation                                 = "_ivm_wrapper_generation_v1"
  val RequiredKey                                = "_ivm_create_proof_v1"
  private val json                               = new ObjectMapper()
  private def sorted(props: Map[String, String]) = props.toArray.sorted.flatMap { case (k, v) => Array(k, v) }

  private def write(spark: SparkSession, path: Path, bytes: Array[Byte], overwrite: Boolean = false): Unit = {
    val out = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, overwrite)
    try out.write(bytes)
    finally out.close()
  }

  /** Committed CREATE data whose client query hash differs from the statement's, or that records none for a
    * statement that carries one, is not the statement's: a client hashes its exact compiled SQL. It is refused,
    * whatever else matches, before anything is written.
    */
  def requireQueryHash(
      command: CreateMaterializedViewCommand,
      location: String,
      committed: Map[String, String]
  ): Unit = {
    def hashes(props: Map[String, String]) =
      props.filter(_._1.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey))
    if (hashes(committed) != hashes(command.properties)) {
      def show(props: Map[String, String]) =
        if (props.isEmpty) "no query hash" else s"query hash ${props.values.mkString(", ")}"
      throw new OpenIvmCreateNotAdoptedException(
        sqlIdent(command.name),
        location,
        "query_hash",
        s"CREATE query hash differs from the committed data at $location: it records ${show(hashes(committed))}, " +
          s"the statement ${show(hashes(command.properties))}. ${OpenIvmCreateNotAdoptedException.Remedy}"
      )
    }
  }

  private def matches(spark: SparkSession, path: Path, expected: Array[Byte]): Boolean = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return false
    val bytes = new Array[Byte](expected.length)
    val in    = fs.open(path)
    try {
      in.readFully(bytes)
      in.read() == -1 && java.util.Arrays.equals(bytes, expected)
    } finally in.close()
  }

  private def sessionCatalog(spark: SparkSession, name: TableIdentifier): Boolean =
    spark.catalog.currentCatalog() == "spark_catalog" && name.catalog.forall(_ == "spark_catalog")

  def supportsWrapper(spark: SparkSession, name: TableIdentifier): Boolean =
    sessionCatalog(spark, name) && !FeatureGate
      .deltaCatalogEnabled(spark) && FeatureGate.stateSyncUri(spark).nonEmpty &&
      LakehouseRoots.managedTablesRoot(spark, name.database).isEmpty

  def wrapperLocks(spark: SparkSession, name: TableIdentifier): Seq[String] =
    if (!supportsWrapper(spark, name)) Nil
    else {
      val full = MvCatalog.qualifiedName(spark, name)
      Seq(full, TableIdentifier(name.table)).flatMap { id =>
        val data = dataTableId(id)
        Seq(
          StreamingDependencyCatalog.materializedIdentity(metaName(id)),
          metaName(data),
          deltaPathLockKey(normalizeDeltaPath(new Path(mvLocation(spark, data))))
        )
      }
    }

  private def receipt(target: Snapshot): Path = new Path(target.deltaLog.dataPath, "_openivm-wrapper-v1")

  // A CREATE records its wrapper among the first versions of its Delta table.
  private val CreateVersionSearch = 32L

  /** The wrapper digest that its CREATE recorded at an earlier version of `target`'s Delta table, if `recorded`
    * accepts it there and every later commit only changed rows, as the refreshes before a lost publication do. A
    * metadata or protocol change since then, or a commit that can no longer be read, proves nothing.
    */
  private[commands] def refreshedWrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot
  )(recorded: Array[Byte] => Boolean): Option[Array[Byte]] =
    (0L until math.min(target.version, CreateVersionSearch)).iterator
      .map(version => version -> wrapperDigest(spark, name, view, backing, target, version))
      .collectFirst { case (version, digest) if recorded(digest) && rowsOnlyAfter(target, version) => digest }

  private def rowsOnlyAfter(target: Snapshot, version: Long): Boolean =
    Try {
      val commits = target.deltaLog.getChanges(version + 1L, failOnDataLoss = true).takeWhile(_._1 <= target.version)
      commits.map { case (commit, actions) =>
        commit -> actions.forall {
          case _: Metadata | _: Protocol => false
          case _                         => true
        }
      }.toSeq == (version + 1L to target.version).map(_ -> true)
    }.getOrElse(false)

  // Bind the live catalog descriptors, not just their user-settable hash or projection flag.
  private[commands] def wrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot
  ): Array[Byte] = wrapperDigest(spark, name, view, backing, target, target.version)

  private def wrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot,
      version: Long
  ): Array[Byte] = {
    val fields = Array(
      Array(
        DeltaInputPlan.mvKey(spark, name),
        OpenIvmStateSync.publicationBinding(spark).destination.get,
        target.deltaLog.dataPath.toString,
        target.metadata.id,
        version.toString,
        backing.identifier.unquotedString,
        backing.owner,
        backing.createTime.toString,
        view.owner,
        view.createTime.toString,
        view.viewText.get,
        view.viewOriginalText.getOrElse(""),
        view.schema.json
      ),
      sorted(view.properties),
      sorted(backing.properties),
      sorted(target.metadata.configuration)
    )
    RewriteLineage.sha256Utf8(json.writeValueAsString(fields)).getBytes(java.nio.charset.StandardCharsets.US_ASCII)
  }

  def recordWrapper(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      id: String,
      select: String,
      generation: String
  ): Unit = {
    val view    = SessionCatalogLookup.getTableMetadata(spark, name)
    val backing = SessionCatalogLookup.getTableMetadata(spark, dataTableId(name))
    val target  = DeltaTableVersion.requireSnapshot(spark, location)
    require(
      view.tableType == CatalogTableType.VIEW && view.viewText.contains(select) &&
        view.properties.get(Generation).contains(generation) && target.metadata.id == id &&
        target.metadata.configuration.get(Generation).contains(generation),
      "Public view changed during CREATE"
    )
    // A receipt left by a wrapper that was dropped outside OpenIVM cannot match the new public view.
    if (backing.tableType == CatalogTableType.EXTERNAL)
      write(spark, receipt(target), wrapperDigest(spark, name, view, backing, target), overwrite = true)
  }

  /** Only an original wrapper with no surviving reader can be removed on a catalog miss. Its descriptors and Delta
    * metadata must be unchanged since CREATE; the refreshes before a lost publication may only have changed its rows.
    * A view that CREATE marked is refused, rather than ignored, wherever that cannot be proved.
    */
  def dropWrapper(spark: SparkSession, requested: TableIdentifier): Boolean = {
    if (!sessionCatalog(spark, requested)) return false
    val name    = MvCatalog.qualifiedName(spark, requested).copy(catalog = None)
    val data    = dataTableId(name)
    val catalog = spark.sessionState.catalog
    // The names a statement spells, which a managed lakehouse refuses in a direct lookup (#430).
    def describe(id: TableIdentifier): CatalogTable = SessionCatalogLookup.getTableMetadata(spark, id)
    if (requested.database.isEmpty && catalog.getTempView(requested.table).nonEmpty) return false
    if (!SessionCatalogLookup.tableExists(spark, name)) return false
    val view = describe(name)
    if (view.tableType != CatalogTableType.VIEW) return false
    def check(ok: Boolean): Unit = if (!ok) {
      val published = MvCatalog.publishedName(spark, requested)
      throw new IllegalStateException(
        // A name a managed lakehouse spells under its internal database is no unregistered wrapper.
        if (published != requested)
          s"${sqlIdent(requested)} names the materialized view ${sqlIdent(published)}, which OpenIVM registers " +
            s"under that name. Nothing was modified. Address it as ${sqlIdent(published)}"
        else
          s"Cannot prove ownership of unregistered CREATE wrapper ${sqlIdent(name)}. If it is the view your " +
            "CREATE made, remove it with DROP VIEW and run that CREATE again; it reuses stored rows only for " +
            "the same declaration"
      )
    }
    if (!view.properties.contains(Generation) || !supportsWrapper(spark, requested)) {
      check(!view.properties.contains(Generation) && !view.properties.contains(MvProjectionSource.CatalogProperty))
      return false
    }
    check(view.viewText.nonEmpty && SessionCatalogLookup.tableExists(spark, data))
    val backing = describe(data)
    check(backing.tableType == CatalogTableType.EXTERNAL && backing.provider.exists(_.equalsIgnoreCase("delta")))
    val path = new Path(backing.location)
    check(!StreamingDependencyWitness.archivedPath(spark, StreamingTableMetadata.normalizePath(spark, path)))
    val conf               = spark.sessionState.newHadoopConf()
    def qualified(p: Path) = p.getFileSystem(conf).makeQualified(p).toUri.normalize()
    val location           = qualified(path)
    check(Seq(data, TableIdentifier(data.table)).exists(id => qualified(new Path(mvLocation(spark, id))) == location))
    val target = DeltaTableVersion.requireSnapshot(spark, path.toString)
    val id     = target.metadata.id
    check(
      target.metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true") &&
        target.metadata.configuration.contains(CdfCreateSnapshots.Property) &&
        target.metadata.configuration.get(Generation) == view.properties.get(Generation) && {
          val receipted = matches(spark, receipt(target), _: Array[Byte])
          receipted(wrapperDigest(spark, name, view, backing, target)) ||
          refreshedWrapperDigest(spark, name, view, backing, target)(receipted).isDefined
        }
    )
    val plan = spark.table(sqlIdent(name)).queryExecution.analyzed
    check(readDeltaPaths(plan).contains(Set(normalizeDeltaPath(target.deltaLog.dataPath))))
    val parent = StreamingTableCascadeTarget(
      "materialized",
      Seq(name.database.get, name.table),
      StreamingDependencyCatalog.materializedIdentity(metaName(name)),
      path.toString,
      id,
      view.properties(Generation),
      Nil
    )
    StreamingDependencyWitness.verify(spark, parent, Nil, Nil)
    check(
      Seq(parent.identity, StreamingDependencyCatalog.materializedIdentity(name.table)).forall(identity =>
        StreamingDependencyCatalog.directChildren(spark, identity).isEmpty
      ) &&
        new MaterializedCascadeSources(spark).childrenOf(parent, unlinked = false).isEmpty
    )
    val external = spark.sharedState.externalCatalog
    check(
      !MvCatalog.list(spark).exists(m => qualified(new Path(m.location)) == location) &&
        !external.listDatabases().exists { db =>
          external.listTables(db).exists { table =>
            !(db == backing.identifier.database.get && table == backing.identifier.table) &&
            external.getTable(db, table).storage.locationUri.exists(uri => qualified(new Path(uri)) == location)
          }
        }
    )
    def unchanged(): Boolean = {
      val now = DeltaTableVersion.requireSnapshot(spark, path.toString)
      now.metadata.id == id && now.version == target.version
    }
    check(
      MvCatalog.lookupForRelation(spark, name).isEmpty && describe(name) == view &&
        describe(data) == backing && unchanged()
    )
    spark.sql(s"DROP VIEW ${sqlIdent(name)}")
    check(describe(data) == backing && unchanged())
    spark.sql(s"DROP TABLE ${sqlIdent(data)}")
    check(unchanged() && path.getFileSystem(conf).delete(path, true))
    DeltaLog.invalidateCache(spark, path)
    true
  }
}
