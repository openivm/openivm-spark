package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, MvMetadata, RewriteLineage, StreamingDependencyCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableCascadeTarget, StreamingTableMetadata}

/** Independent of the restored RocksDB generation. A receipt can release a stale row and authorize a fresh
  * external registration, never an adoption, data deletion, or dependency retirement.
  */
private[commands] object RestoredGeneration {
  import MvCommandHelper._
  import StreamingTableMetadata.normalizePath

  private val json = new ObjectMapper()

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
    val catalog = spark.sessionState.catalog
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
          val view = spark.sessionState.catalog.getTableMetadata(name)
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
      old  <- StreamingDependencyWitness.staleRegistration(spark, meta, live.path, live.seal)
    } yield Stale(meta, old, live)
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
    val catalog = spark.sessionState.catalog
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
}
