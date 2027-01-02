package org.openivm.spark.commands

import java.util.UUID

import scala.util.Try
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common.{
  BatchVerdict,
  CdfChangeAvailability,
  CdfChangeBatch,
  CdfWatermarkCatalog,
  ChangeFeedMode,
  ChangePropagationFactory,
  ChangeWatermark,
  CreateCatalogPublicationAdmission,
  CreatePublicationLedger,
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  LogInputs,
  MvCatalog,
  MvMetadata,
  PublicOutputNames,
  RefreshPolicy,
  RefreshTypeCode,
  SessionCatalogLookup,
  SourceColumnIdentity,
  StatementSnapshots
}
import org.openivm.spark.common.rocksdb.OpenIvmStateBarrier
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableManager}

/** Thrown by a test hook to simulate a driver crash in the middle of a
  * CREATE OR REPLACE swap: the in-process rollback is skipped and the next
  * OpenIVM command on the view must recover the journaled swap.
  */
private[spark] final class SimulatedReplaceCrash extends RuntimeException("simulated crash during CREATE OR REPLACE")

/** `CREATE OR REPLACE MATERIALIZED VIEW` over an existing view.
  *
  * The same definition (query tokens, layout, user properties, sources and
  * output schema) only transitions the refresh policy, through exactly the
  * `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY` path, while the view's own
  * Delta table keeps the columns its last refresh recorded. No refresh writes a
  * table whose columns changed, so that view and any other definition are built
  * completely at fresh physical paths by the CREATE path. Only after
  * the new data is committed do we journal the current registrations. Detach
  * them before publishing metadata and register the new relations only after
  * publication. Each generation journals its own desired registrations, so a
  * stop in the gap restores the old names before commit or finishes installing
  * the new names after commit. The published metadata row records the old data
  * for retirement. Views whose state cannot be swapped this way are rejected
  * before anything is touched.
  */
private[spark] object MaterializedViewReplacement extends Logging {
  import MvCommandHelper._

  val RestatementSettingsKey = "_ivm_restatement_settings"

  final case class Restatement(meta: MvMetadata, consumedCut: Boolean)
  val JournalKey: String = "_ivm_replace_journal_v1"

  /** Data of generations that replacements of the view retired and that is not deleted yet, as each path's Delta
    * table ID. The replacement's metadata row publishes it, so neither a failed delete nor a stop after publication
    * loses it: the next replacement or DROP of the view deletes that data first.
    */
  val RetireKey: String = "_ivm_replace_retire_v1"

  private val PlainIngress      = "_ivm_replace_plain_ingress"
  private val ManagedBase       = "_ivm_replace_managed_base_version"
  private val ManagedReceiptKey = "_ivm_replace_managed_receipt"

  private val ManagedCommits = "_ivm_replace_managed_commits"

  private val ManagedPinned = "_ivm_replace_pinned_view"
  private val ManagedFinal  = "_ivm_replace_final_view"

  /** Fabric expands a generated wrapper's backing name at CREATE, but persists ALTER VIEW text verbatim.
    * Reuse the registered reference: a two-part name inside the stored definition can be unreadable in a new session.
    */
  def managedBackingReference(spark: SparkSession, name: TableIdentifier): String = {
    val public = SessionCatalogLookup.getTableMetadata(spark, name)
    val plan   = org.apache.spark.sql.catalyst.parser.CatalystSqlParser.parsePlan(public.viewText.get)
    val refs = plan.collectWithSubqueries { case r: org.apache.spark.sql.catalyst.analysis.UnresolvedRelation =>
      r.multipartIdentifier
    }
    require(
      refs.size == 1 && refs.head.last.equalsIgnoreCase(dataTableId(name).table),
      "Unrecognized wrapper backing reference"
    )
    refs.head.map(s => s"`${s.replace("`", "``")}`").mkString(".")
  }

  private def compatibleProtocol(old: Snapshot, staged: Snapshot, plain: Boolean): Boolean =
    old.protocol == staged.protocol || (plain && old.protocol.canUpgradeTo(
      staged.protocol
    )) || (plain && old.protocol.minReaderVersion == 1 &&
      Set(2, 4)(old.protocol.minWriterVersion) &&
      old.protocol.canUpgradeTo(old.protocol.merge(staged.protocol)))

  val SignedKindSource = "_ivm_replace_signed_source:"
  val KindPublic       = "_ivm_replace_public_wrapper"

  def isKindWrapper(view: View): Boolean =
    !view.isTempView && view.desc.properties.get(KindPublic).contains("true") && {
      val spark = SparkSession.active
      val meta = MvCatalog
        .lookupRelation(spark, view.desc.identifier)
        .getOrElse(throw new IllegalStateException(s"Cannot authenticate published wrapper ${view.desc.identifier}"))
      require(
        meta.properties.get(KindPublic).contains("true") && meta.usesBackingDataTable &&
          mvBackingIdentity(spark, meta).exists { case (path, id) =>
            meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(id) && analyzedDeltaPaths(view.child) == Set(
              path
            )
          },
        s"Unverified published wrapper ${view.desc.identifier}"
      )
      true
    }

  private val KindWitness    = "_ivm_replace_kind_witness"
  private val KindQuarantine = "_ivm_replace_kind_quarantine"
  private val KindManaged    = "_ivm_replace_kind_managed"

  def prepareKind(
      spark: SparkSession,
      before: Journal,
      next: MvMetadata,
      base: Long,
      token: String,
      view: SavedView,
      plainIngress: Boolean
  ): Unit = {
    val name             = before.name
    val (oldPath, oldId) = before.previous.get
    val backing          = dataTableId(name)
    val dest             = mvLocation(spark, backing)
    val stage            = next.location
    val fs               = new Path(dest).getFileSystem(spark.sessionState.newHadoopConf())
    require(
      before.tables == Seq(name -> oldPath) && before.view.isEmpty && before.newPaths == Seq(stage) &&
        view.ident == name && next.usesBackingDataTable,
      "Unexpected table-to-view layout"
    )
    require(
      !SessionCatalogLookup.tableExists(spark, backing) && !fs.exists(new Path(dest)),
      s"Backing ${sqlIdent(backing)} or $dest is occupied; keep it and CREATE the MV under a separate name"
    )
    require(
      new Path(stage).getFileSystem(spark.sessionState.newHadoopConf()).getUri == fs.getUri,
      "Cannot atomically promote the verified backing across filesystems; CREATE under a separate name"
    )
    val old    = DeltaTableVersion.requireSnapshot(spark, oldPath)
    val staged = DeltaTableVersion.requireSnapshot(spark, stage)
    require(
      old.metadata.id == oldId && old.version == base && staged.version == next.lastVersion &&
        (old.protocol == staged.protocol || (plainIngress && old.protocol
          .canUpgradeTo(staged.protocol))) && old.domainMetadata == staged.domainMetadata,
      s"Incompatible Delta protocol ${old.protocol}/${staged.protocol}, layout or changed target (${old.version}/$base, ${staged.version}/${next.lastVersion}); keep it and CREATE under a separate name"
    )
    val foreign = if (plainIngress) StaleMaterializedRegistration.journal(spark, name) else Map.empty[String, String]
    validateCatalogRegistration(
      spark,
      name,
      oldPath,
      requireExists = !foreign.contains(StaleMaterializedRegistration.Detached),
      expectedTableId = Some(oldId)
    )
    val managed    = SessionCatalogLookup.tableMetadata(spark, name).exists(_.tableType == CatalogTableType.MANAGED)
    val quarantine = "__ivm_retired_" + UUID.randomUUID().toString.replace("-", "")
    val q          = name.copy(table = quarantine)
    require(
      !SessionCatalogLookup.tableExists(spark, q) && !fs.exists(new Path(new Path(oldPath).getParent, quarantine)),
      s"Quarantine ${sqlIdent(q)} is occupied"
    )
    val edges = if (plainIngress) {
      require(plainTarget(spark, name) == PlainTarget(oldPath, oldId, base), "Plain target changed")
      Map(PlainIngress -> "true")
    } else {
      StreamingDependencyWitness.requireNativeGeneration(spark, oldPath, oldId)
      val prior = ReaderReplacement.journal(spark, MvCatalog.lookupStored(spark, next.name).get, oldId)
      prior ++ Map(
        ReaderReplacement.FormerPath -> deltaDataPath(spark.sessionState.newHadoopConf(), oldPath),
        ReaderReplacement.FormerIds  -> prior(ReaderReplacement.Ancestors)
      )
    }
    val receipt = CreateCommitReceipt.read(spark, stage, token)
    require(
      receipt.tableId == next.properties(MvMetadata.TargetDeltaTableIdKey) && receipt.tableId != oldId,
      "Unexpected staged Delta generation"
    )
    StreamingDependencyWitness.requireNativeGeneration(spark, stage, receipt.tableId)
    if (foreign.nonEmpty) StaleMaterializedRegistration.retire(spark, name)
    MvCatalog.upsert(
      spark,
      next.copy(
        location = dest,
        properties = next.properties ++ edges ++ foreign ++ Map(
          JournalKey        -> encode(before.copy(view = Some(view))),
          KindManaged       -> managed.toString,
          KindWitness       -> StreamingDependencyWitness.configured(spark).toString,
          KindQuarantine    -> quarantine,
          ManagedBase       -> base.toString,
          ManagedReceiptKey -> token,
          ManagedCommits    -> receipt.commits.mkString(",")
        )
      )
    )
  }

  def installKind(spark: SparkSession, pending: MvMetadata): MvMetadata = {
    val props            = pending.properties
    val journal          = decode(props(JournalKey))
    val public           = journal.name
    val backing          = dataTableId(public)
    val (oldPath, oldId) = journal.previous.get
    val base             = props(ManagedBase).toLong
    val id               = props(MvMetadata.TargetDeltaTableIdKey)
    val receipt          = CreateCommitReceipt(id, props(ManagedCommits).split(",").toVector)
    val stage            = new Path(journal.newPaths.head)
    val dest             = new Path(pending.location)
    val q                = public.copy(table = props(KindQuarantine))
    val view             = journal.view.get
    val conf             = spark.sessionState.newHadoopConf()
    val fs               = dest.getFileSystem(conf)
    val managed          = props(KindManaged).toBoolean
    val plainIngress     = props.contains(PlainIngress)
    require(
      props(KindWitness).toBoolean == StreamingDependencyWitness.configured(spark),
      "Restore the original witness configuration before resuming this replacement"
    )
    val qPath      = if (managed) new Path(new Path(oldPath).getParent, q.table).toString else oldPath
    val qName      = sqlIdent(q)
    val publicName = sqlIdent(public)
    require(
      q.table.matches("__ivm_retired_[0-9a-f]{32}") && public == view.ident && pending.usesBackingDataTable &&
        journal.newPaths.size == 1 && journal.tables == Seq(public -> oldPath) && receipt.tableId != oldId &&
        samePath(spark, stage.getParent.toString, new Path(LakehouseRoots.workRoot(spark), "_ivm/replace").toString) &&
        samePath(
          spark,
          pending.location,
          mvLocation(spark, backing)
        ) && pending.lastVersion == receipt.commits.size - 1L,
      "Invalid table-to-view replacement journal"
    )
    val identity = org.openivm.spark.common.StreamingDependencyCatalog.materializedIdentity(metaName(pending.name))
    def verifyOld(table: TableIdentifier, path: String): Unit = {
      DeltaLog.invalidateCache(spark, new Path(path))
      val head = DeltaTableVersion.requireSnapshot(spark, path)
      require(
        head.metadata.id == oldId && head.version == base &&
          (SessionCatalogLookup.getTableMetadata(spark, table).tableType == CatalogTableType.MANAGED) == managed,
        s"Unverified table ${sqlIdent(table)}; quarantine $qName must be preserved"
      )
      validateCatalogRegistration(spark, table, path, requireExists = true, expectedTableId = Some(oldId))
      if (!plainIngress) {
        if (table != q || !StreamingDependencyWitness.hasMovedGeneration(spark, identity, oldPath, oldId))
          StreamingDependencyWitness.requireNativeGeneration(spark, path, oldId)
      } else
        props.get(StaleMaterializedRegistration.Previous) match {
          case Some(previous) => StreamingDependencyWitness.requireUnreadGeneration(spark, path, previous)
          case None =>
            require(!StreamingDependencyWitness.witnessed(spark, path), s"Unexpected owner at $path; preserve $qName")
        }
    }
    def verifyQuarantine(): Unit = try verifyOld(q, qPath)
    catch {
      case NonFatal(e) =>
        throw new IllegalStateException(
          s"Unverified quarantine $qName at $qPath; journal retained. Preserve it and reconcile its catalog and Delta identity before retrying $publicName",
          e
        )
    }
    val sync = org.openivm.spark.common.rocksdb.OpenIvmStateSync
    if (sync.publicationBinding(spark).destination.nonEmpty)
      require(sync.publishWithinCommand(spark, 900000L), "Cannot checkpoint table-to-view replacement")
    CommandConcurrencyInjection.kindPoint("prepared")
    if (!fs.exists(dest)) {
      require(!SessionCatalogLookup.tableExists(spark, backing), s"Backing ${sqlIdent(backing)} was claimed")
      CreateCommitReceipt.verify(spark, stage.toString, props(ManagedReceiptKey), receipt)
      StreamingDependencyWitness.requireNativeGeneration(spark, stage.toString, id)
      fs.mkdirs(dest.getParent)
      org.apache.hadoop.fs.FileContext
        .getFileContext(fs.getUri, conf)
        .rename(fs.makeQualified(stage), fs.makeQualified(dest), org.apache.hadoop.fs.Options.Rename.NONE)
      DeltaLog.invalidateCache(spark, dest)
    }
    CommandConcurrencyInjection.kindPoint("promoted")
    CreateCommitReceipt.verify(spark, pending.location, props(ManagedReceiptKey), receipt)
    StreamingDependencyWitness.requireNativeGeneration(spark, pending.location, id)
    StreamingDependencyWitness.installPlainTarget(spark, pending.location, stage.toString, id)
    spark.sql(createCatalogRegistrationSql(backing, pending.location))
    validateCatalogRegistration(spark, backing, pending.location, requireExists = true, expectedTableId = Some(id))
    spark.sql(view.text).queryExecution.assertAnalyzed()
    CommandConcurrencyInjection.kindPoint("backed")
    def registered(table: TableIdentifier) = SessionCatalogLookup.tableMetadata(spark, table)
    def installedWrapper(desc: CatalogTable): Boolean =
      matchesBackingWrapper(spark, public, backing, pending.location, view, desc)
    if (registered(q).isEmpty && !registered(public).exists(installedWrapper)) {
      if (props.contains(StaleMaterializedRegistration.Detached) && registered(public).isEmpty)
        spark.sql(createCatalogRegistrationSql(public, oldPath))
      if (plainIngress)
        require(
          plainTarget(spark, public, Some(pending)) == PlainTarget(oldPath, oldId, base),
          s"Plain target changed before quarantine $qName"
        )
      else guardStreamingPath(spark, public, oldPath)
      verifyOld(public, oldPath)
      spark.sql(s"ALTER TABLE $publicName RENAME TO $qName")
    }
    if (registered(q).nonEmpty) verifyQuarantine()
    else
      require(registered(public).exists(installedWrapper), s"Missing authenticated quarantine $qName; preserve journal")
    CommandConcurrencyInjection.kindPoint("renamed")
    if (registered(public).isEmpty) spark.sql(view.ddl(public))
    require(registered(public).exists(installedWrapper), s"Unexpected public relation $publicName; preserve $qName")
    CommandConcurrencyInjection.kindPoint("wrapped")
    if (registered(q).nonEmpty) {
      verifyQuarantine()
      if (!plainIngress)
        StreamingDependencyWitness.preserveQuarantinedChildren(
          spark,
          identity,
          oldPath,
          qPath,
          oldId,
          props(ReaderReplacement.FormerIds).split(",").toSeq
        )
      CommandConcurrencyInjection.kindPoint("archived")
      verifyQuarantine()
      spark.sql(s"DROP TABLE $qName")
    }
    if (!plainIngress && StreamingDependencyWitness.configured(spark))
      require(
        StreamingDependencyWitness.hasMovedGeneration(spark, identity, oldPath, oldId),
        s"Quarantine $qName lost its native ownership proof; preserve journal"
      )
    CommandConcurrencyInjection.kindPoint("retired")
    ReaderReplacement.moveEdges(spark, pending, oldId)
    val cleared = pending.copy(properties =
      props -- Seq(
        JournalKey,
        StaleMaterializedRegistration.Previous,
        StaleMaterializedRegistration.Detached,
        KindManaged,
        KindWitness,
        KindQuarantine,
        ManagedBase,
        ManagedReceiptKey,
        ManagedCommits,
        PlainIngress,
        ReaderReplacement.OldEdges,
        ReaderReplacement.OldOwner
      )
    )
    OpenIvmStateBarrier.withMutation(spark) {
      CdfWatermarkCatalog.removeForView(spark, metaName(pending.name))
      CreatePublicationLedger.record(spark, pending.location, id)
      MvCatalog.upsert(spark, cleared)
    }
    cleared
  }

  def prepareManaged(
      spark: SparkSession,
      before: Journal,
      next: MvMetadata,
      base: Long,
      token: String,
      publicView: Option[SavedView],
      plainIngress: Boolean
  ): MvMetadata = {
    val path = before.previous.get._1
    require(
      next.usesBackingDataTable == before.view.nonEmpty && publicView.map(_.ident) == before.view.map(_.ident) &&
        before.tables == Seq((if (next.usesBackingDataTable) dataTableId(before.name) else before.name) -> path) &&
        before.newPaths == Seq(next.location),
      "Changed managed replacement layout"
    )
    val staged = DeltaTableVersion.requireSnapshot(spark, next.location)
    val head   = DeltaTableVersion.requireSnapshot(spark, path)
    require(
      head.version == base && before.previous.exists(_._2 == head.metadata.id) &&
        staged.metadata.id == next.properties(MvMetadata.TargetDeltaTableIdKey) &&
        compatibleProtocol(head, staged, plainIngress) && head.domainMetadata == staged.domainMetadata,
      s"Replacement target changed or has incompatible Delta features; existing table is unchanged: " +
        s"versions ${head.version}/$base, protocols ${head.protocol}/${staged.protocol}, " +
        s"domain match ${head.domainMetadata == staged.domainMetadata}, identities match " +
        s"${before.previous.exists(_._2 == head.metadata.id)}/${staged.metadata.id == next.properties(MvMetadata.TargetDeltaTableIdKey)}"
    )
    if (plainIngress)
      require(
        plainTarget(spark, before.name) == PlainTarget(path, head.metadata.id, base),
        "Plain target changed before publication"
      )
    else StreamingDependencyWitness.requireNativeGeneration(spark, path, head.metadata.id)
    StreamingDependencyWitness.requireNativeGeneration(spark, next.location, staged.metadata.id)
    val wrapper = before.view
      .map { oldView =>
        val old = MvCatalog.lookupStored(spark, next.name).get
        require(
          matches(SessionCatalogLookup.getTableMetadata(spark, before.name), oldView),
          "Wrapper changed before replacement"
        )
        val schema = spark.table(sqlIdent(before.name)).schema
        val pinned = RefreshPolicyTransition.viewSql(
          spark,
          before.name,
          old,
          schema,
          Some(base),
          Some(managedBackingReference(spark, before.name))
        )
        spark.sql(pinned).queryExecution.assertAnalyzed()
        Map(ManagedPinned -> pinned, ManagedFinal -> encode(before.copy(view = publicView)))
      }
      .getOrElse(Map.empty[String, String])
    val expected = CreateCommitReceipt.read(spark, next.location, token)
    val edges =
      if (plainIngress) Map(PlainIngress -> "true")
      else ReaderReplacement.journal(spark, MvCatalog.lookupStored(spark, next.name).get, before.previous.get._2)
    val foreign =
      if (plainIngress) StaleMaterializedRegistration.journal(spark, before.name) else Map.empty[String, String]
    val pending = next.copy(
      location = path,
      properties = (next.properties - PlainIngress) ++ wrapper ++ edges ++ foreign ++ Map(
        JournalKey        -> encode(before),
        ManagedBase       -> base.toString,
        ManagedReceiptKey -> token,
        ManagedCommits    -> expected.commits.mkString(",")
      )
    )
    if (foreign.nonEmpty) StaleMaterializedRegistration.retire(spark, before.name)
    MvCatalog.upsert(spark, pending)
    pending
  }

  def installManaged(spark: SparkSession, pending: MvMetadata): MvMetadata = {
    val journal                 = decode(pending.properties(JournalKey))
    val (destination, previous) = journal.previous.get
    val stage                   = journal.newPaths.head
    val stages                  = new Path(LakehouseRoots.workRoot(spark), "_ivm/replace")
    require(
      samePath(spark, new Path(stage).getParent.toString, stages.toString),
      "Invalid replacement staging directory"
    )
    val next  = pending.properties(MvMetadata.TargetDeltaTableIdKey)
    val base  = pending.properties(ManagedBase).toLong
    val token = pending.properties(ManagedReceiptKey)
    require(
      journal.view.isDefined == pending.usesBackingDataTable &&
        journal.tables == Seq(
          (if (pending.usesBackingDataTable) dataTableId(journal.name) else journal.name) -> destination
        ) &&
        journal.newPaths.size == 1 && destination == pending.location && !samePath(spark, stage, destination) &&
        next != previous && pending.lastVersion == base + 1,
      "Invalid in-place replacement journal"
    )
    // The intent and source cut must survive losing the driver's local state, not just the running JVM.
    val binding = org.openivm.spark.common.rocksdb.OpenIvmStateSync.publicationBinding(spark)
    if (binding.destination.nonEmpty)
      require(
        org.openivm.spark.common.rocksdb.OpenIvmStateSync.publishWithinCommand(spark, 900000L),
        "Cannot checkpoint in-place replacement before changing the managed table"
      )
    val log  = DeltaLog.forTable(spark, new Path(destination))
    val head = log.update()
    validateCatalogRegistration(
      spark,
      journal.tables.head._1,
      destination,
      requireExists = !pending.properties.contains(StaleMaterializedRegistration.Detached),
      expectedTableId = Some(head.metadata.id)
    )
    if (head.version == base && head.metadata.id == previous) {
      val staged  = DeltaTableVersion.requireSnapshot(spark, stage)
      val commits = pending.properties(ManagedCommits).split(",").toVector
      CreateCommitReceipt.verify(spark, stage, token, CreateCommitReceipt(next, commits))
      require(staged.version == commits.size - 1L && staged.metadata.id == next, "Staged managed replacement changed")
      CommandConcurrencyInjection.maybeBeforeReplacePublication()
      require(
        compatibleProtocol(head, staged, pending.properties.contains(PlainIngress)) &&
          head.domainMetadata == staged.domainMetadata,
        "Managed replacement requires compatible Delta table features and layout"
      )
      journal.view.foreach { saved =>
        val pinned  = saved.copy(text = pending.properties(ManagedPinned))
        val current = SessionCatalogLookup.getTableMetadata(spark, journal.name)
        if (!matches(current, pinned)) {
          require(matches(current, saved), "Cannot pin a different public view")
          spark.sql(s"ALTER VIEW ${sqlIdent(journal.name)} AS ${pinned.text}")
          require(
            matches(SessionCatalogLookup.getTableMetadata(spark, journal.name), pinned),
            "Wrapper pin not confirmed"
          )
        }
        CommandConcurrencyInjection.afterReplaceWrapperPin()
      }
      val rows = spark.read.format("delta").option("versionAsOf", staged.version).load(stage)
      log.withNewTransaction(None, Some(head)) { txn =>
        txn.updateMetadata(staged.metadata)
        if (head.protocol != staged.protocol) {
          val merged = txn.protocol.merge(head.protocol, staged.protocol)
          require(head.protocol.canUpgradeTo(merged), "Replacement would discard a required Delta feature")
          txn.updateProtocol(merged)
        }
        val removed = txn.filterFiles().map(_.remove)
        val added   = txn.writeFiles(rows)
        txn.commit(
          removed ++ added,
          org.apache.spark.sql.delta.DeltaOperations.Write(org.apache.spark.sql.SaveMode.Overwrite)
        )
      }
      CommandConcurrencyInjection.replaceSwapPoint(published = false)
    }
    val installed = log.update()
    require(
      installed.version == base + 1 && installed.metadata.id == next &&
        installed.metadata.configuration.get(CreateCommitReceipt.TokenKey).contains(token),
      "Managed replacement target changed; not overwriting it"
    )
    pending.properties.get(StaleMaterializedRegistration.Previous) match {
      case Some(old) => StreamingDependencyWitness.installReplacement(spark, destination, old, stage, next)
      case None if pending.properties.contains(PlainIngress) =>
        StreamingDependencyWitness.installPlainTarget(spark, destination, stage, next)
      case None => StreamingDependencyWitness.installReplacement(spark, destination, previous, stage, next)
    }
    if (
      pending.properties.contains(StaleMaterializedRegistration.Detached) &&
      !SessionCatalogLookup.tableExists(spark, journal.name)
    )
      spark.sql(s"CREATE TABLE ${sqlIdent(journal.name)} USING DELTA LOCATION '${destination.replace("'", "''")}'")
    ReaderReplacement.moveEdges(spark, pending, previous)
    spark.catalog.refreshTable(sqlIdent(journal.tables.head._1))
    journal.view.foreach { saved =>
      val descriptor = decode(pending.properties(ManagedFinal))
      require(descriptor.copy(view = journal.view) == journal, "Unrelated wrapper publication journal")
      val desired = descriptor.view.get
      require(desired.ident == saved.ident, "Replacement wrapper changed name")
      val name    = sqlIdent(journal.name)
      def current = SessionCatalogLookup.getTableMetadata(spark, journal.name)
      val pinned  = saved.copy(text = pending.properties(ManagedPinned))
      if (!current.viewText.contains(desired.text)) {
        require(matches(current, pinned), s"Cannot unpin a different public view $name")
        spark.sql(s"ALTER VIEW $name AS ${desired.text}")
      }
      val props   = savedProperties(current)
      val removed = saved.properties.filter { case (key, _) => desired.properties.contains(key) }
      require(
        current.tableType == CatalogTableType.VIEW &&
          Set(saved.properties, removed, desired.properties).contains(props),
        s"Unrecognized properties of replacement wrapper $name"
      )
      val remove = props.keySet -- desired.properties.keySet
      val set    = desired.properties.filterNot { case (k, v) => props.get(k).contains(v) }
      if (remove.nonEmpty) {
        val keys = remove.toSeq.sorted.map(k => "'" + k.replace("'", "\\'") + "'").mkString(", ")
        spark.sql(s"ALTER VIEW $name UNSET TBLPROPERTIES IF EXISTS ($keys)")
      }
      if (set.nonEmpty) spark.sql(s"ALTER VIEW $name SET TBLPROPERTIES (${renderTableProperties(set).mkString(", ")})")
      require(matches(current, desired), s"Replacement wrapper $name not confirmed")
    }
    CommandConcurrencyInjection.maybeAfterReplaceRegistration()
    val cleared =
      pending.copy(properties =
        pending.properties -- Seq(
          JournalKey,
          StaleMaterializedRegistration.Previous,
          StaleMaterializedRegistration.Detached,
          ManagedBase,
          PlainIngress,
          ManagedReceiptKey,
          ManagedCommits,
          ManagedPinned,
          ManagedFinal,
          ReaderReplacement.OldEdges,
          ReaderReplacement.OldOwner
        )
      )
    OpenIvmStateBarrier.withMutation(spark) {
      CdfWatermarkCatalog.removeForView(spark, metaName(pending.name))
      CreatePublicationLedger.record(spark, destination, next)
      MvCatalog.upsert(spark, cleared)
    }
    if (deltaIdentityAt(spark, stage).flatMap(_._1).contains(next)) deletePath(spark, stage)
    cleared
  }

  private val GroupedWindowInputKey = "_ivm_grouped_window_input_v1"

  final case class PlainTarget(path: String, id: String, version: Long)

  final case class Intent(suffix: String, plainTarget: Option[PlainTarget] = None)

  def plainTarget(spark: SparkSession, name: TableIdentifier): PlainTarget = plainTarget(spark, name, None)

  private def plainTarget(
      spark: SparkSession,
      name: TableIdentifier,
      expectedPending: Option[MvMetadata]
  ): PlainTarget = {
    val qualified = plain(MvCatalog.qualifiedName(spark, name))
    val stale     = if (expectedPending.isEmpty) StaleMaterializedRegistration.registration(spark, name) else None
    val foreign =
      stale.isDefined || expectedPending.exists(_.properties.contains(StaleMaterializedRegistration.Previous))
    stale.foreach(StaleMaterializedRegistration.requireUnread(spark, _))
    val table = SessionCatalogLookup.tableMetadata(spark, qualified)
    val log = DeltaTableVersion
      .registeredDeltaLogOption(spark, sqlIdent(qualified))
      .orElse {
        stale.filter(_ => table.isEmpty).map(meta => DeltaLog.forTable(spark, new Path(meta.location)))
      }
      .getOrElse(throw new IllegalStateException(s"Expected a registered Delta table at ${sqlIdent(name)}"))
    val head = log.update()
    val path = normalizeDeltaPath(log.dataPath)
    val dest =
      if (foreign) mvLocation(spark, qualified)
      else
        LakehouseRoots
          .managedTablesRoot(spark, qualified.database)
          .fold(spark.sessionState.catalog.defaultTablePath(qualified).toString)(_ => mvLocation(spark, qualified))
    require(
      (table.exists(_.tableType == CatalogTableType.MANAGED) || foreign) && samePath(spark, path, dest) &&
        table.forall(t => t.tableType != CatalogTableType.VIEW && samePath(spark, path, t.location.toString)) &&
        (foreign || !DeltaSourcePolicy.isManaged(spark, path, head.metadata.id)) &&
        !head.metadata.configuration.keys.exists(k => k.startsWith("openivm.") || k.startsWith("_ivm_")) &&
        (foreign || !StreamingDependencyWitness.witnessed(spark, path)) &&
        MvCatalog.lookupStored(spark, qualified) == expectedPending.orElse(stale),
      s"${sqlIdent(name)} is not an unowned managed Delta table at its canonical location; use a separate MV name"
    )
    if (!foreign) CreatePublicationLedger.requireUnpublished(spark, path, head.metadata.id)
    MvCatalog.list(spark).foreach { other =>
      require(
        !PublishedTable.intendsDestination(other, path),
        s"${sqlIdent(name)} is the publication destination of ${sqlIdent(other.name)}; keep it and use a separate MV name"
      )
      if (
        !stale.exists(_.name == other.name) && other.sourceTables
          .exists(src => readDeltaPaths(spark.table(src).queryExecution.analyzed).forall(_.contains(path)))
      )
        reject(
          name,
          s"unbound reader ${sqlIdent(other.name)}: CREATE under a separate name. To reuse this name, preserve retained history, DROP MATERIALIZED VIEW ${sqlIdent(other.name)}, then retry and recreate that reader"
        )
    }
    guardStreamingPath(spark, qualified, path)
    PlainTarget(path, head.metadata.id, head.version)
  }

  private def guardStreamingPath(spark: SparkSession, name: TableIdentifier, path: String): Unit =
    org.openivm.spark.common.StreamingDependencyCatalog.targetPaths(spark).foreach { case (identity, _) =>
      val target   = org.openivm.spark.common.StreamingDependencyCatalog.lookup(spark, identity).get
      val manifest = org.openivm.spark.streaming.StreamingTableMetadata.readOwnedManifest(spark, target.name)
      if ((manifest.sourcePaths ++ manifest.lookupVersions.keys).exists(samePath(spark, _, path)))
        reject(
          name,
          s"streaming reader ${target.name.mkString(".")}: CREATE under a separate name to keep its checkpoint. To reuse this name, preserve history, DROP STREAMING TABLE ${org.openivm.spark.streaming.StreamingTableMetadata
              .quoteMultipart(target.name)}, retry and recreate the reader"
        )
    }

  object Intent {
    def fresh(): Intent = Intent("__ivm_r" + UUID.randomUUID().toString.replace("-", "").take(8))
  }

  final case class SavedView(
      ident: TableIdentifier,
      text: String,
      properties: Map[String, String],
      namespace: Seq[String]
  ) {
    def ddl(name: TableIdentifier): String = {
      val props =
        if (properties.isEmpty) ""
        else s"TBLPROPERTIES (${renderTableProperties(properties).mkString(", ")}) "
      s"CREATE VIEW ${sqlIdent(name)} ${props}AS $text"
    }
  }

  /** In a fenced swap `previous` binds the old path and Delta id. Before commit `newPaths` holds
    * staged data to discard; the committed journal has no staged paths. Legacy journals have no fence.
    */
  final case class Journal(
      name: TableIdentifier,
      newPaths: Seq[String],
      tables: Seq[(TableIdentifier, String)],
      view: Option[SavedView],
      previous: Option[(String, String)] = None
  )

  def run(spark: SparkSession, cmd: CreateMaterializedViewCommand): Seq[Row] = {
    MvCatalog.ensureTables(spark)
    recoverInterrupted(spark, cmd.name, MvCatalog.lookupForRelation(spark, cmd.name)) match {
      case None =>
        SessionCatalogLookup.tableMetadata(spark, cmd.name).filterNot(_.tableType == CatalogTableType.VIEW).foreach {
          target =>
            val dest = sqlIdent(cmd.name)
            if (!target.provider.exists(_.equalsIgnoreCase("delta")))
              throw new AnalysisException(
                "_LEGACY_ERROR_TEMP_2273",
                Map(
                  "message" ->
                    s"$dest is not a Delta materialized view. Keep the existing table and CREATE MATERIALIZED VIEW under a new name."
                )
              )
            if (
              !DeltaTableVersion
                .requireSnapshot(spark, target.location.toString)
                .metadata
                .configuration
                .contains(CreateRecoveryWatermarksMarker)
            ) {
              val baseline = plainTarget(spark, cmd.name)
              return cmd
                .copy(orReplace = false, replacing = Some(Intent.fresh().copy(plainTarget = Some(baseline))))
                .run(spark)
            }
        }
        LostViewState.leftover(spark, cmd.name).foreach { left =>
          DeltaInputs.requireListedInputs(spark, cmd)
          if (StreamingDependencyWitness.configured(spark)) {
            if (left.refreshed)
              LostViewState.removeProven(spark, cmd.name, left, "CREATE OR REPLACE MATERIALIZED VIEW")
          } else {
            LostViewState.requireUnread(spark, left, "CREATE OR REPLACE MATERIALIZED VIEW")
            RefreshMutex.withLocks(Nil, mvLockKeys(spark, cmd.name, None)) {
              MvCatalog.withLifecycle(spark, cmd.name)(LostViewState.release(spark, left))
            }
          }
        }
        cmd.copy(orReplace = false).run(spark)
      case Some(meta) =>
        // An unchanged definition refreshes under these locks, and that refresh takes this view's keys and its
        // upstream keys again. Requesting one it does not hold while it holds the view inverts the global lock order,
        // so a failed resolution fails that path closed and a changed one starts over.
        val upstream = Try(resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1)
        val viewKeys = mvLockKeys(spark, cmd.name, Some(meta))
        // A refresh of an owned view also writes its child, which is one of its upstreams.
        val childKeys =
          OwnedInnerView.binding(meta).toSeq.flatMap(binding => mvLockKeys(spark, binding.child, None))
        val next = RefreshMutex.withLocks(upstream.getOrElse(Nil), viewKeys ++ childKeys) {
          MvCatalog
            .lookupForRelation(spark, cmd.name)
            .map { meta =>
              val held = MaterializedViewLifecycle.requireAttached(spark, cmd.name, recoverHeld(spark, meta))
              RefreshPolicyTransition.releaseJournal(spark, held)
            } match {
            case None => Some(cmd.copy(orReplace = false))
            case Some(live) if PublishedTable.enablesReplacement(live, cmd.properties) =>
              Some(cmd.copy(orReplace = false, ifNotExists = true))
            case Some(live) if PublishedTable.changesDestination(live, cmd.properties) =>
              reject(cmd.name, "a publisher must retain its declared destination and takeover guard")
            case Some(live) if PublishedTable.pendingHandoff(spark, live) =>
              if (cmd.refreshPolicy != live.refreshPolicy || !sameDefinition(spark, cmd, live))
                reject(cmd.name, "retry the pending publisher handoff before replacing its definition")
              if (!atConsumedCut(spark, cmd, live, spark.sql(cmd.originalQueryText).queryExecution.analyzed))
                reject(
                  cmd.name,
                  "complete the pending publisher handoff with the original CREATE MATERIALIZED VIEW IF NOT EXISTS, then retry CREATE OR REPLACE to refresh"
                )
              Some(cmd.copy(orReplace = false, ifNotExists = true))
            // An owned view reads its inputs through a subscription that retains nothing of its own.
            case Some(live)
                if cmd.sourceOptions.nonEmpty ||
                  live.properties.contains(DeltaSourcePolicy.Property) && OwnedInnerView.binding(live).isEmpty =>
              if (cmd.refreshPolicy != live.refreshPolicy || !sameDefinition(spark, cmd, live))
                reject(
                  cmd.name,
                  s"a Delta subscription requires an explicit lifecycle change. ${MaterializedDropPolicy.warning(spark, live)}"
                )
              Some(cmd.copy(orReplace = false, refreshExisting = Some(false)))
            case Some(live)
                if sameDefinition(spark, cmd, live, declaring = true, recomputable = true) &&
                  changedOwnTable(spark, live).isEmpty && RefreshPolicyTransition.wedgedPin(spark, live).isEmpty &&
                  recomputesInPlace(spark, cmd.name, live) =>
              val held = upstream.get
              if (
                resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1 != held ||
                mvLockKeys(spark, cmd.name, Some(live)) != viewKeys
              ) Some(cmd)
              else {
                // A key the view relies on can't change or go, so that is refused before the policy or rows change.
                MvColumnContract.requireKeyKept(spark, live, cmd.properties)
                val target = DeltaInputPlan.mvKey(spark, cmd.name)
                DeltaInputPlan.withApproval(spark, cmd.statementHash, target) { approval =>
                  // With requireScope, the unchanged definition's scope is this statement's to approve (#429).
                  DeltaInputPlan.validate(
                    spark,
                    approval,
                    if (!DeltaInputPlan.required(spark)) None
                    else
                      DeltaInputPlan.plainCreate(spark, cmd, Some(live.properties))
                  )
                  DeltaInputPlan.within(target) {
                    MvColumnContract.requireDeclarable(spark, live, cmd.properties, refreshed = true)
                    // Catch up under the current policy; explicit FULL is required to repair a STRICT refusal.
                    RefreshMaterializedViewCommand(cmd.name).run(spark)
                    if (cmd.refreshPolicy != live.refreshPolicy)
                      AlterMaterializedViewSetRefreshPolicyCommand(cmd.name, cmd.refreshPolicy).run(spark)
                    // Declaring a unique key checks the rows the view holds rather than rebuilding it.
                    MvCatalog
                      .lookupForRelation(spark, cmd.name)
                      .foreach(MvColumnContract.redeclare(spark, _, cmd.properties))
                  }
                }
                None
              }
            case Some(live) =>
              Some(cmd.copy(name = live.name, orReplace = false, replacing = Some(Intent.fresh())))
          }
        }
        next.fold(Seq.empty[Row])(_.run(spark))
    }
  }

  /** Declares the unique key that a CREATE IF NOT EXISTS states on the view it names, or removes the view's key when
    * the statement states none, when the view exists with the same definition, under the locks of a same-definition
    * CREATE OR REPLACE: a new key must hold on the view's rows, and the view is not rebuilt (see
    * [[MvColumnContract.redeclare]]). A statement that states the view's own key takes no lock and leaves the view as
    * it is, as one with another definition does under the locks. With `approval`, or under
    * `spark.openivm.retention.requireScope`, the statement's scope is validated before it touches the view (#429).
    *
    * A statement that restates a view every refresh refuses for a reason a rebuild clears takes the same locks (see
    * [[reconciliation]]). An INCREMENTAL STRICT view is rebuilt once, in place, by the REFRESH ... FULL its refusal
    * names, and keeps its policy and the views that read it. A view no refresh can rebuild in place is refused before
    * anything changes, naming the DROP after which the next CREATE creates it.
    */
  def declare(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      approval: Option[String],
      observed: Option[MvMetadata],
      beforeKeyWrite: () => Unit,
      recordRefresh: MaterializedViewCommandResult => Unit = _ => ()
  ): Option[Restatement] = {
    // An older engine stored a key without checking it, so restating that key checks it too.
    def stated(meta: MvMetadata): Boolean = {
      val key = cmd.properties.get(MvColumnContract.UniqueKeyProperty)
      key != meta.properties.get(MvColumnContract.UniqueKeyProperty) ||
      key.nonEmpty && !meta.properties.contains(MvColumnContract.VerifiedUniqueKey)
    }
    observed.orElse(Try(MvCatalog.lookupReadOnly(spark, cmd.name)).toOption.flatten).flatMap { meta =>
      MaterializedViewLifecycle.requireFeatureLevel(meta)
      // Check the definition first so this analysis can reuse the current statement's body plan.
      lazy val recordedQuery =
        meta.properties.get(RestatementSettingsKey).map(_ => StatementSnapshots.analyzed(spark, cmd.originalQueryText))
      lazy val settingsMatch = meta.properties.get(RestatementSettingsKey).exists { recorded =>
        FullSourceSnapshot.restatementSettingsMatch(spark, recorded, plans = recordedQuery.toSeq)
      }
      val guarded = cmd.properties.get(MaterializedViewLifecycle.QueryHashKey).exists(_.nonEmpty) &&
        ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf &&
        approval.isEmpty && !DeltaInputPlan.required(spark)
      if (
        guarded && !stated(meta) && !WindowPartitionKeys
          .lacksSettings(meta) && cmd.sourceOptions.isEmpty && cmd.refreshPolicy == meta.refreshPolicy &&
        !meta.properties.contains(JournalKey) && !meta.properties.contains(DeltaSourcePolicy.Property) &&
        meta.timeTravelPins.isEmpty && Try(
          sameStatement(spark, cmd, meta, declaring = true) &&
            ((readMvDependencyMap(meta.properties).exists(_.isEmpty) &&
              !StreamingDependencyWitness.storedSources(meta).exists(_.nonEmpty) &&
              !meta.properties.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey) &&
              BoundRestatement.matches(spark, cmd, meta)) ||
              (!FeatureGate.stateSyncAsyncEnabled(spark) && settingsMatch && recordedQuery
                .exists(plan => atConsumedCut(spark, cmd, meta, plan)) &&
                RecordedProjection.rederived(spark, cmd.name, meta, RecordedProjection.journaled(spark, meta)).isEmpty))
        ).getOrElse(false)
      )
        Some(Restatement(meta, consumedCut = true))
      else if (observed.nonEmpty) declare(spark, cmd, approval, None, beforeKeyWrite, recordRefresh)
      else {
        lazy val unchanged = cmd.refreshPolicy == meta.refreshPolicy && cmd.sourceOptions.isEmpty &&
          !meta.properties.contains(DeltaSourcePolicy.Property) &&
          sameDefinition(spark, cmd, meta, declaring = true, recomputable = true, analyzedPlan = recordedQuery) &&
          settingsMatch
        // sameDefinition checked the live source types of this exact SQL. A different stored body (including an
        // output-name rewrite), a changed definition, and every under-lock recheck still run the retyping probe.
        if (
          !stated(meta) && reconciliation(spark, cmd, meta, cmd.originalQueryText == meta.querySql && unchanged).isEmpty
        )
          Some(Restatement(meta, consumedCut = false)).filter(_ => unchanged)
        else {
          val upstream = Try(resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1)
          val viewKeys = mvLockKeys(spark, cmd.name, Some(meta))
          val changed = RefreshMutex.withLocks(upstream.getOrElse(Nil), viewKeys) {
            MvCatalog
              .lookupForRelation(spark, cmd.name)
              .map(live => live -> reconciliation(spark, cmd, live))
              .filter { case (live, found) =>
                found.nonEmpty || stated(live) && sameDefinition(spark, cmd, live, declaring = true)
              } match {
              case None                => false
              case Some((live, found)) =>
                // As in run: a failed resolution fails closed, and lock keys that changed start over.
                val held = upstream.get
                if (
                  resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1 != held ||
                  mvLockKeys(spark, cmd.name, Some(live)) != viewKeys
                ) true
                else {
                  // Only a CREATE IF NOT EXISTS is refused here: a CREATE OR REPLACE of a view with a Delta subscription
                  // runs as one only when it states the key the view declares.
                  MvColumnContract.requireKeyKept(spark, live, cmd.properties, restating = true)
                  if (approval.nonEmpty || DeltaInputPlan.required(spark))
                    DeltaInputPlan.validate(spark, approval, DeltaInputPlan.inspect(spark, cmd))
                  DeltaInputPlan.within(DeltaInputPlan.mvKey(spark, cmd.name)) {
                    val view = sqlIdent(cmd.name)
                    val rebuild = found.collect { case Right(refresh) =>
                      refresh.copy(onCompleted = Some(recordRefresh))
                    }
                    found.collect { case Left(rederived) => rederived }.foreach { rederived =>
                      val remedy = RefreshPolicyTransition.wedgedRecovery(spark, view, live) +
                        ": after the DROP, the next CREATE MATERIALIZED VIEW IF NOT EXISTS creates it with this build's " +
                        "projection"
                      throw RecordedProjection.refusal(view, strict = false, rederived.earlier, Some(remedy))
                    }
                    val recovering = unacknowledged(spark, live)
                    MvColumnContract.requireDeclarable(spark, live, cmd.properties, recovering || rebuild.nonEmpty)
                    // The rebuild journals and publishes as REFRESH ... FULL does, records its reason, and recovers a
                    // refresh that stopped after writing.
                    rebuild match {
                      case Some(refresh) =>
                        // A resumption refreshes as REFRESH does where that refresh can, as RESUME INPUTS does.
                        if (refresh.resumeInputs)
                          ResumeMaterializedViewInputsCommand.resuming(
                            spark,
                            refresh,
                            allowRebaseline = live.properties.contains(DeltaSourcePolicy.Property) &&
                              DeltaInputs.canImplicitlyRebaseline(spark, live)
                          )
                        else refresh.run(spark)
                        val sources = refresh.rebaselined.toSeq.sorted.map { case (source, why) => s"$source=$why" }
                        logWarning(
                          s"[openivm-mv] create_if_not_exists view='$view' outcome='reconciled' " +
                            s"reason='${refresh.reconciled.getOrElse("")}' sources='${sources.mkString(",")}'"
                        )
                      // A refresh that stopped after writing leaves the view stale until a refresh recovers it (#348).
                      case None =>
                        if (recovering)
                          RefreshMaterializedViewCommand(cmd.name, onCompleted = Some(recordRefresh)).run(spark)
                    }
                    MvCatalog
                      .lookupForRelation(spark, cmd.name)
                      .foreach(
                        MvColumnContract
                          .redeclare(spark, _, cmd.properties, restating = true, beforeWrite = beforeKeyWrite)
                      )
                  }
                  false
                }
            }
          }
          if (changed) declare(spark, cmd, approval, None, beforeKeyWrite, recordRefresh) else None
        }
      }
    }
  }

  /** For an ordinary CDF view exactly at its consumed cut, there is no pending change history to reconcile.
    * Resolve the actual SQL (including session-local names and functions), but use its resolved input logs
    * rather than scanning the MV catalog or resolving each source again. Managed inputs retain their own
    * generation and replacement checks on the ordinary path.
    */
  private def atConsumedCut(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      queryPlan: LogicalPlan
  ): Boolean = {
    val recorded = meta.properties.get(CdfCreateSnapshots.Property).toSeq.flatMap(CdfCreateSnapshots.decode)
    if (
      recorded.isEmpty || recorded.exists(!_.tracked) || recorded.map(_.name).sorted != meta.sourceTables.sorted ||
      StreamingDependencyWitness.storedSources(meta).exists(_.nonEmpty) ||
      !readMvDependencyMap(meta.properties).exists(_.isEmpty) ||
      meta.properties.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey)
    ) return false
    val target = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(meta.location)))
    if (
      target.version != meta.lastVersion ||
      !meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.metadata.id)
    ) return false
    def visible(name: String) = !name.startsWith("openivm_")
    val publicSchema =
      if (meta.usesBackingDataTable) StatementSnapshots.table(spark, sqlIdent(cmd.name)).schema else target.schema
    val expected = publicSchema.fields.toSeq.filter(f => visible(f.name)).map(f => f.name -> f.dataType)
    val output   = queryPlan.output.map(a => a.name -> a.dataType)
    if (output != expected || queryPlan.collectWithSubqueries { case v: View => v }.nonEmpty) return false
    val (names, schemas, _, _) = collectSourceSchemas(queryPlan)
    if (
      names.sorted != meta.sourceTables.sorted || !SourceReadColumns.recorded(meta).exists { columns =>
        MvCatalog.schemaFingerprint(schemas, Map.empty, columns.read) == meta.sourceSchemaFingerprint
      }
    ) return false
    val inputs = DeltaInputs.occurrences(queryPlan)
    inputs.map(_._1).distinct.sorted == names.sorted && inputs.forall { case (name, scan) =>
      (recorded.find(_.name == name), relationDeltaLogs(scan)) match {
        case (Some(entry), Seq(Some(log))) =>
          val snapshot = StatementSnapshots.latest(log)
          normalizeDeltaPath(log.dataPath) == normalizeDeltaPath(new Path(entry.dataPath)) &&
          snapshot.metadata.id == entry.tableId && !snapshot.metadata.configuration.contains(
            CreateRecoveryWatermarksMarker
          ) &&
          snapshot.metadata.configuration.get("delta.enableChangeDataFeed").exists(_.equalsIgnoreCase("true")) &&
          meta.changeWatermarks.get(name).contains(ChangeWatermark.DeltaVersion(snapshot.version))
        case _ => false
      }
    }
  }

  /** What restating `meta`'s view with `cmd` does about a view that every refresh refuses for a reason only a rebuild
    * clears, when `cmd` restates it (see [[restates]]): refuse one whose recorded projection no refresh can rebuild in
    * place (Left), or rebuild an INCREMENTAL STRICT one once with the REFRESH ... FULL that each refusal names (Right),
    * recording the reason that refusal names. A refresh refuses, as it checks them:
    *   - a projection an earlier build recorded (#451, #480), at the version a stopped refresh's journal restores;
    *   - SQL settings an earlier build did not record (#834);
    *   - a column the view reads whose type changed while every column it read is still there (#476), and each source
    *     is still the one the view subscribed to;
    *   - in Delta CDF mode, a source that is no longer the table the view recorded, whose change rows the view has not
    *     consumed are gone, or that was overwritten, but not one replaced in place, whose rows a refresh reads as
    *     their difference (#413, #477).
    */
  private def reconciliation(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      typesChecked: => Boolean = false
  ): Option[Either[RecordedProjection.Rederived, RefreshMaterializedViewCommand]] =
    if (!restates(spark, cmd, meta)) resumption(spark, cmd, meta)
    else {
      def rebuild(reason: String, sources: Map[String, String] = Map.empty) =
        Some(
          Right(RefreshMaterializedViewCommand(cmd.name, full = true, reconciled = Some(reason), rebaselined = sources))
        )
      val drift = RecordedProjection.rederived(spark, cmd.name, meta, RecordedProjection.journaled(spark, meta))
      drift.filterNot(RecordedProjection.rebuildsInPlace(spark, meta, _)) match {
        case Some(rederived)                                               => Some(Left(rederived))
        case None if meta.refreshPolicy != RefreshPolicy.IncrementalStrict => None
        case None if drift.nonEmpty                                        => rebuild(RecordedProjection.Reason)
        case None if WindowPartitionKeys.lacksSettings(meta) => rebuild(WindowPartitionKeys.MissingSettings)
        case None if !typesChecked && SourceFingerprint.retypedCommitted(spark, meta) =>
          rebuild(SourceFingerprint.RetypedReason)
        case None =>
          val lost = lostHistory(spark, meta, refreshReads = true) ++ replacedIdentities(spark, meta)
          if (lost.isEmpty) None else rebuild("cdf_rebaseline", lost)
      }
    }

  /** Whether `cmd`, a CREATE IF NOT EXISTS, restates `meta`'s definition: the same statement (see
    * [[sameStatement]]) and policy, without a Delta subscription, whose refresh refuses to recompute by design. Unlike
    * [[sameDefinition]], what the view's sources and rows hold now is not compared: that is what it reconciles.
    */
  private def restates(spark: SparkSession, cmd: CreateMaterializedViewCommand, meta: MvMetadata): Boolean =
    try
      cmd.refreshPolicy == meta.refreshPolicy && cmd.sourceOptions.isEmpty &&
        !meta.properties.contains(DeltaSourcePolicy.Property) && sameStatement(spark, cmd, meta, declaring = true)
    catch { case NonFatal(_) => false }

  /** A view with a Delta subscription that `cmd` restates with the same statement and policy, whose every refresh
    * refuses until ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT re-cuts its inputs (see
    * [[DeltaInputs.resumeReason]]): resumed once, as that statement does (#518). Where only its own refreshes wrote its
    * table past what its OpenIVM state can publish (see [[DeltaInputRefresh.stopped]]), the run's REFRESH publishes,
    * or restores and replays, them where it can, and resumes the view's inputs only where it refuses.
    */
  private def resumption(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata
  ): Option[Either[RecordedProjection.Rederived, RefreshMaterializedViewCommand]] =
    if (
      !Try(
        cmd.refreshPolicy == meta.refreshPolicy && meta.properties.contains(DeltaSourcePolicy.Property) &&
          sameStatement(spark, cmd, meta, declaring = true)
      ).getOrElse(false)
    ) None
    else
      DeltaInputs.resumeReason(spark, meta) match {
        case Some(_) =>
          Some(
            Right(
              RefreshMaterializedViewCommand(
                cmd.name,
                reconciled = Some(DeltaInputRefresh.Resumed),
                resumeInputs = true
              )
            )
          )
        case None =>
          if (DeltaInputRefresh.stopped(spark, meta).nonEmpty) DeltaInputRefresh.restate(spark, meta)
          None
      }

  /** Each tracked source of `meta`'s view that is no longer the Delta table the view recorded, as a refresh in Delta
    * CDF mode finds it before it recomputes the view (#419).
    */
  private def replacedIdentities(spark: SparkSession, meta: MvMetadata): Map[String, String] =
    if (
      ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf ||
      meta.refreshType == RefreshTypeCode.FullRefresh || meta.refreshType == RefreshTypeCode.Static
    ) Map.empty
    else
      Try(CdfCreateSnapshots.replacedSources(spark, meta.properties, meta.sourceTables))
        .map(_.map { case (source, _) => source -> "source_identity_changed" })
        .getOrElse(Map.empty)

  /** Refuses a CREATE OR REPLACE that would redefine the view `name`, or with `restating` a CREATE IF NOT EXISTS that
    * would restate it, for `reason`, naming the statement that was run.
    */
  def reject(name: TableIdentifier, reason: String, restating: Boolean = false): Nothing = {
    val statement =
      if (restating) "CREATE MATERIALIZED VIEW IF NOT EXISTS cannot restate" else "CREATE OR REPLACE cannot redefine"
    throw new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map("message" -> s"$statement materialized view ${sqlIdent(name)}: $reason. The existing view is unchanged.")
    )
  }

  /** Admits a redefinition of `meta`, rejecting every view whose state the swap cannot restore. */
  def admit(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      lockedPath: Option[String],
      readerRebuild: Boolean
  ): MvMetadata = {
    val name = cmd.name
    // A view that cannot refresh either names in its refusal what recovers it: one whose interrupted refresh policy
    // change can never finish (#344), and one whose own table changed its columns.
    lazy val recovery = RefreshPolicyTransition.wedgedPin(spark, meta) match {
      case Some(version) =>
        s", and log cleanup or VACUUM removed version $version of its Delta table, which its interrupted refresh " +
          s"policy change journaled: ${RefreshPolicyTransition.wedgedRecovery(spark, sqlIdent(name), meta)}"
      case None =>
        changedOwnTable(spark, meta).fold("") { head =>
          s", and its own Delta table changed columns after version ${meta.lastVersion}, which its last refresh " +
            s"recorded: ${DeltaInputRefresh.recovery(spark, sqlIdent(name), meta, head)}"
        }
    }
    refusal(
      spark,
      name,
      meta,
      Some(lockedPath),
      changedQuery = readerRebuild || !matchesQuery(spark, cmd, cmd.originalQueryText, meta)
    )
      .foreach(reason => reject(name, reason + recovery))
    meta
  }

  /** The first reason a replacement refuses to redefine `meta`. A replacement checks it under its locks, which hold
    * `locked`. Without them, as when a refusal names what rebuilds a view, the two checks that resolve the live view
    * are skipped: OpenIVM's ownership of it and the data location the locks hold.
    */
  private[commands] def refusal(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      locked: Option[Option[String]] = None,
      changedQuery: Boolean = false
  ): Option[String] = {
    def check(ok: => Boolean, reason: => String): Option[String] =
      if (
        try ok
        catch { case NonFatal(_) => false }
      ) None
      else Some(reason)
    val props        = meta.properties
    val registered   = if (meta.usesBackingDataTable) dataTableId(name) else name
    lazy val managed = LakehouseRoots.managedTablesRoot(spark, name.database).nonEmpty
    check(!props.contains(JournalKey), "an earlier replacement has not been recovered")
      .orElse(
        check(
          !managed || changedQuery,
          if (LakehouseRoots.explicitManagedTablesRoot(spark).nonEmpty) "spark.openivm.managedTablesRoot is set"
          else "its database is a lakehouse that manages table locations"
        )
      )
      .orElse(check(!props.contains(GroupedWindowInputKey), "it maintains grouped-window state"))
      .orElse(check(meta.timeTravelPins.isEmpty && !hasPinnedOperationGuard(spark, name), "it pins source snapshots"))
      // A switch whose pinned version no RESTORE returns to can never finish; replacing the view rebuilds it (#344).
      .orElse(
        check(
          !props.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey) &&
            !props.contains(MvMetadata.SourceVersionAdvanceCascadePathKey) &&
            !props.contains(PinRebindRepairRequiredKey) &&
            (!props.contains(RefreshPolicyTransition.ViewPinVersionKey) ||
              RefreshPolicyTransition.wedgedPin(spark, meta).nonEmpty),
          "a source-version advance or pin repair is pending"
        )
      )
      .orElse(
        check(
          locked.isEmpty || MaterializedViewLifecycle.liveOwnership(spark, name, meta).publicOwned,
          "OpenIVM does not own it"
        )
      )
      .orElse(
        check(
          locked.forall(path => path.isDefined && mvBackingIdentity(spark, meta).map(_._1) == path),
          "its data moved while the replacement acquired its locks"
        )
      )
      .orElse {
        if (!changedQuery) check(!readBy(spark, meta), "other materialized views or streaming tables read it")
        else {
          val others = StreamingTableManager
            .resolveMaterializedCascadeDescendants(spark, meta)
            .filterNot(_.kind == "materialized")
          if (others.nonEmpty)
            Some(
              "streaming readers still bind the old generation: " + others
                .map(_.name.mkString("."))
                .sorted
                .mkString(", ") +
                s"; keep ${sqlIdent(name)} and its checkpoints, CREATE the replacement under a new name and migrate readers. " +
                "To reuse the original name, preserve retained history and definitions, run " +
                others
                  .map(t => "DROP STREAMING TABLE " + t.name.map(p => s"`${p.replace("`", "``")}`").mkString("."))
                  .sorted
                  .mkString(", ") +
                ", retry the replacement, then recreate the affected readers from retained inputs"
            )
          else
            reader(spark, meta, unboundOnly = true).map { child =>
              s"${sqlIdent(child.name)} has no verified source-generation binding; keep it and CREATE the replacement under a new name. " +
                s"To reuse ${sqlIdent(name)}, preserve retained history and dependent definitions, DROP MATERIALIZED VIEW ${sqlIdent(child.name)}, " +
                "retry the replacement and recreate that reader and its descendants"
            }
        }
      }
      .orElse(
        check(
          (managed || SessionCatalogLookup
            .getTableMetadata(spark, registered)
            .tableType == CatalogTableType.EXTERNAL) &&
            registrationResolvesTo(spark, registered, meta.location),
          "its catalog registration is not an external table at its data location"
        )
      )
  }

  /** Whether a materialized view or a streaming table reads `meta`'s Delta table. */
  private[commands] def readBy(spark: SparkSession, meta: MvMetadata): Boolean =
    StreamingTableManager.resolveMaterializedCascadeDescendants(spark, meta).nonEmpty || reader(spark, meta).nonEmpty

  /** A view that reads `meta`'s Delta table through a recorded dependency or its live sources. An unresolved
    * source, or a V2 relation that is not a Delta table, conservatively counts as a reader.
    */
  private def reader(
      spark: SparkSession,
      meta: MvMetadata,
      unboundOnly: Boolean = false
  ): Option[MvMetadata] = {
    val key = metaName(meta.name)
    val identity @ (path, _) =
      mvBackingIdentity(spark, meta).getOrElse(throw new IllegalStateException(s"$key has no data"))
    val reads = scala.collection.mutable.Map.empty[String, Boolean]
    def readsNow(source: String): Boolean =
      reads.getOrElseUpdate(
        source,
        source.split('.').last.equalsIgnoreCase(meta.name.table) ||
          readDeltaPaths(spark.table(source).queryExecution.analyzed).forall(_.contains(path))
      )
    MvCatalog.list(spark).find { other =>
      val deps  = readMvDependencyMap(other.properties).toOption.toSeq.flatten
      val bound = deps.exists(d => d.key == key && (d.deltaLogDataPath, d.deltaTableMetadataId) == identity)
      metaName(other.name) != key && (!unboundOnly || !bound) &&
      (deps.exists(d => d.key == key || (d.deltaLogDataPath, d.deltaTableMetadataId) == identity) ||
        other.sourceTables.exists(readsNow))
    }
  }

  /** Keep the published name and its backing table intact while the swap is prepared. */
  def prepare(spark: SparkSession, name: TableIdentifier, old: MvMetadata, newPaths: Seq[String]): Journal = {
    val qualified = plain(MvCatalog.qualifiedName(spark, name))
    val table     = if (old.usesBackingDataTable) dataTableId(qualified) else qualified
    val oldId = mvBackingIdentity(spark, old)
      .getOrElse(
        throw new IllegalStateException(s"Missing replacement source at ${old.location}")
      )
      ._2
    val view =
      if (!old.usesBackingDataTable) None
      else {
        val desc = SessionCatalogLookup.getTableMetadata(spark, name)
        if (desc.tableType != CatalogTableType.VIEW || desc.viewText.isEmpty)
          throw new IllegalStateException(s"${sqlIdent(name)} is not the public view of its materialized view")
        Some(SavedView(qualified, desc.viewText.get, savedProperties(desc), desc.viewCatalogAndNamespace))
      }
    val journal = Journal(qualified, newPaths, Seq(table -> old.location), view, Some(old.location -> oldId))
    MvCatalog.upsert(spark, old.copy(properties = old.properties + (JournalKey -> encode(journal))))
    journal
  }

  /** The catalog row is the commit point. Neither the backing name nor the public
    * name can expose the next generation before that write is confirmed.
    */
  def publish(
      spark: SparkSession,
      before: Journal,
      meta: MvMetadata,
      view: Option[SavedView]
  ): Unit = {
    val (oldTable, oldPath) = before.tables.head
    val old = MvCatalog
      .lookupStored(spark, meta.name)
      .getOrElse(
        throw new IllegalStateException(s"Missing replacement journal for ${sqlIdent(before.name)}")
      )
    require(old.properties.get(JournalKey).exists(text => decode(text) == before), "Replacement journal changed")
    val oldId = before.previous.get._2
    require(
      old.location == oldPath && old.properties.get(MvMetadata.TargetDeltaTableIdKey).forall(_ == oldId),
      "Replacement source changed"
    )
    val targetId = meta.properties(MvMetadata.TargetDeltaTableIdKey)
    require(
      before.newPaths.contains(meta.location) && targetId != oldId &&
        deltaIdentityAt(spark, meta.location).flatMap(_._1).contains(targetId),
      "Staged replacement changed before publication"
    )
    validateCatalogRegistration(spark, oldTable, oldPath, requireExists = true, expectedTableId = Some(oldId))
    val table = if (meta.usesBackingDataTable) dataTableId(before.name) else before.name
    require(view.isDefined == meta.usesBackingDataTable, "Incomplete replacement view")
    if (table != oldTable && table != before.name && SessionCatalogLookup.tableExists(spark, table))
      reject(before.name, s"${sqlIdent(table)} already exists")
    val after   = Journal(before.name, Nil, Seq(table -> meta.location), view, before.previous)
    val pending = meta.copy(properties = meta.properties.updated(JournalKey, encode(after)))
    before.view.foreach { saved =>
      val current = SessionCatalogLookup.getTableMetadata(spark, saved.ident)
      require(matches(current, saved), s"Public view ${sqlIdent(saved.ident)} changed during replacement")
      spark.sql(s"DROP VIEW ${sqlIdent(saved.ident)}")
    }
    spark.sql(s"DROP TABLE ${sqlIdent(oldTable)}")
    CommandConcurrencyInjection.replaceSwapPoint(published = false)
    MvCatalog.upsert(spark, pending)
    require(
      MvCatalog
        .lookupStored(spark, meta.name)
        .exists(current =>
          current.location == meta.location &&
            current.properties.get(JournalKey) == pending.properties.get(JournalKey) &&
            current.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(targetId)
        ),
      s"Replacement publication not confirmed for ${sqlIdent(before.name)}"
    )
  }

  private def matchesBackingWrapper(
      spark: SparkSession,
      public: TableIdentifier,
      backing: TableIdentifier,
      location: String,
      view: SavedView,
      desc: CatalogTable
  ): Boolean =
    matches(desc, view) || (
      desc.tableType == CatalogTableType.VIEW && desc.viewOriginalText.contains(view.text) &&
        savedProperties(desc) == view.properties && desc.properties.get("xCatalogTableType").contains("VIEW") &&
        desc.properties.contains("xCatalogMetadataVersion") && {
          // Fabric preserves the submitted query and qualifies its backing name in the effective query.
          val from = " FROM " + sqlIdent(backing)
          val at   = view.text.indexOf(from)
          at >= 0 && at == view.text.lastIndexOf(from) && {
            val resolved = managedBackingReference(spark, public)
            val expanded = view.text.patch(at, " FROM " + resolved, from.length)
            desc.viewText.contains(expanded) &&
            readDeltaPaths(spark.sql(expanded).queryExecution.analyzed).exists(paths =>
              paths.size == 1 && samePath(spark, normalizedDeltaPath(paths.head).toString, location)
            )
          }
        }
    )

  private[commands] def matchesCreateWrapper(
      spark: SparkSession,
      public: TableIdentifier,
      backing: TableIdentifier,
      location: String,
      view: SavedView,
      desc: CatalogTable,
      recovering: Boolean
  ): Boolean = {
    if (
      desc.tableType != CatalogTableType.VIEW || (recovering && (desc.viewCatalogAndNamespace != (spark.catalog
        .currentCatalog() +: spark.sessionState.catalogManager.currentNamespace.toSeq) ||
        !matchesBackingWrapper(spark, public, backing, location, view, desc))) ||
      !SessionCatalogLookup.tableMetadata(spark, public).contains(desc)
    ) return false
    val actual   = spark.table(sqlIdent(public))
    val expected = spark.sql(view.text)
    actual.schema.fieldNames.sameElements(expected.schema.fieldNames) &&
    readDeltaPaths(actual.queryExecution.analyzed).exists(paths =>
      paths.size == 1 && samePath(spark, normalizedDeltaPath(paths.head).toString, location)
    ) && actual.queryExecution.optimizedPlan.sameResult(expected.queryExecution.optimizedPlan)
  }

  private def matches(desc: CatalogTable, saved: SavedView): Boolean =
    desc.tableType == CatalogTableType.VIEW && desc.viewText.contains(saved.text) &&
      savedProperties(desc) == saved.properties

  /** Undoes a replacement that did not publish its metadata. */
  def rollback(spark: SparkSession, old: MvMetadata, newPaths: Seq[String]): Unit =
    MvCatalog.lookupStored(spark, old.name) match {
      case Some(current) if current.properties.contains(JournalKey) => restore(spark, current); ()
      case current =>
        val used = (current.toSeq ++ MvCatalog.list(spark)).map(_.location)
        newPaths
          .filterNot(path => samePath(spark, path, old.location) || used.exists(samePath(spark, _, path)))
          .foreach(deletePath(spark, _))
    }

  /** `published`, the row of `old`'s replacement, recording `old`'s data for retirement with what `old` still had to
    * retire.
    */
  def withRetirement(published: MvMetadata, journal: Journal, old: MvMetadata): MvMetadata = {
    val due = retirements(old) ++ journal.previous.filter(_._1 == old.location)
    if (due.isEmpty) published
    else published.copy(properties = published.properties + (RetireKey -> encodeRetirements(due)))
  }

  /** Deletes the data the published replacement of `name` retired and keeps in the view's row what it could not
    * delete. The replacement is published, so a failed delete only leaves that data to the next replacement or DROP.
    */
  private def retire(spark: SparkSession, name: TableIdentifier, keep: Seq[String]): Unit =
    try
      MvCatalog.lookupStored(spark, name).filter(_.properties.contains(RetireKey)).foreach { live =>
        val (deleted, outstanding) = settle(spark, live, keep)
        val settled                = retirements(live).keySet -- outstanding.keySet
        OpenIvmStateBarrier.withMutation(spark) {
          deleted.foreach { case (path, id) => CreatePublicationLedger.forget(spark, path, id) }
          MvCatalog.lookupStored(spark, name).foreach { current =>
            val remaining = retirements(current).filter { case (path, _) => !settled.contains(path) }
            if (remaining != retirements(current))
              MvCatalog.upsert(
                spark,
                current.copy(properties =
                  if (remaining.isEmpty) current.properties - RetireKey
                  else current.properties + (RetireKey -> encodeRetirements(remaining))
                )
              )
          }
        }
        if (outstanding.nonEmpty)
          logWarning(
            s"[openivm] replaced ${sqlIdent(name)}, but could not remove the replaced data at " +
              s"${outstanding.keys.mkString(", ")}; the next CREATE OR REPLACE or DROP of the view removes it"
          )
      }
    catch {
      case NonFatal(error) =>
        logWarning(s"[openivm] replaced ${sqlIdent(name)}; its replaced data is retired later: $error")
    }

  /** Deletes the retired data `live`'s row records, except at `keep`.
    *
    * Only data that still holds its recorded Delta table, written by an OpenIVM CREATE, and that no materialized view
    * uses is deleted. Data that holds another table or that a view uses is no longer this view's to delete, and its
    * record is settled without deleting it. A path without a `_delta_log` directory holds no Delta table, for example
    * after a delete that stopped partway: nothing proves its remaining files are this view's, so they are left in place
    * with a warning and the record is settled. A `_delta_log` that cannot be read, or any other failure, keeps the
    * record outstanding.
    *
    * @return the records whose data is gone, and the outstanding ones; any other record is settled
    */
  private[commands] def settle(
      spark: SparkSession,
      live: MvMetadata,
      keep: Seq[String] = Seq.empty
  ): (Map[String, String], Map[String, String]) = {
    val outcomes = retirements(live).map { case (location, id) =>
      val outcome =
        try {
          val path = new Path(location)
          val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
          if (!fs.exists(path)) Some(true)
          else if (
            (keep :+ live.location).exists(samePath(spark, _, location)) ||
            MvCatalog.list(spark).exists(meta => samePath(spark, meta.location, location))
          ) None
          else if (!fs.exists(new Path(path, "_delta_log"))) {
            logWarning(
              s"[openivm] the replaced data of ${sqlIdent(live.name)} at $location holds no Delta table; " +
                "leaving its remaining files in place"
            )
            None
          } else
            deltaIdentityAt(spark, location) match {
              case Some((Some(table), config))
                  if table == id && config.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true")) =>
                CreateRecoveryProof.retire(spark, location, id)
                CommandConcurrencyInjection.maybeBeforeRetiredDataDeletion(location)
                deletePath(spark, location)
                Some(!fs.exists(path))
              case Some((Some(_), _)) => None
              case _                  => Some(false)
            }
        } catch { case NonFatal(_) => Some(false) }
      (location, id) -> outcome
    }
    (
      outcomes.collect { case (record, Some(true)) => record }.toMap,
      outcomes.collect { case (record, Some(false)) => record }.toMap
    )
  }

  private def retirements(meta: MvMetadata): Map[String, String] =
    meta.properties.get(RetireKey).fold(Map.empty[String, String]) { text =>
      val root = mapper.readTree(text)
      (0 until root.size()).map(root.get).map(pair => pair.get(0).asText() -> pair.get(1).asText()).toMap
    }

  private def encodeRetirements(due: Map[String, String]): String = {
    val root = mapper.createArrayNode()
    due.toSeq.sorted.foreach { case (path, id) => root.addArray().add(path).add(id) }
    mapper.writeValueAsString(root)
  }

  /** A child cannot bind either side of a swap until the parent's name is stable.
    * Older interrupted swaps may already have registered one of the staged paths.
    */
  def pendingPaths(meta: MvMetadata): Seq[String] =
    meta.properties.get(JournalKey).toSeq.flatMap { text =>
      val journal = decode(text)
      val quarantine = for {
        (path, _) <- journal.previous
        name      <- meta.properties.get(KindQuarantine) if meta.properties.get(KindManaged).contains("true")
      } yield new Path(new Path(path).getParent, name).toString
      (meta.location +: journal.newPaths) ++ journal.previous.map(_._1) ++ quarantine
    }

  /** Views undergoing replacement that `plan` reads. */
  def unpublishedReads(spark: SparkSession, plan: LogicalPlan, catalog: => Seq[MvMetadata]): Seq[MvMetadata] = {
    val reads = analyzedDeltaPaths(plan)
    if (reads.isEmpty) Nil
    else {
      val hconf     = spark.sessionState.newHadoopConf()
      lazy val uris = reads.map(java.net.URI.create)
      def qualified(location: String): java.net.URI = {
        val path = new Path(location)
        path.getFileSystem(hconf).makeQualified(path).toUri.normalize()
      }
      catalog.filter(meta => pendingPaths(meta).exists(path => uris.contains(qualified(path))))
    }
  }

  /** Refuses a CREATE that reads an unpublished replacement generation. CREATE first waits for a replacement running
    * in this driver, so one still pending under its locks crashed, started again or runs in another driver.
    */
  def requirePublishedSources(
      spark: SparkSession,
      name: TableIdentifier,
      plan: LogicalPlan,
      catalog: => Seq[MvMetadata]
  ): Unit =
    unpublishedReads(spark, plan, catalog).headOption.foreach { meta =>
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" ->
            (s"CREATE MATERIALIZED VIEW ${sqlIdent(name)} reads a generation of materialized view " +
              s"${sqlIdent(meta.name)} that an unfinished CREATE OR REPLACE has not published. Retry after it " +
              s"finishes, or run REFRESH MATERIALIZED VIEW ${sqlIdent(meta.name)} to recover an interrupted one.")
        )
      )
    }

  /** Restores a journaled view found by a command that does not hold its locks. */
  def recoverInterrupted(spark: SparkSession, name: TableIdentifier, found: Option[MvMetadata]): Option[MvMetadata] =
    found.orElse(storedJournal(spark, name)).filter(_.properties.contains(JournalKey)) match {
      case None => found
      case Some(meta) =>
        val creationNamespace = MvCreationNamespace.resolve(spark, meta)
        creationNamespace.filterNot(_.isCurrent(spark)).foreach { context =>
          return org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
            context.applyTo(isolated, meta.name.toString)
            recoverInterrupted(isolated, name, found)
          }
        }
        RefreshMutex.withLocks(mvLockKeys(spark, name, Some(meta))) {
          MvCatalog.lookupStored(spark, meta.name).map(recoverHeld(spark, _))
        }
    }

  /** Restores a journaled view for a caller that already holds its locks. */
  def recoverHeld(spark: SparkSession, meta: MvMetadata): MvMetadata =
    if (meta.properties.contains(JournalKey)) restore(spark, meta) else meta

  def recoverHeld(spark: SparkSession, name: TableIdentifier, found: Option[MvMetadata]): Option[MvMetadata] =
    found.orElse(storedJournal(spark, name)) match {
      case Some(meta) if meta.properties.contains(JournalKey) => Some(restore(spark, meta))
      case _                                                  => found
    }

  def requireNoPendingSwap(spark: SparkSession, name: TableIdentifier, found: Option[MvMetadata]): Unit =
    require(
      !found.orElse(storedJournal(spark, name)).exists(_.properties.contains(JournalKey)),
      s"CREATE OR REFRESH refused ${sqlIdent(name)}: replacement pending"
    )

  private def storedJournal(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    val qualified = plain(MvCatalog.qualifiedName(spark, name))
    Seq(qualified, TableIdentifier(name.table)).distinct.iterator
      .flatMap(MvCatalog.lookupStored(spark, _))
      .find(_.properties.get(JournalKey).exists(journal => decode(journal).name == qualified))
  }

  /** Recovers a journaled swap under the view's lifecycle lease. The view's locks serialize commands only within one
    * driver, and a swap still running on another driver holds the lease until it publishes or rolls back. Recovering
    * beside that swap would restore or finish a generation it is still publishing, so this fails after five seconds
    * instead. The swap may end meanwhile, so the journal is read again under the lease.
    */
  private def restore(spark: SparkSession, found: MvMetadata): MvMetadata =
    MvCatalog.withLifecycle(spark, found.name) {
      MvCatalog.lookupStored(spark, found.name) match {
        case Some(meta) if meta.properties.contains(JournalKey) => restoreJournal(spark, meta)
        case Some(meta)                                         => meta
        case None =>
          throw new IllegalStateException(
            s"Materialized view ${sqlIdent(found.name)} was dropped by another driver during its recovery"
          )
      }
    }

  private def restoreJournal(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    if (meta.properties.contains(KindQuarantine)) return installKind(spark, meta)
    if (meta.properties.contains(ManagedBase)) return installManaged(spark, meta)
    val journal   = decode(meta.properties(JournalKey))
    val fenced    = journal.previous.nonEmpty
    val committed = fenced && journal.newPaths.isEmpty
    // Before anything else, so a journal whose relation lost its table changes nothing.
    val detached = requireDetachedTables(spark, meta, journal)
    val expectedId = meta.properties
      .get(MvMetadata.TargetDeltaTableIdKey)
      .orElse(journal.previous.collect { case (path, id) if path == meta.location => id })
    if (fenced) {
      val data = if (meta.usesBackingDataTable) dataTableId(journal.name) else journal.name
      require(
        journal.tables == Seq(data -> meta.location) &&
          journal.view.map(_.ident) == (if (meta.usesBackingDataTable) Some(journal.name) else None) &&
          expectedId.nonEmpty && deltaIdentityAt(spark, meta.location).flatMap(_._1) == expectedId,
        s"Cannot install unverified replacement for ${sqlIdent(journal.name)}"
      )
    }
    val newPaths = journal.newPaths.filterNot(samePath(spark, _, meta.location))
    def describe(id: TableIdentifier): Option[CatalogTable] = SessionCatalogLookup.tableMetadata(spark, id)
    CommandLocalState.withDmlBypass {
      val registrations = journal.name +: journal.tables.map(_._1)
      val inspect       = if (fenced) registrations else registrations :+ dataTableId(journal.name)
      inspect.distinct.foreach { id =>
        describe(id).foreach { desc =>
          if (desc.tableType == CatalogTableType.VIEW) {
            val keep = journal.view.exists(saved => saved.ident == id && matches(desc, saved))
            if (!keep) {
              require(!fenced, s"Cannot overwrite a different view at ${sqlIdent(id)}")
              spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(id)}")
            }
          } else if (
            !journal.tables.exists { case (table, path) => table == id && registrationResolvesTo(spark, id, path) }
          ) {
            if (!fenced && newPaths.exists(registrationResolvesTo(spark, id, _)))
              spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(id)}")
            else
              throw new IllegalStateException(
                s"Cannot recover materialized view ${sqlIdent(journal.name)}: ${sqlIdent(id)} is not one of its relations"
              )
          }
        }
      }
      journal.tables.foreach { case (id, path) =>
        CreateCatalogPublicationAdmission.withPermit(spark) {
          if (!SessionCatalogLookup.tableExists(spark, id)) spark.sql(createCatalogRegistrationSql(id, path))
          if (fenced)
            validateCatalogRegistration(spark, id, path, requireExists = true, expectedTableId = expectedId)
          else if (
            !registrationResolvesTo(spark, id, path) || deltaIdentityAt(spark, path).flatMap(_._1) != detached.get(path)
          )
            throw new IllegalStateException(s"Cannot re-register ${sqlIdent(id)} at $path")
        }
      }
      journal.view.filterNot(saved => SessionCatalogLookup.tableExists(spark, saved.ident)).foreach { saved =>
        org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
          saved.namespace.lastOption.foreach(isolated.catalog.setCurrentDatabase)
          isolated.sql(saved.ddl(saved.ident))
        }
      }
    }
    newPaths.foreach(deletePath(spark, _))
    finish(spark, meta, if (committed) journal.previous else None)
  }

  /** Clears the journal. A committed swap also records `retired`, the old data, for retirement in the same row, then
    * deletes what its row records, except at `keep`.
    */
  def finish(
      spark: SparkSession,
      meta: MvMetadata,
      retired: Option[(String, String)],
      keep: Seq[String] = Seq.empty
  ): MvMetadata = {
    val cleared = meta.properties - JournalKey
    val restored = meta.copy(properties = retired.fold(cleared) { old =>
      cleared + (RetireKey -> encodeRetirements(retirements(meta) + old))
    })
    OpenIvmStateBarrier.withMutation(spark) {
      // Like DROP, a committed swap forgets the source versions the old definition consumed while the journal
      // can still repeat it: the new definition reads each source from its own load cut, which is behind those
      // versions when a source was re-created.
      if (retired.nonEmpty) CdfWatermarkCatalog.removeForView(spark, metaName(meta.name))
      MvCatalog.upsert(spark, restored)
    }
    if (retired.nonEmpty) retire(spark, meta.name, keep)
    restored
  }

  /** Proves, before restore drops, registers or deletes anything, that every journaled relation still holds
    * the Delta table it names: the old generation's identity its fence recorded or the row's committed target
    * identity. Returns the proven identity per path. A missing or different table means this journal no longer
    * describes a recoverable generation, so neither generation's data is touched.
    */
  private def requireDetachedTables(spark: SparkSession, meta: MvMetadata, journal: Journal): Map[String, String] = {
    val committed = journal.previous.nonEmpty && journal.newPaths.isEmpty
    journal.tables.map { case (id, path) =>
      val recorded = journal.previous
        .collect { case (previous, tableId) if previous == path => tableId }
        .orElse(
          if (samePath(spark, path, meta.location)) meta.properties.get(MvMetadata.TargetDeltaTableIdKey) else None
        )
      val live = deltaIdentityAt(spark, path).flatMap(_._1)
      if (live.isEmpty || recorded.exists(expected => !live.contains(expected)))
        throw new IllegalStateException(
          s"Cannot recover materialized view ${sqlIdent(journal.name)}: its " +
            s"${if (committed) "published" else "replaced"} relation ${sqlIdent(id)} no longer holds " +
            s"${recorded.fold("a Delta table")(expected => s"Delta table $expected")} at $path. " +
            (if (committed) "Nothing was changed. Restore that Delta table to finish the replacement."
             else
               "Nothing was changed: the replacement data is kept. Restore that Delta table to roll the replacement " +
                 "back.")
        )
      path -> live.get
    }.toMap
  }

  /** Whether a refresh can recompute `meta`'s view in place, as a same-definition CREATE OR REPLACE then has it do: this
    * build records the projection the view recorded, or the view's backing table can take this build's column types,
    * hidden ones included (see [[RecordedProjection.rederived]]). A view that holds neither is rebuilt through the
    * redefinition, before anything changes, rather than switched to AUTO for a refresh that would refuse it.
    */
  private def recomputesInPlace(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    RecordedProjection.rederived(spark, name, meta).forall(RecordedProjection.rebuildsInPlace(spark, meta, _))

  /** Whether `cmd` states `meta`'s definition: the same query tokens, public names, provider, layout and user
    * properties, among them a recorded query hash. With `declaring`, the unique key it declares may differ.
    */
  private[commands] def sameStatement(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      declaring: Boolean
  ): Boolean = {
    val (querySql, names) =
      if (cmd.publicOutputs.nonEmpty) (cmd.originalQueryText, cmd.publicOutputs)
      else
        PublicOutputNames
          .plan(spark, cmd.originalQueryText)
          .fold((cmd.originalQueryText, PublicOutputNames.Empty))(plan => (plan.physicalSql, plan.names))
    val declared = if (declaring) Set(MvColumnContract.UniqueKeyProperty) else Set.empty[String]
    val userProps =
      cmd.properties - MvMetadata.BackingViewSuffixKey - MvMetadata.RefreshPolicyKey -- declared
    val storedUserProps =
      RecomputeDiff
        .withoutInterimCosts(meta.properties, userProps.keySet)
        .filterNot(_._1.startsWith("_ivm")) -- declared
    lazy val target = {
      val log = DeltaLog.forTable(spark, new Path(meta.location))
      if (declaring) StatementSnapshots.latest(log) else log.update()
    }
    names.properties == meta.properties.filter(_._1 == PublicOutputNames.CatalogProperty) &&
    matchesQuery(spark, cmd, querySql, meta) &&
    cmd.provider.forall(_.equalsIgnoreCase("delta")) &&
    cmd.clusterColumns.map(names.physical) == meta.clusterColumns &&
    userProps == storedUserProps &&
    cmd.partitionColumns.map(names.physical) == target.metadata.partitionColumns
  }

  val AuthoredQueryKey = "_ivm_authored_query_v1"

  private def matchesQuery(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      physicalSql: String,
      meta: MvMetadata
  ): Boolean = meta.properties.get(AuthoredQueryKey) match {
    case Some(authored) => sameQueryText(cmd.authoredQueryText.getOrElse(cmd.originalQueryText), authored)
    // A legacy row only records the executed definition. Require the actual rewrite, not a client-supplied hash.
    case None =>
      sameQueryText(physicalSql, meta.querySql) ||
      MvDryCompile
        .semiJoinDefinition(spark, cmd.name, physicalSql, cmd.refreshPolicy, cmd.sourceOptions, cmd.properties)
        .exists(sameQueryText(_, meta.querySql))
  }

  val InputBindings = "_ivm_create_or_refresh_sources"

  def requireEquivalent(spark: SparkSession, cmd: CreateMaterializedViewCommand, meta: MvMetadata): Unit = {
    val creationNamespace = MvCreationNamespace.resolve(spark, meta)
    creationNamespace.filterNot(_.isCurrent(spark)).foreach { context =>
      return org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
        context.applyTo(isolated, meta.name.toString)
        requireEquivalent(isolated, cmd, meta)
      }
    }
    def check(ok: Boolean, reason: String): Unit =
      if (!ok) throw new IllegalStateException(s"CREATE OR REFRESH refused ${sqlIdent(cmd.name)}: $reason")
    check(!meta.properties.contains(JournalKey), "replacement pending")
    val owner            = MaterializedViewLifecycle.liveOwnership(spark, cmd.name, meta, reuseResolution = true)
    val recordedSettings = meta.properties.get(RestatementSettingsKey)
    // A fresh session may not yet have registered settings that analysis of this persisted query registers lazily.
    val recordedQuery = recordedSettings.map(_ => spark.sql(meta.querySql).queryExecution.analyzed)
    check(
      recordedSettings.exists { recorded =>
        FullSourceSnapshot.settingsCandidates(spark, plans = recordedQuery.toSeq).contains(recorded)
      },
      "query analysis settings are unproven"
    )
    check(
      owner.owned && owner.dataTableId.exists(meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains),
      "target ownership or Delta identity is unproven"
    )
    meta.properties.get(MaterializedViewLifecycle.QueryHashKey).foreach { hash =>
      check(MaterializedViewLifecycle.liveQueryHash(spark, cmd.name, owner).contains(hash), "public query hash differs")
    }
    if (meta.usesBackingDataTable) {
      validateCatalogRegistration(
        spark,
        dataTableId(cmd.name),
        meta.location,
        requireExists = true,
        expectedTableId = owner.dataTableId
      )
      val public =
        org.openivm.spark.common.MvProjectionSource.projection(spark.table(sqlIdent(cmd.name)).queryExecution.analyzed)
      check(
        public.exists(v => PublicProjectionLayout.verdict(spark, v, meta) == PublicProjectionLayout.Generated),
        "public projection ownership is unproven"
      )
    }
    check(
      cmd.refreshPolicy == meta.refreshPolicy && sameDefinition(spark, cmd, meta, recomputable = true),
      "definition, policy, layout, keys or properties differ"
    )
    val analyzed                 = recordedQuery.getOrElse(spark.sql(cmd.originalQueryText).queryExecution.analyzed)
    val (sources, schemas, _, _) = collectSourceSchemas(analyzed)
    val saved = meta.properties.get(CdfCreateSnapshots.Property).orElse(meta.properties.get(InputBindings))
    check(saved.isDefined, "no recorded physical input identities")
    CdfCreateSnapshots.recorded(spark, CdfCreateSnapshots.decode(saved.get), sources, schemas, analyzed)
    check(cmd.sourceOptions.nonEmpty == meta.properties.contains(DeltaSourcePolicy.Property), "subscription differs")
    if (cmd.sourceOptions.nonEmpty) {
      val rules = DeltaInputs.resolve(
        spark,
        analyzed,
        cmd.sourceOptions,
        sources,
        Some(cmd.name),
        DeltaInputs.recordedPolicies(meta),
        defines = false
      )
      val cut = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, analyzed)
      val scope =
        DeltaInputPlan.batch(spark, meta.name, cmd.originalQueryText, analyzed, cut, rules, Some(meta.properties))
      check(
        scope.digest == DeltaInputs.definition(meta.properties) &&
          meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest),
        "subscription contract differs"
      )
    }
  }

  /** Whether `cmd` restates `meta`'s definition. With `declaring`, the unique key it declares may differ: that path
    * applies it to the view as it is (see [[MvColumnContract.redeclare]]). With `recomputable`, stored rows or a
    * recorded projection that an earlier build left apart from the definition do not make it another one: that path
    * recomputes the view in place.
    */
  private[commands] def sameDefinition(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      declaring: Boolean = false,
      recomputable: Boolean = false,
      analyzedPlan: => Option[LogicalPlan] = None
  ): Boolean =
    try {
      def stored(view: MvMetadata) = spark.sql(view.querySql).queryExecution.analyzed
      sameStatement(spark, cmd, meta, declaring) && (OwnedInnerView.binding(meta) match {
        case None =>
          def analyzed = analyzedPlan.getOrElse(spark.sql(cmd.originalQueryText).queryExecution.analyzed)
          sameInputs(spark, meta, analyzed, recomputable)
        case Some(binding) =>
          val child = OwnedInnerView.requireChild(spark, meta, binding)
          sameInputs(spark, meta, stored(meta), recomputable) && sameInputs(spark, child, stored(child), recomputable)
      })
    } catch { case NonFatal(_) => false }

  // Whether `analyzed`, the definition of `meta`, reads what it did and returns the columns that the view has.
  private def sameInputs(
      spark: SparkSession,
      meta: MvMetadata,
      analyzed: LogicalPlan,
      recomputable: Boolean
  ): Boolean = {
    val sources = collectSourceSchemas(analyzed)
    lazy val upstream = computeUpstreamMvByQual(spark, sources._1).map { case (q, m) => q -> MvCatalog.mvIdentity(m) }
    def visible(name: String) = !name.startsWith("openivm_")
    sources._1.sorted == meta.sourceTables.sorted &&
      SourceFingerprint.matches(
        spark,
        meta,
        sources._2,
        upstream,
        SourceReadColumns.recorded(meta).fold(SourceReadColumns.of(analyzed))(_.read)
      ) &&
      analyzed.output.filter(a => visible(a.name)).map(a => a.name -> a.dataType.catalogString) ==
        spark
          .table(sqlIdent(meta.name))
          .schema
          .filter(f => visible(f.name))
          .map(f => f.name -> f.dataType.catalogString) &&
        samePhysicalSources(spark, meta, analyzed) &&
        // A view an earlier build recorded with another CREATE projection, or whose stored rows are not its
        // definition's at the cut its last refresh recorded, is rebuilt (#363).
        (recomputable ||
          RecordedProjection.rederived(spark, meta.name, meta).isEmpty && !ExactTextCdf.storedRowsChanged(spark, meta))
  }

  /** The latest snapshot of the view's own Delta table when its columns, without their comments, changed after the
    * version its last refresh recorded, as ALTER TABLE ... ADD COLUMNS does (#330). Every refresh refuses such a table
    * with target_contract_changed, so restating the same definition rebuilds the view. History that no longer shows
    * the recorded version proves no change.
    */
  private def changedOwnTable(spark: SparkSession, meta: MvMetadata): Option[Snapshot] =
    Try(DeltaTableVersion.requireSnapshot(spark, meta.location)).toOption.filter { head =>
      meta.lastVersion >= 0L && head.version > meta.lastVersion &&
      Try(DeltaCommitClassifier.stateAt(head.deltaLog, meta.lastVersion, head)).toOption.flatten
        .exists(DeltaInputRefresh.columnsChanged(_, head))
    }

  /** Whether the view's own Delta table holds commits that its recorded state does not acknowledge, such as those of a
    * refresh that stopped after writing them.
    */
  private def unacknowledged(spark: SparkSession, meta: MvMetadata): Boolean =
    Try(MvStateLag.unacknowledged(spark, meta)).toOption.flatten.isDefined

  /** Why, in Delta CDF mode, a refresh could only recompute the view or, under INCREMENTAL STRICT, refuse, as it checks
    * each source from the version the view last consumed: VACUUM or log cleanup removed change rows the view has not
    * consumed or the change feed was turned off (#413), the view records no watermark for the source, or the source was
    * overwritten since, as a reader sees its upstream view recompute. Restating the same definition then recomputes the
    * view, whatever its shape (#419). With `refreshReads`, a range a refresh reads without the source's change rows is
    * not one: a source replaced in place, read as the difference of its rows (#477, #478), and an upstream view's rows
    * across a change of its layout, read by their public rows (#347, #476), unless those rows are gone.
    */
  private def lostHistory(spark: SparkSession, meta: MvMetadata, refreshReads: Boolean = false): Map[String, String] =
    if (
      ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf || meta.lastVersion < 0L ||
      meta.refreshPolicy == RefreshPolicy.Full || meta.refreshType == RefreshTypeCode.FullRefresh ||
      meta.timeTravelPins.nonEmpty || meta.properties.contains(DeltaSourcePolicy.Property) ||
      SparkTimeTravelSql.hasSnapshotPin(meta.querySql)
    ) Map.empty
    else
      Try {
        // As a refresh does, it reads each source the view reads from its Delta log from that log (LogInputs). A new
        // application marks a view's log inputs at its first refresh, which this check can run before.
        LogInputs.remember(spark, meta.properties)
        val receipts       = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
        lazy val published = MvCatalog.listReadOnly(spark)
        def upstream(source: String): Option[MvMetadata] =
          Try(
            MvCatalog.lookupRelation(
              spark,
              spark.sessionState.sqlParser.parseTableIdentifier(source),
              MvCatalog.lookup(spark, _),
              published
            )
          ).toOption.flatten
        // A view that reads another view reads the Delta table that view maintains.
        val tables = meta.sourceTables.map(source => source -> upstream(source).fold(source)(_.location)).toMap
        val logs = tables.flatMap { case (source, table) =>
          Try(DeltaTableVersion.requireSnapshot(spark, table)).toOption.map(source -> _)
        }
        val pending = meta.sourceTables.flatMap { source =>
          val saved = meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }
          // As a refresh collects: from the later of the receipt and the recorded watermark, else with no baseline.
          val consumed =
            (receipts.get(source).toSeq ++ saved).reduceOption(_ max _).getOrElse(CdfChangeBatch.NoBaseline)
          logs.get(source).collect {
            case latest if latest.version > consumed => CdfChangeBatch(source, consumed, latest.version)
          }
        }
        val layouts =
          if (refreshReads) RefreshPolicyTransition.layoutBoundaries(spark, pending, published)
          else Map.empty[String, RefreshPolicyTransition.LayoutBatch]
        lazy val query = spark.sql(meta.querySql).queryExecution.analyzed
        // As a refresh does, a view that reads a source's rows at the start of its range needs that version too.
        def prior(source: String): Boolean =
          meta.properties.contains(ClockedCdf.Property) || meta.queryHasJoin ||
            meta.refreshType == RefreshTypeCode.WindowPartition || meta.refreshType == RefreshTypeCode.GroupRecompute ||
            upstream(source).exists(_.usesBackingDataTable)
        val unavailable = CdfChangeAvailability
          .check(
            spark,
            pending.filterNot(batch => layouts.contains(batch.baseTable)),
            proveAppend = false,
            resolved = logs.map { case (source, snapshot) => source -> snapshot.deltaLog },
            columns = source => Try(query).toOption.flatMap(SourceColumnIdentity.referenced(_, source)),
            prior = prior
          )
          .reasons ++ layouts.flatMap { case (source, layout) =>
          RefreshPolicyTransition.unavailableReason(spark, layout).map(source -> _)
        }
        // As a refresh does, it reads one replaced in place, by REPLACE TABLE, as the difference of its rows (#477).
        def diffs(batch: CdfChangeBatch): Boolean = refreshReads && {
          val end = logs(batch.baseTable)
          FeatureGate.replacementDiffEnabled(spark) && upstream(batch.baseTable).isEmpty &&
          DeltaSourceChanges.replacedInPlace(end.deltaLog, end.metadata.id, batch.startVersionExclusive, end.version) &&
          !DeltaSourcePolicy.isManaged(end.metadata, end.metadata.id, DeltaSourcePolicy.managedTargets(spark))
        }
        // A refresh recomputes a source overwritten since, as it treats one its classifier cannot read.
        val replaced = pending.collect {
          case batch
              if batch.hasBaseline && !unavailable.contains(batch.baseTable) && !layouts.contains(batch.baseTable) &&
                Try(DeltaCommitClassifier.classify(logs(batch.baseTable), batch.startVersionExclusive))
                  .getOrElse(BatchVerdict.Replace) == BatchVerdict.Replace && !diffs(batch) =>
            batch.baseTable -> "source_replaced"
        }
        unavailable ++ replaced
      }.getOrElse(Map.empty)

  /** Whether the view's rows can still follow each source from the version the view last consumed: the source is still
    * the Delta table the view recorded (same data path and table ID), and every source column the definition reads
    * resolved to the same physical column throughout. Replacing a source with a table of the same schema, dropping a
    * column and adding it again, swapping two columns by renames or renaming a column away and back keeps the logical
    * schema the fingerprint compares, so only a rebuild can make such a view match its definition. Columns the
    * definition does not read are not compared. A snapshot-pinned view reads fixed versions; an intercept view has no
    * consumed source version and keeps its next refresh as the check.
    */
  private def samePhysicalSources(spark: SparkSession, meta: MvMetadata, analyzed: LogicalPlan): Boolean =
    SparkTimeTravelSql.hasSnapshotPin(meta.querySql) || {
      val consumed = meta.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(version)) =>
        source -> version
      }
      val sources = meta.sourceTables.filter(consumed.contains)
      CdfCreateSnapshots.replacedSources(spark, meta.properties, sources).isEmpty && sources.forall { source =>
        val log = DeltaTableVersion
          .deltaLogOption(spark, source)
          .getOrElse(throw new IllegalStateException(s"Source $source no longer resolves to a Delta table"))
        SourceColumnIdentity
          .remappedSince(log, consumed(source), SourceColumnIdentity.referenced(analyzed, source))
          .isEmpty
      }
    }

  /** Whether two MV bodies are the same statement: equal after trimming, or the
    * same Spark token sequence differing only in whitespace or comments between
    * tokens. Anything the lexer cannot account for exactly is not the same.
    */
  private[spark] def sameQueryText(a: String, b: String): Boolean = {
    def ends(sql: String): String = {
      var text = sql.trim
      while (text.endsWith(";")) text = text.stripSuffix(";").trim
      text
    }
    val (left, right) = (ends(a), ends(b))
    left == right || {
      val tokens = SqlTokens.of(left)
      tokens.isDefined && tokens == SqlTokens.of(right)
    }
  }

  /** Spark's own SQL lexer, reached reflectively: OpenIVM shades its ANTLR runtime, Spark's lexer uses the unshaded one. */
  private object SqlTokens {
    private final case class Lexer(
        create: java.lang.reflect.Constructor[_],
        upper: java.lang.reflect.Constructor[_],
        fromString: java.lang.reflect.Method,
        removeListeners: java.lang.reflect.Method,
        next: java.lang.reflect.Method,
        tokenType: java.lang.reflect.Method,
        tokenText: java.lang.reflect.Method,
        tokenChannel: java.lang.reflect.Method,
        unclosed: java.lang.reflect.Field,
        simpleComment: Int,
        bracketedComment: Int,
        unrecognized: Int
    )

    private def fatal(t: Throwable): Boolean = !NonFatal(t) && !t.isInstanceOf[LinkageError]

    private lazy val lexer: Option[Lexer] =
      try {
        val parserPackage = "org.apache.spark.sql.catalyst.parser."
        val lexerClass    = Class.forName(parserPackage + "SqlBaseLexer")
        val create        = lexerClass.getConstructors.find(_.getParameterCount == 1).get
        val upper = Class
          .forName(parserPackage + "UpperCaseCharStream")
          .getConstructors
          .find(_.getParameterCount == 1)
          .get
        val codePoints = upper.getParameterTypes.head
        val charStreams = Class.forName(
          codePoints.getName.stripSuffix(codePoints.getSimpleName) + "CharStreams",
          true,
          codePoints.getClassLoader
        )
        val next                         = lexerClass.getMethod("nextToken")
        val token                        = next.getReturnType
        def constant(field: String): Int = lexerClass.getField(field).getInt(null)
        Some(
          Lexer(
            create,
            upper,
            charStreams.getMethod("fromString", classOf[String]),
            lexerClass.getMethod("removeErrorListeners"),
            next,
            token.getMethod("getType"),
            token.getMethod("getText"),
            token.getMethod("getChannel"),
            lexerClass.getField("has_unclosed_bracketed_comment"),
            constant("SIMPLE_COMMENT"),
            constant("BRACKETED_COMMENT"),
            constant("UNRECOGNIZED")
          )
        )
      } catch { case t: Throwable if !fatal(t) => None }

    /** Default-channel tokens as (type, text), or `None` unless every character is accounted for. */
    def of(sql: String): Option[Seq[(Int, String)]] =
      lexer.flatMap { l =>
        try {
          val stream   = l.upper.newInstance(l.fromString.invoke(null, sql)).asInstanceOf[AnyRef]
          val instance = l.create.newInstance(stream).asInstanceOf[AnyRef]
          l.removeListeners.invoke(instance)
          val tokens = Seq.newBuilder[(Int, String)]
          val text   = new StringBuilder
          var exact  = true
          var token  = l.next.invoke(instance)
          var kind   = l.tokenType.invoke(token).asInstanceOf[Int]
          while (kind != -1) {
            val value = String.valueOf(l.tokenText.invoke(token))
            text.append(value)
            if (
              kind == l.unrecognized || (kind == l.bracketedComment && value.indexOf("/*", 2) >= 0) ||
              (kind == l.simpleComment && (value.contains("\\\n") || value.contains("\\\r")))
            ) exact = false
            if (l.tokenChannel.invoke(token).asInstanceOf[Int] == 0) tokens += (kind -> value)
            token = l.next.invoke(instance)
            kind = l.tokenType.invoke(token).asInstanceOf[Int]
          }
          if (exact && text.toString == sql && !l.unclosed.getBoolean(instance)) Some(tokens.result()) else None
        } catch { case t: Throwable if !fatal(t) => None }
      }
  }

  private def plain(id: TableIdentifier): TableIdentifier = TableIdentifier(id.table, id.database)

  private def savedProperties(desc: CatalogTable): Map[String, String] = {
    // Fabric supplies these read-only metastore attributes; even an ALTER VIEW AS changes its eTag and timestamp.
    val fabric =
      desc.properties.get("xCatalogTableType").contains("VIEW") && desc.properties.contains("xCatalogMetadataVersion")
    desc.properties.filterNot { case (key, _) =>
      key.startsWith("view.") || key == "transient_lastDdlTime" ||
      (fabric && Set("eTag", "lastModifiedTime", "xCatalogTableType", "xCatalogMetadataVersion")(key))
    }
  }

  private def samePath(spark: SparkSession, a: String, b: String): Boolean = {
    val conf = spark.sessionState.newHadoopConf()
    def qualified(location: String): java.net.URI = {
      val path = new Path(location)
      path.getFileSystem(conf).makeQualified(path).toUri.normalize()
    }
    qualified(a) == qualified(b)
  }

  private def deletePath(spark: SparkSession, location: String): Unit = {
    val path = new Path(location)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path)) fs.delete(path, true)
    ()
  }

  private val mapper = new ObjectMapper()

  private def putIdent(node: ObjectNode, id: TableIdentifier): Unit = {
    id.database.foreach(node.put("database", _))
    node.put("table", id.table)
    ()
  }

  private def ident(node: JsonNode): TableIdentifier =
    TableIdentifier(node.get("table").asText(), Option(node.get("database")).map(_.asText()))

  private def encode(journal: Journal): String = {
    val root = mapper.createObjectNode()
    putIdent(root.putObject("name"), journal.name)
    val paths = root.putArray("newPaths")
    journal.newPaths.foreach(paths.add)
    val tables = root.putArray("tables")
    journal.tables.foreach { case (id, location) =>
      val node = tables.addObject()
      putIdent(node, id)
      node.put("location", location)
    }
    journal.previous.foreach { case (path, id) =>
      val node = root.putObject("previous")
      node.put("location", path)
      node.put("id", id)
    }
    journal.view.foreach { saved =>
      val node = root.putObject("view")
      putIdent(node, saved.ident)
      node.put("text", saved.text)
      val props = node.putArray("properties")
      saved.properties.foreach { case (key, value) => props.addArray().add(key).add(value) }
      val namespace = node.putArray("namespace")
      saved.namespace.foreach(namespace.add)
    }
    mapper.writeValueAsString(root)
  }

  private def decode(text: String): Journal = {
    val root                                 = mapper.readTree(text)
    def items(node: JsonNode): Seq[JsonNode] = (0 until node.size()).map(node.get)
    def strings(node: JsonNode): Seq[String] = items(node).map(_.asText())
    Journal(
      ident(root.get("name")),
      strings(root.get("newPaths")),
      items(root.get("tables")).map(node => ident(node) -> node.get("location").asText()),
      Option(root.get("view")).map { node =>
        SavedView(
          ident(node),
          node.get("text").asText(),
          items(node.get("properties")).map(pair => pair.get(0).asText() -> pair.get(1).asText()).toMap,
          strings(node.get("namespace"))
        )
      },
      Option(root.get("previous")).map(node => node.get("location").asText() -> node.get("id").asText())
    )
  }
}
