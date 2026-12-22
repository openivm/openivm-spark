package org.openivm.spark.commands

import java.util.UUID

import scala.util.Try
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CreateCatalogPublicationAdmission,
  DeltaSourcePolicy,
  MvCatalog,
  MvMetadata,
  PublicOutputNames
}
import org.openivm.spark.streaming.StreamingTableManager

/** Thrown by a test hook to simulate a driver crash in the middle of a
  * CREATE OR REPLACE swap: the in-process rollback is skipped and the next
  * OpenIVM command on the view must recover the journaled swap.
  */
private[spark] final class SimulatedReplaceCrash extends RuntimeException("simulated crash during CREATE OR REPLACE")

/** `CREATE OR REPLACE MATERIALIZED VIEW` over an existing view.
  *
  * The same definition (query tokens, layout, user properties, sources and
  * output schema) only transitions the refresh policy, through exactly the
  * `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY` path. Any other definition
  * is built completely at fresh physical paths by the CREATE path. Only after
  * the new data is committed do we journal the current registrations. Detach
  * them before publishing metadata and register the new relations only after
  * publication. Each generation journals its own desired registrations, so a
  * stop in the gap restores the old names before commit or finishes installing
  * the new names after commit. Views whose state cannot be swapped
  * this way are rejected before anything is touched.
  */
private[spark] object MaterializedViewReplacement {
  import MvCommandHelper._

  val JournalKey: String = "_ivm_replace_journal_v1"

  private val GroupedWindowInputKey = "_ivm_grouped_window_input_v1"

  final case class Intent(suffix: String)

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
      case None       => cmd.copy(orReplace = false).run(spark)
      case Some(meta) =>
        // An unchanged definition refreshes under these locks, and that refresh takes this view's keys and its
        // upstream keys again. Requesting one it does not hold while it holds the view inverts the global lock order,
        // so a failed resolution fails that path closed and a changed one starts over.
        val upstream = Try(resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1)
        val viewKeys = mvLockKeys(spark, cmd.name, Some(meta))
        val next = RefreshMutex.withLocks(upstream.getOrElse(Nil), viewKeys) {
          MvCatalog.lookupForRelation(spark, cmd.name).map(recoverHeld(spark, _)) match {
            case None => Some(cmd.copy(orReplace = false))
            case Some(live) if cmd.sourceOptions.nonEmpty || live.properties.contains(DeltaSourcePolicy.Property) =>
              if (cmd.refreshPolicy != live.refreshPolicy || !sameDefinition(spark, cmd, live))
                reject(cmd.name, "a Delta subscription requires an explicit lifecycle change")
              Some(cmd.copy(orReplace = false, ifNotExists = true))
            case Some(live) if sameDefinition(spark, cmd, live) =>
              val held = upstream.get
              if (
                resolveUpstreamMvDependencyLockKeys(spark, cmd.name)._1 != held ||
                mvLockKeys(spark, cmd.name, Some(live)) != viewKeys
              ) Some(cmd)
              else {
                AlterMaterializedViewSetRefreshPolicyCommand(cmd.name, cmd.refreshPolicy).run(spark)
                None
              }
            case Some(live) =>
              Some(cmd.copy(name = live.name, orReplace = false, replacing = Some(Intent.fresh())))
          }
        }
        next.fold(Seq.empty[Row])(_.run(spark))
    }
  }

  def reject(name: TableIdentifier, reason: String): Nothing =
    throw new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          s"CREATE OR REPLACE cannot redefine materialized view ${sqlIdent(name)}: $reason. The existing view is unchanged."
      )
    )

  /** Admits a redefinition of `meta`, rejecting every view whose state the swap cannot restore. */
  def admit(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, lockedPath: Option[String]): MvMetadata = {
    def require(ok: => Boolean, reason: String): Unit =
      if (
        !(try ok
        catch { case NonFatal(_) => false })
      )
        reject(name, reason)
    val props = meta.properties
    require(!props.contains(JournalKey), "an earlier replacement has not been recovered")
    require(
      spark.conf.getOption("spark.openivm.managedTablesRoot").forall(_.trim.isEmpty),
      "spark.openivm.managedTablesRoot is set"
    )
    require(!props.contains(GroupedWindowInputKey), "it maintains grouped-window state")
    require(meta.timeTravelPins.isEmpty && !hasPinnedOperationGuard(spark, name), "it pins source snapshots")
    require(
      !props.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey) &&
        !props.contains(MvMetadata.SourceVersionAdvanceCascadePathKey) && !props.contains(PinRebindRepairRequiredKey) &&
        !props.contains(RefreshPolicyTransition.ViewPinVersionKey),
      "a source-version advance or pin repair is pending"
    )
    require(MaterializedViewLifecycle.liveOwnership(spark, name, meta).publicOwned, "OpenIVM does not own it")
    require(
      lockedPath.isDefined && mvBackingIdentity(spark, meta).map(_._1) == lockedPath,
      "its data moved while the replacement acquired its locks"
    )
    require(
      StreamingTableManager.resolveMaterializedCascadeDescendants(spark, meta).isEmpty && !hasReader(spark, meta),
      "other materialized views or streaming tables read it"
    )
    val registered = if (meta.usesBackingDataTable) dataTableId(name) else name
    require(
      spark.sessionState.catalog.getTableMetadata(registered).tableType == CatalogTableType.EXTERNAL &&
        registrationResolvesTo(spark, registered, meta.location),
      "its catalog registration is not an external table at its data location"
    )
    meta
  }

  /** Whether another view reads `meta`'s Delta table: through an entry of its direct dependency map, or through
    * what any of its sources resolves to now, which follows catalog aliases and SQL views repointed after that view
    * was created. A source that no longer resolves, or reads a V2 relation that is not a Delta table, counts as a
    * reader.
    */
  private def hasReader(spark: SparkSession, meta: MvMetadata): Boolean = {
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
    MvCatalog.list(spark).exists { other =>
      metaName(other.name) != key && (readMvDependencyMap(other.properties).toOption.exists(
        _.exists(d => d.key == key || (d.deltaLogDataPath, d.deltaTableMetadataId) == identity)
      ) || other.sourceTables.exists(readsNow))
    }
  }

  /** Keep the published name and its backing table intact while the swap is prepared. */
  def prepare(spark: SparkSession, name: TableIdentifier, old: MvMetadata, newPaths: Seq[String]): Journal = {
    val catalog   = spark.sessionState.catalog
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
        val desc = catalog.getTableMetadata(name)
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
    if (table != oldTable && table != before.name && spark.sessionState.catalog.tableExists(table))
      reject(before.name, s"${sqlIdent(table)} already exists")
    val after   = Journal(before.name, Nil, Seq(table -> meta.location), view, before.previous)
    val pending = meta.copy(properties = meta.properties.updated(JournalKey, encode(after)))
    before.view.foreach { saved =>
      val current = spark.sessionState.catalog.getTableMetadata(saved.ident)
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

  /** Best-effort removal of the old data once the new definition is published. */
  private def retire(spark: SparkSession, path: String, tableId: String): Unit =
    try {
      val owned = deltaIdentityAt(spark, path).exists { case (id, config) =>
        id.contains(tableId) && config.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true"))
      }
      if (owned && !MvCatalog.list(spark).exists(meta => samePath(spark, meta.location, path)))
        deletePath(spark, path)
    } catch { case NonFatal(_) => () }

  /** A child cannot bind either side of a swap until the parent's name is stable.
    * Older interrupted swaps may already have registered one of the staged paths.
    */
  def pendingPaths(meta: MvMetadata): Seq[String] =
    meta.properties.get(JournalKey).toSeq.flatMap { text =>
      val journal = decode(text)
      (meta.location +: journal.newPaths) ++ journal.previous.map(_._1)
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
    val journal   = decode(meta.properties(JournalKey))
    val catalog   = spark.sessionState.catalog
    val fenced    = journal.previous.nonEmpty
    val committed = fenced && journal.newPaths.isEmpty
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
    def describe(id: TableIdentifier): Option[CatalogTable] =
      if (catalog.tableExists(id)) Some(catalog.getTableMetadata(id)) else None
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
          if (!catalog.tableExists(id)) spark.sql(createCatalogRegistrationSql(id, path))
          if (fenced)
            validateCatalogRegistration(spark, id, path, requireExists = true, expectedTableId = expectedId)
          else if (!registrationResolvesTo(spark, id, path))
            throw new IllegalStateException(s"Cannot re-register ${sqlIdent(id)} at $path")
        }
      }
      journal.view.filterNot(saved => catalog.tableExists(saved.ident)).foreach { saved =>
        org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
          saved.namespace.lastOption.foreach(isolated.catalog.setCurrentDatabase)
          isolated.sql(saved.ddl(saved.ident))
        }
      }
    }
    newPaths.foreach(deletePath(spark, _))
    finish(spark, meta, if (committed) journal.previous else None)
  }

  def finish(spark: SparkSession, meta: MvMetadata, retired: Option[(String, String)]): MvMetadata = {
    val restored = meta.copy(properties = meta.properties - JournalKey)
    MvCatalog.upsert(spark, restored)
    retired.foreach { case (path, id) => retire(spark, path, id) }
    restored
  }

  private def sameDefinition(spark: SparkSession, cmd: CreateMaterializedViewCommand, meta: MvMetadata): Boolean =
    try {
      val (querySql, names) =
        if (cmd.publicOutputs.nonEmpty) (cmd.originalQueryText, cmd.publicOutputs)
        else
          PublicOutputNames
            .plan(spark, cmd.originalQueryText)
            .fold((cmd.originalQueryText, PublicOutputNames.Empty))(plan => (plan.physicalSql, plan.names))
      val userProps =
        cmd.properties - MvMetadata.BackingViewSuffixKey - MvMetadata.RefreshPolicyKey
      val storedUserProps =
        RecomputeDiff.withoutInterimCosts(meta.properties, userProps.keySet).filterNot(_._1.startsWith("_ivm"))
      lazy val analyzed = spark.sql(cmd.originalQueryText).queryExecution.analyzed
      lazy val sources  = collectSourceSchemas(analyzed)
      lazy val upstream = computeUpstreamMvByQual(spark, sources._1).map { case (q, m) => q -> MvCatalog.mvIdentity(m) }
      def visible(name: String) = !name.startsWith("openivm_")
      names.properties == meta.properties.filter(_._1 == PublicOutputNames.CatalogProperty) &&
      sameQueryText(querySql, meta.querySql) &&
      cmd.provider.forall(_.equalsIgnoreCase("delta")) &&
      cmd.clusterColumns.map(names.physical) == meta.clusterColumns &&
      cmd.partitionColumns.map(names.physical) ==
        DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.partitionColumns &&
        userProps == storedUserProps &&
        sources._1.sorted == meta.sourceTables.sorted &&
        MvCatalog.schemaFingerprint(sources._2, upstream) == meta.sourceSchemaFingerprint &&
        analyzed.output.filter(a => visible(a.name)).map(a => a.name -> a.dataType.catalogString) ==
        spark.table(sqlIdent(cmd.name)).schema.filter(f => visible(f.name)).map(f => f.name -> f.dataType.catalogString)
    } catch { case NonFatal(_) => false }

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

  private def savedProperties(desc: CatalogTable): Map[String, String] =
    desc.properties.filterNot { case (key, _) => key.startsWith("view.") || key == "transient_lastDdlTime" }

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
