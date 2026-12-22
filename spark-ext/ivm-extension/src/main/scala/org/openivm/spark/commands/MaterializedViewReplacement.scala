package org.openivm.spark.commands

import java.net.URI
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
import org.openivm.spark.common.{DeltaSourcePolicy, MvCatalog, MvMetadata, PublicOutputNames}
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
  * the new data is committed does a short swap journal the old registrations
  * into the old metadata row, detach them, register the new relations and
  * publish the new metadata row, which atomically clears the journal. A failure
  * before that commit restores the old view in process; a crash is restored by
  * the next OpenIVM command on the view. Views whose state cannot be swapped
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
  )

  final case class Journal(
      name: TableIdentifier,
      newPaths: Seq[String],
      tables: Seq[(TableIdentifier, String)],
      view: Option[SavedView]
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

  /** Journals the old registrations into the old metadata row, then detaches them. */
  def detach(spark: SparkSession, name: TableIdentifier, old: MvMetadata, newPaths: Seq[String]): Journal = {
    val catalog = spark.sessionState.catalog
    val table   = catalog.getTableMetadata(if (old.usesBackingDataTable) dataTableId(name) else name)
    val view =
      if (!old.usesBackingDataTable) None
      else {
        val desc = catalog.getTableMetadata(name)
        if (desc.tableType != CatalogTableType.VIEW || desc.viewText.isEmpty)
          throw new IllegalStateException(s"${sqlIdent(name)} is not the public view of its materialized view")
        Some(SavedView(plain(desc.identifier), desc.viewText.get, savedProperties(desc), desc.viewCatalogAndNamespace))
      }
    val journal = Journal(
      plain(MvCatalog.qualifiedName(spark, name)),
      newPaths,
      Seq(plain(table.identifier) -> old.location),
      view
    )
    MvCatalog.upsert(spark, old.copy(properties = old.properties + (JournalKey -> encode(journal))))
    view.foreach(saved => spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(saved.ident)}"))
    spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(plain(table.identifier))}")
    journal
  }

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
  def retire(spark: SparkSession, journal: Journal, old: MvMetadata): Unit =
    try {
      val path = old.location
      val owned = deltaIdentityAt(spark, path).exists { case (_, config) =>
        config.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true"))
      }
      if (
        owned && !journal.newPaths.exists(samePath(spark, _, path)) &&
        !MvCatalog.list(spark).exists(meta => samePath(spark, meta.location, path))
      ) deletePath(spark, path)
    } catch { case NonFatal(_) => () }

  /** Paths of the generation an unfinished replacement registered under `meta`'s name and has neither published nor
    * rolled back.
    */
  def unpublishedPaths(meta: MvMetadata): Seq[String] =
    meta.properties.get(JournalKey).toSeq.flatMap(journal => decode(journal).newPaths)

  /** Views whose unpublished replacement generation `plan` reads. */
  def unpublishedReads(spark: SparkSession, plan: LogicalPlan, catalog: => Seq[MvMetadata]): Seq[MvMetadata] = {
    val reads = analyzedDeltaPaths(plan).map(URI.create)
    if (reads.isEmpty) Nil
    else {
      val hconf = spark.sessionState.newHadoopConf()
      // Hadoop qualification can spell file:///x where DeltaLog reports file:/x.
      def qualified(location: String): URI = {
        val path = new Path(location)
        URI.create(normalizeDeltaPath(path.getFileSystem(hconf).makeQualified(path)))
      }
      catalog.filter(meta => unpublishedPaths(meta).exists(path => reads.contains(qualified(path))))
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

  private def storedJournal(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    try {
      val qualified = plain(MvCatalog.qualifiedName(spark, name))
      Seq(qualified, TableIdentifier(name.table)).distinct.iterator
        .flatMap(MvCatalog.lookupStored(spark, _))
        .find(_.properties.get(JournalKey).exists(journal => decode(journal).name == qualified))
    } catch { case NonFatal(_) => None }

  private def restore(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val journal  = decode(meta.properties(JournalKey))
    val catalog  = spark.sessionState.catalog
    val newPaths = journal.newPaths.filterNot(samePath(spark, _, meta.location))
    def describe(id: TableIdentifier): Option[CatalogTable] =
      if (catalog.tableExists(id)) Some(catalog.getTableMetadata(id)) else None
    CommandLocalState.withDmlBypass {
      Seq(journal.name, dataTableId(journal.name)).distinct.foreach { id =>
        describe(id).foreach { desc =>
          if (desc.tableType == CatalogTableType.VIEW) {
            val keep = journal.view.exists { saved =>
              saved.ident == id && desc.viewText.contains(saved.text) && savedProperties(desc) == saved.properties
            }
            if (!keep) spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(id)}")
          } else if (
            !journal.tables.exists { case (table, path) => table == id && registrationResolvesTo(spark, id, path) }
          ) {
            if (newPaths.exists(registrationResolvesTo(spark, id, _)))
              spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(id)}")
            else
              throw new IllegalStateException(
                s"Cannot recover materialized view ${sqlIdent(journal.name)}: ${sqlIdent(id)} is not one of its relations"
              )
          }
        }
      }
      journal.tables.foreach { case (id, path) =>
        if (!catalog.tableExists(id)) spark.sql(createCatalogRegistrationSql(id, path))
        if (!registrationResolvesTo(spark, id, path))
          throw new IllegalStateException(s"Cannot re-register ${sqlIdent(id)} at $path")
      }
      journal.view.filterNot(saved => catalog.tableExists(saved.ident)).foreach { saved =>
        org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
          saved.namespace.lastOption.foreach(isolated.catalog.setCurrentDatabase)
          val props =
            if (saved.properties.isEmpty) ""
            else s"TBLPROPERTIES (${renderTableProperties(saved.properties).mkString(", ")}) "
          isolated.sql(s"CREATE VIEW ${sqlIdent(saved.ident)} ${props}AS ${saved.text}")
        }
      }
    }
    newPaths.foreach(deletePath(spark, _))
    val restored = meta.copy(properties = meta.properties - JournalKey)
    MvCatalog.upsert(spark, restored)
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
      val storedUserProps = meta.properties.filterNot(_._1.startsWith("_ivm"))
      lazy val analyzed   = spark.sql(cmd.originalQueryText).queryExecution.analyzed
      lazy val sources    = collectSourceSchemas(analyzed)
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
      }
    )
  }
}
