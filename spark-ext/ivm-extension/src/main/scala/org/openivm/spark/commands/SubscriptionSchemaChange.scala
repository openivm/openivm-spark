package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, CreateNamedStruct, RowNumber, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, Union, Window}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, RowId, Snapshot}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types._
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common._
import org.openivm.spark.common.DeltaCommits._

import scala.jdk.CollectionConverters._

/** Migrate the accepted input bags, not today's snapshots. Only a direct projection can use the target as its
  * accepted input. The new definition, schema and signed changes share a single fenced Delta commit.
  */
private[commands] object SubscriptionSchemaChange {
  import DeltaSourcePolicy.Property
  private val json    = new ObjectMapper()
  private val Receipt = "accepted_schema_change"
  private val Step    = "delta_input_schema_adoption"

  def supported(query: LogicalPlan): Boolean = {
    val plan    = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(DeltaInputs.expanded(query)))
    val windows = plan.collect { case w: Window => w }
    val union   = plan.exists(_.isInstanceOf[Union])
    val rank = windows.size == 1 && windows.head.partitionSpec.nonEmpty &&
      windows.head.windowExpressions.size == 1 && windows.head.windowExpressions.head
        .exists(_.isInstanceOf[RowNumber]) &&
      plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[CreateNamedStruct])))
    direct(query) || ((if (union) windows.isEmpty else rank) && !plan.exists {
      case node @ (_: Project | _: Filter | _: Union | _: Window | _: LogicalRelation) =>
        node.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))
      case _ => true
    })
  }

  private def direct(query: LogicalPlan): Boolean = EliminateSubqueryAliases(query) match {
    case Project(fields, _: LogicalRelation) =>
      fields.forall(_.isInstanceOf[AttributeReference]) &&
      fields.map(_.name).distinct.size == fields.size
    case _ => false
  }

  private def compatible(a: DataType, b: DataType): Boolean = (a, b) match {
    case (ShortType, IntegerType) | (IntegerType, LongType) => true
    case (x: StructType, y: StructType) =>
      x.size <= y.size && x.fields.zip(y.fields).forall { case (l, r) =>
        l.name == r.name && l.nullable == r.nullable && compatible(l.dataType, r.dataType)
      } && y.fields.drop(x.size).forall(_.nullable)
    case _ => a == b
  }

  private def previous(meta: MvMetadata): String = RewriteLineage.sha256Utf8(meta.properties(Property))

  // Do not RESTORE the old schema over a successful write whose catalog publication was interrupted.
  def committed(meta: MvMetadata, head: Snapshot): Boolean =
    head.metadata.configuration.get(Property).exists { encoded =>
      json.readTree(encoded).path(Receipt).path("previous").asText() == previous(meta)
    }

  private def mapped(s: Snapshot): Boolean =
    s.metadata.configuration.get("delta.columnMapping.mode").exists(!_.equalsIgnoreCase("none"))

  private def additions(base: Snapshot, end: Snapshot): Vector[AddFile] = {
    val log      = end.deltaLog
    var version  = base.version
    var metadata = base.metadata
    var protocol = base.protocol
    val files    = Vector.newBuilder[AddFile]
    def normalized(m: Metadata) = m.copy(
      schemaString = "",
      configuration = m.configuration.filterNot { case (k, _) =>
        k.equalsIgnoreCase("delta.enableTypeWidening") || DeltaSourceChanges.ReadNeutralProperties(
          k.toLowerCase(java.util.Locale.ROOT)
        )
      }
    )
    log.commits(version + 1, failOnDataLoss = true).takeWhile(_._1 <= end.version).foreach { case (v, actions) =>
      require(
        v == version + 1 && actions.nonEmpty && actions.count(_.isInstanceOf[Metadata]) <= 1 &&
          actions.count(_.isInstanceOf[Protocol]) <= 1,
        "Incomplete schema adoption interval"
      )
      val infos = actions.collect { case c: CommitInfo => c }
      require(
        infos.size == 1 && (infos.head.operation == "SET TBLPROPERTIES" || infos.head.operation == "ADD COLUMNS" ||
          (infos.head.operation == "WRITE" && DeltaSourceChanges
            .parameters(infos.head)
            .get("mode")
            .contains("append"))),
        s"Only schema-evolving appends may be adopted at version $v"
      )
      actions.foreach {
        case f: AddFile if f.dataChange && f.deletionVector == null && infos.head.operation == "WRITE" => files += f
        case m: Metadata if normalized(m) == normalized(metadata) && compatible(metadata.schema, m.schema) =>
          metadata = m
        case p: Protocol =>
          val widened               = Set("typeWidening", "typeWidening-preview")
          def features(p: Protocol) = p.implicitlyAndExplicitlySupportedFeatures.map(_.name)
          require(
            p.minReaderVersion >= protocol.minReaderVersion && p.minWriterVersion >= protocol.minWriterVersion &&
              features(protocol).subsetOf(features(p)) && (features(p) -- features(protocol)).subsetOf(widened),
            s"Unexpected protocol change at version $v: $protocol -> $p"
          )
          protocol = p
        case _: CommitInfo | _: SetTransaction => ()
        case _ => throw new IllegalArgumentException(s"Unproven Delta schema change at version $v")
      }
      version = v
    }
    val added = files.result()
    require(
      version == end.version && metadata == end.metadata && protocol == end.protocol && added.nonEmpty &&
        added.map(_.path).distinct.size == added.size,
      "Incomplete Delta append proof"
    )
    added
  }

  def adopt(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      schemas: Map[String, StructType],
      profile: RefreshProfile,
      expectedScope: Option[String],
      strict: () => Unit,
      inventory: Seq[MvMetadata],
      refuse: Option[String] => Nothing
  ): DeltaInputRefresh.Result = {
    val view       = MvCommandHelper.metaName(meta.name)
    val state      = json.readTree(meta.properties(Property))
    val entries    = state.get("sources").elements().asScala.toVector
    val byName     = entries.map(e => e.get("name").asText() -> e).toMap
    val projection = direct(query)
    if (
      byName.size != entries.size || byName.keySet != schemas.keySet ||
      entries.exists(e =>
        !e.path("skip_change_commits").asBoolean() || e.path("managed").asBoolean() ||
          e.has("resumed") || (!projection && (e.has("history_in_view") || e.has("latest_distinct_cdf_decoder")))
      ) ||
      meta.properties.contains(DeltaInputPlan.ReplacedProperty)
    ) refuse(None)
    val recorded    = SourceReadColumns.recorded(meta).getOrElse(refuse(None)).read
    val read        = SourceReadColumns.of(query)
    val fingerprint = MvCatalog.schemaFingerprint(schemas, Map.empty, read)
    val names       = query.output.map(_.name)
    val changes     = DeltaInputRefresh.changedFields(spark, meta, Some(read))
    if (changes.size != 1 || read.keySet != recorded.keySet) refuse(None)
    val name   = changes.head.input
    val starts = byName.map { case (k, e) => k -> e.get("version").asLong() }
    val start  = starts(name)
    if (projection && (entries.size != 1 || names.toSet != read(name))) refuse(None)
    val captured = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, query)
    SourceHistory.requireMarked(spark, meta, captured)
    val target = DeltaLog.forTable(spark, new Path(meta.location))
    val head   = target.update()
    if (SourceHistory.targetChanged(meta, head)) throw MvStateLag.rewritten(view)
    val recovering = committed(meta, head)
    val saved      = json.readTree(head.metadata.configuration.getOrElse(Property, refuse(None))).path(Receipt)
    val ends =
      if (!recovering) captured.versions
      else
        starts.keys.map { k =>
          k -> (if (k == name) saved.get("to_version").asLong() else saved.get("siblings").get(k).asLong())
        }.toMap
    val end     = ends(name)
    val cut     = captured.atVersions(ends)
    val updated = cut.sources.find(_.name == name).get
    val logs = cut.sources.map { s =>
      val entry = byName(s.name)
      if (
        s.tableId != entry.get("table_id").asText() || s.dataPath != entry.get("path").asText() ||
        s.version < starts(s.name) || s.version > captured.versions(s.name)
      ) refuse(None)
      s.name -> captured.verifiedLog(spark, s)
    }.toMap
    if (end <= start || changes.head.version > end || cut.sources.map(_.tableId).distinct.size != entries.size)
      refuse(None)
    val log = logs(name)
    def history[A](read: => A): A = try read
    catch {
      case scala.util.control.NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
        refuse(None)
    }
    val old        = history(StatementSnapshots.version(log, start))
    val next       = history(StatementSnapshots.version(log, end))
    val oldSchema  = history(DeltaTableVersion.schemaAt(spark, log, start))
    val prior      = cut.atVersions(starts).atSchema(updated.copy(version = start, schema = oldSchema))
    val oldSchemas = schemas.updated(name, oldSchema)
    val extra      = updated.schema.fieldNames.toSet -- oldSchema.fieldNames.toSet
    if (
      extra.nonEmpty && (projection || entries.size != 1 || !query.exists(_.isInstanceOf[Window]) ||
        recorded(name) != oldSchema.fieldNames.toSet || read(name) != updated.schema.fieldNames.toSet)
    ) refuse(None)
    if (read != recorded.updated(name, recorded(name) ++ extra)) refuse(None)
    if (
      old.metadata.id != updated.tableId || next.metadata.id != updated.tableId ||
      mapped(old) || mapped(next) || mapped(head) || RowId.isSupported(head.protocol) ||
      BackingRetype
        .keepsLayout(head, Nil) || !meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id) ||
      !compatible(oldSchema, updated.schema) ||
      !MvCatalog.sameReadStructure(DeltaTableVersion.schemaAt(spark, log, end), updated.schema, Some(read(name))) ||
      MvCatalog.schemaFingerprint(oldSchemas, Map.empty, recorded) != meta.sourceSchemaFingerprint
    ) refuse(None)
    val receipt = json
      .createObjectNode()
      .put("view", view)
      .put("target_id", head.metadata.id)
      .put("input", name)
      .put("table_id", updated.tableId)
      .put("path", updated.dataPath)
      .put("from_version", start)
      .put("to_version", end)
      .put("previous", previous(meta))
      .put("target_version", meta.lastVersion)
      .put("change", changes.head.detail)
      .put("schema_sha256", RewriteLineage.sha256Utf8(next.metadata.schema.json))
      .put("fingerprint", fingerprint)
    if (!projection) {
      val siblings = receipt.putObject("siblings")
      (ends.keySet - name).toSeq.sorted.foreach(k => siblings.put(k, ends(k)))
    }
    val added = cut.sources.map { s =>
      val k = s.name
      val files =
        if ((recovering && projection) || s.version == starts(k)) Vector.empty
        else
          try {
            val before = history(StatementSnapshots.version(logs(k), starts(k)))
            val after  = history(StatementSnapshots.version(logs(k), s.version))
            if (
              k != name && (before.metadata != after.metadata || before.protocol != after.protocol ||
                before.metadata.id != s.tableId || mapped(before))
            ) refuse(None)
            history(additions(before, after))
          } catch { case _: IllegalArgumentException => refuse(None) }
      k -> files
    }.toMap
    val key    = FeatureGate.SkipAcceptSchemaChangeKey
    val digest = RewriteLineage.sha256Utf8(json.writeValueAsString(receipt))
    receipt.put("approval", digest)
    if (!recovering && !spark.conf.getOption(key).exists(_.trim == digest))
      refuse(
        Some(
          s"Review $view, ${changes.head.detail} through version $end. For compatible append-only evolution SET $key=$digest; retry REFRESH, then RESET $key"
        )
      )
    strict()
    DeltaInputs.requireLiveInputs(query)
    val nextEntries = entries.map { entry =>
      if (extra.isEmpty) entry
      else {
        val nextEntry = entry.deepCopy[ObjectNode]()
        updated.schema.fieldNames.filter(extra).foreach(n => nextEntry.withArray("retained_columns").add(n))
        nextEntry
      }
    }
    val rules = DeltaInputs.rulesFor(query, nextEntries, read)
    val rule  = rules(name)
    if (
      !projection && cut.sources.exists { source =>
        DeltaInputs.SnapshotSources(byName(source.name).path("accepted_source").asText()) &&
        !SkippedCompensation.supports(rules(source.name).projection.get.schema(source.schema))
      }
    ) refuse(None)
    val priorRules =
      if (extra.isEmpty) rules
      else
        rules.updated(
          name,
          rule.copy(
            projection = rule.projection.map(p => p.copy(columns = p.columns.filterNot(extra))),
            read = Some(recorded(name))
          )
        )
    val readProperties = SourceReadColumns.properties(read, schemas)
    val managed        = DeltaSourcePolicy.managedTargets(spark)
    require(
      (!projection || rule.columns.toSet == names.toSet && rule.projection.exists(p =>
        p.filterSql.isEmpty && p.floor.isEmpty
      )) &&
        RefreshPolicyTransition.consumers(spark, meta, inventory).isEmpty &&
        cut.sources.forall { s =>
          val k        = s.name
          val mode     = rules(k).policy.mode
          val snapshot = StatementSnapshots.version(logs(k), s.version)
          !mapped(snapshot) && snapshot.metadata.id == s.tableId &&
          !DeltaSourcePolicy.isManaged(snapshot.metadata, s.tableId, managed) &&
          CdfCreateSnapshots.trackedAtCreate(meta.properties, k, s.dataPath, s.tableId, starts(k)) &&
          (mode == "log" || mode == "cdf" && CdfChangePropagation.logHasCdf(logs(k)))
        },
      "Unsupported schema adoption input"
    )
    require(
      meta.changeWatermarks == starts.map { case (k, v) => k -> ChangeWatermark.DeltaVersion(v) } &&
        CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables) == starts,
      "Schema adoption cursor mismatch"
    )
    val oldScope =
      DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, prior, priorRules, Some(meta.properties))
    require(
      oldScope.digest == DeltaInputs
        .definition(meta.properties) && meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(oldScope.digest),
      "Schema adoption changed the prior subscription"
    )
    val scope =
      DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, rules, Some(meta.properties ++ readProperties))
    DeltaInputPlan.validate(spark, expectedScope, Some(scope))
    val program = DeltaInputs.program(spark, meta.querySql, query, meta.sourceTables, Some(meta))
    require(
      program.plan.refreshType == meta.refreshType && scope.digest != oldScope.digest && CdfChangePropagation.logHasCdf(
        target
      ),
      "Schema adoption target changed"
    )
    val planned        = program.plan.frozen.output.map(a => a.name -> a.dataType)
    val priorClock     = program.previous(meta.properties)
    val previousMicros = DateTimeUtils.instantToMicros(priorClock)
    val original       = head.metadata.schema.fields.toSeq.map(f => f.name -> f.dataType)
    def tail(s: CdfCreateSnapshots.Source): DataFrame = {
      val input = logs(s.name)
      input.createDataFrame(StatementSnapshots.version(input, s.version), added(s.name).toList, isStreaming = false)
    }
    // A raised compensation floor must cover both evaluations. A recovery publishes the already committed clock.
    lazy val accepted = DeltaInputs.adoptionRows(
      spark,
      meta,
      prior,
      priorRules,
      if (recovering) previousMicros else math.min(previousMicros, DateTimeUtils.instantToMicros(program.now))
    )
    lazy val converted = cut.sources.map { s =>
      val rows = accepted(s.name).unionByName(tail(s).limit(0), allowMissingColumns = true)
      s.name -> rows
    }.toMap
    lazy val advanced = cut.sources.map { s =>
      val rows = converted(s.name)
      s.name -> (if (added(s.name).isEmpty) rows else rows.unionByName(tail(s)))
    }.toMap
    def pinned(rows: Map[String, DataFrame]) = cut.withInputs(rows.map { case (k, v) => k -> (() => v) })
    def holds(snapshot: Snapshot, fields: Seq[(String, DataType)]) =
      ClockedCdf.sameColumns(snapshot.metadata.schema.fields.toSeq.map(f => f.name -> f.dataType), fields)
    if (!recovering) {
      require(
        head.version == meta.lastVersion && original.size == planned.size && original.zip(planned).forall {
          case ((column, a), (output, b)) => column == output && compatible(a, b)
        } &&
          spark.conf.get("spark.databricks.delta.commitInfo.enabled", "true").toBoolean &&
          !CommandConcurrencyInjection.refreshIntentOmitted && spark.conf
            .getOption(DeltaCommitClassifier.RefreshEvidenceKey)
            .nonEmpty &&
          DeltaInputs.definition(Map(Property -> head.metadata.configuration(Property))) == oldScope.digest &&
          RetainedDeltaRows.pending(spark, view).isEmpty,
        "Schema adoption requires an unchanged published target"
      )
      val before = RefreshStartHeads.read(spark, head)
      val inserts =
        if (projection) tail(updated).select(names.map(n => col(DistinctPresence.quote(n))): _*)
        else pinned(advanced).initialRows(spark, program.plan.frozen)
      val kept = before.unionByName(inserts.limit(0), allowMissingColumns = true)
      require(
        ClockedCdf.sameColumns(kept.schema.fields.toSeq.map(f => f.name -> f.dataType), planned),
        "Unsafe projection conversion"
      )
      if (!projection) {
        val bound = EvaluationClock
          .bind(spark, query, previousMicros)
          .getOrElse(throw new IllegalStateException("Cannot replay the recorded adoption clock"))
        ClockedCdf.requireComplete(
          kept,
          pinned(converted).initialRows(spark, bound),
          "Retained inputs do not reproduce the published target"
        )
      }
      val txn = DeltaInputRefresh
        .nextMarker("inputs", head)
        .getOrElse(throw new IllegalStateException("Schema adoption exhausted target transaction markers"))
      val journal = json
        .createObjectNode()
        .put("reason", Step)
        .put("approval", digest)
        .put("txn", txn.version)
        .put("clock", program.state(ClockedCdf.Property))
      val binding = json.readTree(head.metadata.configuration(Property)).asInstanceOf[ObjectNode]
      binding.put("definition", scope.digest)
      binding.set[ObjectNode](Receipt, receipt)
      cut.verify(spark)
      scope.verifyRoots(spark)
      profile.timeStep(Step) {
        CommandLocalState.withDmlBypass {
          RefreshCommitEvidence.withIntent(spark, json.writeValueAsString(journal)) {
            DeltaWriteTransactions.fenced(head) {
              write(target, kept, inserts, json.writeValueAsString(binding), txn, projection)
            }
          }
        }
      }
      CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
    }
    val after               = target.update()
    val version             = meta.lastVersion + 1
    val written             = StatementSnapshots.version(target, version)
    val (observed, actions) = target.commits(version, failOnDataLoss = true).next()
    require(observed == version, "Missing schema adoption commit")
    val marker = actions.collect { case t: SetTransaction => t }
    val intent = actions
      .collect { case i: CommitInfo => i }
      .flatMap(_.userMetadata)
      .flatMap(DeltaCommitClassifier.refreshEvidence)
      .filter(_.get("mv").contains(head.metadata.id))
      .flatMap(RefreshCommitEvidence.intentOf)
      .map(s => json.readTree(s))
    require(
      intent.size == 1 && marker.size == 1 && intent.head.path("reason").asText() == Step && intent.head
        .path("approval")
        .asText() == digest &&
        marker.head.appId == s"openivm.inputs.${head.metadata.id}" && marker.head.version == intent.head
          .get("txn")
          .asLong() &&
        written.metadata.id == head.metadata.id && holds(written, planned) && DeltaInputRefresh
          .provesMaintenance(target, version, after) &&
        json.readTree(written.metadata.configuration(Property)).path(Receipt).toString == receipt.toString &&
        DeltaInputs.definition(Map(Property -> written.metadata.configuration(Property))) == scope.digest,
      s"Unproven adopted schema publication (intents=${intent.size}, markers=${marker.size}, target=${written.version})"
    )
    val clock = intent.head.get("clock").asText()
    program.previous(Map(ClockedCdf.Property -> clock))
    cut.verify(spark)
    scope.verifyRoots(spark)
    val encoded =
      if (projection) DeltaInputs.adoptedProjection(spark, meta, rule, updated, written, receipt, scope)
      else DeltaInputs.adoptedInputs(spark, meta, prior, cut, rules, advanced, receipt, scope, previousMicros)
    val changed = meta.copy(
      sourceSchemaFingerprint = fingerprint,
      properties = (meta.properties - DeltaInputPlan.PortableProperty) ++
        readProperties + (MvMetadata.DefinitionIdentityKey -> scope.digest)
    )
    spark.catalog.refreshTable(MvCommandHelper.sqlIdent(meta.name))
    DeltaInputRefresh
      .result(spark, changed, cut, after.version, encoded, clock, "incremental_executed", Some(Step), scope)
      .copy(recovered = recovering && captured.versions != ends)
  }

  private def write(
      log: DeltaLog,
      kept: DataFrame,
      inserts: DataFrame,
      binding: String,
      marker: DeltaInputRefresh.TxnMarker,
      projection: Boolean
  ): Unit = {
    val txn    = log.startTransaction(None, None)
    val before = txn.metadata
    val schema = StructType(before.schema.fields.map(f => f.copy(dataType = kept.schema(f.name).dataType)))
    txn.updateMetadata(
      before.copy(
        schemaString = schema.json,
        configuration = before.configuration ++ Map(
          Property                         -> binding,
          MvMetadata.DefinitionIdentityKey -> DeltaInputs.definition(Map(Property -> binding))
        )
      )
    )
    // For a non-invertible view the new bags can retire winners as well as add rows. Publish only net images.
    val oldFiles = txn.filterFiles()
    val images =
      if (projection) Nil
      else {
        val kind     = CDCReader.CDC_TYPE_COLUMN_NAME
        val deleted  = kept.exceptAll(inserts).withColumn(kind, lit("delete"))
        val inserted = inserts.exceptAll(kept).withColumn(kind, lit("insert"))
        val files    = txn.writeFiles(deleted.unionByName(inserted))
        require(files.forall(_.isInstanceOf[AddCDCFile]), "Expected explicit schema migration change files")
        files
      }
    val retired = oldFiles.map(_.remove.copy(dataChange = images.nonEmpty))
    val rewritten = txn.writeFiles(if (projection) kept else inserts).map {
      case f: AddFile => f.copy(dataChange = images.nonEmpty)
      case _          => throw new IllegalStateException("Unexpected change file while re-encoding a projection")
    }
    val appended = if (projection) txn.writeFiles(inserts) else images
    val token    = SetTransaction(marker.appId, marker.version, Some(System.currentTimeMillis()))
    txn.commit(
      retired ++ rewritten ++ appended :+ token,
      DeltaOperations.Write(SaveMode.Overwrite, Some(before.partitionColumns))
    )
  }
}
