package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, RowId, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common._

/** Only an unfiltered projection is invertible: every accepted input row and every retained column can be
  * recovered from its published table. The schema change and the append share a single fenced Delta commit.
  */
private[commands] object SubscriptionSchemaChange {
  import DeltaSourcePolicy.Property
  private val json    = new ObjectMapper()
  private val Receipt = "accepted_schema_change"
  private val Step    = "delta_input_schema_adoption"

  def direct(query: LogicalPlan): Boolean = EliminateSubqueryAliases(query) match {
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
    log.getChanges(version + 1, failOnDataLoss = true).takeWhile(_._1 <= end.version).foreach { case (v, actions) =>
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
        case m: Metadata
            if normalized(m) == normalized(metadata) && compatible(metadata.schema, m.schema) &&
              metadata.schema.fieldNames.sameElements(m.schema.fieldNames) =>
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
      fingerprint: String,
      profile: RefreshProfile,
      expectedScope: Option[String],
      strict: () => Unit,
      inventory: Seq[MvMetadata],
      refuse: Option[String] => Nothing
  ): DeltaInputRefresh.Result = {
    val view    = MvCommandHelper.metaName(meta.name)
    val state   = json.readTree(meta.properties(Property))
    val entries = state.get("sources")
    if (
      entries.size() != 1 || schemas.size != 1 || !entries.get(0).path("skip_change_commits").asBoolean() ||
      entries.get(0).path("managed").asBoolean() || entries.get(0).has("resumed") ||
      meta.properties.contains(DeltaInputPlan.ReplacedProperty)
    ) refuse(None)
    val entry = entries.get(0)
    val name  = entry.get("name").asText()
    val start = entry.get("version").asLong()
    val read  = SourceReadColumns.recorded(meta).getOrElse(refuse(None)).read
    val names = query.output.map(_.name)
    if (names.toSet != read(name) || !schemas.contains(name)) refuse(None)
    val captured = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, query)
    val source   = captured.sources.head
    if (
      source.tableId != entry.get("table_id").asText() || source.dataPath != entry
        .get("path")
        .asText() || source.version <= start
    ) refuse(None)
    val log        = captured.verifiedLog(spark, source)
    val target     = DeltaLog.forTable(spark, new Path(meta.location))
    val head       = target.update()
    val recovering = committed(meta, head)
    val saved      = json.readTree(head.metadata.configuration.getOrElse(Property, refuse(None))).path(Receipt)
    val end        = if (recovering) saved.get("to_version").asLong() else source.version
    def history[A](read: => A): A = try read
    catch {
      case scala.util.control.NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
        refuse(None)
    }
    val old       = history(log.getSnapshotAt(start))
    val next      = history(log.getSnapshotAt(end))
    val oldSchema = history(DeltaTableVersion.schemaAt(spark, log, start))
    val updated   = source.copy(version = end)
    val cut       = captured.atSchema(updated)
    val prior     = captured.atSchema(source.copy(version = start, schema = oldSchema))
    if (
      old.metadata.id != source.tableId || next.metadata.id != source.tableId || end > source.version ||
      mapped(old) || mapped(next) || mapped(head) || RowId.isSupported(head.protocol) ||
      BackingRetype
        .keepsLayout(head, Nil) || !meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id) ||
      !oldSchema.fieldNames.sameElements(source.schema.fieldNames) || !compatible(oldSchema, source.schema) ||
      !MvCatalog.sameReadStructure(DeltaTableVersion.schemaAt(spark, log, end), source.schema, Some(read(name))) ||
      MvCatalog.schemaFingerprint(Map(name -> oldSchema), Map.empty, read) != meta.sourceSchemaFingerprint
    ) refuse(None)
    val changes = DeltaInputRefresh.changedFields(spark, meta)
    if (changes.size != 1 || changes.head.version > end) refuse(None)
    val receipt = json
      .createObjectNode()
      .put("view", view)
      .put("target_id", head.metadata.id)
      .put("input", name)
      .put("table_id", source.tableId)
      .put("path", source.dataPath)
      .put("from_version", start)
      .put("to_version", end)
      .put("previous", previous(meta))
      .put("target_version", meta.lastVersion)
      .put("change", changes.head.detail)
      .put("schema_sha256", RewriteLineage.sha256Utf8(next.metadata.schema.json))
      .put("fingerprint", fingerprint)
    val added =
      if (recovering) Vector.empty
      else
        try history(additions(old, next))
        catch {
          case _: IllegalArgumentException => refuse(None)
        }
    val key    = FeatureGate.SkipAcceptSchemaChangeKey
    val digest = RewriteLineage.sha256Utf8(json.writeValueAsString(receipt))
    receipt.put("approval", digest)
    if (!recovering && !spark.conf.getOption(key).exists(_.trim == digest))
      refuse(
        Some(
          s"Review $view, $name through version $end and the change. For compatible append-only evolution SET $key=$digest; retry REFRESH, then RESET $key"
        )
      )
    strict()
    DeltaInputs.requireLiveInputs(query)
    val rules = DeltaInputs.rulesFor(query, Seq(entry), read)
    val rule  = rules(name)
    require(
      rule.columns.toSet == names.toSet && rule.projection.exists(p => p.filterSql.isEmpty && p.floor.isEmpty) &&
        RefreshPolicyTransition.consumers(spark, meta, inventory).isEmpty &&
        !DeltaSourcePolicy.isManaged(next.metadata, source.tableId, DeltaSourcePolicy.managedTargets(spark)) &&
        CdfCreateSnapshots.trackedAtCreate(meta.properties, name, source.dataPath, source.tableId, start),
      "Unsupported schema adoption input"
    )
    require(
      meta.changeWatermarks == Map(name -> ChangeWatermark.DeltaVersion(start)) &&
        CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables) == Map(name -> start),
      "Schema adoption cursor mismatch"
    )
    val oldScope = DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, prior, rules, Some(meta.properties))
    require(
      oldScope.digest == DeltaInputs
        .definition(meta.properties) && meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(oldScope.digest),
      "Schema adoption changed the prior subscription"
    )
    val scope = DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, rules, Some(meta.properties))
    DeltaInputPlan.validate(spark, expectedScope, Some(scope))
    val program = DeltaInputs.program(spark, meta.querySql, query, meta.sourceTables, Some(meta))
    require(
      program.plan.refreshType == meta.refreshType && scope.digest != oldScope.digest && CdfChangePropagation.logHasCdf(
        target
      ) &&
        (rule.policy.mode == "log" || rule.policy.mode == "cdf" && CdfChangePropagation.logHasCdf(log)),
      "Schema adoption target changed"
    )
    val planned  = names.map(n => n -> source.schema(n).dataType)
    val original = names.map(n => n -> oldSchema(n).dataType)
    def holds(snapshot: Snapshot, fields: Seq[(String, DataType)]) =
      ClockedCdf.sameColumns(snapshot.metadata.schema.fields.toSeq.map(f => f.name -> f.dataType), fields)
    if (!recovering) {
      require(
        head.version == meta.lastVersion && holds(head, original) &&
          spark.conf.get("spark.databricks.delta.commitInfo.enabled", "true").toBoolean &&
          !CommandConcurrencyInjection.refreshIntentOmitted && spark.conf
            .getOption(DeltaCommitClassifier.RefreshEvidenceKey)
            .nonEmpty &&
          DeltaInputs.definition(Map(Property -> head.metadata.configuration(Property))) == oldScope.digest &&
          RetainedDeltaRows.pending(spark, view).isEmpty,
        "Schema adoption requires an unchanged published target"
      )
      val inserts = log
        .createDataFrame(next, added.toList, isStreaming = false)
        .select(names.map(n => col(DistinctPresence.quote(n))): _*)
      val kept = RefreshStartHeads.read(spark, head).unionByName(inserts.limit(0), allowMissingColumns = true)
      require(
        ClockedCdf.sameColumns(kept.schema.fields.toSeq.map(f => f.name -> f.dataType), planned),
        "Unsafe projection conversion"
      )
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
              write(target, kept, inserts, json.writeValueAsString(binding), txn)
            }
          }
        }
      }
      CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
    }
    val after               = target.update()
    val version             = meta.lastVersion + 1
    val written             = target.getSnapshotAt(version)
    val (observed, actions) = target.getChanges(version, failOnDataLoss = true).next()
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
    val encoded = DeltaInputs.adoptedProjection(spark, meta, rule, updated, written, receipt, scope)
    val changed = meta.copy(
      sourceSchemaFingerprint = fingerprint,
      properties = (meta.properties - DeltaInputPlan.PortableProperty) ++
        SourceReadColumns.properties(read, schemas) + (MvMetadata.DefinitionIdentityKey -> scope.digest)
    )
    spark.catalog.refreshTable(MvCommandHelper.sqlIdent(meta.name))
    DeltaInputRefresh
      .result(changed, cut, after.version, encoded, clock, "incremental_executed", Some(Step), scope)
      .copy(recovered = recovering && source.version > end)
  }

  private def write(
      log: DeltaLog,
      kept: DataFrame,
      inserts: DataFrame,
      binding: String,
      marker: DeltaInputRefresh.TxnMarker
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
    // A one-for-one re-encoding is not a logical delete and reinsert. CDF must expose only the admitted tail.
    val retired = txn.filterFiles().map(_.remove.copy(dataChange = false))
    val rewritten = txn.writeFiles(kept).map {
      case f: AddFile => f.copy(dataChange = false)
      case _          => throw new IllegalStateException("Unexpected change file while re-encoding a projection")
    }
    val appended = txn.writeFiles(inserts)
    val token    = SetTransaction(marker.appId, marker.version, Some(System.currentTimeMillis()))
    txn.commit(
      retired ++ rewritten ++ appended :+ token,
      DeltaOperations.Write(SaveMode.Overwrite, Some(before.partitionColumns))
    )
  }
}
