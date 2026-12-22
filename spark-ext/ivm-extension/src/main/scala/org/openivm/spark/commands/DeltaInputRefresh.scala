package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, RowId, Snapshot}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DomainMetadata,
  Metadata,
  Protocol,
  RemoveFile,
  SetTransaction
}
import org.openivm.spark.analyzer.SourceChangeLedger
import org.openivm.spark.common._

/** The only path from a source-local subscription to a write. Ordinary CDF repair,
  * staging and the live-snapshot shortcuts must never see this subscription.
  */
private[commands] object DeltaInputRefresh {
  import DeltaSourcePolicy.Property
  import MvCommandHelper.metaName

  private val json       = new ObjectMapper()
  private val TxnId      = "spark.databricks.delta.write.txnAppId"
  private val TxnVersion = "spark.databricks.delta.write.txnVersion"
  private val Reset      = "whole_source_overwrite"
  private val Repair     = "correctness_repair_executed"

  final case class Result(
      meta: MvMetadata,
      inputs: CdfCreateSnapshots.Captured,
      intervals: Seq[CdfChangeBatch],
      outcome: String,
      reason: Option[String],
      republish: Boolean = false,
      exactText: Boolean = false
  )

  private def transaction(intent: String): String = "openivm.inputs." + RewriteLineage.sha256Utf8(intent)

  def withTransaction[A](spark: SparkSession, appId: String)(write: => A): A =
    MvCommandHelper.withSessionConf(spark, Map(TxnId -> appId, TxnVersion -> "0"))(write)

  // Delta allocates consecutive IDs for new physical rows. A deletion-vector
  // update can instead keep an existing file's range below the old watermark.
  private[commands] def verifiedRowHighWaterMark(actions: Vector[Action], previous: Long): Option[Long] = {
    var high = previous
    val valid = actions.forall {
      case file: AddFile =>
        (file.baseRowId, file.numPhysicalRecords) match {
          case (Some(base), Some(count)) if base >= 0 && count >= 0 =>
            if (base <= previous) count - 1 <= previous - base
            else if (base - 1 == high && high <= Long.MaxValue - count) {
              high += count
              true
            } else false
          case _ => false
        }
      case _ => true
    }
    val domains = actions.collect { case d: DomainMetadata => d }
    val expected =
      if (high == previous) Vector.empty else Vector(RowId.RowTrackingMetadataDomain(high).toDomainMetadata)
    if (valid && domains == expected) Some(high) else None
  }

  private val maintenanceProperties = Set(
    "delta.deletedfileretentionduration",
    "delta.logretentionduration",
    "delta.checkpointinterval",
    "delta.dataskippingnumindexedcols",
    "delta.dataskippingstatscolumns",
    "delta.autooptimize.autocompact",
    "delta.autooptimize.optimizewrite",
    DeltaSourceChanges.AdaptiveFileSize.toLowerCase(java.util.Locale.ROOT)
  )

  private def targetContract(metadata: Metadata): Metadata =
    metadata.copy(configuration = metadata.configuration.filter { case (key, _) =>
      val k = key.toLowerCase(java.util.Locale.ROOT)
      (k.startsWith("delta.") && !maintenanceProperties(k)) || k.startsWith("_ivm_") ||
      k.startsWith("openivm.") || k.startsWith("spark.") || k == MaterializedViewLifecycle.QueryHashKey
    })

  // Writer-only DEFAULT support does not change existing rows. Never infer safety
  // from an unchanged reader version alone (e.g. row tracking also affects writes).
  private def compatibleProtocol(before: Protocol, after: Protocol): Boolean = {
    val oldFeatures = before.writerFeatures.getOrElse(Set.empty[String])
    val newFeatures = after.writerFeatures.getOrElse(Set.empty[String])
    before.minReaderVersion == after.minReaderVersion && before.readerFeatures == after.readerFeatures &&
    before.minWriterVersion == after.minWriterVersion && oldFeatures.subsetOf(newFeatures) &&
    (newFeatures -- oldFeatures).subsetOf(Set("allowColumnDefaults"))
  }

  def compatibleTarget(before: Snapshot, after: Snapshot): Boolean =
    targetContract(before.metadata) == targetContract(after.metadata) && compatibleProtocol(
      before.protocol,
      after.protocol
    )

  def provesMaintenance(log: DeltaLog, start: Long, head: Snapshot): Boolean = {
    if (start < 0L || start > head.version) return false
    if (head.version == start) return true
    val base = log.getSnapshotAt(start)
    compatibleTarget(base, head) && provesTargetInterval(log, start, head.version, None, Some(base))
  }

  // Auto-compaction can commit before the writer returns. Prove the whole interval, not just its last commit.
  // Unanchored transactions cannot credit SET/UNSET. A metadata-bearing OPTIMIZE needs its exact predecessor.
  def provesTargetInterval(
      log: DeltaLog,
      start: Long,
      end: Long,
      expected: Option[String],
      baseline: Option[Snapshot] = None
  ): Boolean = {
    if (start < 0L || end < start || baseline.exists(_.version != start)) return false
    if (start == end) return expected.isEmpty
    // OPTIMIZE preserves logical IDs but allocates fresh base IDs for its output files.
    var highWaterMark = baseline.filter(s => RowId.isSupported(s.protocol)).map { snapshot =>
      RowId.RowTrackingMetadataDomain
        .fromSnapshot(snapshot)
        .map(_.rowIdHighWaterMark)
        .getOrElse(RowId.MISSING_HIGH_WATER_MARK)
    }
    val commits   = log.getChanges(start + 1L, failOnDataLoss = true)
    var cursor    = start
    var remaining = expected
    var previous  = baseline.map(_.metadata)
    var protocol  = baseline.map(_.protocol)
    while (cursor < end) {
      if (!commits.hasNext) return false
      val (version, entries) = commits.next()
      if (version != cursor + 1L) return false
      val actions    = entries.toVector
      val operations = actions.collect { case info: CommitInfo => info.operation }
      val valid = operations match {
        case Vector("SET TBLPROPERTIES" | "UNSET TBLPROPERTIES") =>
          val metadata = actions.collect { case m: Metadata => m }
          val upgrades = actions.collect { case p: Protocol => p }
          val compatible = baseline.exists { base =>
            actions.size == 1 + metadata.size + upgrades.size && actions.size > 1 &&
            metadata.size <= 1 && metadata.forall(m => targetContract(m) == targetContract(base.metadata)) &&
            upgrades.size <= 1 && upgrades.forall(p => protocol.exists(compatibleProtocol(_, p)))
          }
          protocol = upgrades.headOption.orElse(protocol)
          compatible
        case Vector("REORG") if !DeltaCommitClassifier.isPurge(actions) => false
        case Vector("OPTIMIZE" | "REORG") =>
          actions.count(_.isInstanceOf[Metadata]) <= 1 && actions.forall {
            case _: CommitInfo     => true
            case file: AddFile     => !file.dataChange
            case file: RemoveFile  => !file.dataChange
            case _: DomainMetadata => highWaterMark.nonEmpty
            case m: Metadata if operations.head == "OPTIMIZE" =>
              DeltaSourceChanges.adaptiveSizeOnly(previous.getOrElse(log.getSnapshotAt(cursor).metadata), m)
            case _ => false
          }
        case Vector("VACUUM START") | Vector("VACUUM END") => actions.size == 1
        case _ =>
          val txns = actions.collect { case txn: SetTransaction => txn }
          if (operations.size > 1 || txns.size != 1 || txns.head.version != 0L || !remaining.contains(txns.head.appId))
            return false
          remaining = None
          actions.forall {
            case _: CommitInfo | _: SetTransaction | _: AddCDCFile | _: AddFile | _: RemoveFile => true
            case _: DomainMetadata => highWaterMark.nonEmpty
            case _                 => false
          }
      }
      if (!valid) return false
      actions.collectFirst { case m: Metadata => m }.foreach(m => previous = Some(m))
      if (highWaterMark.nonEmpty) {
        highWaterMark = verifiedRowHighWaterMark(actions, highWaterMark.get)
        if (highWaterMark.isEmpty) return false
      }
      cursor = version
    }
    remaining.isEmpty
  }

  private def before(meta: MvMetadata): String =
    RewriteLineage.sha256Utf8(meta.properties(Property) + "\n" + meta.properties(ClockedCdf.Property))

  def publishInterceptCascade(spark: SparkSession, previous: MvMetadata, result: Result): Unit = {
    val next = result.meta
    import MvCommandHelper.qualifiedSourceKey
    val target = qualifiedSourceKey(spark, metaName(next.name))
    val consumers = MvCatalog
      .list(spark)
      .filterNot(m => m.refreshPolicy == RefreshPolicy.Full || m.properties.contains(Property))
      .flatMap(_.sourceTables.filter(source => qualifiedSourceKey(spark, source) == target))
      .distinct
    val tableId = next.properties(MvMetadata.TargetDeltaTableIdKey)
    consumers.foreach { source =>
      val end = SourceLedgerEntry(tableId, next.lastVersion)
      SourceChangeLedger.publishCascade(spark, source, previous.lastVersion, end) { start =>
        val changes = DeltaSourceChanges.plan(
          DeltaLog.forTable(spark, new Path(next.location)),
          tableId,
          start,
          next.lastVersion,
          "cdf",
          skip = false,
          managed = true
        )
        if (changes.accepted.isEmpty) None
        else {
          val rows = MvProjectionSource.project(
            changes.read(spark, byteExact = result.exactText),
            spark.table(source).schema,
            Seq("_change_type"),
            MvProjectionSource.outputNames(spark, source)
          )
          Some(rows.withColumn(CdfChangePropagation.SignColumn, NetProjection.changeWeight).drop("_change_type"))
        }
      }
    }
  }

  private def result(
      meta: MvMetadata,
      cut: CdfCreateSnapshots.Captured,
      version: Long,
      encoded: String,
      clock: String,
      outcome: String,
      reason: Option[String]
  ): Result = {
    val intervals = cut.sources.flatMap { s =>
      val start = meta.changeWatermarks(s.name) match {
        case ChangeWatermark.DeltaVersion(v) => v
        case _                               => throw new IllegalStateException(s"Missing Delta version for ${s.name}")
      }
      require(start <= s.version, "Delta input moved backwards")
      if (s.version == start) None else Some(CdfChangeBatch(s.name, start, s.version))
    }
    val progress = MvMetadata.changeWatermarkProperties(cut.versions.map { case (name, v) =>
      name -> ChangeWatermark.DeltaVersion(v)
    })
    val props = meta.properties ++ progress ++ Map(Property -> encoded, ClockedCdf.Property -> clock)
    Result(meta.copy(lastVersion = version, properties = props), cut, intervals, outcome, reason)
  }

  // Catalog names of one physical Delta table read it at one captured version.
  private def aligned(captured: CdfCreateSnapshots.Captured): CdfCreateSnapshots.Captured = {
    val shared = captured.sources
      .filter(_.tracked)
      .groupBy(s => MvCommandHelper.normalizeDeltaPath(new Path(s.dataPath)))
      .values
      .filter(_.size > 1)
    shared.foreach(aliases =>
      require(aliases.map(_.tableId).distinct.size == 1, "Delta input aliases changed identity during capture")
    )
    val versions = shared.flatMap(aliases => aliases.map(_.name -> aliases.map(_.version).min)).toMap
    if (versions.forall { case (name, v) => captured.versions(name) == v }) captured
    else captured.atVersions(versions)
  }

  def run(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      lag: Option[MvStateLag],
      profile: RefreshProfile,
      expectedScope: Option[String],
      requireStrictReads: () => Unit
  ): Result = {
    val view                     = metaName(meta.name)
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
    require(sources == meta.sourceTables, "Delta input lineage changed")
    val inventory   = MvCatalog.list(spark)
    val upstream    = MvCommandHelper.upstreamMvsByQualifiedSource(spark, sources, inventory)
    val fingerprint = MvCatalog.schemaFingerprint(schemas, upstream.map { case (s, m) => s -> MvCatalog.mvIdentity(m) })
    require(meta.sourceSchemaFingerprint == fingerprint, "Delta input schema or upstream definition changed")
    val program  = DeltaInputs.program(spark, meta.querySql, query, sources, Some(meta))
    val target   = DeltaLog.forTable(spark, new Path(meta.location))
    val snapshot = target.update()
    val tableId  = snapshot.metadata.id
    require(
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(tableId) &&
        snapshot.metadata.configuration
          .get(Property)
          .exists(saved => DeltaInputs.definition(Map(Property -> saved)) == DeltaInputs.definition(meta.properties)) &&
        CdfChangePropagation.logHasCdf(target) && meta.refreshType == program.plan.refreshType &&
        snapshot.metadata.schema.fields.map(f => f.name -> f.dataType).toSeq == program.plan.frozen.output.map(a =>
          a.name -> a.dataType
        ),
      "Delta subscription target or maintenance plan changed"
    )
    val separate  = FeatureGate.deltaCatalogEnabled(spark)
    val positions = meta.changeWatermarks.collect { case (name, ChangeWatermark.DeltaVersion(v)) => name -> v }
    val consumed  = CdfWatermarkCatalog.getAll(spark, view, sources)
    require(
      positions.keySet == sources.toSet && (if (separate)
                                              consumed.forall { case (s, v) => v >= 0 && v <= positions(s) }
                                            else consumed == positions),
      "Delta input watermark and MV state disagree"
    )
    CommandConcurrencyInjection.maybePauseBeforeRefreshCapture()
    val pinned = aligned(CdfCreateSnapshots.capture(spark, sources, schemas, Nil, program.plan.frozen))
    // Only an idle cut needs no file reads: this refresh's captured versions and every cursor
    // equal the committed vector, and no clock or state recovery can publish.
    if (lag.nonEmpty || EvaluationClock.dependsOn(query) || pinned.versions != positions || consumed != positions)
      requireStrictReads()
    val previous = program.previous(meta.properties)
    val scope    = DeltaInputs.currentScope(spark, meta, query, pinned)
    DeltaInputPlan.validate(spark, expectedScope, Some(scope))
    val winner = LatestDistinctSnapshot.textSource(program.plan)
    // An older engine could advance an exact cursor without decoding a change row. Such a cut
    // is used only after the stored target matches the query at that cut, read byte-exactly.
    val legacyExact   = DeltaInputs.unmarkedExact(meta.properties(Property), winner)
    val windowSources = pinned.sources.filter(program.plan.textWindow).map(_.name).toSet
    def windowCut(inputs: CdfCreateSnapshots.Captured, clock: String, encoded: String) =
      new ExactTextCdf.ClockedWindow(meta, inputs, clock, Some(encoded))
    lazy val priorWindow =
      windowCut(pinned.atVersions(positions), meta.properties(ClockedCdf.Property), meta.properties(Property))
    val proveWindow = program.proofQuery.isEmpty &&
      DeltaInputs.advancedWindowCdf(meta.properties(Property), windowSources) && !priorWindow.known
    // Only a lenient baseline needs the retained seed files again. The window probe changes
    // non-skipping CDF reads; its proof uses the verified logical bag for any skipping peer.
    def validate(encoded: String, provenExact: Boolean = false) =
      DeltaInputs.validateRecorded(
        spark,
        view,
        query,
        pinned,
        encoded,
        scope.digest,
        winner,
        program.proofQuery.nonEmpty,
        provenExact
      )
    lazy val committed = validate(meta.properties(Property), legacyExact)()
    if (winner.nonEmpty || program.proofQuery.nonEmpty || windowSources.nonEmpty)
      require(committed.versions == positions, "Delta input cursor differs from the committed cut")
    program.proofQuery.foreach { original =>
      ClockedCdf.verifyBaseline(spark, original, previous, committed, snapshot, meta.lastVersion)
    }
    if (proveWindow) {
      ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), previous, committed, snapshot, meta.lastVersion)
      priorWindow.remember(meta.lastVersion)
    }
    lazy val proveExact: Unit =
      if (legacyExact && program.proofQuery.isEmpty) {
        requireStrictReads()
        ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), previous, committed, snapshot, meta.lastVersion)
      }
    val base = snapshot.version
    val exact =
      if (
        (lag.nonEmpty || base != meta.lastVersion || pinned.versions != positions || consumed != positions) &&
        DeltaInputs.exactCdf(meta) && ExactTextCdf.applies(meta, query)
      ) {
        require(committed.versions == positions, "Delta input cursor differs from the committed cut")
        val cut = new ExactTextCdf.Cut(meta, pinned)
        cut.verify(spark, query, meta.lastVersion, positions(cut.source.name))
        Some(cut)
      } else None
    val exactOutput = exact.nonEmpty || windowSources.nonEmpty
    lazy val checkChild = LatestDistinctSnapshot.textOutput(program.plan) &&
      RefreshPolicyTransition.consumers(spark, meta, inventory).nonEmpty
    lazy val checkWinner: Option[CdfCreateSnapshots.Captured => Unit] =
      if (!checkChild) None
      else
        Some { proposed =>
          val old = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = base))
          LatestDistinctSnapshot.requireReadableCascade(old, proposed.initialRows(spark, program.plan.frozen))
        }
    DeltaInputPlan.publication(expectedScope, meta).foreach { case (outcome, reason) =>
      require(lag.isEmpty && base == meta.lastVersion, "Cannot republish an altered target")
      return Result(meta, committed, Nil, outcome, reason, republish = true)
    }
    val staged =
      if (!separate && lag.isEmpty && base == meta.lastVersion) None
      else RetainedDeltaRows.pending(spark, view).map(intent => intent -> json.readTree(intent))
    val published = staged.filter { case (_, pending) =>
      separate && pending.path("table").asText() == tableId && pending.path("cut").asText() == meta.properties(
        Property
      ) &&
      pending.path("clock").asText() == meta.properties(ClockedCdf.Property)
    }
    if (lag.nonEmpty || (published.isEmpty && staged.exists(_._2.path("base").asLong(-1L) != base))) {
      val (intent, pending) = staged
        .getOrElse(throw new IllegalStateException(s"Unproven Delta input state lag for $view"))
      val start        = pending.path("base").asLong(-1L)
      lazy val written = provesTargetInterval(target, start, base, Some(transaction(intent)))
      require(
        pending.path("table").asText() == tableId && pending.path("before").asText() == before(meta) &&
          lag.forall(_.liveVersion == base) && start <= base &&
          provesTargetInterval(target, meta.lastVersion, start, None) &&
          (written || (lag.isEmpty && provesTargetInterval(target, start, base, None))),
        s"Unproven Delta input publication for $view"
      )
      val encoded    = pending.get("cut").asText()
      val clock      = pending.get("clock").asText()
      val preparedAt = program.previous(Map(ClockedCdf.Property -> clock))
      require(
        DeltaInputs.definition(Map(Property -> encoded)) == scope.digest,
        "Recovered Delta input definition changed"
      )
      // A prior reclaim may have removed unwritten segments before clearing the intent.
      // Recollect from the committed vector unless our exact transaction needs finalizing.
      if (written) {
        // An older engine could prepare an exact cut past its seed without decoding a row.
        // Only its own transaction wrote the target, so the target must match that cut.
        val preparedExact  = DeltaInputs.unmarkedExact(encoded, winner)
        val preparedWindow = DeltaInputs.advancedWindowCdf(encoded, windowSources)
        val restored       = validate(encoded, preparedExact)()
        exact.foreach(c => c.verify(spark, query, base, restored.versions(c.source.name)))
        if ((preparedExact || preparedWindow) && program.proofQuery.isEmpty) {
          requireStrictReads()
          ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), preparedAt, restored, snapshot, base)
        }
        if (checkChild) {
          requireStrictReads()
          LatestDistinctSnapshot.requireReadableCascade(
            StatementClockProjection.previousRows(spark, meta),
            StatementClockProjection.previousRows(spark, meta.copy(lastVersion = base))
          )
        }
        program.proofQuery.foreach { original =>
          ClockedCdf.verifyBaseline(spark, original, preparedAt, restored, snapshot, base)
        }
        val reason = pending.get("reason").asText()
        return result(
          meta,
          restored,
          base,
          encoded,
          clock,
          if (reason == Reset) Repair else "incremental_executed",
          Some(reason)
        ).copy(exactText = exactOutput)
      }
    } else {
      require(
        provesMaintenance(target, meta.lastVersion, snapshot),
        "Delta subscription target advanced during refresh"
      )
    }
    // The Delta catalog commits the authoritative vector before its separate watermark table.
    // A retry may see that cut and its old RocksDB intent together, even after later maintenance.
    var deferredRepair = Map.empty[String, Long]
    if (separate) {
      val behind = positions.filter { case (s, v) => !consumed.get(s).contains(v) }
      if (behind.nonEmpty || published.nonEmpty) {
        require(committed.versions == positions, "Delta input cursor differs from the committed cut")
        committed.verify(spark)
        proveExact
        val resume = published.flatMap { case (intent, pending) =>
          val start = pending.path("base").asLong(-1L)
          require(
            start == meta.lastVersion || provesTargetInterval(
              target,
              start,
              meta.lastVersion,
              Some(transaction(intent))
            ),
            "Unproven published Delta input transaction"
          )
          if (start < meta.lastVersion && behind.nonEmpty) Some(pending.get("reason").asText()) else None
        }
        if (resume.isEmpty && checkWinner.nonEmpty && pinned.versions != positions)
          deferredRepair = behind
        else CdfWatermarkCatalog.putAll(spark, view, behind)
        resume.foreach { reason =>
          return Result(
            meta.copy(lastVersion = base),
            committed,
            Nil,
            if (reason == Reset) Repair else "incremental_executed",
            Some(reason),
            exactText = exactOutput
          )
        }
      }
    }
    val previousMicros = if (EvaluationClock.dependsOn(query)) Some(DateTimeUtils.instantToMicros(previous)) else None
    // An idle cut publishes no rows and no cursor, so it keeps an unproven legacy vector as recorded.
    val idle = lag.isEmpty && !EvaluationClock.dependsOn(query) && pinned.versions == positions &&
      consumed == positions && published.isEmpty
    if (legacyExact && idle) {
      committed.verify(spark)
      scope.verifyRoots(spark)
      return result(
        meta,
        committed,
        base,
        meta.properties(Property),
        program.state(ClockedCdf.Property),
        "no_pending_deltas",
        None
      )
    }
    proveExact
    val cut = profile.timeStep("delta_input_cut") {
      DeltaInputs.collect(
        spark,
        meta,
        query,
        pinned,
        previousMicros,
        program,
        snapshot,
        winner,
        checkWinner,
        legacyExact,
        exactText = exact.nonEmpty
      )
    }
    if (deferredRepair.nonEmpty) CdfWatermarkCatalog.putAll(spark, view, deferredRepair)
    val current = meta.copy(lastVersion = base)
    val clock   = program.state(ClockedCdf.Property)
    val instruction =
      if (cut.overwrite) {
        val rows = cut.pinned.initialRows(spark, program.plan.frozen)
        ClockedCdf.Update(
          Reset,
          () =>
            rows.write
              .format("delta")
              .mode("overwrite")
              .option("partitionOverwriteMode", "static")
              .option("userMetadata", DeltaCommitClassifier.FullRecomputeCdfCommit)
              .save(meta.location)
        )
      } else {
        val inputs = ClockedCdf.Inputs(
          spark,
          current,
          previous,
          cut.pinned,
          cut.active,
          b => cut.feeds(b.baseTable),
          cut.insertOnly,
          _ => false,
          profile = profile,
          originalTables = cut.originalTables
        )
        program
          .changes(inputs, snapshot)
          .getOrElse(throw new IllegalStateException(s"No proven incremental plan for Delta subscription $view"))
      }
    cut.pinned.verify(spark)
    scope.verifyRoots(spark)
    val completed = instruction match {
      case ClockedCdf.RangeUpdate(_, prepared) =>
        prepared.discard()
        throw new IllegalStateException("Range groups cannot consume a Delta subscription directly")
      case ClockedCdf.Unchanged =>
        val (outcome, reason) =
          if (cut.intervals.isEmpty) "no_pending_deltas" -> None
          else "noop_fast_exit" -> Some(if (cut.skipped) "skip_change_commits" else "maintenance_only")
        result(meta, cut.pinned, base, cut.encoded, clock, outcome, reason)
      case update: ClockedCdf.Update =>
        val intent = json.writeValueAsString(
          json
            .createObjectNode()
            .put("table", tableId)
            .put("before", before(meta))
            .put("base", base)
            .put("cut", cut.encoded)
            .put("clock", clock)
            .put("reason", update.step)
        )
        val ready = target.update()
        require(ready.version == base && ready.metadata.id == tableId, "Delta subscription target changed before write")
        RetainedDeltaRows.prepare(spark, view, intent)
        val appId = transaction(intent)
        profile.timeStep(update.step) {
          CommandLocalState.withDmlBypass {
            withTransaction(spark, appId) {
              update.write()
            }
          }
        }
        CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
        val after = target.update()
        require(
          after.metadata.id == tableId && (after.version == base ||
            provesTargetInterval(target, base, after.version, Some(appId))),
          "Delta subscription write has no unique transaction proof"
        )
        cut.pinned.verify(spark)
        val (outcome, reason) =
          if (cut.overwrite) Repair -> Some(Reset)
          else if (after.version == base && cut.active.nonEmpty && program.plan.unchanged(previous))
            "cdf_net_zero_skip"       -> None
          else "incremental_executed" -> Some(update.step)
        result(meta, cut.pinned, after.version, cut.encoded, clock, outcome, reason)
    }
    exact.foreach(c => c.remember(completed.meta.lastVersion, c.source.version))
    if (windowSources.nonEmpty)
      windowCut(cut.pinned, clock, cut.encoded).remember(completed.meta.lastVersion)
    completed.copy(exactText = exactOutput)
  }
}
