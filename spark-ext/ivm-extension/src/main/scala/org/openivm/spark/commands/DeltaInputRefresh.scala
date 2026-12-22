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
      republish: Boolean = false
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

  // Auto-compaction can commit before the writer returns. Prove the whole interval, not just its last commit.
  def provesTargetInterval(
      log: DeltaLog,
      start: Long,
      end: Long,
      expected: Option[String],
      projectionStart: Option[Snapshot] = None
  ): Boolean = {
    if (start < 0L || end < start || projectionStart.exists(_.version != start)) return false
    if (start == end) return expected.isEmpty
    // OPTIMIZE preserves logical IDs but allocates fresh base IDs for its output files.
    var highWaterMark = projectionStart.filter(s => RowId.isSupported(s.protocol)).map { snapshot =>
      RowId.RowTrackingMetadataDomain
        .fromSnapshot(snapshot)
        .map(_.rowIdHighWaterMark)
        .getOrElse(RowId.MISSING_HIGH_WATER_MARK)
    }
    val commits   = log.getChanges(start + 1L, failOnDataLoss = true)
    var cursor    = start
    var remaining = expected
    while (cursor < end) {
      if (!commits.hasNext) return false
      val (version, entries) = commits.next()
      if (version != cursor + 1L) return false
      val actions    = entries.toVector
      val operations = actions.collect { case info: CommitInfo => info.operation }
      val valid = operations match {
        case Vector("OPTIMIZE") =>
          actions.forall {
            case _: CommitInfo     => true
            case file: AddFile     => !file.dataChange
            case file: RemoveFile  => !file.dataChange
            case _: DomainMetadata => highWaterMark.nonEmpty
            case _                 => false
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

  def publishInterceptCascade(spark: SparkSession, previous: MvMetadata, next: MvMetadata): Unit = {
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
            changes.read(spark),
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

  def run(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      lag: Option[MvStateLag],
      profile: RefreshProfile,
      expectedScope: Option[String]
  ): Result = {
    val view                     = metaName(meta.name)
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
    require(sources == meta.sourceTables, "Delta input lineage changed")
    val upstream    = MvCommandHelper.upstreamMvsByQualifiedSource(spark, sources, MvCatalog.list(spark))
    val fingerprint = MvCatalog.schemaFingerprint(schemas, upstream.map { case (s, m) => s -> MvCatalog.mvIdentity(m) })
    require(meta.sourceSchemaFingerprint == fingerprint, "Delta input schema or upstream definition changed")
    val program  = DeltaInputs.program(spark, meta.querySql, query, sources)
    val previous = program.previous(meta.properties)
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
    val pinned = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, program.plan.frozen)
    val scope  = DeltaInputs.currentScope(spark, meta, query, pinned)
    DeltaInputPlan.validate(spark, expectedScope, Some(scope))
    val base = snapshot.version
    DeltaInputPlan.publication(expectedScope, meta).foreach { case (outcome, reason) =>
      require(lag.isEmpty && base == meta.lastVersion, "Cannot republish an altered target")
      val restored = DeltaInputs.recorded(spark, view, query, pinned, meta.properties(Property), scope.digest)
      return Result(meta, restored, Nil, outcome, reason, republish = true)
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
      val encoded = pending.get("cut").asText()
      val restore = DeltaInputs.validateRecorded(spark, view, query, pinned, encoded, scope.digest)
      val clock   = pending.get("clock").asText()
      program.previous(Map(ClockedCdf.Property -> clock))
      // A prior reclaim may have removed unwritten segments before clearing the intent.
      // Recollect from the committed vector unless our exact transaction needs finalizing.
      if (written) {
        val reason = pending.get("reason").asText()
        return result(
          meta,
          restore(),
          base,
          encoded,
          clock,
          if (reason == Reset) Repair else "incremental_executed",
          Some(reason)
        )
      }
    } else {
      require(
        provesTargetInterval(target, meta.lastVersion, base, None),
        "Delta subscription target advanced during refresh"
      )
    }
    // The Delta catalog commits the authoritative vector before its separate watermark table.
    // A retry may see that cut and its old RocksDB intent together, even after later maintenance.
    if (separate) {
      val behind = positions.filter { case (s, v) => !consumed.get(s).contains(v) }
      if (behind.nonEmpty || published.nonEmpty) {
        val committed = DeltaInputs.recorded(spark, view, query, pinned, meta.properties(Property), scope.digest)
        require(committed.versions == positions, "Delta input cursor differs from the committed cut")
        committed.verify(spark)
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
        CdfWatermarkCatalog.putAll(spark, view, behind)
        resume.foreach { reason =>
          return Result(
            meta.copy(lastVersion = base),
            committed,
            Nil,
            if (reason == Reset) Repair else "incremental_executed",
            Some(reason)
          )
        }
      }
    }
    val previousMicros = if (EvaluationClock.dependsOn(query)) Some(DateTimeUtils.instantToMicros(previous)) else None
    val cut = profile.timeStep("delta_input_cut") {
      DeltaInputs.collect(spark, meta, query, pinned, previousMicros, program, snapshot)
    }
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
    instruction match {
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
  }
}
