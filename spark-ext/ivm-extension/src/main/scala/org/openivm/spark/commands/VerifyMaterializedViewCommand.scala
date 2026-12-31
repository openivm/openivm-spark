package org.openivm.spark.commands

import java.io.File

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, RowOrdering}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.functions.{coalesce, col, least, lit, sum, when}
import org.apache.spark.sql.types._
import org.openivm.spark.common.{
  CdfChangeAvailability,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog,
  RefreshProfileRow
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

/** `VERIFY MATERIALIZED VIEW <name> [AT REFRESH '<refresh-id>']`: whether the rows one refresh of a materialized view
  * committed equal its defining query evaluated at the source versions and statement clock that refresh recorded.
  * It writes nothing. See docs/VERIFY_MATERIALIZED_VIEW.md.
  */
case class VerifyMaterializedViewCommand(name: TableIdentifier, refreshId: Option[String]) extends LeafRunnableCommand {
  override val output: Seq[Attribute] = VerifyMaterializedView.schema

  override def run(spark: SparkSession): Seq[Row] = {
    LakehouseRoots.bindForRead(spark, name, "Materialized view")
    Seq(VerifyMaterializedView.verify(spark, name, refreshId))
  }
}

private[commands] object VerifyMaterializedView {
  import RefreshEvidence.Unreplayable

  val Pass        = "PASS"
  val Fail        = "FAIL"
  val Unavailable = "UNAVAILABLE"

  val Exact    = "exact"
  val TieAware = "tie_aware"

  val EvidenceNotFound             = "REFRESH_EVIDENCE_NOT_FOUND"
  val EvidenceExpired              = "REFRESH_EVIDENCE_EXPIRED"
  val InputNotDelta                = "INPUT_NOT_DELTA"
  val InputBindingLogical          = "INPUT_BINDING_LOGICAL"
  val InputCompensationUnavailable = "INPUT_COMPENSATION_UNAVAILABLE"
  val InputReplaced                = "INPUT_REPLACED"
  val InputVersionUnavailable      = "INPUT_VERSION_UNAVAILABLE"
  val InputFilesUnavailable        = "INPUT_FILES_UNAVAILABLE"
  val TargetVersionUnavailable     = "TARGET_VERSION_UNAVAILABLE"
  val TargetFilesUnavailable       = "TARGET_FILES_UNAVAILABLE"
  val TargetAdvanced               = "TARGET_ADVANCED"
  val UncomparableColumnType       = "UNCOMPARABLE_COLUMN_TYPE"
  val TieDependentShapeUnsupported = "TIE_DEPENDENT_SHAPE_UNSUPPORTED"
  val ReplayRefused                = "REPLAY_REFUSED"
  val SchemaMismatch               = "SCHEMA_MISMATCH"
  val RowsDiffer                   = "ROWS_DIFFER"
  val HiddenChildRowsDiffer        = "HIDDEN_CHILD_ROWS_DIFFER"
  val HiddenPairEvidenceMismatch   = "HIDDEN_PAIR_EVIDENCE_MISMATCH"

  private val Pinned = Set("exact", "consumed")
  private val json   = new ObjectMapper()

  def schema: Seq[Attribute] = Seq(
    AttributeReference("status", StringType, nullable = false)(),
    AttributeReference("target", StringType, nullable = false)(),
    AttributeReference("target_table_id", StringType, nullable = true)(),
    AttributeReference("refresh_id", StringType, nullable = true)(),
    AttributeReference("target_version", LongType, nullable = true)(),
    AttributeReference("source_versions", MapType(StringType, LongType, valueContainsNull = true), nullable = true)(),
    AttributeReference("schema_equal", BooleanType, nullable = true)(),
    AttributeReference("missing_rows", LongType, nullable = true)(),
    AttributeReference("extra_rows", LongType, nullable = true)(),
    AttributeReference("tie_handling", StringType, nullable = true)(),
    AttributeReference("reason", StringType, nullable = true)(),
    AttributeReference("message", StringType, nullable = true)(),
    AttributeReference("hidden_core", StringType, nullable = true)(),
    AttributeReference("hidden_core_table_id", StringType, nullable = true)(),
    AttributeReference("hidden_core_version", LongType, nullable = true)()
  )

  private final case class HiddenCoreVerification(name: String, tableId: String, version: Long)

  private final case class Result(
      status: String,
      target: String,
      targetTableId: Option[String] = None,
      refreshId: Option[String] = None,
      targetVersion: Option[Long] = None,
      sourceVersions: Option[Map[String, Option[Long]]] = None,
      schemaEqual: Option[Boolean] = None,
      missing: Option[Long] = None,
      extra: Option[Long] = None,
      tieHandling: Option[String] = None,
      reason: Option[String] = None,
      message: Option[String] = None,
      hiddenCore: Option[HiddenCoreVerification] = None
  ) {
    def refused(code: String, why: String): Result =
      copy(status = Unavailable, reason = Some(code), message = Some(why))

    def failed(code: String, why: String): Result = copy(status = Fail, reason = Some(code), message = Some(why))

    def row: Row = Row(
      status,
      target,
      targetTableId.orNull,
      refreshId.orNull,
      targetVersion.map(Long.box).orNull,
      sourceVersions.map(_.map { case (source, version) => source -> version.map(Long.box).orNull }).orNull,
      schemaEqual.map(Boolean.box).orNull,
      missing.map(Long.box).orNull,
      extra.map(Long.box).orNull,
      tieHandling.orNull,
      reason.orNull,
      message.orNull,
      hiddenCore.map(_.name).orNull,
      hiddenCore.map(_.tableId).orNull,
      hiddenCore.map(value => Long.box(value.version)).orNull
    )
  }

  def verify(spark: SparkSession, name: TableIdentifier, requested: Option[String]): Row = {
    val target = MvCommandHelper.sqlIdent(name)
    val meta = MvCatalog
      .lookupReadOnly(spark, MvCatalog.publishedName(spark, name))
      .getOrElse {
        LostViewState.unmaintainable(spark, name).foreach { left =>
          throw LostViewState.refusal(spark, left, "VERIFY MATERIALIZED VIEW")
        }
        throw new AnalysisException("TABLE_OR_VIEW_NOT_FOUND", Map("relationName" -> target))
      }
    require(
      !meta.properties.contains(HiddenMvTarget.OwnerKey),
      "HIDDEN_MATERIALIZED_VIEW: verify the owning materialized view"
    )
    val result = select(spark, meta, target, requested) match {
      case Left((code, why))       => Result(Unavailable, target, refreshId = requested).refused(code, why)
      case Right((refreshId, row)) => check(spark, meta, target, refreshId, row, current = requested.isEmpty)
    }
    result.row
  }

  /** The evidence of the requested refresh, or of the refresh that committed the view's current version. */
  private def select(
      spark: SparkSession,
      meta: MvMetadata,
      target: String,
      requested: Option[String]
  ): Either[(String, String), (String, JsonNode)] = {
    val view = MvCommandHelper.metaName(meta.name)
    requested match {
      case Some(id) =>
        evidence(spark, view).filter(_._1 == id) match {
          case Seq(only) => Right(only)
          case Seq() =>
            expiredAt(spark, meta, id) match {
              case Some(at) =>
                Left(
                  EvidenceExpired -> (s"Refresh $id of $target ran at $at, before the refresh profile's retention " +
                    s"(${FeatureGate.ProfileRetentionKey}) began, and was not the view's latest, so its evidence " +
                    "was dropped")
                )
              case None =>
                Left(
                  EvidenceNotFound -> (s"Refresh $id of $target recorded no refresh evidence that the refresh " +
                    s"profile keeps: ${FeatureGate.ProfileRetentionKey} keeps older evidence only for a view's latest " +
                    "refresh")
                )
            }
          case _ => Left(Unreplayable.EvidenceUnsupported -> s"Refresh $id of $target has duplicate evidence")
        }
      case None =>
        def wroteCurrentVersion(row: JsonNode): Boolean =
          row.path("mv_version").asLong(-1L) == meta.lastVersion && text(row, "mv_path").contains(meta.location)
        // The latest command's evidence is read by itself. Only when it did not commit the current version is the rest
        // of the view's evidence read, to name the newest.
        latest(spark, view).filter { case (_, row) => wroteCurrentVersion(row) } match {
          case Some(current) => Right(current)
          case None =>
            evidence(spark, view).lastOption match {
              case Some(newest @ (_, row)) if wroteCurrentVersion(row) => Right(newest)
              case Some((id, _)) =>
                Left(
                  EvidenceNotFound -> (s"The refresh that committed version ${meta.lastVersion} of $target recorded " +
                    s"no refresh evidence; the newest evidence is of refresh $id. Refresh with " +
                    s"${FeatureGate.ProfileRefreshKey}=true, or name a refresh with AT REFRESH")
                )
              case None =>
                Left(
                  EvidenceNotFound ->
                    s"No refresh of $target recorded refresh evidence. Refresh with ${FeatureGate.ProfileRefreshKey}=true"
                )
            }
        }
    }
  }

  // Opening a refresh profile that does not exist would create it, so none is read then.
  private def profiled(spark: SparkSession): Boolean = {
    OpenIvmStateSync.maybeRestore(spark)
    new File(RefreshProfileCatalog.dbPath(spark), "CURRENT").isFile
  }

  private def parsed(row: RefreshProfileRow): Option[(String, JsonNode)] =
    Try(json.readTree(row.detail)).toOption.map(row.refreshId -> _)

  /** The evidence of the latest command on `view`, by refresh id. */
  private def latest(spark: SparkSession, view: String): Option[(String, JsonNode)] =
    if (!profiled(spark)) None else RefreshProfileCatalog.latestEvidence(spark, view).flatMap(parsed)

  /** Every refresh evidence row the refresh profile keeps for `view`, oldest first, by refresh id. */
  private def evidence(spark: SparkSession, view: String): Seq[(String, JsonNode)] =
    if (!profiled(spark)) Seq.empty else RefreshProfileCatalog.evidence(spark, view).flatMap(parsed)

  /** When refresh `id` of `meta` ran, if that was before the refresh profile's retention began: the CREATE that built
    * the view, or a refresh whose commit to the view's table names it.
    */
  private def expiredAt(spark: SparkSession, meta: MvMetadata, id: String): Option[java.time.Instant] = {
    val retention = FeatureGate.profileRetentionMs(spark)
    if (retention <= 0L) None
    else {
      val cutoff = System.currentTimeMillis() - retention
      val ranAt =
        if (meta.properties.get(MvMetadata.CreateRefreshIdKey).contains(id)) Option(meta.createdAt).map(_.getTime)
        else
          Try {
            DeltaLog
              .forTable(spark, new Path(meta.location))
              .getChanges(0L, failOnDataLoss = false)
              .flatMap(_._2.collectFirst { case info: CommitInfo => info })
              .find { info =>
                info.userMetadata
                  .flatMap(DeltaCommitClassifier.refreshEvidence)
                  .flatMap(_.get("id"))
                  .flatMap(DeltaCommitClassifier.refreshIdOf)
                  .contains(id)
              }
              .map(_.timestamp.getTime)
          }.toOption.flatten
      ranAt.filter(_ < cutoff).map(java.time.Instant.ofEpochMilli)
    }
  }

  private def check(
      spark: SparkSession,
      meta: MvMetadata,
      target: String,
      refreshId: String,
      row: JsonNode,
      current: Boolean
  ): Result = {
    val recorded = Result(
      Unavailable,
      target,
      targetTableId = text(row, "mv_table_id"),
      refreshId = Some(refreshId),
      targetVersion = long(row, "mv_version"),
      sourceVersions =
        Some(sources(row).map(source => text(source, "name").getOrElse("") -> long(source, "version")).toMap)
    )
    unpinned(spark, row, target, refreshId).orElse(
      if (current) advanced(spark, meta, target, refreshId) else None
    ) match {
      case Some((code, why)) => recorded.refused(code, why)
      case None =>
        replayable(
          RefreshEvidence.replay(spark, meta, row, target, refreshId) ->
            RefreshEvidence.committed(spark, meta, row, target, refreshId)
        ) match {
          case Left((code, why)) => recorded.refused(code, why)
          case Right((replay, committed)) =>
            if (!meta.properties.contains(HiddenMvParent.PairKey)) compare(spark, recorded, row, replay, committed)
            else
              replayable(pairedRows(spark, meta, row, replay, current)) match {
                case Left((code, why)) => recorded.refused(code, why)
                case Right((expected, child, hiddenCore)) =>
                  val parent = compare(spark, recorded, row, replay, committed)
                  if (parent.status != Pass) parent
                  else if (!sameSchema(spark, expected.schema, child.schema))
                    parent.failed(HiddenChildRowsDiffer, "The consumed hidden child has a different core schema")
                  else
                    expected.schema.fields.find(field => !RowOrdering.isOrderable(field.dataType)) match {
                      case Some(field) =>
                        parent.refused(UncomparableColumnType, s"Cannot compare hidden child column ${field.name}")
                      case None =>
                        val (missing, extra) = difference(expected, child)
                        if (missing == 0L && extra == 0L) parent.copy(hiddenCore = Some(hiddenCore))
                        else
                          parent.failed(
                            HiddenChildRowsDiffer,
                            s"The consumed hidden child differs from its recorded cut: $missing missing and $extra extra row(s)"
                          )
                    }
              }
        }
    }
  }

  private def pairedRows(
      spark: SparkSession,
      meta: MvMetadata,
      row: JsonNode,
      replay: RefreshEvidence.Replay,
      current: Boolean
  ): (DataFrame, DataFrame, HiddenCoreVerification) = {
    def prove(condition: Boolean, detail: => String): Unit =
      if (!condition) throw new Unreplayable(HiddenPairEvidenceMismatch, detail)

    val target  = HiddenMvRetirement.target(spark, meta)
    val pair    = target.pair
    val version = long(row, "mv_version").get
    val parent  = DeltaLog.forTable(spark, new Path(pair.parent.path)).getSnapshotAt(version)
    prove(
      parent.metadata.id == pair.parent.tableId &&
        parent.metadata.configuration.get(ReservedCreate.PairKey).contains(pair.token),
      "The recorded parent version does not belong to its registered pair"
    )
    val token = parent.metadata.configuration.getOrElse(
      ReservedCreate.ConsumedKey,
      throw new Unreplayable(HiddenPairEvidenceMismatch, "The recorded parent version names no consumed child")
    )
    prove(
      !current || meta.properties.get(ReservedCreate.ConsumedKey).contains(token),
      "The current parent consumption token differs from its published state"
    )
    val consumed = ReservedCreate.recoverConsumption(
      spark,
      pair,
      token,
      childVersion =>
        unreadable(spark, target.name.unquotedString, pair.child.path, pair.child.tableId, childVersion, input = true)
          .foreach { case (code, why) => throw new Unreplayable(code, why) }
    )
    val journal = ReservedCreate.recoverInput(spark, pair, consumed.input).getOrElse {
      throw new Unreplayable(HiddenPairEvidenceMismatch, "The consumed child has no input journal")
    }
    val cut   = CdfCreateSnapshots.fromJournal(journal.sourceCut, journal.schemas)
    val clock = row.path("evaluation_clock").path("micros")
    prove(
      version == journal.parentVersion + 1L && clock.isIntegralNumber && clock.canConvertToLong &&
        clock.asLong() == journal.clockMicros,
      "The parent version or evaluation clock differs from the consumed child's input journal"
    )
    val recorded = sources(row).map { source =>
      (
        text(source, "name").get,
        normalize(text(source, "path").get),
        text(source, "table_id").get,
        long(source, "version").get
      )
    }
    prove(
      recorded.size == cut.sources.size &&
        recorded.toSet == cut.sources.map(s => (s.name, normalize(s.dataPath), s.tableId, s.version)).toSet,
      "The parent source snapshots differ from the consumed child's input journal"
    )
    val split = ClockFreeCore.split(spark, meta.querySql, replay.query).getOrElse {
      throw new Unreplayable(HiddenPairEvidenceMismatch, "The parent query no longer has its recorded clock-free core")
    }
    (
      cut.initialRows(spark, split.core),
      HiddenMvTarget.verificationRows(spark, target, consumed.childVersion),
      HiddenCoreVerification(target.name.unquotedString, pair.child.tableId, consumed.childVersion)
    )
  }

  /** Why the view's table may no longer hold the rows refresh `refreshId` committed at the version the catalog
    * published: a later commit that no recorded refresh made, such as an UPDATE, a RESTORE to another version or a
    * refresh stopped after its write. Commits that change no rows, and a RESTORE back to that version, keep them, as a
    * refresh's own check of its target does. A table whose history cannot be read counts as changed.
    */
  private def advanced(
      spark: SparkSession,
      meta: MvMetadata,
      target: String,
      refreshId: String
  ): Option[(String, String)] = {
    val committed = s"version ${meta.lastVersion}, which refresh $refreshId committed"
    Try(MvStateLag.unacknowledged(spark, meta)) match {
      case Failure(error) =>
        Some(
          TargetAdvanced -> s"VERIFY cannot tell whether $target's Delta table moved past $committed: ${describe(error)}"
        )
      case Success(None) => None
      case Success(Some(live)) =>
        Some(
          TargetAdvanced -> (s"Version $live of $target's Delta table is not $committed: " +
            s"${unrecorded(spark, meta, live)} changed it after that refresh, and no recorded refresh made it. Readers " +
            "may see rows that refresh did not commit, so VERIFY does not check them; AT REFRESH checks the rows a " +
            "refresh committed at its own version")
        )
    }
  }

  /** The commits after the published version of `meta`'s table through `live`, as `version (operation)`. */
  private def unrecorded(spark: SparkSession, meta: MvMetadata, live: Long): String =
    Try {
      DeltaLog
        .forTable(spark, new Path(meta.location))
        .getChanges(meta.lastVersion + 1L, failOnDataLoss = false)
        .takeWhile(_._1 <= live)
        .map { case (version, actions) =>
          s"version $version (${actions.collectFirst { case info: CommitInfo => info.operation }.getOrElse("?")})"
        }
        .toVector
    }.toOption.filter(_.nonEmpty).map(_.mkString(", ")).getOrElse(s"versions ${meta.lastVersion + 1L} to $live")

  /** `build`, or the refusal it raised while binding a refresh's evidence into rows to compare: an [[Unreplayable]]
    * keeps its code, and an argument, state or analysis error is [[ReplayRefused]]. Building analyzes plans and binds
    * the recorded snapshots and clock without reading a row, so an error from reading or comparing rows is not
    * caught here and still fails the statement.
    */
  private def replayable[A](build: => A): Either[(String, String), A] =
    try Right(build)
    catch {
      case refused: Unreplayable => Left(refused.code -> refused.reason)
      case error @ (_: IllegalArgumentException | _: IllegalStateException | _: AnalysisException) =>
        Left(ReplayRefused -> describe(error))
    }

  /** Why an input, or the view's own committed version, cannot be read at the version `row` recorded for it. A
    * skipChangeCommits input read from its snapshot is checked at that version, and with every generation of the
    * skipped-change compensation its refresh read.
    */
  private def unpinned(
      spark: SparkSession,
      row: JsonNode,
      target: String,
      refreshId: String
  ): Option[(String, String)] = {
    val inputs = sources(row).iterator.map { source =>
      val name     = text(source, "name").getOrElse("")
      val binding  = text(source, "binding")
      val snapshot = fromSnapshot(source)
      (text(source, "path"), text(source, "table_id"), long(source, "version")) match {
        case _ if binding.contains("logical") && !snapshot =>
          Some(
            InputBindingLogical -> (s"Refresh $refreshId reads $name with skipChangeCommits from a copy of its rows " +
              "that the view retains, rather than from a Delta version")
          )
        case (None, _, _) | (_, None, _) =>
          Some(InputNotDelta -> s"$name is not a Delta table, so refresh $refreshId recorded no version of it")
        case (Some(path), Some(tableId), Some(version)) if snapshot || binding.exists(Pinned) =>
          val identity = renamed(spark, source, name, path, tableId)
          identity
            .orElse(unreadable(spark, name, path, tableId, version, input = true))
            .orElse(if (snapshot) uncompensated(spark, source, name, refreshId) else None)
        case _ =>
          Some(Unreplayable.InputNotPinned -> s"Refresh $refreshId did not record which version of $name it read")
      }
    }
    inputs.collectFirst { case Some(refusal) => refusal }.orElse {
      (text(row, "mv_path"), text(row, "mv_table_id"), long(row, "mv_version")) match {
        case (Some(path), Some(tableId), Some(version)) =>
          unreadable(spark, target, path, tableId, version, input = false)
        case _ =>
          Some(
            Unreplayable.EvidenceIncomplete -> s"Refresh $refreshId did not record the version of $target it committed"
          )
      }
    }
  }

  /** Whether `source` is a skipChangeCommits input that its refresh read from its snapshot, corrected by the
    * compensation its cut names, rather than from a copy of its rows the view retains.
    */
  private def fromSnapshot(source: JsonNode): Boolean =
    text(source, "binding").contains("logical") && !source.has("history_id") &&
      text(source, "accepted_source").exists(DeltaInputs.SnapshotSources)

  /** Why a generation of the skipped-change compensation that refresh `refreshId` read for the snapshot input `name` is
    * no longer the table OpenIVM wrote: gone, another table, changed by a commit that does not keep its rows, or
    * missing a file. A compensation the evidence cannot describe is left to the replay, which refuses it.
    */
  private def uncompensated(
      spark: SparkSession,
      source: JsonNode,
      name: String,
      refreshId: String
  ): Option[(String, String)] =
    Try(SkippedCompensation.recorded(source)).toOption.flatten.iterator
      .flatMap(_.generations)
      .map(generation => generation -> SkippedCompensation.unavailable(spark, generation))
      .collectFirst { case (generation, Some(detail)) =>
        InputCompensationUnavailable -> (s"The skipped-change compensation at ${generation.path} that refresh " +
          s"$refreshId read for $name $detail, so VERIFY cannot rebuild the rows that input accepted")
      }

  /** Why a tracked input's name no longer resolves to the Delta table the refresh read, if it does not. */
  private def renamed(
      spark: SparkSession,
      source: JsonNode,
      name: String,
      path: String,
      tableId: String
  ): Option[(String, String)] =
    if (!source.path("tracked").asBoolean(false)) None
    else
      DeltaTableVersion.deltaLogOption(spark, name) match {
        case None => Some(InputReplaced -> s"$name no longer names a Delta table")
        case Some(log) if normalize(log.dataPath.toString) == normalize(path) && log.update().metadata.id == tableId =>
          None
        case Some(_) =>
          Some(InputReplaced -> s"$name now names a different table than the Delta table $tableId the refresh read")
      }

  /** Why the Delta table `tableId` at `path` cannot be read at `version`: another table is there now, log cleanup
    * removed the commits that version is read from, or VACUUM deleted a file that version reads.
    */
  private def unreadable(
      spark: SparkSession,
      label: String,
      path: String,
      tableId: String,
      version: Long,
      input: Boolean
  ): Option[(String, String)] = {
    val (replaced, retired, vacuumed) =
      if (input) (InputReplaced, InputVersionUnavailable, InputFilesUnavailable)
      else (Unreplayable.TargetReplaced, TargetVersionUnavailable, TargetFilesUnavailable)
    Try(DeltaLog.forTable(spark, new Path(path))).flatMap(log => Try(log -> log.update())) match {
      case Failure(error) => Some(retired -> s"The Delta log of $label at $path is unreadable: ${describe(error)}")
      case Success((_, head)) if head.version < 0L || head.metadata.id != tableId =>
        Some(replaced -> s"$path no longer holds the Delta table $tableId that the refresh read as $label")
      case Success((log, head)) =>
        Try(log.getSnapshotAt(version)) match {
          case Failure(error) =>
            Some(
              retired -> (s"Version $version of $label is no longer readable, as log cleanup removed the commits " +
                s"it is read from: ${describe(error)}")
            )
          case Success(snapshot) =>
            RefreshCommitEvidence.vacuumed(spark, snapshot, head) match {
              case Seq() => None
              case missing =>
                Some(
                  vacuumed -> (s"VACUUM deleted ${missing.size} file(s) that version $version of $label reads, " +
                    s"such as ${missing.head}")
                )
            }
        }
    }
  }

  private def compare(
      spark: SparkSession,
      recorded: Result,
      row: JsonNode,
      replay: RefreshEvidence.Replay,
      committed: DataFrame
  ): Result =
    replayable(replayed(replay)) match {
      case Left((code, why)) => recorded.refused(code, why)
      case Right((expected, ties)) =>
        val schemaEqual = sameSchema(spark, expected.schema, committed.schema)
        val compared    = recorded.copy(schemaEqual = Some(schemaEqual))
        (expected.schema.fields ++ committed.schema.fields).find(field =>
          !RowOrdering.isOrderable(field.dataType)
        ) match {
          case _ if !schemaEqual =>
            compared.failed(
              SchemaMismatch,
              s"The query returns ${expected.schema.catalogString} but the view holds ${committed.schema.catalogString}"
            )
          case Some(field) =>
            compared.refused(
              UncomparableColumnType,
              s"Column ${field.name} has type ${field.dataType.sql}, which a multiset comparison cannot group"
            )
          case None =>
            try {
              ties match {
                case Some((keys, candidates)) =>
                  val (missing, extra, answered, tiedFirst) = tieAware(expected, committed, candidates, keys)
                  val tied                                  = tiedFirst > answered
                  val counted =
                    verdict(compared.copy(tieHandling = Some(if (tied) TieAware else Exact)), missing, extra)
                  if (tied && counted.status == Pass)
                    counted.copy(message =
                      Some(
                        s"${tiedFirst - answered} row(s) tie for first place in their partition at this cut; every " +
                          "row of the view is one of its partition's tied first rows"
                      )
                    )
                  else counted
                case None =>
                  val (missing, extra) = difference(expected, committed)
                  val counted          = verdict(compared.copy(tieHandling = Some(Exact)), missing, extra)
                  if (counted.status == Fail && tieDependent(row))
                    counted.refused(
                      TieDependentShapeUnsupported,
                      s"The view's rows depend on how ties in its ordering break, and VERIFY compares tied rows only " +
                        s"for a ROW_NUMBER() = 1 view that returns its partition and order columns. The exact " +
                        s"comparison found $missing missing and $extra extra row(s)"
                    )
                  else counted
              }
            } catch {
              case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
                val detail = describe(error)
                val code =
                  if (text(row, "mv_path").exists(path => detail.contains(new Path(path).toUri.getPath)))
                    TargetFilesUnavailable
                  else InputFilesUnavailable
                compared.refused(code, s"A file this refresh's versions read no longer exists: $detail")
            }
        }
    }

  /** Every replay VERIFY compares, built before it reads a row: for a ROW_NUMBER() = 1 view, every tied first row,
    * then the query's answer, with the positions of the view's partition and order columns in it when it returns
    * them all.
    */
  private def replayed(replay: RefreshEvidence.Replay): (DataFrame, Option[(Seq[Int], DataFrame)]) = {
    val tied     = WindowRankOne.withTies(replay.query).map { case (shape, plan) => shape -> replay.rows(plan) }
    val expected = replay.rows()
    expected -> tied.flatMap { case (shape, candidates) =>
      val keys      = (shape.keys ++ shape.orderBy.map(_.column)).map(replay.publicName).distinct
      val positions = keys.map(key => expected.columns.indexOf(key))
      if (positions.contains(-1)) None else Some(positions -> candidates)
    }
  }

  private def verdict(result: Result, missing: Long, extra: Long): Result = {
    val counted = result.copy(missing = Some(missing), extra = Some(extra))
    if (missing == 0L && extra == 0L) counted.copy(status = Pass)
    else
      counted.failed(
        RowsDiffer,
        s"$missing row(s) of the query's result are missing from the view, and $extra row(s) of the view are not " +
          "in it"
      )
  }

  /** `expected EXCEPT ALL actual` and `actual EXCEPT ALL expected`, counted by one aggregation that reads each side
    * once, so a replay that can break ties either way still agrees with itself.
    */
  private def difference(expected: DataFrame, actual: DataFrame): (Long, Long) = {
    val names = positional(expected)
    val net = expected
      .toDF(names: _*)
      .withColumn("s", lit(1L))
      .union(actual.toDF(names: _*).withColumn("s", lit(-1L)))
      .groupBy(names.map(col): _*)
      .agg(sum(col("s")).as("d"))
    val totals = net
      .agg(
        coalesce(sum(when(col("d") > 0L, col("d"))), lit(0L)),
        coalesce(sum(when(col("d") < 0L, -col("d"))), lit(0L))
      )
      .head()
    (totals.getLong(0), totals.getLong(1))
  }

  /** Counts for a ROW_NUMBER() = 1 view whose ordering can tie. `answer` is one evaluation of the query and
    * `candidates` holds every row tied first in its partition. For each value of the partition and order columns at
    * `keys`, the view must hold as many rows as the answer, each one a candidate. Returns the fewest rows to add and
    * to remove for that, then the row counts of the answer and of the candidates.
    */
  private def tieAware(
      answer: DataFrame,
      actual: DataFrame,
      candidates: DataFrame,
      keys: Seq[Int]
  ): (Long, Long, Long, Long) = {
    val names                 = positional(answer)
    val all                   = names.map(col)
    val key                   = keys.map(position => col(names(position)))
    val (zero, one)           = (lit(0L), lit(1L))
    val (rows, view, tiedSet) = (answer.toDF(names: _*), actual.toDF(names: _*), candidates.toDF(names: _*))
    val matched = view
      .select(all :+ one.as("va") :+ zero.as("vc"): _*)
      .union(tiedSet.select(all :+ zero.as("va") :+ one.as("vc"): _*))
      .groupBy(all: _*)
      .agg(sum(col("va")).as("va"), sum(col("vc")).as("vc"))
    def measures(frame: DataFrame, ne: Column, na: Column, placed: Column, nc: Column): DataFrame =
      frame.select(key ++ Seq(ne.as("ne"), na.as("na"), placed.as("i"), nc.as("nc")): _*)
    val perKey = measures(rows, one, zero, zero, zero)
      .union(measures(view, zero, one, zero, zero))
      .union(measures(matched, zero, zero, least(col("va"), col("vc")), zero))
      .union(measures(tiedSet, zero, zero, zero, one))
      .groupBy(key: _*)
      .agg(sum(col("ne")).as("ne"), sum(col("na")).as("na"), sum(col("i")).as("i"), sum(col("nc")).as("nc"))
    val placed = least(col("i"), col("ne"))
    val totals = perKey
      .agg(
        coalesce(sum(col("ne") - placed), zero),
        coalesce(sum(col("na") - placed), zero),
        coalesce(sum(col("ne")), zero),
        coalesce(sum(col("nc")), zero)
      )
      .head()
    (totals.getLong(0), totals.getLong(1), totals.getLong(2), totals.getLong(3))
  }

  private def positional(frame: DataFrame): Seq[String] = frame.columns.indices.map(i => s"c$i")

  private def sameSchema(spark: SparkSession, expected: StructType, actual: StructType): Boolean = {
    val resolver = spark.sessionState.conf.resolver
    expected.length == actual.length && expected.fields.zip(actual.fields).forall { case (left, right) =>
      resolver(left.name, right.name) && structural(left.dataType) == structural(right.dataType)
    }
  }

  /** `dataType` with every nullability flag set and no field metadata, so types compare by structure alone. */
  private def structural(dataType: DataType): DataType = dataType match {
    case struct: StructType =>
      StructType(struct.fields.map(field => StructField(field.name, structural(field.dataType), nullable = true)))
    case array: ArrayType => ArrayType(structural(array.elementType), containsNull = true)
    case map: MapType     => MapType(structural(map.keyType), structural(map.valueType), valueContainsNull = true)
    case other            => other
  }

  private def tieDependent(row: JsonNode): Boolean =
    Option(row.get("tie_dependent")).exists(value => value.isBoolean && value.asBoolean())

  private def sources(row: JsonNode): Seq[JsonNode] =
    Option(row.get("sources")).filter(_.isArray).toSeq.flatMap(_.elements().asScala)

  private def text(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filter(_.isTextual).map(_.asText())

  private def long(node: JsonNode, field: String): Option[Long] =
    Option(node.get(field)).filter(_.isIntegralNumber).map(_.asLong())

  private def normalize(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")

  private def describe(error: Throwable): String = {
    val causes  = Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(32).toSeq
    val cause   = causes.reverse.find(_.isInstanceOf[java.io.FileNotFoundException]).getOrElse(error)
    val message = Option(cause.getMessage).getOrElse("").split('\n').headOption.getOrElse("")
    s"${cause.getClass.getSimpleName}: ${message.stripPrefix("requirement failed: ")}"
  }
}
