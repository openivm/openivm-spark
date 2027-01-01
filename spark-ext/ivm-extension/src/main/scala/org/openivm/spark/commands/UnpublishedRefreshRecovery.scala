package org.openivm.spark.commands

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.compiler.SparkTimeTravelSql

/** Recovers a materialized view from a refresh that committed target rows but stopped before publishing them.
  *
  * A refresh tags its target commits with its binding, the target's Delta table ID and its refresh id (see
  * [[RefreshCommitEvidence.tag]]) and records the new target version in the catalog only when it finalizes. A driver
  * that stops in between leaves target commits above the recorded version while the catalog and the source cursors
  * still describe the earlier version. Readers may already have read those commits, so when the refresh that wrote
  * them marked its final one, the next refresh publishes them as they are ([[adopt]]). Otherwise, when every commit
  * above that version is this view's own, from a refresh that
  * started from the recorded state, or changes no rows, restoring the recorded rows and recording the restore commit
  * lets the ordinary refresh replay the same inputs. The changes that refresh staged for downstream views are
  * withdrawn first, since the replay stages them again. Under the intercept witness a recompute from the recorded
  * version replaces the restore, and only the withdrawal applies. Foreign or unprovable history, and a recorded version
  * that log cleanup or VACUUM left unrestorable, keep the existing lag handling.
  */
private[commands] object UnpublishedRefreshRecovery extends Logging {

  // Their stored versions or snapshots would not match the restore commit.
  private val VersionStampedProperties = Seq(
    ClockedCdf.Property,
    RangeAggregateState.Property,
    RollingSetAppend.Property,
    StatementClockProjection.Property,
    ForwardedClock.Property,
    FullSourceSnapshot.Key,
    AppendOnlyProjection.DateSnapshotKey,
    MvMetadata.SourceVersionAdvanceCascadePathKey
  )

  /** Restore `meta`'s target to its recorded rows when only this view's unpublished refresh changed it.
    *
    * @param spark per-refresh session holding the view's refresh lock
    * @param name  view identifier
    * @param meta  recorded view state
    * @param binding binding of a refresh that starts from `meta` (see [[RefreshCommitEvidence.binding]])
    * @return the state to refresh from: `meta`, or `meta` at the restore commit
    */
  def recover(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, binding: String): MvMetadata = {
    val label = MvCommandHelper.sqlIdent(name)
    stopped(spark, label, meta, Some(binding)).fold(meta)(restore(spark, name, label, meta, _))
  }

  /** Publish the refreshes that committed after `meta`'s recorded version but stopped before publishing, instead of
    * restoring that version, when their commits prove a chain from the recorded state whose last refresh marked its
    * final commit (see [[RefreshCommitEvidence.adoptable]]). Readers may already have read those commits, and a
    * restore would show them older rows until the replay published newer ones (#389). Only a view whose stored state a
    * restore could also return to is published; any other is left to [[recover]] or the STRICT restore. An intercept
    * refresh is published only when the chain is that one refresh and its evidence names the staged changes it
    * consumed, which `publishIntercept` records as consumed together with its version, after it stages the change of
    * this view's rows for the views that read it. It returns false when it cannot, having changed nothing.
    *
    * @param spark   per-refresh session holding the view's refresh lock
    * @param name    view identifier
    * @param meta    recorded view state
    * @param binding binding of a refresh that starts from `meta` (see [[RefreshCommitEvidence.binding]])
    * @param cursors acknowledged source cursors of `meta` (see [[RefreshCommitEvidence.cursors]])
    * @return the published state and its source cursors
    */
  def adopt(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      target: => Snapshot
  )(publishIntercept: StoppedIntercept => Boolean): Option[(MvMetadata, Map[String, Long])] = {
    val propagation = ChangePropagationFactory.forSession(spark)
    val tableId     = meta.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_.nonEmpty)
    val intercept   = propagation.requiresDmlInterception
    if (tableId.isEmpty || meta.lastVersion < 0L) return None
    val head = target
    if (head.version <= meta.lastVersion) return None
    val calendar = !intercept && propagation.mode == ChangeFeedMode.Cdf &&
      !meta.properties.contains(DeltaSourcePolicy.Property) &&
      meta.properties.get(MvMetadata.RefreshReasonKey).contains("calendar_window_partitions")
    val paired           = meta.properties.contains(HiddenMvParent.PairKey)
    val exactPublication = calendar || paired
    val reason           = if (paired) "hidden_core_publication_unproven" else "calendar_publication_unproven"
    def ambiguous(): Nothing = throw new DeltaInputRefresh.UnprovenTarget(
      reason,
      s"$reason: cannot acknowledge the publication of ${MvCommandHelper.sqlIdent(name)} from version " +
        s"${meta.lastVersion} through ${head.version}. No restore or replay was performed."
    )
    if (
      exactPublication && head.metadata.id == tableId.get && DeltaInputRefresh.provesMaintenance(
        head.deltaLog,
        meta.lastVersion,
        head
      )
    )
      return None
    if (calendar && (head.metadata.id != tableId.get || !calendarEligible(spark, name, meta))) ambiguous()
    if (paired && (head.metadata.id != tableId.get || !pairedEligible(spark, name, meta))) ambiguous()
    if (head.metadata.id != tableId.get || !exactPublication && !adoptable(spark, name, meta))
      return None
    val owner = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
    if (!owner.owned || !owner.dataTableId.contains(tableId.get)) {
      if (exactPublication) ambiguous()
      return None
    }
    val label = MvCommandHelper.sqlIdent(name)
    val result = RefreshCommitEvidence
      .adoptable(spark, meta, binding, cursors, head)
      .filter(writerAdopts(spark, label, _))
      .filter(_ => keyHolds(spark, label, meta, head))
      .flatMap { proven =>
        // A stopped refresh that read a source past a whole-table replacement that gave it a new table ID publishes
        // that ID with the cursors it moved past it (#503).
        val adopted =
          if (paired) {
            CommandConcurrencyInjection.maybePauseBeforeRefreshPublication()
            HiddenMvParent.active(name).get.adoptedProperties(spark, meta, proven, head)
          } else if (calendar) {
            CommandConcurrencyInjection.maybePauseBeforeRefreshPublication()
            val properties = for {
              source <- meta.sourceTables.headOption if meta.sourceTables.size == 1 &&
                proven.runs == 1 && head.version == meta.lastVersion + 1 &&
                proven.fields.get("b").contains(binding) && proven.fields.get("mv") == tableId &&
                proven.fields.get(DeltaCommitClassifier.FinalCommitField).contains("1")
              start   <- cursors.get(source)
              end     <- proven.cursors.get(source) if end > start && proven.fields.get("x").contains(end.toString)
              receipt <- RefreshCommitEvidence.calendarReceipt(proven.fields)
              (sourceId, bound, clock) = receipt
              live <- Try(DeltaTableVersion.requireSnapshot(spark, source)).toOption
              if live.version >= end && live.metadata.id == sourceId &&
                CdfCreateSnapshots.trackedAtCreate(
                  meta.properties,
                  source,
                  live.deltaLog.dataPath.toString,
                  sourceId,
                  start
                )
              previous <- meta.properties.get(ClockedCdf.Property)
              at       <- Try(java.time.Instant.parse(clock.takeWhile(_ != '|'))).toOption
              if previous.contains('|') && clock == at.toString + previous.dropWhile(_ != '|') &&
                ClockedCdf.recordedInstant(meta).exists(p => !at.isBefore(p))
              micros = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(at).toString
              if bound.forall(_ == micros) && (!meta.properties.contains(EvaluationClock.LastBound) || bound.nonEmpty)
            } yield Map(ClockedCdf.Property -> clock) ++ bound.map(EvaluationClock.LastBound -> _)
            properties.getOrElse(ambiguous())
          } else if (intercept) Map.empty[String, String]
          else CdfCreateSnapshots.adoptReplaced(spark, meta.properties, cursors, proven.cursors)
        val published =
          if (intercept) adoptIntercept(spark, label, meta, binding, proven, publishIntercept)
          else {
            // Source cursors are kept under the name the refresh reads them by, as its own publication records them.
            val view = MvCommandHelper.metaName(name)
            val watermarks = proven.state.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(v)) =>
              source -> v
            }
            val version = proven.state.lastVersion
            if (exactPublication) {
              val latest = head.deltaLog.update()
              if (latest.version != head.version || latest.metadata.id != head.metadata.id) ambiguous()
              OpenIvmStateSync.requireWriter(spark)
            }
            if (
              !MvCatalog
                .advanceStoredWithCdfWatermarksAndConsumed(
                  spark,
                  meta.name,
                  view,
                  version,
                  watermarks,
                  proven.cursors,
                  adopted
                )
            ) {
              MvCatalog.advanceStoredWithCdfWatermarks(spark, meta.name, version, watermarks, adopted)
              CdfWatermarkCatalog.putAll(spark, view, proven.cursors)
            }
            true
          }
        if (published)
          logWarning(
            s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_adopted' " +
              s"recorded_version=${meta.lastVersion} adopted_version=${proven.state.lastVersion}"
          )
        if (published) Some(proven.state.copy(properties = proven.state.properties ++ adopted) -> proven.cursors)
        else None
      }
    if (exactPublication && result.isEmpty) ambiguous()
    result
  }

  private def pairedEligible(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf &&
      HiddenMvParent
        .active(name)
        .exists(p => !p.isCreate && meta.properties.get(HiddenMvParent.PairKey).contains(p.target.pair.token)) &&
      !meta.properties.contains(DeltaSourcePolicy.Property) &&
      recoverable(spark, name, meta.copy(properties = meta.properties - ClockedCdf.Property))

  def calendarEligible(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf &&
      meta.properties
        .get(MvMetadata.RefreshReasonKey)
        .contains("calendar_window_partitions") && meta.sourceTables.size == 1 &&
      !meta.properties.contains(DeltaSourcePolicy.Property) &&
      recoverable(spark, name, meta.copy(properties = meta.properties - ClockedCdf.Property))

  /** An intercept refresh that stopped after its final write: the state it would have recorded, the staged changes it
    * consumed and its refresh id, which names the changes staged for the views that read this one.
    */
  final case class StoppedIntercept(state: MvMetadata, batches: Seq[ChangeBatch], producer: String)

  /** Whether the rows at `head` keep the unique key `meta`'s view declares, which only its refresh's check proves: a
    * refresh that stopped after its final write, before that check or before its refusal took the rows back out
    * (#462), may have written rows that repeat it. Those are restored and replayed instead, and the replay checks.
    */
  private def keyHolds(spark: SparkSession, label: String, meta: MvMetadata, head: Snapshot): Boolean =
    MvColumnContract.verifiedKey(meta.properties).forall { key =>
      val rows = spark.read.format("delta").option("versionAsOf", head.version).load(head.deltaLog.dataPath.toString)
      val held = Try(
        MvColumnContract.requireUniqueRows(spark, label, rows, key, PublicOutputNames.of(meta.properties), "")(_ => ())
      ).isSuccess
      if (!held)
        logWarning(
          s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_not_adopted' reason='unique_key' " +
            s"recorded_version=${meta.lastVersion} live_version=${head.version}"
        )
      held
    }

  /** Whether this application may publish a stopped refresh whose final commit `proven` carries: one stamped with a
    * writer lease's fencing token only under that lease or a later one of the same state-sync root, which the
    * stamping application then lost or released, or holds here as this application under its refresh lock (#366). An
    * unstamped commit, written where no writer lease applied, keeps the refresh lock as its only guard.
    */
  private def writerAdopts(spark: SparkSession, label: String, proven: RefreshCommitEvidence.Adoptable): Boolean =
    proven.writer.forall { stamp =>
      OpenIvmStateSync.requireWriter(spark)
      val own     = OpenIvmStateSync.writerToken(spark)
      val adopted = Try(stamp.toLong).toOption.exists(token => own.exists(token <= _))
      if (!adopted)
        logWarning(
          s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_not_adopted' " +
            s"reason='writer_token' stamped_token=$stamp writer_token=${own.fold("none")(_.toString)}"
        )
      adopted
    }

  /** Whether [[adopt]] can publish a refresh of `meta` that stopped after its final write: a refresh of any other view
    * leaves its writes unmarked.
    */
  def adoptable(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean = {
    val propagation = ChangePropagationFactory.forSession(spark)
    // Under the Delta catalog an intercept refresh publishes through its completed-refresh witness, which this does not
    // reproduce, so its recovery stays with the witness.
    val supported =
      if (propagation.requiresDmlInterception)
        !FeatureGate.deltaCatalogEnabled(spark) && InterceptRefreshInput.eligible(meta)
      else propagation.mode == ChangeFeedMode.Cdf
    supported && !meta.properties.contains(DeltaSourcePolicy.Property) && recoverable(spark, name, meta)
  }

  private def adoptIntercept(
      spark: SparkSession,
      label: String,
      meta: MvMetadata,
      binding: String,
      proven: RefreshCommitEvidence.Adoptable,
      publish: StoppedIntercept => Boolean
  ): Boolean =
    proven.runs == 1 && {
      val view = MvCommandHelper.metaName(meta.name)
      val pending =
        ChangePropagationFactory.forSession(spark).collectChanges(spark, view, meta.sourceTables, meta.changeWatermarks)
      RefreshCommitEvidence.consumedStages(meta.sourceTables, proven.fields, pending).exists { batches =>
        // As for a restore, a stage that names no producer refuses, and one a consumer already read keeps the commits.
        stopped(spark, label, meta, Some(binding)).exists(_.orphans == Set(proven.refresh)) &&
        StagingCatalog.consumedProducedBy(spark, Set(proven.refresh)).isEmpty &&
        publish(StoppedIntercept(proven.state, batches, proven.refresh))
      }
    }

  // A restore returns this view's stored state to its recorded version, and a stopped refresh can be published.
  private def recoverable(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    meta.refreshPolicy != RefreshPolicy.Full && !VersionStampedProperties.exists(meta.properties.contains) &&
      !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) && !MvCommandHelper.hasPinnedOperationGuard(spark, name)

  /** Withdraw the stages of a stopped refresh before the intercept witness recomputes `meta`'s target and stages the
    * interval after the recorded version again. Refuses, without changes, stages it cannot attribute or that a view
    * already consumed.
    *
    * @param spark per-refresh session holding the view's refresh lock
    * @param name  view identifier
    * @param meta  recorded view state the recompute starts from
    */
  def withdrawStoppedStages(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Unit = {
    val label = MvCommandHelper.sqlIdent(name)
    // The recompute replaces every own commit after the recorded version, whichever state its refresh started from.
    stopped(spark, label, meta, None).foreach { stop =>
      requireUnconsumed(spark, label, meta, stop.orphans, "recompute over")
      val withdrawn = StagingCatalog.withdrawProducedBy(spark, stop.orphans)
      if (withdrawn.nonEmpty)
        logWarning(
          s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_stages_withdrawn' " +
            s"recorded_version=${meta.lastVersion} unpublished_versions=${stop.versions.mkString(",")} " +
            s"withdrawn_stages=${withdrawn.size}"
        )
    }
  }

  /** The refreshes whose unpublished commits after `meta`'s recorded version may have staged changes for the views
    * that read it, before an INCREMENTAL STRICT restore of those commits. Refuses, without changes, pending stages it
    * cannot attribute or stages of those refreshes that a view already consumed.
    *
    * @param spark per-refresh session holding the view's refresh lock
    * @param name  view identifier
    * @param meta  recorded view state the restore returns to
    * @return refresh ids to pass to [[withdrawProducers]] once the target is restored
    */
  def stoppedProducers(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Set[String] = {
    val label = MvCommandHelper.sqlIdent(name)
    stopped(spark, label, meta, None).fold(Set.empty[String]) { stop =>
      requireUnconsumed(spark, label, meta, stop.orphans, "restore")
      stop.orphans
    }
  }

  /** Withdraw the stages of `producers` (see [[stoppedProducers]]) after their target commits were restored; the
    * replay stages their changes again.
    */
  def withdrawProducers(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, producers: Set[String]): Unit = {
    val withdrawn = StagingCatalog.withdrawProducedBy(spark, producers)
    if (withdrawn.nonEmpty)
      logWarning(
        s"[openivm-mv] refresh view='${MvCommandHelper.sqlIdent(name)}' outcome='unpublished_refresh_stages_withdrawn' " +
          s"recorded_version=${meta.lastVersion} withdrawn_stages=${withdrawn.size}"
      )
  }

  /** Withdraw the stages of refreshes whose commits follow `meta`'s recorded version, before a refresh that did not
    * restore those commits recomputes or replays the interval after that version and stages it again. A policy change
    * publishes a new recorded state and another writer's commit breaks the chain a restore needs, so their commits can
    * outlast a recovery. Refuses, without changes, pending stages it cannot attribute or stages of those refreshes that
    * a view already consumed.
    *
    * @param spark per-refresh session holding the view's refresh lock
    * @param name  view identifier
    * @param meta  recorded view state the refresh starts from
    */
  def withdrawUnrecoveredStages(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Unit = {
    val tableId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_.nonEmpty)
    if (tableId.isEmpty || meta.lastVersion < 0L || meta.properties.contains(DeltaSourcePolicy.Property)) return
    val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
    if (head.version <= meta.lastVersion || head.metadata.id != tableId.get) return
    val label = MvCommandHelper.sqlIdent(name)
    val refreshes =
      try DeltaCommitClassifier.refreshesAfter(head.deltaLog, tableId.get, meta.lastVersion, head.version)
      catch { case NonFatal(_) => None }
    refreshes.filter(found => found.ids.nonEmpty || found.unattributed).foreach { stopped =>
      // As for a restore: a stage naming another refresh is published unless one of these commits names none.
      val unattributed = pendingStages(spark, meta).collect {
        case (consumer, producer) if !producer.exists(id => stopped.ids.contains(id) || !stopped.unattributed) =>
          consumer
      }.distinct
      if (unattributed.nonEmpty) refuse(label, meta, unattributed)
      requireUnconsumed(spark, label, meta, stopped.ids, "refresh over")
      val withdrawn = StagingCatalog.withdrawProducedBy(spark, stopped.ids)
      if (withdrawn.nonEmpty)
        logWarning(
          s"[openivm-mv] refresh view='$label' outcome='unrecovered_refresh_stages_withdrawn' " +
            s"recorded_version=${meta.lastVersion} live_version=${head.version} withdrawn_stages=${withdrawn.size}"
        )
    }
  }

  // Unpublished refresh commits after the recorded version, the binding they were attributed under, the ids of the
  // refreshes that wrote them, and the changes pending from the view with the refresh that staged each.
  private final case class Stopped(
      tableId: String,
      log: DeltaLog,
      head: Long,
      binding: Option[String],
      versions: Seq[Long],
      orphans: Set[String],
      pending: Seq[(String, Option[String])]
  )

  private def stopped(
      spark: SparkSession,
      label: String,
      meta: MvMetadata,
      binding: Option[String]
  ): Option[Stopped] = {
    val tableId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_.nonEmpty)
    if (tableId.isEmpty || meta.lastVersion < 0L || meta.properties.contains(DeltaSourcePolicy.Property)) return None
    val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
    val log  = head.deltaLog
    if (head.version <= meta.lastVersion || head.metadata.id != tableId.get) return None
    val unpublished =
      try DeltaCommitClassifier.unpublishedRefreshCommits(log, tableId.get, meta.lastVersion, head.version, binding)
      catch { case NonFatal(_) => None }
    if (unpublished.forall(_.isEmpty)) return None

    val producers =
      try DeltaCommitClassifier.unpublishedRefreshIds(log, tableId.get, meta.lastVersion, head.version, binding)
      catch { case NonFatal(_) => None }
    val orphans = producers.fold(Set.empty[String])(_.ids)
    // A stage belongs to the stopped refresh when its producer stamped the unpublished commits, and to a
    // published one when it names another producer and every unpublished commit names its own. Other stages
    // cannot be told apart, and replaying the inputs would stage them twice.
    val pending = pendingStages(spark, meta)
    val unattributed = pending.collect {
      case (consumer, producer) if !producer.exists(id => orphans.contains(id) || producers.exists(!_.unattributed)) =>
        consumer
    }.distinct
    if (unattributed.nonEmpty) refuse(label, meta, unattributed)
    Some(Stopped(tableId.get, log, head.version, binding, unpublished.get, orphans, pending))
  }

  private def requireUnconsumed(
      spark: SparkSession,
      label: String,
      meta: MvMetadata,
      orphans: Set[String],
      action: String
  ): Unit = {
    val consumed = StagingCatalog.consumedProducedBy(spark, orphans)
    if (consumed.nonEmpty)
      throw new IllegalStateException(
        s"Materialized view $label has unpublished refresh commits after version ${meta.lastVersion} whose " +
          s"staged changes were already consumed (${consumed.mkString(", ")}); refusing to $action them"
      )
  }

  private def restore(
      spark: SparkSession,
      name: TableIdentifier,
      label: String,
      meta: MvMetadata,
      stop: Stopped
  ): MvMetadata = {
    val log            = stop.log
    val orphans        = stop.orphans
    val owner          = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
    val blocked        = !recoverable(spark, name, meta) || !owner.owned || !owner.dataTableId.contains(stop.tableId)
    lazy val unchanged = DeltaCommitClassifier.unchangedSuffixStart(log, meta.lastVersion, stop.head).isDefined
    lazy val head      = log.getSnapshotAt(stop.head)
    // Cleanup can leave no way back to the recorded version: log cleanup can remove it, even the cleanup after a
    // checkpoint of the stopped refresh's own commits (#337), and VACUUM can delete files a restore would re-add. The
    // lag handling then recomputes the view instead, as for any history it cannot prove, and STRICT refuses.
    val recorded = if (blocked) None else Try(log.getSnapshotAt(meta.lastVersion)).toOption
    val unrestorable =
      if (blocked) None
      else
        recorded match {
          case None => Some("log cleanup removed the recorded version")
          case Some(base) if !unchanged && !Try(RefreshCommitEvidence.restorable(spark, base, head)).getOrElse(false) =>
            Some("files the restore would re-add are missing or unreadable")
          case Some(_) => None
        }
    if (blocked || unrestorable.isDefined) {
      if (stop.pending.nonEmpty) refuse(label, meta, stop.pending.map(_._1).distinct)
      unrestorable.foreach { reason =>
        logWarning(
          s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_unrestorable' " +
            s"recorded_version=${meta.lastVersion} unpublished_versions=${stop.versions.mkString(",")} reason='$reason'"
        )
      }
      return meta
    }
    requireUnconsumed(spark, label, meta, orphans, "restore")
    val base = recorded.get

    // The restore commits the recorded version's files directly after the stopped refresh's commits, without the time
    // travel that Delta 4.2 refuses once that version is older than `delta.deletedFileRetentionDuration`. Its own
    // checkpoint can let log cleanup remove the history before it (#348), so the result is checked from its commit on.
    val restoredAt = if (unchanged) None else Some(RefreshCommitEvidence.restore(spark, base, head))
    val restored   = log.update()
    require(
      restored.metadata == base.metadata && restoredAt.fold(
        DeltaCommitClassifier.unchangedSuffixStart(log, meta.lastVersion, restored.version).isDefined &&
          DeltaCommitClassifier
            .unpublishedRefreshCommits(log, stop.tableId, meta.lastVersion, restored.version, stop.binding)
            .isDefined
      )(commit => DeltaCommitClassifier.unchangedSuffixStart(log, commit, restored.version).isDefined),
      s"Materialized view $label did not restore version ${meta.lastVersion}"
    )
    // Consumers see the restored rows once the catalog records them, so the stopped refresh's stages go first.
    val withdrawn = StagingCatalog.withdrawProducedBy(spark, orphans)
    val recovered = meta.copy(lastVersion = restored.version)
    MvCatalog.upsert(spark, recovered)
    logWarning(
      s"[openivm-mv] refresh view='$label' outcome='unpublished_refresh_restored' " +
        s"recorded_version=${meta.lastVersion} unpublished_versions=${stop.versions.mkString(",")} " +
        s"restored_version=${restored.version} withdrawn_stages=${withdrawn.size}"
    )
    recovered
  }

  private def refuse(label: String, meta: MvMetadata, consumers: Seq[String]): Nothing =
    throw new IllegalStateException(
      s"Materialized view $label has unpublished refresh commits after version ${meta.lastVersion} and pending " +
        s"changes for ${consumers.mkString(", ")}; refusing to refresh until those changes can be attributed"
    )

  /** Refuse to read rows an upstream refresh wrote but did not publish.
    *
    * The upstream refresh locks are held, so such rows belong to a stopped refresh. Foreign writes to an upstream
    * target stay with the consumer's existing replacement handling. History that cannot be attributed is refused, as
    * is an upstream whose staged changes a restored driver lost, since its next refresh stages them again.
    *
    * @param spark per-refresh session
    * @param name  consuming view
    * @param deps  direct upstream views whose locks are held
    */
  def requirePublishedUpstreams(
      spark: SparkSession,
      name: TableIdentifier,
      deps: Seq[MvCommandHelper.DirectMvDependency]
  ): Unit =
    if (!CommandConcurrencyInjection.legacyUpstreamReads) deps.foreach { dep =>
      val upstream = MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(dep.key))
        .getOrElse(throw new IllegalStateException(s"Upstream materialized view ${dep.key} no longer exists"))
      requirePublished(spark, name, dep.key, upstream)
    }

  /** Refuse to create a view whose initial load would read rows an upstream refresh wrote but did not publish:
    * recovering that refresh stages them again for the new view.
    *
    * @param spark     per-command session holding the upstream read locks
    * @param name      view being created
    * @param upstreams direct upstream views, read under those locks
    */
  def requirePublishedSources(spark: SparkSession, name: TableIdentifier, upstreams: Seq[MvMetadata]): Unit =
    if (!CommandConcurrencyInjection.legacyUpstreamReads)
      upstreams.foreach(upstream => requirePublished(spark, name, MvCommandHelper.metaName(upstream.name), upstream))

  private def requirePublished(spark: SparkSession, name: TableIdentifier, key: String, upstream: MvMetadata): Unit =
    lostStages(spark, upstream).orElse(unpublishedRows(spark, upstream).map(upstream.lastVersion -> _)).foreach {
      case (version, detail) =>
        MvColumnContract.refusedUpstream(spark, MvCommandHelper.sqlIdent(name), upstream).foreach(throw _)
        throw new IllegalStateException(
          s"Upstream materialized view $key has unpublished changes after version $version ($detail); " +
            s"refresh it before ${MvCommandHelper.sqlIdent(name)}"
        )
    }

  // Under the intercept witness, a driver restored from an older publication lost the changes the upstream staged
  // after its witnessed version; its next refresh stages them again.
  private def lostStages(spark: SparkSession, upstream: MvMetadata): Option[(Long, String)] =
    if (!MvCommandHelper.interceptWitnessEnabled(spark)) None
    else
      upstream.properties.get(StagingCatalog.CompletedRefreshTokenKey).flatMap { token =>
        StagingCatalog.completedRefreshWitness(spark, MvCommandHelper.metaName(upstream.name)) match {
          case Some(witness) if witness.token == token && witness.dataVersion == upstream.lastVersion => None
          case Some(witness) => Some(witness.dataVersion -> "its staged changes were not published")
          case None          => Some(upstream.lastVersion -> "no completed refresh witness")
        }
      }

  private def unpublishedRows(spark: SparkSession, upstream: MvMetadata): Option[String] = {
    val tableId = upstream.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_.nonEmpty)
    if (tableId.isEmpty || upstream.lastVersion < 0L) return None
    val head = DeltaTableVersion.requireSnapshot(spark, upstream.location)
    if (head.version <= upstream.lastVersion) return None
    val log = head.deltaLog
    val own =
      try DeltaCommitClassifier.refreshRowCommits(log, tableId.get, upstream.lastVersion, head.version)
      catch { case NonFatal(_) => None }
    val unchanged =
      try DeltaCommitClassifier.unchangedSuffixStart(log, upstream.lastVersion, head.version).isDefined
      catch { case NonFatal(_) => false }
    own match {
      // A refresh that took its own commits back out, as one refused for a repeated unique key does (#462), leaves
      // the published rows, unless changes it staged for the views that read this one remain.
      case Some(versions)
          if versions.nonEmpty && !(unchanged && !stagedAfter(spark, upstream, log, tableId.get, head)) =>
        Some(versions.mkString("versions ", ",", ""))
      case Some(_) => None
      case None    => if (unchanged) None else Some("unattributed history")
    }
  }

  // Whether a view that reads `meta` has changes pending from it that a refresh after its recorded version may have
  // staged: one that names such a refresh, or no refresh when it cannot be told apart from them.
  private def stagedAfter(
      spark: SparkSession,
      meta: MvMetadata,
      log: DeltaLog,
      tableId: String,
      head: Snapshot
  ): Boolean = {
    lazy val after =
      try DeltaCommitClassifier.refreshesAfter(log, tableId, meta.lastVersion, head.version)
      catch { case NonFatal(_) => None }
    pendingStages(spark, meta).exists { case (_, producer) =>
      !producer.exists(id => after.exists(found => !found.unattributed && !found.ids.contains(id)))
    }
  }

  // Consumers with changes staged from `meta` that they have not read, with the refresh that staged each.
  private def pendingStages(spark: SparkSession, meta: MvMetadata): Seq[(String, Option[String])] = {
    val propagation = ChangePropagationFactory.forSession(spark)
    if (!propagation.requiresDmlInterception) return Seq.empty
    val self = MvCommandHelper.metaName(meta.name)
    MvCatalog.list(spark).filter(consumer => MvCommandHelper.metaName(consumer.name) != self).flatMap { consumer =>
      val sources  = consumer.sourceTables.filter(_.split("\\.").last.equalsIgnoreCase(meta.name.table))
      val viewName = MvCommandHelper.metaName(consumer.name)
      if (sources.isEmpty) Seq.empty
      else
        propagation.collectChanges(spark, viewName, sources, consumer.changeWatermarks).flatMap {
          case batch: StagingChangeBatch => batch.deltas.map(stage => viewName -> stage.producerRefreshId)
          case _                         => Seq(viewName -> None)
        }
    }
  }
}
