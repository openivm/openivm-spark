package org.openivm.spark.analyzer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, CommitInfo, Metadata, RemoveFile}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.SourceReadColumns
import org.openivm.spark.common.{
  DeltaPaths,
  DeltaSourcePolicy,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  SourceColumnIdentity,
  SourceLedgerEntry,
  SourceVersionDelta,
  StagingCatalog,
  StagingDelta
}

import java.util.Locale
import scala.collection.mutable
import scala.util.control.NonFatal

/**
 * Keeps the staging records of every base table that feeds materialized views complete with
 * respect to its Delta log.
 *
 * A base table's ledger position is the committed Delta version up to which its staging records
 * describe every change. Intercepted writes publish their records together with the position of
 * the commit the Delta log proves is their own, in one RocksDB write under the table's mutation
 * lock. Commits past the position, such as native streaming appends, writers without the OpenIVM
 * extension, or writes whose records a restarted driver lost by restoring an older state snapshot,
 * are captured from the Delta log before materialized views read the table's changes: appended
 * files as INSERT rows, other changes as the exact multiset difference of the two versions, and
 * changes that cannot be compared as an OVERWRITE that dependents apply as a full refresh. A table
 * whose position was never recorded publishes an OVERWRITE for its existing dependents once, since
 * nothing proves what they reflect.
 *
 * A change is derived from, and published at, the one Delta table, identified by its location and
 * table id, whose log proves it. When the name resolves to another table meanwhile, nothing is
 * derived from either; the identity change makes dependents recompute from the table it resolves to.
 */
private[spark] object SourceChangeLedger extends Logging {

  /** A committed position of the Delta table, at `log`, that a base-table name resolved to. */
  final case class TablePosition(log: DeltaLog, entry: SourceLedgerEntry)

  /** The base-table name no longer resolves to the Delta table a change is being derived from. */
  final class SourceMoved(message: String) extends IllegalStateException(message)

  /** An intercept-mode child consumes its parent's signed target changes, never its raw input policy.
    * Publish the stage and target position together so an interrupted parent can finish exactly once.
    */
  def publishCascade(spark: SparkSession, source: String, previous: Long, target: SourceLedgerEntry)(
      changesAfter: Long => Option[DataFrame]
  ): Unit =
    StagedDmlNode.withBaseTableMutationLock(source) {
      // Staging may have committed before the parent catalog failed. A later OPTIMIZE changes the
      // physical tip, not the already staged transaction. Only capture the unrecorded suffix.
      val recorded = StagingCatalog.ledger(spark, source).filter(_.tableId == target.tableId)
      val start    = recorded.fold(previous)(entry => math.max(previous, entry.version))
      require(start <= target.version, "Cascade ledger is ahead of the verified parent")
      if (start < target.version) {
        val deltas = changesAfter(start).toSeq.flatMap { rows =>
          stage(spark, source, Seq((rows, StagingDelta.OpTypes.MvViewDelta, false)))
        }
        publish(spark, source, target, deltas)
      }
    }

  /** Capture base-table commits, leaving a materialized view's own target to its signed cascade.
    * Compare the same physical generation whose progress we reconcile, not a table-name suffix.
    *
    * @param spark   active session
    * @param sources qualified source names of a materialized view
    */
  def reconcile(spark: SparkSession, sources: Seq[String]): Unit = {
    val views = MvCatalog.list(spark)
    sources.distinct.foreach { source =>
      StagedDmlNode.withBaseTableMutationLock(source)(reconcileLocked(spark, source, views))
    }
  }

  /** Capture the unrecorded commits of `baseTable`, then return its committed position, or `None`
    * when it is not an existing Delta table. The caller holds the table's mutation lock.
    *
    * @param spark     active session
    * @param baseTable qualified base-table name
    */
  def reconcileLocked(spark: SparkSession, baseTable: String): Option[SourceLedgerEntry] =
    reconcilePinned(spark, baseTable).map(_.entry)

  /** [[reconcileLocked]], returning the position with the log of the Delta table it belongs to, so a
    * write derives and publishes its change on that table alone. The caller holds the table's
    * mutation lock.
    *
    * @param spark     active session
    * @param baseTable qualified base-table name
    */
  def reconcilePinned(spark: SparkSession, baseTable: String): Option[TablePosition] =
    reconcilePinned(spark, baseTable, Nil)

  private def reconcileLocked(
      spark: SparkSession,
      baseTable: String,
      views: Seq[MvMetadata]
  ): Option[SourceLedgerEntry] =
    reconcilePinned(spark, baseTable, views).map(_.entry)

  private def reconcilePinned(
      spark: SparkSession,
      baseTable: String,
      views: Seq[MvMetadata]
  ): Option[TablePosition] =
    DeltaTableVersion.deltaLogOption(spark, baseTable).flatMap { log =>
      def cascaded(live: SourceLedgerEntry): Boolean = views.exists { view =>
        val id = view.properties.get(MvMetadata.TargetDeltaTableIdKey)
        id.forall(_ == live.tableId) && MvCatalog.sameBackingPath(spark, view, log) &&
        (id.isDefined || MvCatalog.legacyMatches(spark, view.name, view).contains(true))
      }
      position(log).filterNot(cascaded).map { live =>
        StagingCatalog.ledger(spark, baseTable) match {
          case Some(recorded) if recorded == live =>
            ()
          case Some(recorded) if recorded.tableId == live.tableId && recorded.version < live.version =>
            publish(spark, baseTable, live, capture(spark, log, baseTable, recorded.version, live.version))
          case Some(recorded) =>
            logWarning(
              s"[openivm] $baseTable moved from version ${recorded.version} of Delta table ${recorded.tableId} " +
                s"to version ${live.version} of Delta table ${live.tableId} outside OpenIVM; dependents refresh fully"
            )
            publish(spark, baseTable, live, overwrite(spark, baseTable))
          case None if hasDependents(spark, baseTable) =>
            logWarning(
              s"[openivm] $baseTable has no recorded change position; its materialized views refresh fully once"
            )
            publish(spark, baseTable, live, overwrite(spark, baseTable))
          case None =>
            StagingCatalog.publish(spark, baseTable, Seq.empty, live)
        }
        TablePosition(log, live)
      }
    }

  /** Publish the records of an intercepted write that started at position `before`. Its records
    * describe a version only when the log of the Delta table `before` belongs to proves that version
    * is the write's own commit: the commit's transaction is one the write started on that table. A
    * write that committed no version there since `before` changed none of its rows and publishes
    * nothing; other writers' commits stay past the position for reconciliation. When the write was
    * not the only commit since `before`, its records cannot be attributed and the interval is
    * captured from that log instead. When the name now resolves to another Delta table, neither the
    * write's records nor its commits describe it. Hold the table's mutation lock.
    *
    * @param spark     active session
    * @param baseTable qualified base-table name
    * @param before    position returned by [[reconcilePinned]] before the write ran
    * @param deltas    records the write staged
    * @param writes    the Delta transactions the write started, with the log each one wrote
    * @param captureCommittedChanges capture the committed target changes from the Delta log instead of pre-staged rows
    * @return the records published, with their stamps
    */
  def publishWrite(
      spark: SparkSession,
      baseTable: String,
      before: Option[TablePosition],
      deltas: Seq[StagingDelta],
      writes: Map[String, DeltaLog],
      captureCommittedChanges: Boolean = false
  ): Seq[StagingDelta] =
    DeltaTableVersion.deltaLogOption(spark, baseTable).flatMap(log => position(log).map(log -> _)) match {
      case None if captureCommittedChanges || deltas.isEmpty =>
        throw new IllegalStateException(s"Cannot capture committed changes for missing Delta table $baseTable")
      case None =>
        deltas.map(StagingCatalog.record(spark, _))
      case Some((log, after)) =>
        val start = before.collect {
          case TablePosition(pinned, entry)
              if sameTable(pinned, log) && entry.tableId == after.tableId && entry.version <= after.version =>
            entry
        }
        start match {
          case None if captureCommittedChanges =>
            throw new IllegalStateException(s"Cannot identify the committed MERGE interval for $baseTable")
          case None =>
            // The name resolves to another Delta table than the one reconciled before the write.
            // Dependents recompute from the table it resolves to now.
            discard(spark, deltas)
            publish(spark, baseTable, after, overwrite(spark, baseTable))
          case Some(entry) =>
            committedBy(log, baseTable, entry.version, after.version, transactionsOn(log, writes)) match {
              case Seq() =>
                // The write committed nothing to this table, so it changed none of its rows. Leave any
                // other writer's commit past the position, where reconciliation captures it.
                discard(spark, deltas)
                Seq.empty
              case Seq(version)
                  if !captureCommittedChanges && deltas.nonEmpty && version == after.version &&
                    entry.version + 1L == version =>
                // The write's own commit is the only one since `before`, so its records describe it.
                publish(spark, baseTable, after, deltas)
              case _ => publishCommitted(spark, log, baseTable, entry, after, deltas, captureCommittedChanges)
            }
        }
    }

  /** Publish an intercepted write whose records do not alone describe `(start, after]` of the Delta
    * table at `log`.
    */
  private def publishCommitted(
      spark: SparkSession,
      log: DeltaLog,
      baseTable: String,
      start: SourceLedgerEntry,
      after: SourceLedgerEntry,
      deltas: Seq[StagingDelta],
      captureCommittedChanges: Boolean
  ): Seq[StagingDelta] =
    if (captureCommittedChanges) {
      // MERGE source rows omit target-only actions and need not have the target schema.
      // Capture the committed interval, including concurrent commits, before advancing its ledger,
      // as reconciliation would. The MERGE has committed, so an interval without an exact row
      // difference (a MAP column or a schema change) publishes an OVERWRITE instead of failing it.
      publish(spark, baseTable, after, capture(spark, log, baseTable, start.version, after.version))
    } else {
      discard(spark, deltas)
      logInfo(
        s"[openivm] $baseTable advanced ${start.version}->${after.version} during an intercepted write; " +
          "capturing the interval from the Delta log"
      )
      publish(spark, baseTable, after, capture(spark, log, baseTable, start.version, after.version))
    }

  /** Versions of `baseTable` in `(from, to]` committed by one of `transactions`. A log that cannot
    * be read proves no version.
    */
  private def committedBy(
      log: DeltaLog,
      baseTable: String,
      from: Long,
      to: Long,
      transactions: Set[String]
  ): Seq[Long] =
    if (from >= to || transactions.isEmpty) Seq.empty
    else
      try
        log
          .getChanges(from + 1L, failOnDataLoss = false)
          .takeWhile(_._1 <= to)
          .collect {
            case (version, actions) if actions.exists {
                  case info: CommitInfo => info.txnId.exists(transactions.contains)
                  case _                => false
                } =>
              version
          }
          .toVector
      catch {
        case NonFatal(error) =>
          logWarning(s"[openivm] cannot read the commits of $baseTable in ($from, $to]", error)
          Seq.empty
      }

  /** The single commit `writes` made to the Delta table of `start` after it, with that table's id at
    * the commit, or `None` when they made no such commit or several. Commits to other tables are not
    * changes of `start`'s table.
    *
    * @param baseTable qualified base-table name
    * @param start     position returned by [[reconcilePinned]] before the write ran
    * @param writes    the Delta transactions the write started, with the log each one wrote
    */
  def ownCommit(baseTable: String, start: TablePosition, writes: Map[String, DeltaLog]): Option[SourceLedgerEntry] =
    position(start.log).flatMap { latest =>
      val own =
        committedBy(start.log, baseTable, start.entry.version, latest.version, transactionsOn(start.log, writes))
      own match {
        case Seq(version) if version == latest.version => Some(latest)
        case Seq(version) =>
          try Some(SourceLedgerEntry(start.log.getSnapshotAt(version).metadata.id, version))
          catch {
            case NonFatal(error) =>
              logWarning(s"[openivm] cannot read version $version of $baseTable", error)
              None
          }
        case _ => None
      }
    }

  /** Whether `baseTable` currently resolves to the Delta table at `log`. */
  def resolvesTo(spark: SparkSession, baseTable: String, log: DeltaLog): Boolean =
    DeltaTableVersion.deltaLogOption(spark, baseTable).exists(sameTable(_, log))

  /** Publish the exact records of a table replacement, which describe every change from the
    * position the replacement started from to `own`, its own commit, at that commit's table
    * identity. Commits past it stay for reconciliation. Hold the table's mutation lock.
    *
    * @param spark     active session
    * @param baseTable qualified base-table name
    * @param own       position returned by [[ownCommit]] for the replacement
    * @param deltas    records describing the replacement
    * @return the records published, with their stamps
    */
  def publishReplacement(
      spark: SparkSession,
      baseTable: String,
      own: SourceLedgerEntry,
      deltas: Seq[StagingDelta]
  ): Seq[StagingDelta] =
    publish(spark, baseTable, own, deltas)

  /** Whether versions `oldVersion` and `newVersion` of the Delta table at `log` admit an exact row-level
    * change set: an `EXCEPT ALL` of whole rows needs the same columns, ignoring comments and defaults.
    */
  private[analyzer] def comparable(
      spark: SparkSession,
      baseTable: String,
      log: DeltaLog,
      oldVersion: Long,
      newVersion: Long
  ): Boolean =
    try {
      val schema = snapshot(spark, baseTable, log, oldVersion).schema
      val same   = MvCatalog.sameSchemaStructure(schema, snapshot(spark, baseTable, log, newVersion).schema)
      if (!same) logInfo(s"[openivm] $baseTable changed its schema between versions $oldVersion and $newVersion")
      same && SourceVersionDelta.supportsBagDiff(schema)
    } catch {
      case NonFatal(error) =>
        logWarning(s"[openivm] cannot compare $baseTable versions $oldVersion and $newVersion", error)
        false
    }

  /** Stage `old EXCEPT ALL new` as DELETE and `new EXCEPT ALL old` as INSERT. */
  private[analyzer] def exactChange(
      spark: SparkSession,
      baseTable: String,
      log: DeltaLog,
      oldVersion: Long,
      newVersion: Long
  ): Seq[StagingDelta] = {
    val oldRows = snapshot(spark, baseTable, log, oldVersion)
    val newRows = snapshot(spark, baseTable, log, newVersion)
    stage(
      spark,
      baseTable,
      Seq(
        (oldRows.exceptAll(newRows), StagingDelta.OpTypes.Delete, false),
        (newRows.exceptAll(oldRows), StagingDelta.OpTypes.Insert, false)
      )
    )
  }

  /** Rows of a committed version of the Delta table at `log`, read through SQL time travel on
    * `baseTable` so that version's schema applies. Throws [[SourceMoved]] when the name resolves to
    * another table, so no change is derived from it.
    */
  private[analyzer] def snapshot(spark: SparkSession, baseTable: String, log: DeltaLog, version: Long): DataFrame = {
    val rows = spark.sql(s"SELECT * FROM ${quote(baseTable)} VERSION AS OF $version")
    val read = rows.queryExecution.analyzed
      .collectLeaves()
      .collect { case relation: LogicalRelation => relation.relation }
      .collect { case files: HadoopFsRelation => files.location }
      .collect { case index: TahoeFileIndex => index.deltaLog }
    if (read.isEmpty || !read.forall(sameTable(_, log)))
      throw new SourceMoved(s"$baseTable no longer resolves to the Delta table at ${log.dataPath}")
    rows
  }

  /** Stage each `(rows, opType, keepEmpty)` in order; on failure no staged output survives. */
  private[analyzer] def stage(
      spark: SparkSession,
      baseTable: String,
      ops: Seq[(DataFrame, String, Boolean)]
  ): Seq[StagingDelta] = {
    val staged = mutable.ArrayBuffer.empty[StagingDelta]
    try {
      ops.foreach { case (rows, opType, keepEmpty) =>
        val path  = IvmDmlInterceptorRule.stagingPath(spark, baseTable, opType)
        val delta = StagedDmlNode.writeStaging(spark, rows, baseTable, path, opType)
        if (keepEmpty || !DeltaPaths.reader(spark).load(path).isEmpty) staged += delta
        else StagedDmlNode.deleteStagingPath(spark, path)
      }
      staged.toVector
    } catch {
      case failure: Throwable =>
        staged.foreach(delta => StagedDmlNode.cleanupStagingPath(spark, delta.stagingPath, failure))
        throw failure
    }
  }

  /** Records describing every commit of `baseTable` in `(from, to]`. */
  private def capture(
      spark: SparkSession,
      log: DeltaLog,
      baseTable: String,
      from: Long,
      to: Long
  ): Seq[StagingDelta] = {
    val commits =
      try
        log
          .getChanges(from + 1L, failOnDataLoss = false)
          .takeWhile(_._1 <= to)
          .map { case (version, actions) => version -> actions.toVector }
          .toVector
      catch {
        case NonFatal(error) =>
          logWarning(s"[openivm] cannot read the Delta log of $baseTable after version $from", error)
          return overwrite(spark, baseTable)
      }
    if (commits.map(_._1) != (from + 1L to to))
      return overwrite(spark, baseTable)
    val actions = commits.flatMap(_._2)
    // A metadata change alone changes no row. Each dependent's fingerprint decides whether it changed a column
    // the dependent reads; appended files read with the new schema. A read column that keeps its name and type
    // under a new identity passes every fingerprint, yet its existing rows read anew.
    if (actions.exists(_.isInstanceOf[Metadata]) && remapsReadColumn(spark, baseTable, log, from, to))
      overwrite(spark, baseTable)
    else if (!actions.exists(changesData))
      Seq.empty
    else
      appendedFiles(actions) match {
        case Some(added) =>
          try appended(spark, log, baseTable, to, added)
          catch {
            case NonFatal(error) =>
              logWarning(s"[openivm] cannot read files appended to $baseTable in ($from, $to]", error)
              exactOrOverwrite(spark, baseTable, log, from, to)
          }
        case None if actions.exists(_.isInstanceOf[Metadata]) && !sameSchema(spark, baseTable, log, from, to) =>
          overwrite(spark, baseTable)
        case None => exactOrOverwrite(spark, baseTable, log, from, to)
      }
  }

  private def appended(
      spark: SparkSession,
      log: DeltaLog,
      baseTable: String,
      to: Long,
      added: Seq[AddFile]
  ): Seq[StagingDelta] = {
    val rows    = log.createDataFrame(log.getSnapshotAt(to), added.toList, isStreaming = false)
    val columns = snapshot(spark, baseTable, log, to).columns.map(name => col(s"`${name.replace("`", "``")}`"))
    stage(spark, baseTable, Seq((rows.select(columns.toIndexedSeq: _*), StagingDelta.OpTypes.Insert, false)))
  }

  private def exactOrOverwrite(
      spark: SparkSession,
      baseTable: String,
      log: DeltaLog,
      from: Long,
      to: Long
  ): Seq[StagingDelta] =
    if (!comparable(spark, baseTable, log, from, to)) overwrite(spark, baseTable)
    else
      try exactChange(spark, baseTable, log, from, to)
      catch {
        case NonFatal(error) =>
          logWarning(s"[openivm] exact change set of $baseTable in ($from, $to] failed", error)
          overwrite(spark, baseTable)
      }

  /** An empty OVERWRITE record: dependents recompute from the live table. */
  private def overwrite(spark: SparkSession, baseTable: String): Seq[StagingDelta] = {
    val schema = spark.table(quote(baseTable)).schema
    val empty  = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
    stage(spark, baseTable, Seq((empty, StagingDelta.OpTypes.Overwrite, true)))
  }

  private def publish(
      spark: SparkSession,
      baseTable: String,
      live: SourceLedgerEntry,
      deltas: Seq[StagingDelta]
  ): Seq[StagingDelta] =
    try StagingCatalog.publish(spark, baseTable, deltas, live)
    catch {
      case failure: Throwable =>
        deltas.foreach(delta => StagedDmlNode.cleanupStagingPath(spark, delta.stagingPath, failure))
        throw failure
    }

  private def position(log: DeltaLog): Option[SourceLedgerEntry] = {
    val snapshot = log.update()
    if (snapshot.version < 0L) None else Some(SourceLedgerEntry(snapshot.metadata.id, snapshot.version))
  }

  // A column dropped and added again keeps the DDL but reads NULL in every existing row without a data change.
  private def sameSchema(spark: SparkSession, baseTable: String, log: DeltaLog, from: Long, to: Long): Boolean =
    try
      MvCatalog.sameSchemaStructure(
        snapshot(spark, baseTable, log, from).schema,
        snapshot(spark, baseTable, log, to).schema
      ) &&
        SourceColumnIdentity
          .changed(log.getSnapshotAt(from).metadata.schema, log.getSnapshotAt(to).metadata.schema)
          .isEmpty
    catch { case NonFatal(_) => false }

  /** Whether `(from, to]` gave a column some dependent reads a new physical identity while keeping it, as dropping
    * it and adding it again does. A dependent whose read columns were never recorded reads every column; a column
    * the table no longer has is the dependent's fingerprint to report.
    */
  private def remapsReadColumn(spark: SparkSession, baseTable: String, log: DeltaLog, from: Long, to: Long): Boolean =
    try {
      val after    = log.getSnapshotAt(to).metadata.schema
      val kept     = after.fieldNames.map(_.toLowerCase(Locale.ROOT)).toSet
      val remapped = SourceColumnIdentity.changed(log.getSnapshotAt(from).metadata.schema, after).filter(kept)
      remapped.nonEmpty && dependents(spark, baseTable).exists { meta =>
        SourceReadColumns
          .recorded(meta)
          .flatMap(_.read.collectFirst { case (source, read) if source.equalsIgnoreCase(baseTable) => read })
          .forall(_.exists(column => remapped(column.toLowerCase(Locale.ROOT))))
      }
    } catch { case NonFatal(_) => true }

  private def sameTable(log: DeltaLog, other: DeltaLog): Boolean = log.dataPath == other.dataPath

  /** Ids of the transactions in `writes` that wrote the Delta table at `log`. */
  private def transactionsOn(log: DeltaLog, writes: Map[String, DeltaLog]): Set[String] =
    writes.collect { case (id, written) if sameTable(written, log) => id }.toSet

  private def discard(spark: SparkSession, deltas: Seq[StagingDelta]): Unit =
    deltas.foreach(delta => StagedDmlNode.deleteStagingPath(spark, delta.stagingPath))

  private def changesData(action: Action): Boolean =
    action match {
      case add: AddFile       => add.dataChange
      case remove: RemoveFile => remove.dataChange
      case _: AddCDCFile      => true
      case _                  => false
    }

  /** The data files of an interval that only appended whole files, or `None`. Files rewritten
    * without a data change (compaction) are excluded; their rows were already present.
    */
  private def appendedFiles(actions: Seq[Action]): Option[Seq[AddFile]] =
    if (
      actions.forall {
        case add: AddFile       => !add.dataChange || add.deletionVector == null
        case remove: RemoveFile => !remove.dataChange
        case _: AddCDCFile      => false
        case _                  => true
      }
    ) Some(actions.collect { case add: AddFile if add.dataChange => add })
    else None

  private def dependents(spark: SparkSession, baseTable: String): Seq[MvMetadata] =
    MvCatalog
      .list(spark)
      .filter(m =>
        !m.properties.contains(DeltaSourcePolicy.Property) && m.sourceTables.exists(_.equalsIgnoreCase(baseTable))
      )

  private def hasDependents(spark: SparkSession, baseTable: String): Boolean = dependents(spark, baseTable).nonEmpty

  private def quote(table: String): String =
    table.split("\\.").map(part => s"`${part.replace("`", "``")}`").mkString(".")
}
