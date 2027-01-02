package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.delta.{DeltaLog, DeltaTableIdentifier, Snapshot}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import scala.util.control.NonFatal

/**
 * Latest committed Delta version of a table or path, resolved from the
 * transaction-log snapshot on the driver.
 *
 * `DeltaTable.forPath(...).history(1).collect()` answers the same question,
 * but it materializes a Delta relation and submits a Spark job to read the
 * commit history. That job has to be scheduled: while many CREATE/REFRESH
 * commands run concurrently on one driver, every task slot is held by the
 * concurrent Delta data writes, so the version read — the only Spark work
 * left in the catalog-publication phase — queues behind them. The version is
 * already known to the driver from the log segment, so the job is redundant
 * metadata work.
 *
 * `DeltaLog.update()` lists the log directory and returns the snapshot whose
 * `version` is the latest commit; it never runs state reconstruction and
 * never submits a job.
 */
object DeltaTableVersion {

  /** Timer metric name; routed to the execution span as a dedicated field. */
  val LookupMetric: String = "catalog.delta_version.lookup"

  /** `DeltaLog.update().version` for a table with no commits. */
  val NoCommits: Long = -1L

  /**
   * Latest committed version of `tableNameOrPath`, or [[NoCommits]] when the
   * target has no Delta transaction log.
   */
  def latest(spark: SparkSession, tableNameOrPath: String): Long =
    current(spark, tableNameOrPath).version

  private def current(
      spark: SparkSession,
      name: String,
      known: Option[DeltaLog] = None,
      statement: Boolean = false
  ): Snapshot =
    OpenIvmMetrics.time(LookupMetric) {
      val log = known.getOrElse(deltaLogFor(spark, name))
      if (statement) StatementSnapshots.latest(log) else StatementSnapshots.head(log)
    }

  /**
   * Latest committed version, or `None` when the target cannot be read as a
   * Delta table (unknown identifier, no transaction log, unreadable path).
   */
  def latestOption(spark: SparkSession, tableNameOrPath: String): Option[Long] =
    currentSnapshotOption(spark, tableNameOrPath).map(_.version)

  /** The latest snapshot, or `None` as for [[latestOption]]. With `statement`, the running statement's look at it
    * (see [[StatementSnapshots.latest]]).
    */
  private[common] def currentSnapshotOption(
      spark: SparkSession,
      name: String,
      known: Option[DeltaLog] = None,
      statement: Boolean = false
  ): Option[Snapshot] =
    try {
      val snapshot = current(spark, name, known, statement)
      if (snapshot.version < 0L) None else Some(snapshot)
    } catch {
      case NonFatal(_) => None
    }

  /**
   * Latest committed version of a table that must already be committed.
   * Mirrors the failure mode of the Delta history read it replaces: a target
   * without a transaction log is an error, not a `-1` version.
   */
  def requireLatest(spark: SparkSession, tableNameOrPath: String): Long =
    requireSnapshot(spark, tableNameOrPath).version

  /** With `statement`, the running statement's look at the table (see [[StatementSnapshots.latest]]). */
  private[spark] def requireSnapshot(
      spark: SparkSession,
      tableNameOrPath: String,
      statement: Boolean = false
  ): Snapshot = {
    val snapshot = current(spark, tableNameOrPath, statement = statement)
    if (snapshot.version < 0L)
      throw new IllegalStateException(
        s"$tableNameOrPath has no committed Delta version; expected a committed Delta table"
      )
    snapshot
  }

  private[common] def deltaLogFor(spark: SparkSession, tableNameOrPath: String): DeltaLog =
    PathInputs.pathOf(tableNameOrPath) match {
      case Some(path)                             => DeltaLog.forTable(spark, path)
      case None if looksLikePath(tableNameOrPath) => DeltaLog.forTable(spark, new Path(tableNameOrPath))
      case None =>
        sessionCatalogDeltaLog(spark, tableNameOrPath)
          .orElse(analyzerDeltaLog(spark, tableNameOrPath))
          .getOrElse {
            val id = CatalystSqlParser.parseTableIdentifier(tableNameOrPath)
            if (DeltaTableIdentifier.isDeltaPath(spark, id)) DeltaLog.forTable(spark, id)
            else {
              // A view has the table it reads, if any. What its own folder holds is not that table.
              val table = SessionCatalogLookup.getTableMetadata(spark, id)
              if (table.tableType == CatalogTableType.VIEW)
                throw new IllegalArgumentException(s"$tableNameOrPath is a view of no Delta table")
              DeltaLog.forTable(spark, table)
            }
          }
    }

  /** The committed `DeltaLog` `tableNameOrPath` names, or `None` when it is not
    * a readable committed Delta table. Same resolution as [[deltaLogFor]] with
    * the terminal throw replaced by `None`.
    */
  def deltaLogOption(spark: SparkSession, tableNameOrPath: String): Option[DeltaLog] = {
    val log = PathInputs.pathOf(tableNameOrPath) match {
      case Some(path) =>
        try Some(DeltaLog.forTable(spark, path))
        catch { case NonFatal(_) => None }
      case None if looksLikePath(tableNameOrPath) =>
        try Some(DeltaLog.forTable(spark, new Path(tableNameOrPath)))
        catch { case NonFatal(_) => None }
      case None => sessionCatalogDeltaLog(spark, tableNameOrPath).orElse(analyzerDeltaLog(spark, tableNameOrPath))
    }
    log.filter { candidate =>
      try candidate.tableExists
      catch { case NonFatal(_) => false }
    }
  }

  /** The snapshot `log` last loaded, listing the log only when it has loaded none.
    *
    * Resolving a Delta relation lists its log once. A caller that has just resolved one reads its table ID or
    * version here instead of calling `update()` again: on object storage each listing is a remote round trip.
    * Another thread can only have advanced the snapshot since, never moved it back.
    */
  private[spark] def loadedSnapshot(log: DeltaLog): Snapshot = {
    val loaded = log.unsafeVolatileSnapshot
    if (loaded.version < 0L) log.update() else loaded
  }

  /** Column mapping recorded in the committed Delta log, including inherited defaults. */
  private[spark] def committedColumnMappingMode(spark: SparkSession, tableNameOrPath: String): Option[String] = {
    val snapshot = deltaLogFor(spark, tableNameOrPath).update()
    if (snapshot.version < 0L)
      throw new IllegalStateException(
        s"$tableNameOrPath has no committed Delta version; expected a committed Delta table"
      )
    snapshot.metadata.configuration
      .get("delta.columnMapping.mode")
      .map(_.toLowerCase(java.util.Locale.ROOT))
      .filter(mode => mode == "name" || mode == "id")
  }

  /** Resolve a registered Delta table through the analyzer without computing
    * file statistics. A VIEW over a Delta table is not a table registration.
    * Unexpected metadata read failures propagate instead of implying absence.
    */
  def registeredDeltaLogOption(spark: SparkSession, tableRef: String): Option[DeltaLog] =
    try registeredDeltaLogOption(StatementRelations.analysis(spark, tableRef))
    catch { case _: AnalysisException => None }

  private[spark] def registeredDeltaLogOption(plan: LogicalPlan): Option[DeltaLog] =
    if (plan.exists(_.isInstanceOf[View])) None
    else deltaLogFromPlan(plan).filter(_.tableExists)

  /** The schema a catalog read of `log` at `version` binds, read from the Delta log. A Delta 3.2 DataFrameReader
    * time-travel read of a table name keeps the live schema.
    */
  def schemaAt(spark: SparkSession, log: DeltaLog, version: Long): StructType =
    DeltaHistoryCompat.readSchema(spark, log.getSnapshotAt(version))

  private def sessionCatalogDeltaLog(spark: SparkSession, tableRef: String): Option[DeltaLog] =
    try {
      val id = spark.sessionState.sqlParser.parseMultipartIdentifier(tableRef) match {
        case Seq(catalog, database, table) if catalog.equalsIgnoreCase(SessionCatalogName) =>
          TableIdentifier(table, Some(database))
        case _ => CatalystSqlParser.parseTableIdentifier(tableRef)
      }
      val log =
        if (DeltaTableIdentifier.isDeltaPath(spark, id)) Some(DeltaLog.forTable(spark, id))
        else
          Some(SessionCatalogLookup.getTableMetadata(spark, id))
            .filter(_.tableType != CatalogTableType.VIEW)
            .map(DeltaLog.forTable(spark, _))
      log.filter(_.tableExists)
    } catch { case NonFatal(_) => None }

  /** The session catalog's table `name` resolves to, when it is a table and not a view, read without loading its log
    * as an analysis of `name` would. `None` for a temporary view, a view, a path, a table of another catalog, or a name
    * the session catalog cannot find.
    */
  private[spark] def catalogTable(spark: SparkSession, name: String): Option[CatalogTable] =
    try {
      val parts   = spark.sessionState.sqlParser.parseMultipartIdentifier(name)
      val catalog = spark.sessionState.catalog
      val current = spark.catalog.currentCatalog() == SessionCatalogName
      val table = parts match {
        case Seq(owner, database, table) if owner.equalsIgnoreCase(SessionCatalogName) =>
          Some(TableIdentifier(table, Some(database)))
        case Seq(database, table) if current => Some(TableIdentifier(table, Some(database)))
        case Seq(table) if current           => Some(TableIdentifier(table))
        case _                               => None
      }
      table
        .filterNot(_ => catalog.isTempView(parts))
        .map(SessionCatalogLookup.getTableMetadata(spark, _))
        .filter(_.tableType != CatalogTableType.VIEW)
    } catch { case NonFatal(_) => None }

  private val SessionCatalogName = "spark_catalog"

  /** The `DeltaLog` `tableRef` names, resolved through Spark's own analyzer.
    *
    * `CatalystSqlParser.parseTableIdentifier` accepts at most `db.table`, and
    * `DeltaLog.forTable(spark, id)` looks that up in the SESSION catalog. Two
    * references OpenIVM has to read are outside that space: a source as the
    * analyzer reports it (CATALOG-qualified `spark_catalog.<db>.<table>`), and a
    * managed-lakehouse alias whose database the platform rewrites to an encoded
    * namespace. Both resolve normally through `spark.table` and land on the same
    * `TahoeFileIndex`, so the log is taken from the analyzed plan instead of
    * failing closed. Analysis only — no Spark job is submitted.
    */
  private[common] def analyzerDeltaLog(spark: SparkSession, tableRef: String): Option[DeltaLog] =
    try deltaLogFromPlan(StatementRelations.analysis(spark, tableRef))
    catch { case NonFatal(_) => None }

  /** Resolve the analyzed Delta relation without suppressing catalog/storage failures.
    *
    * @param spark session whose analyzer resolves the target
    * @param tableRef qualified target identifier
    */
  def analyzedDeltaLogOption(spark: SparkSession, tableRef: String): Option[DeltaLog] =
    deltaLogFromPlan(spark.table(tableRef).queryExecution.analyzed)

  private[spark] def deltaLogFromPlan(plan: LogicalPlan): Option[DeltaLog] =
    plan.collectFirst {
      case relation: LogicalRelation
          if relation.relation.isInstanceOf[HadoopFsRelation] &&
            relation.relation.asInstanceOf[HadoopFsRelation].location.isInstanceOf[TahoeFileIndex] =>
        relation.relation.asInstanceOf[HadoopFsRelation].location.asInstanceOf[TahoeFileIndex].deltaLog
    }

  // Resolve ordinary qualified tables together. Never retain this result across
  // a collection or validation boundary, where registrations can have changed.
  private[spark] def catalogLogs(spark: SparkSession, names: Seq[String]): Map[String, DeltaLog] =
    if (names.size < 2) Map.empty
    else
      catalogEntries(spark, names, atLeast = 2).flatMap { case (name, table) =>
        registeredLog(spark, table).map(name -> _)
      }

  /** The catalog entries of the ordinary qualified names among `names`, read with one catalog call for a database
    * instead of a lookup for every name: each lookup is a metastore read inside Spark's synchronized Hive client.
    * A name the call does not answer has no entry and is looked up as before. The entries are a reading of the
    * registrations at this call, never to be retained across a collection or validation boundary.
    */
  private[spark] def catalogTables(spark: SparkSession, names: Seq[String]): Map[String, CatalogTable] =
    catalogEntries(spark, names, atLeast = 1)

  /** [[deltaLogOption]] of each of `names` that has one, over one reading of their catalog entries.
    *
    * A view goes straight to the analyzer. It reads the tables its text names, whatever its own folder holds: a
    * managed lakehouse gives each view one. An entry that does not yield a committed Delta table, and a name without
    * an entry, resolve as [[deltaLogOption]] does. The same rule as for [[catalogTables]] applies to keeping the result.
    */
  private[spark] def deltaLogOptions(spark: SparkSession, names: Seq[String]): Map[String, DeltaLog] = {
    // A relation this statement analyzed, and that the catalog still registers as it did then, names its log.
    val analyzed = StatementRelations.registered(spark, names).flatMap { case (name, plan) =>
      deltaLogFromPlan(plan).filter(_.tableExists).map(name -> _)
    }
    val others  = names.distinct.filterNot(analyzed.contains)
    val entries = catalogTables(spark, others)
    // Opening a log lists it and reads its checkpoint.
    val opened = LookupCache
      .each(spark, entries.toSeq) { case (name, table) => name -> registeredLog(spark, table) }
      .toMap
    analyzed ++ others.flatMap { name =>
      val log = entries.get(name) match {
        case Some(view) if view.tableType == CatalogTableType.VIEW =>
          analyzerDeltaLog(spark, name).filter { candidate =>
            try candidate.tableExists
            catch { case NonFatal(_) => false }
          }
        case _ => opened.get(name).flatten.orElse(deltaLogOption(spark, name))
      }
      log.map(name -> _)
    }
  }

  private[spark] def registeredLog(spark: SparkSession, table: CatalogTable): Option[DeltaLog] =
    if (table.tableType == CatalogTableType.VIEW || !table.provider.exists(_.equalsIgnoreCase("delta"))) None
    else
      try Some(DeltaLog.forTable(spark, table)).filter(_.tableExists)
      catch { case NonFatal(_) => None }

  private def catalogEntries(spark: SparkSession, names: Seq[String], atLeast: Int): Map[String, CatalogTable] = {
    val tables = names.distinct.flatMap { name =>
      try {
        val id = CatalystSqlParser.parseTableIdentifier(name)
        if (!looksLikePath(name) && !PathInputs.isName(name) && id.database.nonEmpty && id.catalog.isEmpty)
          Some(id -> name)
        else None
      } catch { case NonFatal(_) => None }
    }.toMap
    registrations(spark, tables.keys.toSeq, atLeast).flatMap { table =>
      for {
        name <- tables.get(table.identifier.copy(catalog = None))
        if table.identifier.catalog.forall(_ == "spark_catalog")
      } yield name -> table
    }.toMap
  }

  /** The session catalog's entries for `ids`, one call for each database that has `atLeast` of them. A database that
    * refuses the call has none. With the [[LookupCache]] it is several calls at the same time where the catalog is not
    * Spark's own: a managed one reads the entries of one call one after the other, each from remote storage.
    */
  private[spark] def registrations(
      spark: SparkSession,
      ids: Seq[TableIdentifier],
      atLeast: Int = 1
  ): Seq[CatalogTable] =
    ids.groupBy(_.database).values.toSeq.filter(_.size >= atLeast).flatMap { batch =>
      val known = batch.flatMap(id => StatementSnapshots.knownEntry(spark, id).map(id -> _)).toMap
      val asked = batch.filterNot(known.contains)
      val calls =
        if (StatementSnapshots.remembers && !readsBatches(spark)) FeatureGate.LookupCacheThreads else 1
      val read = LookupCache
        .each(spark, asked.grouped(math.max(1, (asked.size + calls - 1) / calls)).toSeq) { ids =>
          try spark.sessionState.catalog.getTablesByName(ids)
          catch { case NonFatal(_) => Nil }
        }
        .flatten
      read.foreach(table => StatementSnapshots.rememberEntry(spark, table.identifier, table))
      known.values ++ read
    }

  private def readsBatches(spark: SparkSession): Boolean =
    spark.sharedState.externalCatalog.unwrapped.getClass.getName.startsWith("org.apache.spark.")

  private[common] def looksLikePath(tableNameOrPath: String): Boolean =
    tableNameOrPath.startsWith("/") || tableNameOrPath.startsWith("file:") || tableNameOrPath.contains("/")
}
