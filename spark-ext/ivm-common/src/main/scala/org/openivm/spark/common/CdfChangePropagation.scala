package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

/**
 * [[ChangePropagation]] implementation that reads Delta Change Data Feed
 * (`spark.read.format("delta").option("readChangeFeed","true")...`) for
 * every tracked source at refresh time.
 *
 * Writers other than this Spark extension can update the base tables — we
 * never intercept DML; we always re-derive the change set from the Delta
 * log's CDF rows between the last persisted version and the current
 * version.
 *
 * Per-(view, source) last-consumed Delta version is tracked in
 * [[CdfWatermarkCatalog]].
 */
final class CdfChangePropagation extends ChangePropagation {

  private val log = LoggerFactory.getLogger(getClass)

  override def mode: ChangeFeedMode = ChangeFeedMode.Cdf

  override val requiresDmlInterception: Boolean = false
  override val requiresMvCdf: Boolean           = true

  override def validateSources(spark: SparkSession, sources: Seq[String]): Unit = {
    val missing = sources.distinct.flatMap { src =>
      val enabled =
        try CdfChangePropagation.tableHasCdf(spark, src)
        catch {
          case t: Throwable =>
            log.warn(s"[openivm-cdf] could not read table properties for $src: ${t.getMessage}")
            true
        }
      if (enabled) None else Some(src)
    }
    if (missing.nonEmpty) {
      val missingList = missing.map(PathInputs.display).mkString(", ")
      val msg =
        s"openivm-spark: changeFeed.mode = 'cdf' requires every source Delta " +
          s"table to have 'delta.enableChangeDataFeed' = 'true', but the following " +
          s"sources do NOT: [$missingList]. " +
          s"Fix: ALTER TABLE <table> SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      throw new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> msg))
    }
  }

  override def currentWatermarks(spark: SparkSession, sources: Seq[String]): Map[String, ChangeWatermark] =
    sources.distinct.flatMap { src =>
      CdfChangePropagation.tableLatestVersion(spark, src).map(v => src -> ChangeWatermark.DeltaVersion(v))
    }.toMap

  override def collectChanges(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      persisted: Map[String, ChangeWatermark]
  ): Seq[ChangeBatch] = {
    val (pending, lagging) = collectChangesAt(spark, viewName, sources, persisted, Map.empty)
    if (lagging.nonEmpty) CdfWatermarkCatalog.putAll(spark, viewName, lagging)
    pending
  }

  // REFRESH must verify source identities and the target before publishing any repair, even under AUTO.
  private[spark] def collectChangesAt(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      persisted: Map[String, ChangeWatermark],
      resolved: Map[String, CdfChangePropagation.ResolvedSource],
      onRead: (String, Snapshot) => Unit = (_, _) => (),
      requireCommittedCut: Boolean = false,
      replayFromCommittedCut: Boolean = false,
      upperBounds: Map[String, Snapshot] = Map.empty
  ): (Seq[ChangeBatch], Map[String, Long]) = {
    val live  = CdfWatermarkCatalog.getAll(spark, viewName, sources)
    val saved = persisted.collect { case (source, ChangeWatermark.DeltaVersion(v)) => source -> v }
    // Check the whole vector before repairing a lagging entry or returning an
    // empty batch. A secondary cursor cannot certify a later target state.
    if (
      requireCommittedCut && !sources
        .forall(s => saved.get(s).exists(v => v >= 0L && live.get(s).forall(offset => offset >= 0L && offset <= v)))
    )
      throw new IllegalStateException("INCREMENTAL STRICT CDF watermark disagrees with the committed source cut")
    val logs = DeltaTableVersion.catalogLogs(spark, sources.filterNot(resolved.contains))
    val pending = sources.distinct.flatMap { src =>
      val currentOpt = upperBounds.get(src) match {
        case Some(end) =>
          val head = resolved
            .get(src)
            .map(_.log.update())
            .orElse {
              DeltaTableVersion.currentSnapshotOption(spark, src, logs.get(src), statement = true)
            }
            .getOrElse(throw new IllegalStateException(s"Pinned CDF source '$src' is no longer readable"))
          require(
            head.deltaLog.dataPath == end.deltaLog.dataPath && head.metadata.id == end.metadata.id &&
              head.version >= end.version && end.version >= 0L &&
              head.metadata.schema == end.metadata.schema && head.protocol == end.protocol,
            s"Pinned CDF source '$src' changed identity or read contract"
          )
          onRead(src, end)
          Some(end.version)
        case None =>
          resolved.get(src).map(_.version).orElse {
            DeltaTableVersion.currentSnapshotOption(spark, src, logs.get(src), statement = true).map { snapshot =>
              // Even a quiet input can supply the current side of another source's signed join term.
              onRead(src, snapshot)
              snapshot.version
            }
          }
      }
      // Older mixed-pin refreshes advanced only the secondary on a skip. Recheck
      // the actual interval from the catalog instead of certifying that cursor.
      val from =
        if (replayFromCommittedCut) saved.getOrElse(src, CdfChangeBatch.NoBaseline)
        else (live.get(src).toSeq ++ saved.get(src)).reduceOption(_ max _).getOrElse(CdfChangeBatch.NoBaseline)
      if (requireCommittedCut && currentOpt.forall(_ < from))
        throw new IllegalStateException("INCREMENTAL STRICT cannot verify the committed CDF watermark")
      require(
        !upperBounds.contains(src) || currentOpt.exists(_ >= from),
        s"Pinned CDF source '$src' precedes its cursor"
      )
      currentOpt.flatMap { cur =>
        if (cur > from) Some(CdfChangeBatch(src, startVersionExclusive = from, endVersionInclusive = cur))
        else None
      }
    }
    val lagging = saved.filter { case (source, v) => live.get(source).exists(_ < v) }
    pending -> lagging
  }

  override def buildSourceDeltaViewSql(
      sourceTable: String,
      sourceSchema: StructType,
      batches: Seq[ChangeBatch]
  ): String = {
    val short    = sourceTable.split("\\.").last
    val viewName = s"`openivm_delta_$short`"
    val cols     = sourceSchema.fieldNames.map(n => s"`${n.replace("`", "``")}`").mkString(", ")

    val cdfBatch = batches.collectFirst { case b: CdfChangeBatch => b }

    cdfBatch match {
      case Some(b) =>
        val from = b.startVersionExclusive + 1L
        val to   = b.endVersionInclusive
        val tbl  = sourceTable.replace("'", "''")
        s"""-- registered via DataFrame API: readChangeFeed startingVersion=$from endingVersion=$to
           |-- equivalent SQL form retained for diagnostic logs only:
           |CREATE OR REPLACE TEMP VIEW $viewName AS
           |SELECT $cols,
           |       CAST(`_commit_timestamp` AS TIMESTAMP) AS openivm_timestamp,
           |       CASE
           |         WHEN `_change_type` IN ('insert', 'update_postimage') THEN CAST(1 AS INT)
           |         WHEN `_change_type` IN ('delete', 'update_preimage')  THEN CAST(-1 AS INT)
           |       END AS openivm_multiplicity
           |FROM table_changes('$tbl', $from, $to)
           |WHERE `_change_type` IN ('insert', 'delete', 'update_preimage', 'update_postimage')""".stripMargin

      case None =>
        // Diagnostic-only SQL rendering of the empty view; the actual empty
        // view is registered via the DataFrame API in registerSourceDeltaView
        // (see ChangePropagation.registerEmptyDeltaView) so struct-typed
        // columns keep their exact native type.
        val nullCols = sourceSchema.fieldNames.map(n => s"NULL AS `${n.replace("`", "``")}`").mkString(", ")
        s"""CREATE OR REPLACE TEMP VIEW $viewName AS
           |SELECT $cols, CURRENT_TIMESTAMP() AS openivm_timestamp, CAST(0 AS INT) AS openivm_multiplicity
           |FROM (SELECT $nullCols) WHERE 1=0""".stripMargin
    }
  }

  override def registerSourceDeltaView(
      spark: SparkSession,
      sourceTable: String,
      sourceSchema: StructType,
      batches: Seq[ChangeBatch],
      readColumns: Option[Set[String]]
  ): String =
    registerSourceDeltaWithCoverage(spark, sourceTable, sourceSchema, batches)._1

  private[spark] def registerSourceDeltaWithCoverage(
      spark: SparkSession,
      sourceTable: String,
      sourceSchema: StructType,
      batches: Seq[ChangeBatch],
      resolved: Option[DataFrame] = None,
      cdfEnd: Option[Snapshot] = None,
      exactRows: Option[DataFrame] = None,
      net: DataFrame => DataFrame = rows => rows
  ): (String, Option[CdfChangePropagation.RegisteredDeltaView]) = {
    import CdfChangePropagation.RegisteredDeltaView

    val short    = sourceTable.split("\\.").last
    val viewName = s"openivm_delta_$short"

    val cdfBatch = batches.collectFirst { case b: CdfChangeBatch => b }

    cdfBatch match {
      case Some(b) =>
        val from = b.startVersionExclusive + 1L
        val to   = b.endVersionInclusive
        val raw = exactRows.getOrElse(
          MvProjectionSource.read(
            spark,
            sourceTable,
            Map("readChangeFeed" -> "true", "startingVersion" -> from.toString, "endingVersion" -> to.toString),
            resolved.getOrElse(StatementSnapshots.table(spark, sourceTable)),
            cdfEnd
          )
        )

        val userCols         = sourceSchema.fieldNames.map(n => s"`${n.replace("`", "``")}`").mkString(", ")
        val transformedAlias = s"_openivm_cdf_raw_$short"
        // `net` may drop change rows that change no column the reading view reads (#544).
        net(raw).createOrReplaceTempView(transformedAlias)
        val sql = s"""CREATE OR REPLACE TEMP VIEW `$viewName` AS
                     |SELECT $userCols,
                     |       CAST(`_commit_timestamp` AS TIMESTAMP) AS ${CdfChangePropagation.TimestampColumn},
                     |       CASE
                     |         WHEN `_change_type` IN ('insert', 'update_postimage') THEN CAST(1 AS INT)
                     |         WHEN `_change_type` IN ('delete', 'update_preimage')  THEN CAST(-1 AS INT)
                     |       END AS ${CdfChangePropagation.SignColumn}
                     |FROM `$transformedAlias`
                     |WHERE `_change_type` IN ('insert', 'delete', 'update_preimage', 'update_postimage')""".stripMargin
        spark.sql(sql)
        // The existing registration reads only the first CDF range. Do not certify broader coverage.
        val coverage =
          if (batches.size == 1 && b.baseTable == sourceTable && b.hasBaseline)
            Some(RegisteredDeltaView(b, viewName, sourceSchema))
          else None
        (sql, coverage)

      case None =>
        (registerEmptyDeltaView(spark, sourceTable, sourceSchema), None)
    }
  }

  override def markConsumed(spark: SparkSession, viewName: String, batches: Seq[ChangeBatch]): Unit =
    CdfWatermarkCatalog.putAll(spark, viewName, CdfChangePropagation.consumedVersions(batches))

  override def pruneConsumed(spark: SparkSession, viewsByTable: Map[String, Seq[String]]): Unit = ()

  override def removeForBaseTable(spark: SparkSession, baseTable: String): Unit =
    CdfWatermarkCatalog.removeForBaseTable(spark, baseTable)

}

object CdfChangePropagation {

  private[spark] final case class ResolvedSource(
      rows: DataFrame,
      log: org.apache.spark.sql.delta.DeltaLog,
      version: Long
  )

  /** The per-source versions [[CdfChangePropagation.markConsumed]] records. */
  private[spark] def consumedVersions(batches: Seq[ChangeBatch]): Map[String, Long] =
    batches.collect {
      case b: CdfChangeBatch           => b.baseTable -> b.endVersionInclusive
      case b: SourceVersionChangeBatch => b.baseTable -> b.endVersionInclusive
    }.toMap

  private[spark] final case class RegisteredDeltaView(batch: CdfChangeBatch, name: String, rowSchema: StructType)
  private[spark] val TimestampColumn = "openivm_timestamp"
  private[spark] val SignColumn      = "openivm_multiplicity"

  /**
   * `true` when the Delta table identified by `name` has
   * `delta.enableChangeDataFeed` set to `true`.  Names are resolved through
   * Spark's catalog: bare names are looked up in the active database, and
   * `db.table` is resolved against that database.  Returns `false` when
   * the table cannot be resolved (caller handles that as a "missing source"
   * upstream).
   */
  def tableHasCdf(spark: SparkSession, name: String): Boolean =
    StatementRelations.registered(spark, Seq(name)).get(name).fold(namedTableHasCdf(spark, name))(planHasCdf)

  private def namedTableHasCdf(spark: SparkSession, name: String): Boolean =
    DeltaTableVersion.catalogTable(spark, name).filter(_.provider.exists(_.equalsIgnoreCase("delta"))) match {
      // A Delta table of the session catalog needs no analysis, which would list its log once more.
      case Some(table) =>
        scala.util
          .Try(org.apache.spark.sql.delta.DeltaLog.forTable(spark, table))
          .toOption
          .exists(log => log.tableExists && logHasCdf(log))
      case None =>
        try planHasCdf(StatementRelations.table(spark, name).queryExecution.analyzed)
        catch { case _: AnalysisException => false }
    }

  // Only the persisted row-local MV projection contract allows CDF through a
  // VIEW. Other views may filter/join rows and cannot expose the backing feed.
  private def planHasCdf(plan: LogicalPlan): Boolean =
    if (plan.exists(_.isInstanceOf[View]) && MvProjectionSource.projection(plan).isEmpty) false
    else DeltaTableVersion.deltaLogFromPlan(plan).exists(logHasCdf)

  private[spark] def logHasCdf(log: org.apache.spark.sql.delta.DeltaLog): Boolean =
    StatementSnapshots
      .latest(log)
      .metadata
      .configuration
      .get("delta.enableChangeDataFeed")
      .exists(_.trim.equalsIgnoreCase("true"))

  /** Current Delta `version` of `name`, or `None` if the table cannot be loaded as Delta. */
  def tableLatestVersion(spark: SparkSession, name: String): Option[Long] =
    DeltaTableVersion.latestOption(spark, name)

}
