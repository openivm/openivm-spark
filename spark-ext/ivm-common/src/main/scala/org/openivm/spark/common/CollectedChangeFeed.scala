package org.openivm.spark.common

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext, SparkSession}
import org.apache.spark.sql.delta.{
  DeltaColumnMapping,
  DeltaConfigs,
  DeltaLog,
  DeltaUnsupportedOperationException,
  NoMapping,
  Snapshot
}
import org.apache.spark.sql.delta.actions.{Metadata, Protocol}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, Filter, PrunedFilteredScan}
import org.apache.spark.sql.types.{StructField, StructType}
import org.openivm.spark.common.DeltaCommits._

import scala.util.control.NonFatal

/** The change feed of a collected Delta snapshot, from version `start` through `end.version`.
  *
  * An engine may plan the `delta` source's bounded `readChangeFeed` read through its own relation, or
  * bind a later schema than the one collected. This scan takes the log, both versions and the read
  * schema from the snapshot that set the range. By default text is decoded through JVM rows as in Delta's
  * change-feed relation. Callers that need the original bytes can keep the Catalyst rows instead.
  */
private[spark] final case class CollectedChangeFeed(
    end: Snapshot,
    start: Long,
    sqlContext: SQLContext,
    staged: Option[DataFrame] = None,
    byteExact: Boolean = false
) extends BaseRelation
    with PrunedFilteredScan {

  override val schema: StructType =
    CDCReader.cdcReadSchema(DeltaChangeFeedCompat.readSchema(sqlContext.sparkSession, end))

  /** Bytes the scan reads, from commit summaries, or `None` when they cannot tell. */
  lazy val estimatedBytes: Option[Long] =
    try
      ChangeFeedStatistics.estimate(
        end,
        start,
        end.version,
        sqlContext.sparkSession.sessionState.conf.fileCompressionFactor
      )
    catch { case NonFatal(_) => None }

  override def sizeInBytes: Long =
    estimatedBytes.getOrElse(sqlContext.sparkSession.sessionState.conf.defaultSizeInBytes)

  override def needConversion: Boolean = !byteExact

  override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] = {
    // The scan binds its file-read settings here, so check again in case they changed after `read`.
    CollectedChangeFeed.requireStrictFileReads(sqlContext.sparkSession)
    val data = staged
      .fold(CollectedChangeFeed.shared(sqlContext.sparkSession, end, start, requiredColumns.toSeq)) { rows =>
        rows.select(requiredColumns.toSeq.map(name => col(s"`${name.replace("`", "``")}`")): _*)
      }
    // Spark's V1 interface declares RDD[Row] even when needConversion=false,
    // where the scan must return Catalyst rows. This preserves invalid UTF-8.
    if (needConversion) data.rdd else data.queryExecution.toRdd.asInstanceOf[RDD[Row]]
  }
}

private[spark] object CollectedChangeFeed {

  /** A new Delta log at the same path can reuse even the exact collected version number. Resolve the path again,
    * not the DeltaLog or statement cache that supplied `end`.
    */
  def verifyIdentity(spark: SparkSession, end: Snapshot): Unit = {
    val path = end.deltaLog.dataPath
    val log  = DeltaLog.forTable(spark, path)
    val head = StatementSnapshots.head(log)
    // A later, connected replacement can still serve a historical range under its original ID.
    val cut =
      if (head.version > end.version && head.metadata.id != end.metadata.id) log.getSnapshotAt(end.version)
      else head
    if (cut.version < end.version || cut.metadata.id != end.metadata.id)
      throw new DeltaSourceChanges.RecreatedTable(path.toString, cut.version, end.metadata.id, cut.metadata.id)
  }

  // Use Delta's clock and the committed timestamp (not the writer's wall clock).
  // This threshold selects a stronger read proof, not a reason to reject history.
  def pastRetention(snapshot: Snapshot, version: Long): Boolean = {
    val committed =
      if (version == snapshot.version) snapshot.timestamp
      else
        StatementSnapshots
          .committedAt(snapshot, version)
          .getOrElse(StatementSnapshots.at(snapshot.deltaLog, version).timestamp)
    val duration = DeltaConfigs.TOMBSTONE_RETENTION.fromMetaData(snapshot.metadata)
    committed < snapshot.deltaLog.clock.getTimeMillis() - DeltaConfigs.getMilliSeconds(duration)
  }

  final class IncompatibleSchema private[common] (val first: Long, val last: Long, detail: String, cause: Throwable)
      extends IllegalStateException(s"Cannot prove projected CDF range [$first,$last]: $detail", cause)

  private val feedColumns = CDCReader.cdcReadSchema(StructType(Nil)).fieldNames.toSet

  private def schemaConflict(error: DeltaUnsupportedOperationException): Boolean =
    error.getErrorClass == "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE" ||
      error.getErrorClass == "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA"

  /** [[changes]] through `end`, planned once per statement: a committed range never changes, and each statement of a
    * refresh that reads the feed scans it again.
    */
  private def shared(spark: SparkSession, end: Snapshot, first: Long, columns: Seq[String]): DataFrame =
    StatementSnapshots.once((CollectedChangeFeed, spark, end, first, columns)) {
      changes(spark, end, first, end.version, columns)
    }

  /** Keep the Catalyst rows intact for byte-exact callers. Only the collected relation converts them to JVM rows. A
    * commit whose deletion vectors outgrow what Delta's reader passes inline is replayed from its files (see
    * [[InlineDeletionVectors]]).
    */
  def changes(
      spark: SparkSession,
      snapshot: Snapshot,
      first: Long,
      last: Long,
      columns: Seq[String]
  ): DataFrame = {
    verifyIdentity(spark, snapshot)
    val selected = columns.map(name => col(s"`${name.replace("`", "``")}`"))
    // A source without a change data feed is read from its Delta log (LogInputs).
    if (LogInputs.isLogInput(snapshot.deltaLog))
      return LogInputs.changes(spark, snapshot.deltaLog, first - 1L, last).select(selected: _*)
    val log = snapshot.deltaLog
    // Every fed range reads with the end version's schema, as the single read it replaces did.
    InlineDeletionVectors
      .read(spark, log, first - 1L, last)((from, to) => fed(spark, snapshot, from, to, columns))
      .select(selected: _*)
  }

  private def fed(
      spark: SparkSession,
      snapshot: Snapshot,
      first: Long,
      last: Long,
      columns: Seq[String]
  ): DataFrame = {
    val selected = columns.map(name => col(s"`${name.replace("`", "``")}`"))
    // Delta's reader rebuilds the start version to check its change feed. Log cleanup can remove the commits that
    // rebuild it while the range remains; a later snapshot with its metadata then stands in (#313).
    def startState(start: Long): Option[Snapshot] =
      if (StatementSnapshots.hasCdfMetadata(snapshot, start)) Some(snapshot)
      else
        try Some(StatementSnapshots.at(snapshot.deltaLog, start))
        catch {
          case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
            DeltaCommitClassifier.stateAt(snapshot.deltaLog, start, snapshot)
        }
    def read(start: Long, end: Long, schema: Snapshot): DataFrame =
      changesToBatchDF(spark, start, end, schema, startState(start)).select(selected: _*)

    try read(first, last, snapshot)
    catch {
      case conflict: DeltaUnsupportedOperationException if schemaConflict(conflict) =>
        val conf = spark.sessionState.conf
        if (conf.ignoreMissingFiles || conf.ignoreCorruptFiles)
          throw new IncompatibleSchema(first, last, "strict file reads are required", conflict)
        try {
          val segments = checkedSegments(snapshot, first, last, columns.filterNot(feedColumns), conflict)
          segments.map { case (from, end) => read(from, end.version, end) }.reduceLeft(_.union(_))
        } catch {
          case error: DeltaUnsupportedOperationException if schemaConflict(error) =>
            throw new IncompatibleSchema(first, last, "Delta refused a single-schema segment", error)
          case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
            throw new IncompatibleSchema(first, last, "the complete change history is no longer available", error)
        }
    }
  }

  // `CDCReader.changesToBatchDF`, over the commits the statement already read when it uses the lookup cache. An engine
  // whose Delta has another `changesToDF` reads them again.
  private def changesToBatchDF(
      spark: SparkSession,
      start: Long,
      end: Long,
      schema: Snapshot,
      startState: Option[Snapshot]
  ): DataFrame = {
    def again =
      CDCReader.changesToBatchDF(
        schema.deltaLog,
        start,
        end,
        spark,
        readSchemaSnapshot = Some(schema),
        startVersionSnapshot = startState
      )
    if (!StatementSnapshots.remembers || end < start) again
    else
      try
        DeltaChangeFeedCompat
          .changesToDF(spark, schema, start, end, schema.deltaLog.commits(start, end), startState)
      catch { case _: LinkageError => again }
  }

  // Delta rejects an entire batch even when only an unread field changed. Prove the
  // projection at every boundary before opening any segment, including empty ones. Without column mapping a column is
  // known by its name alone, and each column read keeps its type in every segment, while others may widen (#476).
  private def checkedSegments(
      snapshot: Snapshot,
      first: Long,
      last: Long,
      columns: Seq[String],
      conflict: Throwable
  ): Vector[(Long, Snapshot)] = {
    def refuse(reason: String): Nothing = throw new IncompatibleSchema(first, last, reason, conflict)
    val log                             = snapshot.deltaLog
    val expected                        = snapshot.metadata
    val mapped                          = expected.columnMappingMode != NoMapping
    def fields(schema: StructType, version: Long): Seq[StructField] = {
      val byName = schema.fields.groupBy(_.name)
      columns.map { name =>
        byName.get(name) match {
          case Some(Array(field))
              if !mapped || DeltaColumnMapping.hasColumnId(field) && DeltaColumnMapping.hasPhysicalName(field) =>
            field
          case _ => refuse(s"column '$name' has no unique mapping at version $version")
        }
      }
    }
    val required = fields(expected.schema, snapshot.version)
    def verify(metadata: Metadata, version: Long): Unit = {
      if (
        metadata.id != expected.id || metadata.columnMappingMode != expected.columnMappingMode ||
        metadata.format != expected.format || metadata.partitionColumns != expected.partitionColumns
      ) refuse(s"table identity, mapping mode, format or partitioning changed at version $version")
      fields(metadata.schema, version).zip(required).foreach { case (current, target) =>
        if (
          current.dataType != target.dataType || current.nullable != target.nullable || mapped &&
          (DeltaColumnMapping.getColumnId(current) != DeltaColumnMapping.getColumnId(target) ||
            DeltaColumnMapping.getPhysicalName(current) != DeltaColumnMapping.getPhysicalName(target))
        ) refuse(s"column '${target.name}' changed mapping or type at version $version")
      }
    }
    def at(version: Long): Snapshot = {
      val part = if (version == snapshot.version) snapshot else StatementSnapshots.at(log, version)
      if (part.version != version || !readsAlike(part.protocol, snapshot.protocol))
        refuse(s"unverified snapshot or protocol at version $version")
      verify(part.metadata, version)
      part
    }

    val segments = Vector.newBuilder[(Long, Snapshot)]
    val commits  = log.commits(first, failOnDataLoss = true)
    var schema   = at(first).metadata.schema
    var start    = first
    for (version <- first to last) {
      if (!commits.hasNext) refuse(s"missing commit $version")
      val (actual, actions) = commits.next()
      if (actual != version) refuse(s"expected commit $version, found $actual")
      actions.foreach {
        case metadata: Metadata =>
          verify(metadata, version)
          if (metadata.schema != schema) {
            // A schema commit (including any changes it writes) belongs to the new segment.
            if (version == start) refuse(s"inconsistent schema at version $version")
            segments += start -> at(version - 1L)
            start = version
            schema = metadata.schema
          }
        case protocol: Protocol if !readsAlike(protocol, snapshot.protocol) =>
          refuse(s"protocol changed at version $version")
        case _ => ()
      }
    }
    if (start == first) refuse("no schema boundary explains Delta's refusal")
    segments += start -> at(last)
    segments.result()
  }

  private val TypeWideningFeatures = Set("typeWidening", "typeWidening-preview")

  /** Whether a segment under `earlier` reads as one under `later`: the same protocol, or one that only adds type
    * widening, which changes no segment's rows (#476).
    */
  private def readsAlike(earlier: Protocol, later: Protocol): Boolean =
    earlier == later || {
      def features(protocol: Protocol) = protocol.implicitlyAndExplicitlySupportedFeatures.map(_.name)
      val (before, after)              = (features(earlier), features(later))
      before.subsetOf(after) && (after -- before).subsetOf(TypeWideningFeatures)
    }

  /** Delta's change-feed scan follows the session's file-read settings, not read options, so a lenient session
    * would skip a missing or corrupt file and return only part of the collected range.
    */
  private def requireStrictFileReads(spark: SparkSession): Unit =
    require(
      Seq(spark.sessionState.conf, SQLConf.get).forall(conf => !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles),
      "Collected CDF requires strict file reads; disable spark.sql.files.ignoreCorruptFiles and " +
        "spark.sql.files.ignoreMissingFiles"
    )

  def requireBound(spark: SparkSession, source: String, start: Long, end: Snapshot): Unit = {
    requireStrictFileReads(spark)
    val head = StatementSnapshots.latest(end.deltaLog)
    val mismatches = Seq(
      (start < 0L || start > end.version)           -> s"start version $start is outside [0, ${end.version}]",
      (head.metadata.id != end.metadata.id)         -> s"table id is ${head.metadata.id}, collected ${end.metadata.id}",
      (head.version < end.version)                  -> s"latest version ${head.version} precedes the collected version",
      (head.metadata.schema != end.metadata.schema) -> s"schema changed after version ${end.version}"
    ).collect { case (true, reason) => reason }
    require(
      mismatches.isEmpty,
      s"Source '$source' did not bind the collected CDF range [$start, ${end.version}] of " +
        s"${end.deltaLog.dataPath}: ${mismatches.mkString("; ")}"
    )
  }

  /** The collected range of `source`. Refuses a table replaced, or with a schema changed, after collection. */
  def read(
      spark: SparkSession,
      source: String,
      start: Long,
      end: Snapshot,
      staged: Option[DataFrame] = None,
      byteExact: Boolean = false
  ): DataFrame = {
    requireBound(spark, source, start, end)
    // A source without a change data feed is read from its Delta log (LogInputs).
    if (staged.isEmpty && LogInputs.isLogInput(end.deltaLog))
      LogInputs.changes(spark, end.deltaLog, start - 1L, end.version)
    else
      StreamingDatasetAccess.ofRows(
        spark,
        LogicalRelation(CollectedChangeFeed(end, start, spark.sqlContext, staged, byteExact))
      )
  }
}
