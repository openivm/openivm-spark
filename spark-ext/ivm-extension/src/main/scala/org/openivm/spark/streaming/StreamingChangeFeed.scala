package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.connector.read.streaming.{Offset => ReadOffset, ReadLimit, SupportsTriggerAvailableNow}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions}
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSource, DeltaSourceOffset}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, StreamSourceProvider, TableScan}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaSourceChanges, InlineDeletionVectors}

import java.util.Locale
import scala.util.control.NonFatal

/** A `STREAM` input that reads Delta's change data feed natively, with `readChangeFeed` or `readChangeData` and no
  * `changeFeedMode`. Delta's streaming reader fails on a commit that changes one file's stored deletion vector by more
  * rows than it can pass inline, and then on every restart (delta-io/delta#5662, #525). Such a commit is read from its
  * files instead, as the change rows Delta's reader gives it. Delta still reads every other commit and keeps the
  * offsets and admission.
  */
private[streaming] object StreamingChangeFeed {
  val Provider: String = classOf[StreamingChangeFeedProvider].getName

  private val FeedKeys = Set("readchangefeed", "readchangedata")
  // A schema-tracking source is resolved by Delta's own provider.
  private val DeltaOnlyKeys = Set("schematrackinglocation", "schemalocation")

  /** Whether a stream of the `className` source with `options` reads a Delta change data feed natively. */
  def takesOver(className: String, options: Map[String, String]): Boolean = {
    val keys = options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value.trim }
    (className.equalsIgnoreCase("delta") || className == classOf[DeltaDataSource].getName) &&
    FeedKeys.exists(key => keys.get(key).exists(_.equalsIgnoreCase("true"))) &&
    !keys.contains(StreamingRawDelta.Mode) && !keys.keySet.exists(DeltaOnlyKeys)
  }

  /** `options` with the path of the Delta table the stream reads, or None when they don't name one. */
  def withPath(
      paths: Seq[String],
      options: Map[String, String],
      table: Option[CatalogTable]
  ): Option[Map[String, String]] =
    paths.headOption
      .orElse(options.collectFirst { case (key, value) if key.equalsIgnoreCase("path") => value })
      .orElse(table.flatMap(_.storage.locationUri).map(_.toString))
      .map(path => options.filterNot { case (key, _) => key.equalsIgnoreCase("path") } + ("path" -> path))

  /** `frame` with each Delta stream that reads the change data feed natively read through
    * [[StreamingChangeFeedProvider]].
    */
  def route(frame: DataFrame): DataFrame = {
    val plan   = frame.queryExecution.analyzed
    val routed = StreamingPlanCompatibility.withChangeFeedReplay(plan)
    if (routed eq plan) frame else StreamingDatasetAccess.ofRows(frame.sparkSession, routed)
  }
}

final class StreamingChangeFeedProvider extends StreamSourceProvider {
  override def sourceSchema(
      sqlContext: SQLContext,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]
  ): (String, StructType) = new DeltaDataSource().sourceSchema(sqlContext, schema, "delta", parameters)

  override def createSource(
      sqlContext: SQLContext,
      metadataPath: String,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]
  ): Source = {
    val spark = sqlContext.sparkSession
    val log   = DeltaLog.forTable(spark, new Path(parameters("path")))
    val reader = StreamingPlanCompatibility.policyReader(
      spark,
      log,
      new DeltaOptions(parameters, spark.sessionState.conf),
      log.update(),
      metadataPath
    )
    new StreamingChangeFeedSource(reader)
  }
}

private final class StreamingChangeFeedSource(reader: DeltaSource with StreamingDeltaStart)
    extends Source
    with SupportsTriggerAvailableNow {
  override def schema: StructType                                            = reader.schema
  override def getOffset: Option[Offset]                                     = reader.getOffset
  override def getDefaultReadLimit(): ReadLimit                              = reader.getDefaultReadLimit
  override def prepareForTriggerAvailableNow(): Unit                         = reader.prepareForTriggerAvailableNow()
  override def latestOffset(start: ReadOffset, limit: ReadLimit): ReadOffset = reader.latestOffset(start, limit)
  override def commit(end: Offset): Unit                                     = reader.commit(end)
  override def stop(): Unit                                                  = reader.stop()
  override def toString: String                                              = reader.toString

  // Delta's source reads no file whose path its excludeRegex matches, so neither the check nor a replay counts one.
  private val admit: String => Boolean = {
    val excluded = reader.options.excludeRegex
    path => excluded.forall(_.findFirstIn(path).isEmpty)
  }

  override def getBatch(start: Option[Offset], end: Offset): DataFrame = {
    val from = start.map(reader.toDeltaSourceOffset)
    val to   = reader.toDeltaSourceOffset(end)
    // An initial snapshot reads its files whole. Its changes start at the next commit.
    val first = from match {
      case Some(offset) => Some(offset.reservoirVersion + (if (offset.isInitialSnapshot) 1L else 0L))
      case None         => reader.configuredStart
    }
    val last = if (to.index == DeltaSourceOffset.BASE_INDEX) to.reservoirVersion - 1L else to.reservoirVersion
    first.filter(_ <= last).filterNot(_ => from.contains(to) || to.isInitialSnapshot) match {
      case None => reader.getBatch(start, end)
      case Some(version) =>
        val log   = reader.deltaLog
        val limit = InlineDeletionVectors.limit(reader.spark)
        val replayed =
          InlineDeletionVectors
            .versions(log, version - 1L, last, limit, admit)
            .filter(InlineDeletionVectors.replays(log, _, limit, admit))
        if (replayed.isEmpty) reader.getBatch(start, end)
        else {
          def before(v: Long): DeltaSourceOffset =
            DeltaSourceOffset(to.reservoirId, v, DeltaSourceOffset.BASE_INDEX, false)
          def range(lo: Long, hi: Long): DataFrame = {
            val left  = if (lo == version && !from.exists(_.isInitialSnapshot)) start else Some(before(lo))
            val right = if (hi == last) end else before(hi + 1L)
            reader.getBatch(left, right)
          }
          val parts = Vector.newBuilder[DataFrame]
          if (from.exists(_.isInitialSnapshot)) parts += reader.getBatch(start, before(version))
          var next = version
          replayed.foreach { v =>
            if (next < v) parts += range(next, v - 1L)
            // A replayed commit is emitted whole, in the batch that admits its first file.
            if (!from.exists(offset => offset.reservoirVersion == v && offset.index >= 0L))
              parts += replay(v, to.reservoirId)
            next = v + 1L
          }
          if (next <= last) parts += range(next, last)
          parts.result().reduceOption(_.unionByName(_)).getOrElse(reader.getBatch(Some(end), end))
        }
    }
  }

  // The offsets name the table, so a table replaced since then refuses its replay.
  private def replay(version: Long, id: String): DataFrame = {
    val spark = reader.spark
    val log   = reader.deltaLog
    val rows =
      try
        InlineDeletionVectors.stamped(
          spark,
          log,
          version,
          DeltaSourceChanges.commitChangeFeed(spark, log, id, version, admit)
        )
      catch {
        case NonFatal(error) =>
          StreamingTableErrors.invalid(
            s"Version $version of ${log.dataPath} changes a file's deletion vector by more rows than Delta's change " +
              s"feed can pass inline (delta-io/delta#5662), and cannot be read from its files: ${error.getMessage}"
          )
      }
    StreamingDatasetAccess.ofRows(
      spark,
      LogicalRelation(new StreamingChangeFeedReplay(spark.sqlContext, schema, rows), isStreaming = true)
    )
  }
}

/** One replayed commit's change rows, read as a bounded batch inside a micro-batch. */
private final class StreamingChangeFeedReplay(
    override val sqlContext: SQLContext,
    override val schema: StructType,
    rows: DataFrame
) extends BaseRelation
    with TableScan {
  override def buildScan(): RDD[Row] = StreamingRawDelta.conform(rows, schema).rdd
}
