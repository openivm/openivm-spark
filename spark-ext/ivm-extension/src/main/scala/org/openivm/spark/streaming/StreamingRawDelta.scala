package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession, SQLContext}
import org.apache.spark.sql.connector.read.streaming.{Offset => ReadOffset, ReadLimit, SupportsTriggerAvailableNow}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, Snapshot}
import org.apache.spark.sql.delta.actions.RemoveFile
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSource, DeltaSourceOffset}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.StreamSourceProvider
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy}

import java.util.Locale

private[streaming] object StreamingRawDelta {
  val Mode    = "changefeedmode"
  val Skip    = "skipchangecommits"
  val TableId = "openivm.rawdeltatableid"
  val Provider: String = classOf[StreamingRawDeltaProvider].getName
  val FeedColumns = Set("_change_type", "_commit_timestamp", "_commit_version")

  private val EngineKeys = Set(Mode, Skip)
  private val ReaderKeys = Set("startingversion", "startingtimestamp", "maxfilespertrigger", "maxbytespertrigger")

  def policy(options: Map[String, String]): DeltaSourcePolicy =
    try DeltaSourcePolicy.parse(options.filter { case (key, _) => EngineKeys.contains(key.toLowerCase(Locale.ROOT)) })
    catch { case error: IllegalArgumentException => StreamingTableErrors.invalid(error.getMessage) }

  def settings(policy: DeltaSourcePolicy): Map[String, String] =
    Map(Mode -> policy.mode, Skip -> policy.skip.toString)

  def parse(options: Map[String, String], streaming: Boolean): Option[DeltaSourcePolicy] = {
    val keys = options.keysIterator.map(_.toLowerCase(Locale.ROOT)).toSet
    if (streaming && !keys.contains(Mode)) None
    else {
      val extra = keys -- EngineKeys -- (if (streaming) ReaderKeys else Set.empty[String])
      if (extra.nonEmpty)
        StreamingTableErrors.invalid(s"Unsupported reader options with changeFeedMode: ${extra.toSeq.sorted.mkString(", ")}")
      Some(policy(options))
    }
  }

  def native(options: Map[String, String]): Map[String, String] =
    options.filterNot { case (key, _) =>
      val normalized = key.toLowerCase(Locale.ROOT)
      EngineKeys.contains(normalized) || normalized == TableId
    }

  def validate(snapshot: Snapshot, id: String, policy: DeltaSourcePolicy): Unit = {
    if (snapshot.version < 0 || snapshot.metadata.id != id)
      StreamingTableErrors.invalid("Raw Delta source identity changed; cannot reuse a streaming checkpoint")
    if (snapshot.schema.fieldNames.exists(name => FeedColumns.contains(name.toLowerCase(Locale.ROOT))))
      StreamingTableErrors.invalid("Raw Delta source schema conflicts with change metadata")
    if (policy.mode == "cdf" &&
        !snapshot.metadata.configuration.get("delta.enableChangeDataFeed").exists(_.equalsIgnoreCase("true")))
      StreamingTableErrors.invalid("changeFeedMode='cdf' requires delta.enableChangeDataFeed=true on the raw Delta source")
  }

  def requireRaw(spark: SparkSession, path: String, id: String): Unit = {
    val conf = spark.sessionState.conf
    if (conf.ignoreMissingFiles || conf.ignoreCorruptFiles)
      StreamingTableErrors.invalid("Raw Delta subscriptions require strict file reads")
    if (DeltaSourcePolicy.isManaged(spark, path, id))
      StreamingTableErrors.invalid("changeFeedMode applies only to raw Delta sources, not managed MV or streaming tables")
  }

  def inserts(rows: DataFrame): DataFrame = {
    val keep = when(col("_change_type") === "insert", lit(true))
      .otherwise(raise_error(lit("An append stream cannot apply a non-insert change row")).cast("boolean"))
    rows.where(keep).drop(FeedColumns.toSeq: _*)
  }

  def changes(log: DeltaLog, id: String, start: Long, end: Long, policy: DeltaSourcePolicy): DeltaSourceChanges.Plan = {
    val plan = DeltaSourceChanges.plan(log, id, start, end, policy.mode, policy.skip, managed = false)
    if (plan.overwrites.nonEmpty || (plan.accepted.nonEmpty && !plan.insertOnly))
      StreamingTableErrors.invalid(
        s"Raw Delta versions ($start, $end] contain a correction or overwrite; an append stream cannot retract prior output"
      )
    plan
  }
}

/** Spark instantiates the provider by class name. Delta owns admission limits, checkpoint offsets and
  * snapshot selection. Only the physical source schema is exposed to Catalyst.
  */
final class StreamingRawDeltaProvider extends StreamSourceProvider {
  override def sourceSchema(
      sqlContext: SQLContext,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]
  ): (String, StructType) =
    new DeltaDataSource().sourceSchema(sqlContext, schema, "delta", StreamingRawDelta.native(parameters))

  override def createSource(
      sqlContext: SQLContext,
      metadataPath: String,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]
  ): Source = {
    val spark    = sqlContext.sparkSession
    val policy   = StreamingRawDelta.policy(parameters)
    val options  = StreamingRawDelta.native(parameters)
    val log      = DeltaLog.forTable(spark, new Path(options("path")))
    val snapshot = log.update()
    val id       = parameters(StreamingRawDelta.TableId)
    StreamingRawDelta.validate(snapshot, id, policy)
    val readerOptions =
      if (policy.mode == "cdf") options.updated("readChangeFeed", "true")
      // RemoveFile-based admission cannot tell a copied-row MERGE from a correction. Never emit
      // rewritten files directly; the shared classifier decides whether they need signed replay.
      else options.updated("skipChangeCommits", "true")
    val reader = StreamingPlanCompatibility.policyReader(
      spark,
      log,
      new DeltaOptions(readerOptions, spark.sessionState.conf),
      snapshot,
      metadataPath
    )
    new StreamingRawDeltaSource(reader, policy, id)
  }
}

/** Expose Delta's own resolved startingVersion (including timestamps and 'latest') on both Spark lines. */
private[streaming] trait StreamingDeltaStart {
  def configuredStart: Option[Long]
}

private final class StreamingRawDeltaSource(
    reader: DeltaSource with StreamingDeltaStart,
    policy: DeltaSourcePolicy,
    id: String
) extends Source with SupportsTriggerAvailableNow {
  override def schema: StructType =
    if (policy.mode == "cdf") StructType(reader.schema.fields.filterNot(field => StreamingRawDelta.FeedColumns(field.name)))
    else reader.schema

  override def getOffset: Option[Offset] = reader.getOffset
  override def getDefaultReadLimit(): ReadLimit = reader.getDefaultReadLimit
  override def prepareForTriggerAvailableNow(): Unit = reader.prepareForTriggerAvailableNow()
  override def latestOffset(start: ReadOffset, limit: ReadLimit): ReadOffset = reader.latestOffset(start, limit)
  override def commit(end: Offset): Unit = reader.commit(end)
  override def stop(): Unit = reader.stop()

  override def getBatch(start: Option[Offset], end: Offset): DataFrame = {
    val from = start.map(reader.toDeltaSourceOffset)
    val to   = reader.toDeltaSourceOffset(end)
    if (to.reservoirId != id || from.exists(_.reservoirId != id))
      StreamingTableErrors.invalid("Raw Delta checkpoint does not belong to this source")
    StreamingRawDelta.validate(reader.deltaLog.update(), id, policy)

    // A partial file index still belongs to its commit. BASE_INDEX is the boundary immediately
    // before that commit. The initial snapshot is not a replay of its historical mutations.
    val first = from match {
      case Some(offset) => Some(offset.reservoirVersion + (if (offset.isInitialSnapshot) 1L else 0L))
      case None         => reader.configuredStart
    }
    val last = if (to.index == DeltaSourceOffset.BASE_INDEX) to.reservoirVersion - 1L else to.reservoirVersion
    first.filter(_ <= last).filterNot(_ => from.contains(to) || to.isInitialSnapshot) match {
      case None => nativeBatch(start, end)
      case Some(version) =>
        val plan = StreamingRawDelta.changes(reader.deltaLog, id, version - 1L, last, policy)
        val rewritten = plan.accepted.flatMap { case (lo, hi) =>
          reader.deltaLog.getChanges(lo, failOnDataLoss = true).take((hi - lo + 1L).toInt).collect {
            case (v, actions) if actions.exists { case remove: RemoveFile => remove.dataChange; case _ => false } => v
          }
        }
        if (plan.skipped.isEmpty && rewritten.isEmpty) nativeBatch(start, end)
        else {
          def before(v: Long): DeltaSourceOffset = DeltaSourceOffset(id, v, DeltaSourceOffset.BASE_INDEX, false)
          def range(lo: Long, hi: Long): DataFrame = {
            val left  = if (lo == version && !from.exists(_.isInitialSnapshot)) start else Some(before(lo))
            val right = if (hi == last) end else before(hi + 1L)
            nativeBatch(left, right)
          }
          val remainder = from.filter(_.isInitialSnapshot).map(_ => nativeBatch(start, before(version)))
          val batches = plan.accepted.flatMap { case (lo, hi) =>
            val parts = Vector.newBuilder[DataFrame]
            var next = lo
            rewritten.filter(v => v >= lo && v <= hi).foreach { v =>
              if (next < v) parts += range(next, v - 1L)
              // A rewrite is indivisible. Only the first admitted file of that commit emits its bag delta.
              if (!from.exists(o => o.reservoirVersion == v && o.index >= 0L)) {
                val change = StreamingRawDelta.changes(reader.deltaLog, id, v - 1L, v, policy)
                val scan = new StreamingDeltaRewrite(reader.spark.sqlContext, schema, change)
                parts += StreamingDatasetAccess.ofRows(reader.spark, LogicalRelation(scan, isStreaming = true))
              }
              next = v + 1L
            }
            if (next <= hi) parts += range(next, hi)
            parts.result()
          }
          (remainder.toSeq ++ batches).reduceOption(_.unionByName(_)).getOrElse(nativeBatch(Some(to), to))
        }
    }
  }

  private def nativeBatch(start: Option[Offset], end: Offset): DataFrame = {
    val rows = reader.getBatch(start, end)
    if (policy.mode == "cdf") StreamingRawDelta.inserts(rows) else rows
  }
}
