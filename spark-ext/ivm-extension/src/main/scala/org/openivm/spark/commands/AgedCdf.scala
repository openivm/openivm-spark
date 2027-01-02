package org.openivm.spark.commands

import java.util.Locale

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangeBatch,
  CollectedChangeFeed,
  DeltaTableVersion,
  FloatingPointBits,
  MvProjectionSource,
  StatementSnapshots
}

import scala.collection.mutable
import scala.util.control.NonFatal

/** One refresh owns these checkpoints. A normal Spark cache can reopen a vacuumed
  * source when the cache is evicted or a Delta write invalidates the source plan.
  */
private[commands] final class AgedCdf {
  private val staged = mutable.ArrayBuffer.empty[RDD[InternalRow]]
  private val inputs = mutable.Map.empty[String, (String, String)]

  def register(log: DeltaLog, tableId: String, name: String): Unit =
    inputs.update(name, MvCommandHelper.normalizeDeltaPath(log.dataPath) -> tableId)

  def source(log: DeltaLog, tableId: String): Option[String] = {
    val key = MvCommandHelper.normalizeDeltaPath(log.dataPath) -> tableId
    inputs.collectFirst { case (name, `key`) => name }
  }

  def sources: Set[String] = inputs.keySet.toSet

  def detachPrior(rows: DataFrame, source: String): DataFrame =
    try detach(rows)
    catch {
      case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
        throw ClockedCdf.MissingPriorInputFile(source, error, raced = true)
    }

  def requireDirect(rows: DataFrame): Unit = {
    val conf = rows.sparkSession.sessionState.conf
    require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles, "CDF proof requires strict file reads")
    require(
      rows.queryExecution.withCachedData.collectWithSubqueries { case _: InMemoryRelation => true }.isEmpty,
      "Cannot prove aged CDF from cached rows"
    )
  }

  def stage(rows: DataFrame): RDD[InternalRow] = {
    requireDirect(rows)
    val data = rows.queryExecution.toRdd.map(_.copy()).persist(StorageLevel.DISK_ONLY).localCheckpoint()
    staged += data
    data
  }

  def detach(rows: DataFrame): DataFrame = {
    val spark     = rows.sparkSession
    val execution = rows.queryExecution
    SQLExecution.withNewExecutionId(execution, Some("openivm_aged_cdf")) {
      val data = stage(rows)
      data.count()
      require(data.isCheckpointed, "CDF input did not detach from the source")
      StreamingDatasetAccess.fromInternalRows(spark, data, rows.schema)
    }
  }

  def release(): Unit = staged.foreach(_.unpersist())

  def collect(
      spark: SparkSession,
      batch: CdfChangeBatch,
      end: Snapshot,
      source: => DataFrame,
      columns: String => Option[Set[String]],
      readsPrior: Boolean
  ): Option[AgedCdf.Feed] = {
    val first = batch.startVersionExclusive + 1L
    // Log cleanup can remove the commits that rebuild a version while later ones remain. Only the collected
    // feed can then read the range, as after the version's retention (#313).
    def aged(version: Long): Boolean =
      try CollectedChangeFeed.pastRetention(end, version)
      catch { case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => true }
    if (!aged(first) && !(readsPrior && aged(batch.startVersionExclusive))) return None
    val name  = batch.baseTable
    val input = source
    val plan  = input.queryExecution.analyzed
    val log   = DeltaTableVersion.deltaLogFromPlan(plan)
    require(
      end.version == batch.endVersionInclusive && log.exists(l =>
        l.dataPath == end.deltaLog.dataPath && l.update().metadata.id == end.metadata.id
      ),
      s"Source '$name' no longer matches the collected CDF range"
    )
    val schema = CollectedChangeFeed(end, first, spark.sqlContext).schema
    val read   = columns(name)
    val selected =
      schema.fieldNames.toSeq.filter(n => AgedCdf.Metadata.contains(n) || read.forall(_(n.toLowerCase(Locale.ROOT))))
    val changes  = CollectedChangeFeed.changes(spark, end, first, end.version, selected)
    val rows     = detach(changes)
    val raw      = RetainedProjection(selected, None).restore(rows, schema)
    val ordinary = CollectedChangeFeed.read(spark, name, first, end, Some(raw))
    val missing = CdfChangeAvailability
      .check(spark, Seq(batch), proveAppend = false, resolved = Map(name -> end.deltaLog), columns = columns)
      .reasons
    missing.get(name).foreach(reason => throw new java.io.FileNotFoundException(reason))
    register(end.deltaLog, end.metadata.id, name)
    Some(new AgedCdf.Feed(end, raw, ordinary, input))
  }

  /** The change rows of `batch`, a range in which its input was replaced whole, as the exact difference between the
    * input's rows at the version the view last read, which has the table ID `priorId`, and at `end`: each row of the
    * earlier snapshot that the later one no longer has is a `delete` and each row it adds an `insert`, duplicates
    * counted. Only `columns` are compared, floating-point values by their bits, and the other columns are NULL, as in a
    * collected feed. With the feed, whether it has any row. `None` when the earlier snapshot is of another table or can
    * no longer be read, or a compared column changed its name or type or can't be compared as a set.
    */
  def replaced(
      spark: SparkSession,
      batch: CdfChangeBatch,
      end: Snapshot,
      source: => DataFrame,
      columns: String => Option[Set[String]],
      priorId: String
  ): Option[(AgedCdf.Feed, Boolean)] = {
    val name  = batch.baseTable
    val start = batch.startVersionExclusive
    val log   = end.deltaLog
    val conf  = spark.sessionState.conf
    if (start < 0L || end.version != batch.endVersionInclusive || conf.ignoreMissingFiles || conf.ignoreCorruptFiles)
      return None
    val prior =
      try StatementSnapshots.at(log, start)
      catch { case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) => return None }
    if (prior.version != start || prior.metadata.id != priorId) return None
    val first    = start + 1L
    val schema   = CollectedChangeFeed(end, first, spark.sqlContext).schema
    val compared = AgedCdf.compared(prior, schema, columns(name)).getOrElse(return None)
    def rows(snapshot: Snapshot): DataFrame = {
      val all =
        StreamingDatasetAccess.ofRows(spark, LogicalRelation(log.createRelation(Nil, Some(snapshot), None, true)))
      CdfCreateSnapshots.verifyRead(all, name, log.dataPath.toString, snapshot.metadata.id, snapshot.version)
      // A view that reads no column of the input still counts its rows.
      if (compared.isEmpty) all.select(lit(true).as("openivm_row"))
      else all.select(compared.map(f => col(AgedCdf.quote(f.name))): _*)
    }
    val (was, now) = (rows(prior), rows(end))
    val changes = FloatingPointBits
      .exceptAll(was, now)
      .withColumn("_change_type", lit("delete"))
      .unionByName(FloatingPointBits.exceptAll(now, was).withColumn("_change_type", lit("insert")))
    val committed = new java.sql.Timestamp(end.timestamp)
    val shaped = changes.select(schema.fields.toSeq.map { field =>
      val value = field.name match {
        case "_change_type"                            => col("_change_type")
        case "_commit_version"                         => lit(end.version)
        case "_commit_timestamp"                       => lit(committed)
        case other if compared.exists(_.name == other) => col(AgedCdf.quote(other))
        case _                                         => lit(null)
      }
      value.cast(field.dataType).as(field.name, field.metadata)
    }: _*)
    if (shaped.queryExecution.withCachedData.collectWithSubqueries { case _: InMemoryRelation => true }.nonEmpty)
      return None
    val detached =
      try detach(shaped)
      catch { case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) => return None }
    val ordinary = CollectedChangeFeed.read(spark, name, first, end, Some(detached))
    Some(new AgedCdf.Feed(end, detached, ordinary, source, replacementDiff = true) -> detached.head(1).nonEmpty)
  }
}

private[commands] object AgedCdf {
  private val Metadata = Seq("_change_type", "_commit_version", "_commit_timestamp")
  type Feeds = Map[CdfChangeBatch, Feed]

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"

  /** The data columns of a change feed with `schema` that the difference of an input's rows since the snapshot `prior`
    * compares: those `read`, or every one when it is `None`, each still in `prior` with its type. `None` when one of
    * them isn't, set operations can't compare one, or `prior` has another number of columns than a reader of every
    * column reads.
    */
  private[commands] def compared(
      prior: Snapshot,
      schema: StructType,
      read: Option[Set[String]]
  ): Option[Seq[StructField]] = {
    val data     = schema.fields.toSeq.filterNot(f => Metadata.contains(f.name))
    val compared = data.filter(f => read.forall(_(f.name.toLowerCase(Locale.ROOT))))
    def kept(field: StructField): Boolean =
      prior.schema.fields.filter(_.name.equalsIgnoreCase(field.name)) match {
        case Array(earlier) => DataType.equalsIgnoreNullability(earlier.dataType, field.dataType)
        case _              => false
      }
    if (
      !compared.forall(f => kept(f) && DeltaInputs.setComparable(f.dataType)) ||
      (read.isEmpty && prior.schema.length != data.length)
    ) None
    else Some(compared)
  }

  /** Whether [[AgedCdf.replaced]] can read the range of an input since `start`, whose snapshot then has the table ID
    * `priorId`, through `end` as the difference of its rows, reading its `read` columns.
    */
  private[commands] def comparable(
      spark: SparkSession,
      start: Long,
      priorId: String,
      end: Snapshot,
      read: Option[Set[String]]
  ): Boolean = {
    val conf = spark.sessionState.conf
    start >= 0L && end.version > start && !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles &&
    scala.util
      .Try {
        val prior = StatementSnapshots.at(end.deltaLog, start)
        prior.version == start && prior.metadata.id == priorId &&
        compared(prior, CollectedChangeFeed(end, start + 1L, spark.sqlContext).schema, read).nonEmpty
      }
      .getOrElse(false)
  }

  final class Feed(
      end: Snapshot,
      raw: DataFrame,
      ordinary: DataFrame,
      input: DataFrame,
      val replacementDiff: Boolean = false
  ) {
    def physical(source: CdfCreateSnapshots.Source, byteExact: Boolean): DataFrame = {
      require(
        source.version == end.version && source.tableId == end.metadata.id &&
          MvCommandHelper.normalizeDeltaPath(new Path(source.dataPath)) == MvCommandHelper.normalizeDeltaPath(
            end.deltaLog.dataPath
          ),
        s"Source '${source.name}' no longer matches staged CDF"
      )
      if (byteExact) raw else ordinary
    }

    def rows(byteExact: Boolean): DataFrame = {
      val frame = if (byteExact) raw else ordinary
      val plan  = input.queryExecution.analyzed
      if (MvProjectionSource.projection(plan).isEmpty) frame
      else MvProjectionSource.project(frame, input.schema, Metadata, MvProjectionSource.outputNames(plan))
    }
  }
}
