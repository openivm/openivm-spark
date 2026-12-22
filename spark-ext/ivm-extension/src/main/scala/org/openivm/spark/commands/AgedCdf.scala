package org.openivm.spark.commands

import java.util.Locale

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangeBatch,
  CollectedChangeFeed,
  DeltaTableVersion,
  MvProjectionSource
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

  def detach(rows: DataFrame): DataFrame = {
    requireDirect(rows)
    val spark     = rows.sparkSession
    val execution = rows.queryExecution
    SQLExecution.withNewExecutionId(execution, Some("openivm_aged_cdf")) {
      val data = execution.toRdd.map(_.copy()).persist(StorageLevel.DISK_ONLY).localCheckpoint()
      staged += data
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
}

private[commands] object AgedCdf {
  private val Metadata = Seq("_change_type", "_commit_version", "_commit_timestamp")
  type Feeds = Map[CdfChangeBatch, Feed]

  final class Feed(end: Snapshot, raw: DataFrame, ordinary: DataFrame, input: DataFrame) {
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
