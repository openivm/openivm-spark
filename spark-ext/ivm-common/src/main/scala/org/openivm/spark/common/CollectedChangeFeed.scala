package org.openivm.spark.common

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext, SparkSession}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, Filter, PrunedFilteredScan}
import org.apache.spark.sql.types.StructType

import scala.util.control.NonFatal

/** The change feed of a collected Delta snapshot, from version `start` through `end.version`.
  *
  * An engine may plan the `delta` source's bounded `readChangeFeed` read through its own relation, or
  * bind a later schema than the one collected. This scan takes the log, both versions and the read
  * schema from the snapshot that set the range. Rows decode through JVM rows, as they do in Delta's
  * own change-feed relation, so their text matches that relation's other readers.
  */
private[spark] final case class CollectedChangeFeed(end: Snapshot, start: Long, sqlContext: SQLContext)
    extends BaseRelation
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

  override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] = {
    // The scan binds its file-read settings here, so check again in case they changed after `read`.
    CollectedChangeFeed.requireStrictFileReads(sqlContext.sparkSession)
    CDCReader
      .changesToBatchDF(end.deltaLog, start, end.version, sqlContext.sparkSession, readSchemaSnapshot = Some(end))
      .select(requiredColumns.toSeq.map(name => col(s"`${name.replace("`", "``")}`")): _*)
      .rdd
  }
}

private[spark] object CollectedChangeFeed {

  /** Delta's change-feed scan follows the session's file-read settings, not read options, so a lenient session
    * would skip a missing or corrupt file and return only part of the collected range.
    */
  private def requireStrictFileReads(spark: SparkSession): Unit =
    require(
      Seq(spark.sessionState.conf, SQLConf.get).forall(conf => !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles),
      "Collected CDF requires strict file reads; disable spark.sql.files.ignoreCorruptFiles and " +
        "spark.sql.files.ignoreMissingFiles"
    )

  /** The collected range of `source`. Refuses a table replaced, or with a schema changed, after collection. */
  def read(spark: SparkSession, source: String, start: Long, end: Snapshot): DataFrame = {
    requireStrictFileReads(spark)
    val head = end.deltaLog.update()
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
    StreamingDatasetAccess.ofRows(spark, LogicalRelation(CollectedChangeFeed(end, start, spark.sqlContext)))
  }
}
