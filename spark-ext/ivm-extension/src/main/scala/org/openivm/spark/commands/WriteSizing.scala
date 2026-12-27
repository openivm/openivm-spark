package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.storage.StorageLevel

import scala.util.control.NonFatal

/** The files a refresh writes: one per target file of its bytes, at least one, on any master.
  *
  * The target is the file size Delta's auto compaction writes, `spark.databricks.delta.autoCompact.maxFileSize`. A
  * write takes the partitions of the rows it writes. A result the refresh cached or staged keeps every shuffle
  * partition when AQE may not change a cached plan's partitioning
  * (`spark.sql.optimizer.canChangeCachedPlanOutputPartitioning=false`), and a scan keeps one per file it reads, so
  * without sizing each becomes a file however few its rows.
  */
private[commands] object WriteSizing {

  val OptimizedWrite: String = DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key

  /** The writers of a result of `bytes`. */
  def writers(spark: SparkSession, bytes: BigInt): Int = {
    val target = BigInt(spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE).max(1L))
    ((bytes.max(BigInt(0)) + target - 1) / target).max(BigInt(1)).min(BigInt(Int.MaxValue)).toInt
  }

  /** `rows`, a result of `bytes`, on its [[writers]]. A `computed` result, or a small one, only regroups its
    * partitions. A larger one still to compute is redistributed instead, so the stage that computes it keeps its
    * parallelism. A result with as many writers as shuffle partitions is left as it is.
    */
  def sized(rows: DataFrame, bytes: BigInt, computed: Boolean): DataFrame = {
    val conf = rows.sparkSession.sessionState.conf
    val n    = writers(rows.sparkSession, bytes)
    if (n >= conf.numShufflePartitions) rows
    else if (computed || bytes <= conf.filesOpenCostInBytes) rows.coalesce(n)
    else rows.repartition(n)
  }

  /** `rows` and its bytes: a cached result counted and regrouped onto its [[writers]], or any other `rows` as it is,
    * with none. Counting builds the cache that reading it would build anyway, on all of its partitions, so the
    * regrouping takes no parallelism from it.
    */
  def cachedSized(rows: DataFrame): (DataFrame, BigInt) =
    if (rows.sparkSession.sessionState.conf.numShufflePartitions <= 1 || rows.storageLevel == StorageLevel.NONE)
      (rows, BigInt(0))
    else {
      val bytes = BigInt(rows.count()) * EstimationUtils.getSizePerRow(rows.queryExecution.analyzed.output)
      (sized(rows, bytes, computed = true), bytes)
    }

  /** `query`, a SELECT of rows to write, sized by its plan's estimate as [[sized]] sizes a result still to compute. */
  def sizedSql(spark: SparkSession, query: String): String =
    try {
      val conf  = spark.sessionState.conf
      val bytes = spark.sql(query).queryExecution.optimizedPlan.stats.sizeInBytes
      val n     = writers(spark, bytes)
      if (n >= conf.numShufflePartitions) query
      else {
        val hint = if (bytes <= conf.filesOpenCostInBytes) "COALESCE" else "REPARTITION"
        s"SELECT /*+ $hint($n) */ * FROM ($query) openivm_sized"
      }
    } catch { case NonFatal(_) => query }

  /** The settings of a MERGE of a source of `sourceBytes` into `view`.
    *
    * A MERGE that joins its source to the view's files in a shuffle, as one that copies the files it changes, inserts
    * new keys or reads a view too large to broadcast does, writes a file per partition of that join that holds a row
    * it writes, however few rows change. While the view and the source fit one of [[writers]], the MERGE shuffles
    * into one partition. Otherwise it writes through Delta's optimized write, which bins the rows it writes by their
    * bytes after the join, so a small change into a large view still writes one file and the join keeps its
    * parallelism.
    */
  def mergeConf(view: => DataFrame, sourceBytes: BigInt): Map[String, String] =
    try {
      val frame = view
      val spark = frame.sparkSession
      if (spark.sessionState.conf.numShufflePartitions <= 1) Map.empty
      else if (writers(spark, frame.queryExecution.optimizedPlan.stats.sizeInBytes + sourceBytes.max(BigInt(0))) <= 1)
        Map(SQLConf.SHUFFLE_PARTITIONS.key -> "1")
      else optimizedWrite(spark)
    } catch { case NonFatal(_) => Map.empty }

  /** The settings of a CREATE's initial load into a table of `properties`.
    *
    * A load writes a file per partition of its plan, one per shuffle partition or per file it reads, however small,
    * and the view's first refresh in a later driver compacts them. With more than one shuffle partition the load
    * writes through Delta's optimized write instead, binned by its bytes. A table that sets optimized write itself
    * keeps its own setting.
    */
  def loadConf(spark: SparkSession, properties: Map[String, String]): Map[String, String] =
    if (
      spark.sessionState.conf.numShufflePartitions <= 1 ||
      properties.keys.exists(_.equalsIgnoreCase("delta.autoOptimize.optimizeWrite"))
    ) Map.empty
    else optimizedWrite(spark)

  /** The settings of a refresh statement `sql`. A keyed `INSERT ... REPLACE WHERE` writes the rows of the keys it
    * replaces in whatever partitions its plan ends with, and a staged or cached input keeps every shuffle partition
    * where AQE may not coalesce it, so it writes through optimized write, binned by its bytes. Any other statement, and
    * a replacement of the whole table, keeps the session's settings.
    */
  def replaceConf(spark: SparkSession, sql: String): Map[String, String] = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    if (
      spark.sessionState.conf.numShufflePartitions <= 1 || !upper.startsWith("INSERT INTO") ||
      !upper.contains("REPLACE WHERE") || upper.matches("(?s).*REPLACE WHERE\\s+TRUE\\b.*")
    ) Map.empty
    else optimizedWrite(spark)
  }

  /** Delta's optimized write, binning by bytes to the size auto compaction targets unless the session sets its own
    * bins.
    */
  def optimizedWrite(spark: SparkSession): Map[String, String] = {
    val conf = spark.sessionState.conf
    val bins = DeltaSQLConf.DELTA_OPTIMIZE_WRITE_BIN_SIZE.key
    val mib  = 1024L * 1024L
    val size = (conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE).max(1L) + mib - 1) / mib
    Map(OptimizedWrite -> "true") ++ (if (conf.contains(bins)) Map.empty[String, String]
                                      else Map(bins -> size.toString))
  }
}
