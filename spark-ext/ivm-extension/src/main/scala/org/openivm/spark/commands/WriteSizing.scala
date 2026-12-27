package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{InsertIntoStatement, MergeIntoTable, OverwriteByExpression}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.FeatureGate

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

  /** The Parquet setting of a row group's size, which a write's Hadoop configuration takes from the session and,
    * over it, from the table's properties.
    */
  val RowGroupSize: String = "parquet.block.size"

  /** The row-group size [[FeatureGate.writeRowGroupBytes]] sets, for a write's session. */
  def rowGroups(spark: SparkSession): Map[String, String] = {
    val bytes = FeatureGate.writeRowGroupBytes(spark)
    if (bytes <= 0L) Map.empty else Map(RowGroupSize -> bytes.toString)
  }

  /** The row-group size of a view's table created with `properties`, unless they name one. */
  def rowGroupProperties(spark: SparkSession, properties: Map[String, String]): Map[String, String] =
    if (properties.keys.exists(_.equalsIgnoreCase(RowGroupSize))) Map.empty else rowGroups(spark)

  // The subquery [[sizedSql]] sizes, which a statement then writes on its writers.
  private val SizedAlias = "openivm_sized"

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
        s"SELECT /*+ $hint($n) */ * FROM ($query) $SizedAlias"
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
        Map(SQLConf.SHUFFLE_PARTITIONS.key -> "1") ++ rowGroups(spark)
      else optimizedWrite(spark)
    } catch { case NonFatal(_) => Map.empty }

  /** The settings for an initial load or a clock-window refresh that replaces the whole view.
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

  /** The settings of a refresh statement `sql`. An `INSERT INTO`, a keyed `INSERT ... REPLACE WHERE` or a `MERGE INTO`
    * writes its rows in whatever partitions its plan ends with, every shuffle partition where AQE coalesces none,
    * however few they are: the rows a window's suffix appends, the keys a ranked view replaces, or a `MERGE` that joins
    * its source to the view and rewrites the files it touches. It writes through optimized write instead, binned by its
    * bytes. Any other statement, a replacement of the whole table and a statement [[sizedSql]] sized keep the session's
    * settings.
    */
  def statementConf(spark: SparkSession, sql: String): Map[String, String] =
    if (spark.sessionState.conf.numShufflePartitions <= 1 || sql.contains(SizedAlias) || !shuffledWrite(spark, sql))
      Map.empty
    else optimizedWrite(spark)

  private def shuffledWrite(spark: SparkSession, sql: String): Boolean =
    try
      spark.sessionState.sqlParser.parsePlan(sql).exists {
        case insert: InsertIntoStatement    => !insert.overwrite
        case replace: OverwriteByExpression => replace.deleteExpr != Literal.TrueLiteral
        case _: MergeIntoTable              => true
        case _                              => false
      }
    catch {
      case NonFatal(_) =>
        val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
        (upper.startsWith("INSERT INTO") || upper.startsWith("MERGE INTO")) &&
        !upper.matches("(?s).*REPLACE WHERE\\s+TRUE\\b.*")
    }

  /** The settings of a keyed overwrite (`replaceWhere`) of rows nothing sized by their bytes. CompactCdfWrite sizes
    * such a slice from its inputs' Delta checksums, which Delta 3.2 doesn't write, and only while those inputs fit one
    * partition (`spark.sql.files.maxPartitionBytes`), so a slice of a larger input keeps the partitions its plan ends
    * with, every shuffle partition where AQE coalesces none. It writes through optimized write instead, binned by its
    * bytes.
    */
  def sliceConf(spark: SparkSession): Map[String, String] =
    if (spark.sessionState.conf.numShufflePartitions <= 1) Map.empty else optimizedWrite(spark)

  /** Delta's optimized write, binning by bytes to the size auto compaction targets unless the session sets its own
    * bins.
    */
  def optimizedWrite(spark: SparkSession): Map[String, String] = {
    val conf = spark.sessionState.conf
    val bins = DeltaSQLConf.DELTA_OPTIMIZE_WRITE_BIN_SIZE.key
    val mib  = 1024L * 1024L
    val size = (conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE).max(1L) + mib - 1) / mib
    Map(OptimizedWrite -> "true") ++ (if (conf.contains(bins)) Map.empty[String, String]
                                      else Map(bins -> size.toString)) ++ rowGroups(spark)
  }
}
