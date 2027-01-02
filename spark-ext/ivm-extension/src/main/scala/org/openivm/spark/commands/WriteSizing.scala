package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{And, Expression, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  Filter,
  Generate,
  InsertIntoStatement,
  Join,
  LeafNode,
  LogicalPlan,
  MergeIntoTable,
  OverwriteByExpression,
  Project,
  RepartitionOperation,
  Sort,
  SubqueryAlias,
  Union,
  View,
  Window,
  WithCTE
}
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

  // The subquery [[sizedSql]] sizes, which a statement then writes on its writers.
  private val SizedAlias = "openivm_sized"

  private def targetBytes(spark: SparkSession): BigInt =
    BigInt(spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE).max(1L))

  /** The writers of a result of `bytes`. */
  def writers(spark: SparkSession, bytes: BigInt): Int = {
    val target = targetBytes(spark)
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

  def append(rows: DataFrame, path: String): Unit = {
    val spark  = rows.sparkSession
    val output = sized(rows, rows.queryExecution.optimizedPlan.stats.sizeInBytes, computed = false)
    // Retained CDF scans can have no usable estimate. Bin the actual output instead of inheriting every scan task.
    val overrides = if (output eq rows) sliceConf(spark) else Map.empty[String, String]
    MvCommandHelper.withSessionConf(spark, overrides) {
      output.write.format("delta").mode("append").save(path)
    }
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

  /** `rows`, a computed result of `count` rows, on the [[writers]] of the bytes that many rows of its columns hold. */
  def measured(rows: DataFrame, count: BigInt): DataFrame =
    sized(rows, count * EstimationUtils.getSizePerRow(rows.queryExecution.analyzed.output), computed = true)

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
  def mergeConf(spark: SparkSession, view: => DataFrame, sourceBytes: BigInt): Map[String, String] =
    try {
      if (spark.sessionState.conf.numShufflePartitions <= 1) Map.empty
      else if (writers(spark, view.queryExecution.optimizedPlan.stats.sizeInBytes + sourceBytes.max(BigInt(0))) <= 1)
        Map(SQLConf.SHUFFLE_PARTITIONS.key -> "1")
      else optimizedWrite(spark)
    } catch { case NonFatal(_) => Map.empty }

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
  def sliceConf(spark: SparkSession): Map[String, String] = {
    def enabled(key: String): Boolean = spark.conf.getOption(key).exists(_.equalsIgnoreCase("true"))
    // Full native execution cannot pass Gluten's columnar batches through Delta's optimized writer.
    def fullNative =
      enabled("spark.native.enabled") && enabled("spark.gluten.enabled") && !enabled(
        "spark.gluten.sql.columnar.scanOnly"
      )
    if (spark.sessionState.conf.numShufflePartitions <= 1 || fullNative) Map.empty else optimizedWrite(spark)
  }

  /** The settings of a load that writes all rows of `plan` to a table of these properties. Optimized write shuffles
    * every row once more to bin it by bytes, so a load whose files are large enough without it goes without: one that
    * reads at least a quarter of the target file size for each shuffle partition and keeps the rows it reads.
    */
  def loadConf(spark: SparkSession, properties: Map[String, String], plan: => LogicalPlan): Map[String, String] =
    if (properties.keys.exists(_.equalsIgnoreCase("delta.autoOptimize.optimizeWrite"))) Map.empty
    else {
      val sizing = sliceConf(spark)
      def large =
        try keptBytes(plan) * 4 >= targetBytes(spark) * spark.sessionState.conf.numShufflePartitions
        catch { case NonFatal(_) => false }
      if (sizing.isEmpty || large) Map.empty else sizing
    }

  // Estimate the load from its analyzed scans. Count a CTE once per reference, without expanding its
  // definition at each use, and keep byte binning where a filter or an aggregate can shrink the result.
  private def keptBytes(plan: LogicalPlan, ctes: Map[Long, BigInt] = Map.empty): BigInt = plan match {
    case w: WithCTE =>
      val sizes = w.cteDefs.foldLeft(ctes) { (known, c) => known.updated(c.id, keptBytes(c.child, known)) }
      keptBytes(w.plan, sizes)
    case ref: CTERelationRef => ctes.getOrElse(ref.cteId, BigInt(0))
    case Filter(condition, child) if conjuncts(condition).forall(_.isInstanceOf[IsNotNull]) => keptBytes(child, ctes)
    case Join(left, right, Inner | LeftOuter | RightOuter | FullOuter, _, _) =>
      keptBytes(left, ctes).max(keptBytes(right, ctes))
    case union: Union => union.children.map(keptBytes(_, ctes)).sum
    case kept @ (_: Project | _: Window | _: Sort | _: SubqueryAlias | _: RepartitionOperation | _: Generate |
        _: View) =>
      keptBytes(kept.children.head, ctes)
    case leaf: LeafNode =>
      val bytes = leaf.stats.sizeInBytes
      if (bytes < leaf.conf.defaultSizeInBytes) bytes else BigInt(0)
    case _ => BigInt(0)
  }

  private def conjuncts(condition: Expression): Seq[Expression] = condition match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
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
