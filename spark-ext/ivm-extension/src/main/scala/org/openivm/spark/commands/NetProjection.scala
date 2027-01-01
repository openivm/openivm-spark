package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Cast, ReplicateRows}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Generate, LogicalPlan}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, coalesce, count, first, instr, lit, max, min, raise_error, sum, when}
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}
import org.apache.spark.sql.types.{DataType, LongType, StringType}
import org.openivm.spark.common.{DeltaCommitClassifier, DeltaPaths}

import scala.util.control.NonFatal

/** Consolidate signed change rows after applying the view's projections and
  * filters. Identical projected rows cancel even across a parent overwrite.
  */
private[commands] object NetProjection {
  import DistinctPresence.{quote, SignColumn}

  def changeWeight: org.apache.spark.sql.Column = {
    val kind = col("_change_type")
    when(kind.isin("insert", "update_postimage"), lit(1))
      .when(kind.isin("delete", "update_preimage"), lit(-1))
      .otherwise(raise_error(lit("Unexpected CDF row in signed projection")))
  }

  def signed(
      spark: SparkSession,
      input: LogicalPlan,
      sources: Seq[String],
      read: String => DataFrame,
      supported: DataType => Boolean = CdfNetChangeGrouping.lossless
  ): Option[DataFrame] = {
    val names = input.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
    if (
      names.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
      !input.output.forall(a => supported(a.dataType)) ||
      MvDeterminism.varyingExpressions(input).nonEmpty ||
      input.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
    ) return None

    def changes(source: String): DataFrame = {
      val rows = read(source)
      require(!rows.columns.exists(_.equalsIgnoreCase(SignColumn)))
      rows.withColumn(SignColumn, changeWeight)
    }
    AppendOnlyProjection.signedProjection(spark, input, sources, requireLosslessInput = false, Some(changes))
  }

  def consolidateChanges(rows: DataFrame, observe: Long => Unit): DataFrame =
    consolidated(CompactCdfWrite.forGrouping(rows, observe))

  def consolidated(rows: DataFrame): DataFrame = {
    val fields = rows.schema.fields.toSeq.filterNot(_.name == SignColumn)
    val weight = coalesce(sum(col(SignColumn)), raise_error(lit("Invalid net row count")))
    // SQL grouping equates the signs of zero and normalizes NaN payloads.
    // Group on the raw bits and keep one original value per exact group.
    val floats = fields.filterNot(f => CdfNetChangeGrouping.lossless(f.dataType))
    val keys = fields.zipWithIndex.map { case (field, i) =>
      val key = CdfNetChangeGrouping.key(field)
      if (CdfNetChangeGrouping.lossless(field.dataType)) key else key.as(s"openivm_float_bits_$i")
    }
    val representatives = floats.map(f => first(col(quote(f.name))).as(f.name))
    val net = rows.groupBy(keys: _*).agg(weight.as(SignColumn), representatives: _*).filter(col(SignColumn) =!= 0)
    if (floats.isEmpty) net
    else net.select((fields.map(f => col(quote(f.name))) :+ col(SignColumn)): _*)
  }

  private val Replacement = 0xfffd.toChar.toString

  /** `rows` without the change rows of each value of `columns` whose inserted and deleted images balance. A reader of
    * only those columns sees no change to such a value, yet each of its rows would still name a key to repair (#544).
    * Every other row stays as it is, with its change type. Floating-point values compare by their bits. A reader that
    * rebuilt a string from malformed UTF-8 wrote U+FFFD over bytes the images need not share, so a value holding
    * U+FFFD always stays. Without a change type, or with a column it cannot compare exactly, `rows` stays whole.
    */
  def withoutCancelledImages(rows: DataFrame, columns: Seq[String], packed: Long => Unit = _ => ()): DataFrame =
    if (!rows.columns.contains("_change_type")) rows
    else balanceImages(rows, columns, changeWeight, Some(packed))

  def withoutCancelledSignedImages(rows: DataFrame, columns: Seq[String]): DataFrame =
    if (!rows.columns.contains(SignColumn)) rows
    else
      balanceImages(
        rows,
        columns,
        coalesce(col(SignColumn).cast("decimal(38,0)"), raise_error(lit("Invalid signed change image"))),
        None
      )

  private def balanceImages(
      rows: DataFrame,
      columns: Seq[String],
      weight: Column,
      pack: Option[Long => Unit]
  ): DataFrame = {
    val names  = columns.map(_.toLowerCase(java.util.Locale.ROOT)).distinct
    val fields = names.flatMap(n => rows.schema.fields.find(_.name.toLowerCase(java.util.Locale.ROOT) == n))
    if (
      names.isEmpty || fields.size != names.size ||
      !fields.forall(f => CdfNetChangeGrouping.supports(f.dataType))
    ) rows
    else {
      val net = Iterator
        .from(0)
        .map(i => s"openivm_image_net_$i")
        .find(n => !rows.columns.exists(_.equalsIgnoreCase(n)))
        .get
      val rebuilt = fields.collect {
        case f if f.dataType == StringType => coalesce(instr(col(quote(f.name)), Replacement) > 0, lit(false))
      }
      val balance = sum(weight).over(Window.partitionBy(fields.map(CdfNetChangeGrouping.key): _*))
      // A tiny local change feed fits in one scan. Put the coalesce below the
      // partitioned sum. Keep arbitrary signed weights on their original plan.
      val input = pack
        .filter(_ => rows.sparkSession.sparkContext.isLocal)
        .fold(rows)(observe => CompactCdfWrite.forGrouping(rows, observe))
      input.withColumn(net, balance).where(rebuilt.foldLeft(col(net) =!= 0)(_ || _)).drop(net)
    }
  }

  def signedChanges(
      spark: SparkSession,
      query: => LogicalPlan,
      source: String,
      path: String,
      read: => DataFrame
  ): Option[DataFrame] = try {
    val plan   = InlineCTE(alwaysInline = true)(query)
    val target = DeltaPaths.reader(spark).load(path)
    if (
      plan.exists(_.isInstanceOf[Generate]) ||
      target.schema.fields.map(f => f.name -> f.dataType).toSeq != plan.output.map(a => a.name -> a.dataType)
    )
      None
    else signed(spark, plan, Seq(source), _ => read, CdfNetChangeGrouping.supports)
  } catch { case NonFatal(_) => None }

  def images(net: DataFrame): DataFrame = {
    val weight = col(SignColumn)
    val data   = net.schema.fieldNames.toSeq.filterNot(_ == SignColumn).map(n => col(quote(n)))
    expand(
      net.select(
        data ++ Seq(
          when(weight > 0L, lit("insert")).otherwise(lit("delete")).as("_change_type"),
          org.apache.spark.sql.functions.abs(weight).as(SignColumn)
        ): _*
      )
    )
  }

  // Spark's EXCEPT ALL generator. Avoid materializing an array of row indices.
  private[commands] def expand(rows: DataFrame): DataFrame = {
    val input     = rows.queryExecution.analyzed
    val fields    = input.output.dropRight(1)
    val generator = ReplicateRows(Cast(input.output.last, LongType) +: fields)
    val output    = Generate(generator, input.output.indices, outer = false, None, fields.map(_.newInstance()), input)
    StreamingDatasetAccess.ofRows(rows.sparkSession, output)
  }

  def replacement(current: DataFrame, changes: DataFrame, observe: Long => Unit = _ => ()): DataFrame = {
    val weight = col(SignColumn)
    val next   = consolidateChanges(current.withColumn(SignColumn, lit(1L)).unionByName(changes), observe)
    expand(
      next.where(
        when(weight > 0 && weight <= Long.MaxValue, lit(true))
          .otherwise(raise_error(lit("Invalid signed projection multiplicity")))
      )
    )
  }

  private val CachedPlanPartitioningKey = "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning"

  // Spark 4.1 caches without AQE final-stage coalescing unless the persisting session allows it.
  // Persist the same analyzed plan through a clone that allows it; the shared cache entry still
  // serves `rows`, and the caller's session (including an explicit setting) is left untouched.
  private[commands] def cacheWithAdaptivePartitioning(rows: DataFrame): DataFrame = {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if (conf.contains(CachedPlanPartitioningKey) || conf.getConfString(CachedPlanPartitioningKey) == "true")
      rows.persist()
    else {
      SparkSessionAccess.withIsolatedSession(spark) { isolated =>
        isolated.conf.set(CachedPlanPartitioningKey, "true")
        StreamingDatasetAccess.ofRows(isolated, rows.queryExecution.analyzed).persist()
      }
      rows
    }
  }

  /** Caches `rows` so that a few rows cost their readers a few tasks, and returns the cached rows: read and release
    * those.
    *
    * Spark 3 never merges the partitions of a cached plan's last shuffle, whatever the session allows, so a cache of a
    * handful of rows holds `spark.sql.shuffle.partitions` blocks and each reader runs that many tasks. There the rows
    * are planned as an ordinary query first, which adaptive execution merges, and the cache holds its output.
    */
  private[commands] def narrowCache(rows: DataFrame): DataFrame = {
    val spark = rows.sparkSession
    if (spark.version.startsWith("3.") && spark.sessionState.conf.adaptiveExecutionEnabled)
      StreamingDatasetAccess.fromInternalRows(spark, SparkSessionAccess.internalRows(rows), rows.schema).persist()
    else cacheWithAdaptivePartitioning(rows)
  }

  /** [[narrowCache]] for the temp view `view`, which then reads the cached rows. */
  private[commands] def narrowCacheView(spark: SparkSession, view: String, global: Boolean = false): Unit = {
    val rows = spark.table((if (global) "global_temp." else "") + "`" + view.replace("`", "``") + "`")
    val held = narrowCache(rows)
    if (held ne rows) {
      if (global) held.createOrReplaceGlobalTempView(view) else held.createOrReplaceTempView(view)
    }
  }

  /** [[narrowCache]] for `rows`, registered as the temp view `view`, which then reads the cached rows. Returns the
    * rows to release.
    */
  private[commands] def narrowCacheOf(view: String, rows: DataFrame): DataFrame = {
    val held = narrowCache(rows)
    if (held ne rows) held.createOrReplaceTempView(view)
    held
  }

  def write(
      rows: DataFrame,
      target: String,
      path: String,
      version: Long,
      projectedSnapshot: => Option[DataFrame] = None,
      output: Option[MvStateLag.ProjectionTarget] = None
  )(
      bounded: (DataFrame, Long) => Option[String]
  ): Unit = {
    val spark  = rows.sparkSession
    val net    = narrowCache(rows)
    val weight = col(SignColumn)
    try {
      val stats = net.agg(min(weight), max(weight), count(lit(1))).head()
      if (stats.isNullAt(0)) return
      def commit(dml: => Unit): Unit = output.fold(dml)(_.write(dml))
      val positive                   = net.filter(weight > 0)
      val inserts = if (stats.getDecimal(1).longValueExact() > 1) expand(positive) else positive.drop(SignColumn)
      // The cached net keeps every shuffle partition when AQE may not change a cached plan's partitioning, so its
      // appends are sized by the rows it counted (WriteSizing).
      if (stats.getDecimal(0).longValueExact() >= 0) {
        val bytes = BigInt(stats.getLong(2)) * EstimationUtils.getSizePerRow(inserts.queryExecution.analyzed.output)
        commit { DeltaPaths.writer(WriteSizing.sized(inserts, bytes, computed = true)).mode("append").save(path) }
      } else {
        lazy val old = DeltaPaths.reader(spark).option("versionAsOf", version).load(path)
        def affected(keys: DataFrame): DataFrame = {
          val matches =
            old.columns.map(name => col("t." + quote(name)).eqNullSafe(col("d." + quote(name)))).reduce(_ && _)
          old.as("t").join(keys.as("d"), matches, "left_semi")
        }
        bounded(net.drop(SignColumn), stats.getLong(2)) match {
          case Some(filter) =>
            // A locked parent already stores the new bag. Restrict its
            // projection to the very same buckets as the overwrite, including
            // collisions. This avoids regrouping the old target plus the net.
            val next = projectedSnapshot.fold(replacement(old.where(filter), net))(_.where(filter))
            commit {
              DeltaPaths
                .writer(WriteSizing.sized(next, next.queryExecution.optimizedPlan.stats.sizeInBytes, computed = false))
                .mode("overwrite")
                .option("replaceWhere", filter)
                .option(
                  "userMetadata",
                  DeltaCommitClassifier.tagged(net.sparkSession, DeltaCommitClassifier.WindowCdfCommit)
                )
                .save(path)
            }
          case None if old.schema.fields.exists(f => !CdfNetChangeGrouping.lossless(f.dataType)) =>
            // A SQL match can include both signs of zero. Replace every row in
            // the affected SQL groups, with multiplicities computed by bits.
            val keys    = net.drop(SignColumn).distinct()
            val current = affected(keys)
            commit { WindowActiveKeys.replaceKeys(target, keys, replacement(current, net)) }
          case None =>
            // Wide change sets stay relational.
            val neg       = net.filter(weight < 0).withColumn(SignColumn, -weight)
            val keys      = neg.drop(SignColumn)
            val survivors = affected(keys).exceptAll(expand(neg))
            commit { WindowActiveKeys.replaceKeys(target, keys, survivors.union(inserts)) }
        }
      }
    } finally net.unpersist()
  }
}
