package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Cast, Literal, ReplicateRows}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Generate, LogicalPlan}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, coalesce, count, first, instr, lit, max, min, raise_error, sum, when}
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}
import org.apache.spark.sql.types.{BinaryType, DataType, LongType, StringType, TimestampType}
import org.openivm.spark.common.DeltaCommitClassifier

import scala.util.control.NonFatal

/** Consolidate signed change rows after applying the view's projections and
  * filters. Identical projected rows cancel even across a parent overwrite.
  */
private[commands] object NetProjection {
  import DistinctPresence.{quote, SignColumn}

  // Delta writes empty partition strings as NULL. Normalize outputs, never inputs to GROUP BY.
  def storedPartitions(rows: DataFrame, partitions: Set[String]): DataFrame =
    partitions.foldLeft(rows) { (df, name) =>
      val value = col(quote(name))
      df.withColumn(name, when(org.apache.spark.sql.functions.octet_length(value) === 0, lit(null)).otherwise(value))
    }

  def textPartitions(target: Snapshot): Set[String] =
    target.metadata.partitionSchema.fields.collect { case f if f.dataType.isInstanceOf[StringType] => f.name }.toSet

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

  def unusedName(rows: DataFrame, prefix: String): String =
    Iterator.from(0).map(n => s"${prefix}_$n").find(name => !rows.columns.exists(_.equalsIgnoreCase(name))).get

  def consolidated(rows: DataFrame): DataFrame = {
    val fields = rows.schema.fields.toSeq.filterNot(_.name == SignColumn)
    val weight = coalesce(sum(col(SignColumn)), raise_error(lit("Invalid net row count")))
    // SQL grouping equates the signs of zero and normalizes NaN payloads.
    // Group on the raw bits and keep one original value per exact group.
    // spark.sql.retainGroupColumns decides whether Spark adds the grouping columns to the result: name them apart.
    val keys = fields.zipWithIndex.map { case (field, i) =>
      CdfNetChangeGrouping.key(field).as(unusedName(rows, s"openivm_group_$i"))
    }
    val values = fields.map { f =>
      val value = col(quote(f.name))
      if (CdfNetChangeGrouping.lossless(f.dataType)) value else first(value).as(f.name)
    }
    StableGrouping
      .distributed(rows, fields.map(_.name))
      .groupBy(keys: _*)
      .agg(weight.as(SignColumn), values: _*)
      .filter(col(SignColumn) =!= 0)
      .select((fields.map(f => col(quote(f.name))) :+ col(SignColumn)): _*)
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
      !fields.forall(f => f.dataType.isInstanceOf[StringType] || CdfNetChangeGrouping.supports(f.dataType))
    ) rows
    else {
      val net = unusedName(rows, "openivm_image_net")
      val rebuilt = fields.collect {
        case f if f.dataType.isInstanceOf[StringType] =>
          coalesce(instr(col(quote(f.name)).cast(StringType), Replacement) > 0, lit(false))
      }
      // A filter that names every text column is one constraint, and a projection above that renames n of the columns
      // makes Spark keep a copy of it for each of their 2^n subsets. The filter names a flag per few columns instead,
      // computed below the window so that no optimizer rule moves the filter back onto the columns.
      val flags = rebuilt
        .grouped(4)
        .zipWithIndex
        .map { case (terms, i) =>
          unusedName(rows, s"openivm_image_rebuilt_$i") -> terms.reduce(_ || _)
        }
        .toSeq
      // Collation equality may erase a spelling change the view projects.
      val keys = fields.map { f =>
        if (f.dataType.isInstanceOf[StringType] && f.dataType != StringType) col(quote(f.name)).cast(BinaryType)
        else CdfNetChangeGrouping.key(f)
      }
      val balance = sum(weight).over(Window.partitionBy(keys: _*))
      // A tiny local change feed fits in one scan. Put the coalesce below the
      // partitioned sum. Keep arbitrary signed weights on their original plan.
      val input = pack
        .filter(_ => rows.sparkSession.sparkContext.isLocal)
        .fold(rows)(observe => CompactCdfWrite.forGrouping(rows, observe))
      input
        .withColumns(flags.toMap)
        .withColumn(net, balance)
        .where(flags.foldLeft(col(net) =!= 0)((kept, flag) => kept || col(flag._1)))
        .drop(net +: flags.map(_._1): _*)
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
    val target = spark.read.format("delta").load(path)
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
      WideConstraints.planning(rows)(rows.persist())
    else {
      SparkSessionAccess.withIsolatedSession(spark) { isolated =>
        isolated.conf.set(CachedPlanPartitioningKey, "true")
        val shared = StreamingDatasetAccess.ofRows(isolated, rows.queryExecution.analyzed)
        WideConstraints.planning(shared)(shared.persist())
      }
      rows
    }
  }

  // A projected CDF can still describe an exact expired prefix even when the projection
  // dropped keys or collapsed duplicates. Prove the entire signed bag, not just its size.
  private def expiredPrefix(net: DataFrame, old: DataFrame, head: Snapshot, deletes: Long): Option[String] = {
    val spark = net.sparkSession
    val conf  = spark.sessionState.conf
    if (
      conf.ignoreMissingFiles || conf.ignoreCorruptFiles ||
      !conf.getConf(DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_ENABLED) ||
      !ExactTextCdf.losslessGroupLoad(spark, net.drop(SignColumn).queryExecution.analyzed, head)
    ) return None
    val names = old.schema.fields.collect { case f if f.dataType == TimestampType => f.name }.toSeq
    if (names.isEmpty) return None
    val weight = col(SignColumn)
    val stats = names.flatMap { name =>
      val time = org.apache.spark.sql.functions.unix_micros(col(quote(name)))
      Seq(count(when(weight < 0, time)), max(when(weight < 0, time)), min(when(weight > 0, time)))
    }
    val limits = net.agg(sum(when(weight < 0, -weight)), stats: _*).head()
    if (limits.isNullAt(0)) return None
    val copies = limits.getDecimal(0)
    val candidates = names.indices.flatMap { j =>
      val k = 1 + j * 3
      if (
        limits.getLong(k) == deletes && !limits.isNullAt(k + 1) &&
        (limits.isNullAt(k + 2) || limits.getLong(k + 1) < limits.getLong(k + 2))
      )
        ClockDelta.sqlLiteral(Literal(limits.getLong(k + 1), TimestampType)).map(edge => s"${quote(names(j))} <= $edge")
      else None
    }
    if (candidates.isEmpty) return None
    // Reject scattered deletes in a single timestamp-only scan before shuffling any target rows.
    val counts = candidates.map(p => count(when(org.apache.spark.sql.functions.expr(p), lit(1))))
    val sizes  = old.agg(counts.head, counts.tail: _*).head()
    val index  = candidates.indices.find(i => copies.compareTo(java.math.BigDecimal.valueOf(sizes.getLong(i))) == 0)
    RefreshProfile.appendActiveStep(
      "projection_cdf_prefix_counts",
      s"candidates=${counts.size};matched=${index.isDefined}"
    )
    val predicate = candidates(index.getOrElse(return None))
    RefreshProfile.appendActiveStep("projection_cdf_prefix_compare", predicate)
    val prefix = old.where(predicate).withColumn(SignColumn, lit(1L))
    if (consolidated(prefix.unionByName(net.filter(weight < 0))).isEmpty) Some(predicate) else None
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
    val spark = rows.sparkSession
    // The stats choose the write and later reads carry it out, so they must read the same rows. A net that depends on
    // a floating-point sum is kept as first computed; Spark computes any other again the same (#842).
    val detached = if (StableGrouping.varies(rows)) Some(DetachedRows(rows)) else None
    val net      = detached.fold(cacheWithAdaptivePartitioning(rows))(_._1)
    val weight   = col(SignColumn)
    try {
      val stats = net.agg(min(weight), max(weight), count(lit(1)), count(when(weight < 0, lit(1)))).head()
      if (stats.isNullAt(0)) return
      def commit(dml: => Unit): Unit = output.fold(dml)(_.write(dml))
      val positive                   = net.filter(weight > 0)
      val inserts = if (stats.getDecimal(1).longValueExact() > 1) expand(positive) else positive.drop(SignColumn)
      // The net keeps the partitions it was computed or cached in, so its appends are sized by the rows it counted
      // (WriteSizing).
      if (stats.getDecimal(0).longValueExact() >= 0) {
        val bytes = BigInt(stats.getLong(2)) * EstimationUtils.getSizePerRow(inserts.queryExecution.analyzed.output)
        commit { WriteSizing.sized(inserts, bytes, computed = true).write.format("delta").mode("append").save(path) }
      } else {
        lazy val old = spark.read.format("delta").option("versionAsOf", version).load(path)
        def affected(keys: DataFrame): DataFrame = {
          val matches =
            old.columns.map(name => col("t." + quote(name)).eqNullSafe(col("d." + quote(name)))).reduce(_ && _)
          old.as("t").join(keys.as("d"), matches, "left_semi")
        }
        val keys = net.drop(SignColumn)
        bounded(keys, stats.getLong(2)) match {
          case Some(bucket) =>
            val head    = DeltaLog.forTable(spark, new Path(path)).getSnapshotAt(version)
            val current = projectedSnapshot
            // A raw parent can still have empty strings where Delta stored NULL partitions.
            val filter = RemovalScanBounds
              .predicate(keys, head, allowStringPartitions = current.isEmpty)
              .filter(RemovalScanBounds.includesAll(keys, _))
              .map(p => s"($bucket) AND ($p)")
              .filter(_.length <= 1024 * 1024)
              .getOrElse(bucket)
            // A locked parent already stores the new bag. Restrict its
            // projection to the very same buckets as the overwrite, including
            // collisions in the selected slice. This avoids regrouping the old target plus the net.
            val next = current.fold(replacement(old.where(filter), net))(_.where(filter))
            commit {
              WriteSizing
                .sized(next, next.queryExecution.optimizedPlan.stats.sizeInBytes, computed = false)
                .write
                .format("delta")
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
            if (output.nonEmpty) {
              val head = DeltaLog.forTable(spark, new Path(path)).getSnapshotAt(version)
              expiredPrefix(net, old, head, stats.getLong(3)) match {
                case Some(predicate) =>
                  commit { ClockDelta.replaceExpired(head, path, predicate, inserts) }
                  RefreshProfile.appendActiveStep("projection_cdf_range_expiry", predicate)
                  return
                case None => ()
              }
            }
            val neg                          = net.filter(weight < 0).withColumn(SignColumn, -weight)
            val keys                         = neg.drop(SignColumn)
            def incoming(removed: DataFrame) = removed.exceptAll(expand(neg)).union(inserts)
            commit {
              val deletes = stats.getLong(3)
              if (!LocatedReplace.mixed(path, keys, deletes, stats.getLong(2) - deletes, Some(version))(incoming))
                WindowActiveKeys.replaceKeys(target, keys, incoming(affected(keys)))
            }
        }
      }
    } finally
      detached match {
        case Some((_, data)) => data.unpersist()
        case None            => net.unpersist()
      }
  }
}
