package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.functions.{
  abs,
  coalesce,
  col,
  explode,
  first,
  floor,
  greatest,
  lit,
  max,
  octet_length,
  sequence,
  sum,
  try_sum,
  when
}
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType, StringType, StructType}
import org.openivm.spark.common.{
  TempViewSql,
  CdfChangeBatch,
  CdfChangePropagation,
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  MvMetadata
}

/** Refreshes a projection by recomputing it and writing only the rows that differ.
  *
  * A join projection whose sources all change gets one delta term per changed
  * source, each joined to the full other sources. On IVM-DS SF100 the wide
  * LEFT JOIN star views compile to 570-800 KB of refresh SQL: Spark spends
  * 20-35 s planning it and the refresh takes 60-145 s, while recomputing such a
  * view takes 6-10 s. Recomputing it and comparing with the stored rows reads
  * every source and the view once, and writes only the differing rows, so the
  * view stays incremental: rows that did not change are never rewritten.
  *
  * The choice is measured. CREATE records how long the initial load took
  * (the whole query, written in full). A refresh first analyzes the compiled
  * delta SQL; Spark's optimizer and physical planning of that SQL take several
  * times its analysis, and running the planned delta terms and their merges
  * takes at least as long again. When that estimate exceeds the initial load,
  * the recomputation is cheaper and the program is not run.
  */
private[commands] object RecomputeDiff {

  // A commit can land after CDF collection. Neither a changed nor a quiet
  // direct table is protected by the dependency locks. Reuse the same input
  // cut for the measured and the planning-cost branches.
  def atCollectedCut(
      spark: SparkSession,
      meta: MvMetadata,
      view: String,
      plan: LogicalPlan,
      schemas: Map[String, StructType],
      locked: Map[String, CdfChangePropagation.ResolvedSource],
      changes: Map[String, CdfChangeBatch]
  ): LogicalPlan = {
    if (meta.sourceTables.forall(locked.contains)) return plan
    val snapshot = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, plan, locked)
    val live     = CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables)
    val versions = snapshot.sources.map { s =>
      val saved = meta.changeWatermarks.get(s.name).collect { case ChangeWatermark.DeltaVersion(v) => v }
      val start = (live.get(s.name).toSeq ++ saved).max
      val batch = changes.get(s.name)
      val end   = batch.fold(start)(_.endVersionInclusive)
      require(
        s.tracked && start >= 0L && end <= s.version && batch.forall(_.startVersionExclusive == start) &&
          CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, start),
        "Missing collected snapshot for recompute"
      )
      s.name -> end
    }.toMap
    snapshot.atVersions(versions).bind(spark, plan, (_, _) => ())
  }

  /** Milliseconds of the CREATE's data write, stored with the view's metadata. */
  val LoadMsProperty = "_ivm_create_load_ms"

  /** Optimizer and physical planning of the compiled delta SQL relative to its analysis:
    * 4.0-5.1 times on the IVM-DS SF100 star views (ivm-bench run 49993776405), 6 times
    * for int_customer_status_transaction (run 50031293788: analysis at most 2.5 s,
    * caching the planned delta 15.3 s).
    */
  val PlanningPerAnalysis = 4L

  /** The whole program relative to planning it: running it takes at least as long
    * again. In run 50031293788 int_customer_status_transaction planned its delta in
    * 15.3 s, then spent 18.7 s computing it and 47 s in its two MERGEs: 87 s
    * against a 10 s load.
    */
  val ProgramPerPlanning = 2L

  def worthwhile(analysisMs: Long, loadMs: Long): Boolean =
    loadMs >= 0L && analysisMs * PlanningPerAnalysis * ProgramPerPlanning > loadMs

  /** The estimate when the choice was the program's analysis, or the measured
    * work comparable to the diff cost, with the number of changed sources it covered:
    * `<ms>@<sources>`. One delta term per changed source reads the other sources whole.
    */
  val ProgramMsProperty = "_ivm_refresh_program_ms"

  /** Milliseconds of the last recompute and diff write. */
  val RecomputeMsProperty = "_ivm_refresh_recompute_diff_ms"

  /** Names that earlier builds stored outside the internal `_ivm` namespace. */
  private val InterimNames = Map(
    LoadMsProperty      -> "openivm.create.loadMs",
    ProgramMsProperty   -> "openivm.refresh.programMs",
    RecomputeMsProperty -> "openivm.refresh.recomputeDiffMs"
  )

  /** Recorded by every CREATE that stores its costs under the internal names. */
  val InternalNames: (String, String) = "_ivm_cost_names" -> "internal"

  /** A recorded cost, read under its interim name for views created by earlier builds. */
  def recorded(properties: Map[String, String], key: String): Option[String] =
    properties.get(key).orElse(InterimNames.get(key).flatMap(properties.get))

  /** Stored properties without interim cost records. Earlier builds overwrote those
    * keys with their measurements, so on a view they created the keys are build-owned
    * unless the statement sets them; a view created since keeps them as the user's own.
    * The decision is per view: later refreshes add internal names beside the interim ones.
    */
  def withoutInterimCosts(stored: Map[String, String], requested: Set[String]): Map[String, String] =
    if (stored.get(InternalNames._1).contains(InternalNames._2)) stored
    else stored.filterNot { case (key, _) => !requested.contains(key) && InterimNames.valuesIterator.contains(key) }

  /** Before anything is measured a recompute and diff writes the view's rows and
    * reads them back: twice the load (14.7 s against a 6.5 s load for
    * int_engagement_status_transaction in run 50031293788).
    */
  val RecomputePerLoad = 2L

  // A retraction needs a target MERGE on either path. Before we have a
  // measured diff, twice the load prices only the read and comparison.
  // Compare that estimate to the program up to its final atomic MERGE.
  // Once the diff includes a measured write, compare both complete times.
  def programCost(ms: Long, sources: Int, properties: Map[String, String], beforeMergeMs: Option[Long]): String = {
    val cost = beforeMergeMs.filter(_ => long(properties, RecomputeMsProperty).isEmpty).getOrElse(ms)
    s"$cost@$sources"
  }

  private def long(properties: Map[String, String], key: String): Option[Long] =
    recorded(properties, key).flatMap(v => scala.util.Try(v.toLong).toOption).filter(_ >= 0L)

  /** Whether the recorded costs make the recompute cheaper than the program for
    * `changedSources` changed sources, without compiling the program. Each choice
    * records its own cost, so a recompute that turns out dearer hands the next
    * refresh back to the program.
    */
  def measuredChoice(properties: Map[String, String], changedSources: Int): Option[(Long, Long)] =
    for {
      program <- recorded(properties, ProgramMsProperty)
      parts = program.split('@')
      if parts.length == 2
      programMs     <- scala.util.Try(parts(0).toLong).toOption
      programInputs <- scala.util.Try(parts(1).toInt).toOption.filter(_ > 0)
      recompute <- long(properties, RecomputeMsProperty)
        .orElse(long(properties, LoadMsProperty).map(_ * RecomputePerLoad))
      program = programMs * changedSources / programInputs
      if program > recompute
    } yield program -> recompute

  /** Columns the diff can group exactly. Floating-point values group by their bits. */
  def supports(schema: StructType): Boolean = schema.fields.forall(f => CdfNetChangeGrouping.supports(f.dataType))

  private val NewRows = "openivm_diff_new_rows"
  private val OldRows = "openivm_diff_old_rows"
  private val Weight  = "openivm_diff_weight"

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  /** One row per distinct stored or recomputed row whose count differs, with both counts. */
  def changes(current: DataFrame, prior: DataFrame, schema: StructType): DataFrame = {
    val columns = schema.fieldNames.toSeq.map(name => col(quote(name)))
    val signed = current
      .select(columns :+ lit(1).as(Weight): _*)
      .unionByName(prior.select(columns :+ lit(-1).as(Weight): _*))
    val floating = schema.fields.filter(f => f.dataType == DoubleType || f.dataType == FloatType)
    val keys     = schema.fields.toSeq.map(f => CdfNetChangeGrouping.key(f).as(s"openivm_diff_key_${f.name}"))
    val weight   = col(Weight)
    val counts = Seq(
      sum(when(weight > 0, 1L).otherwise(0L)).as(NewRows),
      sum(when(weight < 0, 1L).otherwise(0L)).as(OldRows)
    )
    val fields = schema.fields.toSeq.zipWithIndex
    val values = fields.map { case (f, i) =>
      val input = col(quote(f.name))
      (if (floating.contains(f)) first(input) else input).as(s"openivm_diff_value_$i")
    }
    StableGrouping
      .distributed(signed, schema.fieldNames.toSeq)
      .groupBy(keys: _*)
      .agg(counts.head, counts.tail ++ values: _*)
      .where(col(NewRows) =!= col(OldRows))
      .select(fields.map { case (f, i) =>
        col(s"openivm_diff_value_$i").as(f.name)
      } ++ Seq(col(NewRows), col(OldRows)): _*)
  }

  // Far more than the order of adding a group's values changes their sum, unless large values cancel out. A FLOAT
  // holds seven digits of it.
  private def rounding(dataType: DataType): Double = if (dataType == FloatType) 1e-6 else 1e-9

  /** Whether a row of `changed` may only have been added up in another order: it replaces one that differs in nothing
    * but floating-point values, and in those by a rounding error.
    */
  def mayBeRounding(changed: DataFrame, schema: StructType): Boolean = {
    val (floating, others) = schema.fields.toSeq.partition(f => f.dataType == DoubleType || f.dataType == FloatType)
    val grows              = col(NewRows) > col(OldRows)
    def side(grown: Boolean, value: Column) = max(when(if (grown) grows else !grows, value))
    val values = floating.zipWithIndex.flatMap { case (f, i) =>
      val value = col(quote(f.name)).cast("double")
      Seq(side(grown = true, value).as(s"new_$i"), side(grown = false, value).as(s"old_$i"))
    }
    val close = floating.zipWithIndex.map { case (f, i) =>
      val (now, before) = (col(s"new_$i"), col(s"old_$i"))
      // A DOUBLE holds every whole number below 2^53, a FLOAT below 2^24, so the sums of such numbers never round.
      val exact = lit(if (f.dataType == FloatType) 1L << 24 else 1L << 53)
      val whole = now === floor(now) && before === floor(before) && greatest(abs(now), abs(before)) < exact
      (now <=> before) || (!whole && abs(now - before) <= greatest(abs(now), abs(before)) * rounding(f.dataType))
    }
    floating.nonEmpty && !changed
      .groupBy(others.zipWithIndex.map { case (f, i) => CdfNetChangeGrouping.key(f).as(s"key_$i") }: _*)
      .agg(side(grown = true, lit(1)).as("grown"), side(grown = false, lit(1)).as("shrunk") +: values: _*)
      .where(close.foldLeft(col("grown").isNotNull && col("shrunk").isNotNull)(_ && _))
      .isEmpty
  }

  /** Of `changed`, the tuples that shrink and the copies added, as [[write]] counts the rows it removes and appends. */
  def counts(changed: DataFrame): (Long, Long) = {
    val shrinks = col(NewRows) < col(OldRows)
    val copies  = when(shrinks, col(NewRows)).otherwise(col(NewRows) - col(OldRows))
    val stats =
      changed.agg(sum(when(shrinks, 1L).otherwise(0L)), sum(when(copies > 0, copies.cast("long")).otherwise(0L))).head()
    (if (stats.isNullAt(0)) 0L else stats.getLong(0), if (stats.isNullAt(1)) 0L else stats.getLong(1))
  }

  /** Same value, telling signed zeros apart as the grouping did. */
  private def same(field: org.apache.spark.sql.types.StructField, left: String, right: String): String = {
    val name  = quote(field.name)
    val equal = s"$left.$name <=> $right.$name"
    if (field.dataType == DoubleType || field.dataType == FloatType) {
      def negativeZero(side: String) = s"CASE WHEN $side.$name = 0 THEN CAST($side.$name AS STRING) LIKE '-%' END"
      s"$equal AND ${negativeZero(left)} <=> ${negativeZero(right)}"
    } else equal
  }

  private val Delete = "openivm_diff_delete"

  /** Times the parts of a write: computing the changed rows, then the MERGE or the append. */
  trait Timed { def apply[A](step: String)(body: => A): A }
  object Untimed extends Timed { def apply[A](step: String)(body: => A): A = body }
  val ChangedRowsStep = "recompute_diff_changed_rows_stage"
  val MergeStep       = "recompute_diff_merge"
  val AppendStep      = "recompute_diff_append"

  private def usesMergeVectors(spark: SparkSession, path: String): Boolean =
    spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
      DeltaTableVersion.deltaLogOption(spark, path).exists { log =>
        val snapshot = log.unsafeVolatileSnapshot
        snapshot.version >= 0L && DeletionVectorUtils.deletionVectorsWritable(snapshot)
      }

  /** Removes every stored copy of a row that now occurs fewer times and appends
    * the missing copies: all of them for such a row, the surplus for one that
    * occurs more often. Both go into one MERGE, so the view gets one commit and
    * the counts come from one pass over `changed`. Returns the shrinking tuple count
    * and the number of rows appended. `targetScope`, a condition over the target `v`
    * that every stored copy of a shrinking row satisfies, lets the MERGE skip the
    * target's other files.
    */
  def write(
      spark: SparkSession,
      location: String,
      changed: DataFrame,
      schema: StructType,
      output: Option[MvStateLag.ProjectionTarget] = None,
      timed: Timed = Untimed,
      targetScope: Option[String] = None
  ): (Long, Long) =
    // The counts, the branch they choose, the rows removed and the rows appended must be the same rows. Only a diff
    // that depends on a floating-point sum can come out otherwise when Spark computes it again (#842).
    if (DetachedRows.detached(changed) || !StableGrouping.varies(changed))
      written(spark, location, changed, schema, output, timed, targetScope)
    else {
      val (rows, data) = DetachedRows(changed)
      try written(spark, location, rows, schema, output, timed, targetScope)
      finally data.unpersist()
    }

  private def written(
      spark: SparkSession,
      location: String,
      changed: DataFrame,
      schema: StructType,
      output: Option[MvStateLag.ProjectionTarget],
      timed: Timed,
      targetScope: Option[String]
  ): (Long, Long) = {
    // Delta plans a MERGE's source again. Read from the rows a caller cached, it plans none of their inputs again,
    // each of which would list that input's files once more (#437).
    val cached                     = StreamingDatasetAccess.ofRows(spark, changed.queryExecution.withCachedData)
    def commit(dml: => Unit): Unit = output.fold(dml)(_.write(dml))
    val shrinks                    = col(NewRows) < col(OldRows)
    val copies: Column =
      when(shrinks, col(NewRows)).otherwise(col(NewRows) - col(OldRows))
    val width =
      if (!MvCommandHelper.compactAppendSchema(schema)) None
      else
        schema.fields.toSeq
          .collect {
            case f if f.dataType == StringType => coalesce(octet_length(col(quote(f.name))).cast("long"), lit(0L))
          }
          .reduceOption(_ + _)
          .map(max)
    // Every later read returns the rows these counts read.
    val stats = timed(ChangedRowsStep) {
      cached
        .agg(
          sum(when(shrinks, 1L).otherwise(0L)),
          sum(when(copies > 0, copies.cast("long")).otherwise(0L)) +:
            try_sum(when(shrinks, col(OldRows)).otherwise(0L)) +: width.toSeq: _*
        )
        .head()
    }
    def total(i: Int): Long = if (stats.isNullAt(i)) 0L else stats.getLong(i)
    val (deleted, count)    = (total(0), total(1))
    // Each shrinking tuple is one source marker, but emits a CDC delete per old copy.
    // Charge the widest UTF-8 payload for every CDC row, including expanded inserts.
    // Rows this can't compact are sized by their count instead: they are read from the caller's cache, whose
    // partitions they keep (WriteSizing).
    def compact(source: DataFrame): DataFrame = {
      lazy val sized = {
        val rowBytes = EstimationUtils.getSizePerRow(source.queryExecution.analyzed.output)
        WriteSizing.sized(source, (BigInt(deleted) + count) * rowBytes, computed = true)
      }
      if (stats.isNullAt(2) || total(2) > Long.MaxValue - count) return sized
      val rows   = total(2) + count
      val conf   = spark.sessionState.conf
      val budget = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
      MvCommandHelper.compactAppendPartitions(source.schema, rows) match {
        case Some(n)
            if (width.isEmpty || total(3) <= budget / rows) &&
              (deleted == 0L || usesMergeVectors(spark, location)) =>
          source.coalesce(n)
        case _ => sized
      }
    }
    val columns = schema.fieldNames.toSeq.map(n => col(quote(n)))
    val appended = cached
      .where(copies > 0)
      .select(columns :+ copies.as("openivm_diff_copies"): _*)
      .withColumn("openivm_diff_copy", explode(sequence(lit(1L), col("openivm_diff_copies"))))
      .select(columns: _*)
    if (deleted > 0L) {
      val shrunk = cached.where(shrinks).select(columns :+ lit(true).as(Delete): _*)
      val source = if (count > 0L) compact(shrunk.unionByName(appended.withColumn(Delete, lit(false)))) else shrunk
      val view   = "openivm_diff_rows_" + java.util.UUID.randomUUID().toString.replace("-", "")
      val names  = schema.fieldNames.toSeq.map(quote)
      val insert =
        if (count > 0L)
          s" WHEN NOT MATCHED AND NOT d.${quote(Delete)} THEN INSERT (${names.mkString(", ")}) " +
            s"VALUES (${names.map("d." + _).mkString(", ")})"
        else ""
      source.createOrReplaceTempView(view)
      val scoped      = targetScope.fold("")(scope => s"($scope) AND ")
      val sourceBytes = (BigInt(deleted) + count) * EstimationUtils.getSizePerRow(source.queryExecution.analyzed.output)
      try
        timed(MergeStep) {
          commit {
            MvCommandHelper.withSessionConf(
              spark,
              WriteSizing.mergeConf(spark, spark.read.format("delta").load(location), sourceBytes)
            ) {
              if (
                targetScope.nonEmpty || !LocatedReplace.mixed(location, shrunk.drop(Delete), deleted, count, None)(_ =>
                  appended
                )
              )
                TempViewSql
                  .execute(
                    spark,
                    s"MERGE INTO delta.${quote(location)} AS v USING ${quote(view)} AS d ON d.${quote(Delete)} AND " +
                      scoped + schema.fields
                        .map(same(_, "v", "d"))
                        .mkString(" AND ") + " WHEN MATCHED THEN DELETE" + insert
                  )
                  .collect()
            }
            ()
          }
        }
      finally TempViewSql.dropPrivateView(spark, view)
    } else if (count > 0L)
      timed(AppendStep) { commit { compact(appended).write.format("delta").mode("append").save(location) } }
    (deleted, count)
  }
}
