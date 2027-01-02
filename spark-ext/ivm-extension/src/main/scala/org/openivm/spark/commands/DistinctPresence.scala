package org.openivm.spark.commands

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Union}
import org.apache.spark.sql.functions.{coalesce, col, count, lit, raise_error, sum, when}
import org.apache.spark.sql.types.{LongType, StructType}

import org.openivm.spark.common.{MvMetadata, OwnTableReads, TempViewSql}

import scala.util.control.NonFatal

private[commands] object DistinctPresence {
  val EnabledKey                 = "spark.openivm.refresh.distinctPresence.enabled"
  val SignedProjectionEnabledKey = "spark.openivm.refresh.countedDistinctProjection.enabled"
  val Property                   = "_ivm_distinct_presence"
  val CountColumn                = "openivm_distinct_count"
  val SignColumn                 = "openivm_multiplicity"

  final case class Write(step: String, run: () => Unit)

  /** A row-local DISTINCT can count signed CDF rows directly. If the target
    * stores membership only, negative weights need the regular recomputation.
    */
  def cdfWrite(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      meta: MvMetadata,
      insertOnly: Boolean,
      read: String => DataFrame,
      observe: Long => Unit,
      buckets: DataFrame => Option[String]
  ): Option[Write] = try {
    def write(step: String)(run: => Unit) = Some(Write(step, () => run))
    val counted                           = meta.usesBackingDataTable
    val path                              = meta.location
    val plan                              = InlineCTE(alwaysInline = true)(query)
    val input                             = AppendOnlyProjection.distinctInput(plan).getOrElse(return None)
    if (!counted && !input.exists(_.isInstanceOf[Union])) return None
    val target = OwnTableReads.load(spark, path)
    if (counted) {
      if (!matchesBackingSchema(input.schema, target.schema)) return None
    } else if (target.schema.fields.map(f => f.name -> f.dataType).toSeq != input.output.map(a => a.name -> a.dataType))
      return None

    val signed   = NetProjection.signed(spark, input, sources, read).getOrElse(return None)
    val keys     = input.output.map(a => quote(a.name))
    lazy val net = NetProjection.consolidateChanges(signed, observe)
    if (counted) {
      def merge(): Unit = {
        val matchKeys = keys.map(k => col(s"v.$k").eqNullSafe(col(s"d.$k"))).reduce(_ && _)
        val count     = col(s"v.$CountColumn")
        val change    = col(s"d.$SignColumn")
        val invalid   = raise_error(lit("Invalid count in CDF DISTINCT refresh"))
        val next = when(count > 0 && change > -count && change <= lit(Long.MaxValue) - count, count + change)
          .otherwise(invalid)
          .cast(LongType)
        val initial = when(change > 0 && change <= Long.MaxValue, change).otherwise(invalid).cast(LongType)
        val columns = input.output.map(a => a.name -> col(s"d.${quote(a.name)}")).toMap
        val merge = DeltaTable
          .forPath(spark, path)
          .as("v")
          .merge(net.as("d"), matchKeys)
          .whenMatched(count > 0 && change === -count)
          .delete()
          .whenMatched()
          .update(Map(CountColumn -> next))
          .whenNotMatched()
          .insert(columns + (CountColumn -> initial))
        TempViewSql.withSafeMerge(spark)(merge.execute())
      }
      CompactCdfWrite.priorState(signed, meta, eligible = true) match {
        case None => write("cdf_distinct_count_merge")(merge())
        case Some(old) =>
          write("cdf_distinct_count_repair") {
            val changes = net.persist()
            try
              buckets(changes.drop(SignColumn)) match {
                case None          => merge()
                case Some("false") => ()
                case Some(filter)  => repairCounts(old, changes, insertOnly, meta, filter)
              }
            finally changes.unpersist()
          }
      }
    } else if (!insertOnly && !net.filter(col(SignColumn).isNull || col(SignColumn) < 0L).isEmpty) None
    else
      write("cdf_distinct_union_append") {
        val rows = if (insertOnly) signed.drop(SignColumn).distinct() else net.drop(SignColumn)
        scope(rows, target, "left_anti").write.format("delta").mode("append").save(path)
      }
  } catch { case NonFatal(_) => None }

  // Group by the original DISTINCT tuple, never its hash. A collision only
  // includes more existing tuples, which must survive the bucket replacement.
  private def repairCounts(
      snapshot: DataFrame,
      changes: DataFrame,
      insertOnly: Boolean,
      meta: MvMetadata,
      filter: String
  ): Unit = {
    val invalid = raise_error(lit("Invalid count in CDF DISTINCT refresh"))
    val old     = snapshot.where(filter)
    val append  = insertOnly && old.isEmpty
    val totals =
      if (append) changes
      else {
        val prior =
          old.withColumn(SignColumn, when(col(CountColumn) > 0L, col(CountColumn)).otherwise(invalid)).drop(CountColumn)
        NetProjection.consolidated(prior.unionByName(changes).coalesce(1))
      }
    val count = col(SignColumn)
    val rows = totals
      .withColumn(CountColumn, when(count.between(1L, Long.MaxValue), count.cast(LongType)).otherwise(invalid))
      .drop(SignColumn)
    // Keep an insert-only commit when no old keys matched. Downstream
    // projections can then continue to read only the added files.
    if (append) rows.write.format("delta").mode("append").save(meta.location)
    else CompactCdfWrite.publishCountedSlice(rows, snapshot, meta, filter)
  }

  def matchesBackingSchema(visible: StructType, backing: StructType): Boolean = {
    val columns = visible.fields.map(field => field.name -> field.dataType).toSeq
    val data    = backing.fields.map(field => field.name -> field.dataType).toSeq
    data == (columns :+ (CountColumn -> LongType))
  }

  /** Persist this choice at CREATE, before skipping any count update. */
  def supports(spark: SparkSession, analyzed: LogicalPlan, backing: StructType, source: String): Boolean = try {
    val fields = analyzed.schema.fields
    val names  = fields.map(_.name.toLowerCase(java.util.Locale.ROOT)).toSeq
    fields.nonEmpty && names.distinct == names &&
    !names.exists(name => name == SignColumn || name == CountColumn || name == "openivm_timestamp") &&
    fields.forall(field => CdfNetChangeGrouping.lossless(field.dataType)) &&
    matchesBackingSchema(analyzed.schema, backing) && AppendOnlyProjection.supportsDistinct(spark, analyzed, source)
  } catch {
    case NonFatal(_) => false
  }

  def changes(
      spark: SparkSession,
      query: String,
      source: String,
      target: DataFrame,
      insertOnly: Boolean,
      sourceVersion: Long
  ): DataFrame = {
    val keys = AppendOnlyProjection.distinctDelta(spark, query, source).getOrElse {
      throw new IllegalStateException("Cannot bind DISTINCT projection to its registered source changes")
    }
    require(matchesBackingSchema(keys.schema, target.schema), "DISTINCT backing schema changed")
    val columns = keys.columns.toSeq.map(quote)
    val old     = target.select(columns.map(col): _*)
    if (insertOnly) {
      scope(keys, old, "left_anti").withColumn(SignColumn, lit(1))
    } else {
      val current = AppendOnlyProjection.distinctAt(spark, query, source, sourceVersion).getOrElse {
        throw new IllegalStateException("Cannot bind DISTINCT projection to its recorded source snapshot")
      }
      RefreshPolicyTransition.signedRows(scope(old, keys, "left_semi"), scope(current, keys, "left_semi"))
    }
  }

  /** Count the projected input changes once, then publish only actual changes
    * to membership. The stage also carries the absolute backing count for MERGE.
    * `cut` binds the view's inputs to the snapshots `countedSnapshot` reads.
    */
  def countChanges(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      target: DataFrame,
      countedSnapshot: Option[String],
      cut: LogicalPlan => LogicalPlan = identity
  ): Option[DataFrame] = {
    AppendOnlyProjection.signedDistinctProjection(spark, query, sources, countedSnapshot, cut).flatMap { signed =>
      val fields  = signed.schema.fields.dropRight(1).toSeq
      val names   = fields.map(_.name.toLowerCase(java.util.Locale.ROOT))
      val change  = "openivm_signed_count_change"
      val invalid = "openivm_signed_count_invalid"
      if (
        fields.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
        !fields.forall(f => CdfNetChangeGrouping.lossless(f.dataType)) ||
        !matchesBackingSchema(StructType(fields), target.schema)
      ) None
      else {
        val keys   = fields.map(f => quote(f.name))
        val weight = col(SignColumn)
        val prev   = target.alias("old_counts")
        val deltas = signed
          .groupBy(keys.map(col): _*)
          .agg(sum(weight).as(change), (count(weight) =!= count(lit(1))).as(invalid))
          .filter(col(change).isNull || col(invalid) || col(change) =!= 0)
          .alias("changed_counts")
        val matchKeys = keys.map(k => deltas.col(k).eqNullSafe(prev.col(k))).reduce(_ && _)
        val before    = coalesce(prev.col(CountColumn), lit(0L))
        val after     = before + deltas.col(change)
        val nextCount = when(
          deltas.col(invalid) || after.isNull || after < 0L || after > Long.MaxValue,
          raise_error(lit("Invalid count in signed DISTINCT projection"))
        ).otherwise(after).cast(LongType)
        val sign = when(before === 0L && nextCount > 0L, lit(1))
          .when(before > 0L && nextCount === 0L, lit(-1))
          .otherwise(lit(0))
        Some(
          deltas
            .join(prev, matchKeys, "left_outer")
            .select(
              (keys.map(deltas.col) :+ nextCount.as(CountColumn) :+ sign.as(SignColumn)): _*
            )
        )
      }
    }
  }

  private def scope(rows: DataFrame, keys: DataFrame, joinType: String): DataFrame = {
    val matchKeys =
      rows.columns.map(name => col(s"r.${quote(name)}").eqNullSafe(col(s"k.${quote(name)}"))).reduce(_ && _)
    rows.alias("r").join(keys.alias("k"), matchKeys, joinType)
  }

  def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
