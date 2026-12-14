package org.openivm.spark.commands

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Union}
import org.apache.spark.sql.functions.{coalesce, col, count, lit, raise_error, sum, when}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, Metadata, Protocol, RemoveFile}
import org.apache.spark.sql.types.{LongType, StructType, TimestampType}
import org.openivm.spark.common.{CdfChangeBatch, DeltaTableVersion, SparkDeltaStatsService}

import scala.util.control.NonFatal

private[commands] object DistinctPresence {
  val EnabledKey                 = "spark.openivm.refresh.distinctPresence.enabled"
  val SignedProjectionEnabledKey = "spark.openivm.refresh.countedDistinctProjection.enabled"
  val Property                   = "_ivm_distinct_presence"
  val CountColumn                = "openivm_distinct_count"
  val SignColumn                 = "openivm_multiplicity"

  // A directly projected timestamp is part of every DISTINCT key. If the
  // inserts are beyond every prior file, no old multiplicity can change.
  def disjointInserts(input: LogicalPlan, batch: CdfChangeBatch, properties: Map[String, String]): Boolean = try {
    val leaves = input.collectLeaves()
    if (leaves.size != 1) return false
    val time = leaves.head.output
      .find(a => a.dataType == TimestampType && input.output.exists(_.exprId == a.exprId))
      .getOrElse(return false)
    val log      = DeltaTableVersion.registeredDeltaLogOption(input).getOrElse(return false)
    val snapshot = log.update()
    val metadata = snapshot.metadata
    if (
      snapshot.version != batch.endVersionInclusive || snapshot.version >= log.checkpointInterval(metadata) ||
      metadata.configuration.get("delta.columnMapping.mode").exists(_ != "none") ||
      !CdfCreateSnapshots.trackedAtCreate(
        properties,
        batch.baseTable,
        log.dataPath.toString,
        metadata.id,
        batch.startVersionExclusive
      )
    ) return false
    var prevMax  = Long.MinValue
    var nextMin  = Long.MaxValue
    var expected = 0L
    log.getChanges(0L, failOnDataLoss = true).takeWhile(_._1 <= snapshot.version).foreach { case (version, actions) =>
      if (version != expected) return false
      expected += 1
      actions.foreach {
        case f: AddFile if f.dataChange && f.deletionVector == null =>
          val stats = SparkDeltaStatsService.fileStat(f)
          if (stats.numRecords <= 0L || !stats.tightBounds) return false
          if (version <= batch.startVersionExclusive)
            prevMax = math.max(prevMax, java.time.Instant.parse(stats.maxValues(time.name)).toEpochMilli)
          else {
            if (!stats.nullCount.get(time.name).contains(0L)) return false
            nextMin = math.min(nextMin, java.time.Instant.parse(stats.minValues(time.name)).toEpochMilli)
          }
        case _: AddFile | _: RemoveFile | _: AddCDCFile => return false
        case _: Metadata | _: Protocol if version > 0L  => return false
        case _                                          => ()
      }
    }
    // Delta stores millisecond bounds. Allow a full millisecond for truncated maxima.
    expected == snapshot.version + 1 && prevMax != Long.MinValue && nextMin != Long.MaxValue &&
      prevMax < nextMin && prevMax + 1L < nextMin
  } catch { case NonFatal(_) => false }

  /** A row-local DISTINCT can count signed CDF rows directly. If the target
    * stores membership only, negative weights need the regular recomputation.
    */
  def cdfWrite(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      path: String,
      counted: Boolean,
      insertOnly: Boolean,
      disjoint: LogicalPlan => Boolean,
      read: String => DataFrame
  ): Option[(String, () => Unit)] = try {
    val plan  = InlineCTE(alwaysInline = true)(query)
    val input = AppendOnlyProjection.distinctInput(plan).getOrElse(return None)
    if (!counted && !input.exists(_.isInstanceOf[Union])) return None
    val target = spark.read.format("delta").load(path)
    if (counted) {
      if (!matchesBackingSchema(input.schema, target.schema)) return None
    } else if (target.schema.fields.map(f => f.name -> f.dataType).toSeq != input.output.map(a => a.name -> a.dataType))
      return None

    val signed   = NetProjection.signed(spark, input, sources, read).getOrElse(return None)
    val keys     = input.output.map(a => quote(a.name))
    lazy val net = NetProjection.consolidated(signed)
    if (counted && insertOnly && disjoint(input)) Some("cdf_distinct_disjoint_append" -> (() => {
      val counts = signed.drop(SignColumn).groupBy(keys.map(col): _*).agg(count(lit(1L)).as(CountColumn))
      counts.write.format("delta").mode("append").save(path)
    }))
    else if (counted) Some("cdf_distinct_count_merge" -> (() => {
      val matchKeys = keys.map(k => col(s"v.$k").eqNullSafe(col(s"d.$k"))).reduce(_ && _)
      val count     = col(s"v.$CountColumn")
      val change    = col(s"d.$SignColumn")
      val invalid   = raise_error(lit("Invalid count in CDF DISTINCT refresh"))
      val next = when(count > 0 && change > -count && change <= lit(Long.MaxValue) - count, count + change)
        .otherwise(invalid)
        .cast(LongType)
      val initial = when(change > 0 && change <= Long.MaxValue, change).otherwise(invalid).cast(LongType)
      val columns = input.output.map(a => a.name -> col(s"d.${quote(a.name)}")).toMap
      DeltaTable
        .forPath(spark, path)
        .as("v")
        .merge(net.as("d"), matchKeys)
        .whenMatched(count > 0 && change === -count)
        .delete()
        .whenMatched()
        .update(Map(CountColumn -> next))
        .whenNotMatched()
        .insert(columns + (CountColumn -> initial))
        .execute()
    }))
    else if (!insertOnly && !net.filter(col(SignColumn).isNull || col(SignColumn) < 0L).isEmpty) None
    else
      Some("cdf_distinct_union_append" -> (() => {
        val rows = if (insertOnly) signed.drop(SignColumn).distinct() else net.drop(SignColumn)
        scope(rows, target, "left_anti").write.format("delta").mode("append").save(path)
      }))
  } catch { case NonFatal(_) => None }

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
    */
  def countChanges(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      target: DataFrame,
      countedSnapshot: Option[String]
  ): Option[DataFrame] = {
    AppendOnlyProjection.signedDistinctProjection(spark, query, sources, countedSnapshot).flatMap { signed =>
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
