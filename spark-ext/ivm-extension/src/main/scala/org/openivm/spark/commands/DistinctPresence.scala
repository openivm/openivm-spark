package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions.{coalesce, col, count, lit, raise_error, sum, when}
import org.apache.spark.sql.types.{LongType, StructType}

import scala.util.control.NonFatal

private[commands] object DistinctPresence {
  val EnabledKey                 = "spark.openivm.refresh.distinctPresence.enabled"
  val SignedProjectionEnabledKey = "spark.openivm.refresh.countedDistinctProjection.enabled"
  val Property                   = "_ivm_distinct_presence"
  val CountColumn                = "openivm_distinct_count"
  val SignColumn                 = "openivm_multiplicity"

  private val ChangeColumn  = "openivm_signed_count_change"
  private val InvalidColumn = "openivm_signed_count_invalid"
  private val InvalidCount  = "Invalid count in signed DISTINCT projection"

  final case class CountChanges(rows: DataFrame, directMerge: Boolean)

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

  /** Group signed changes without reading persisted counts. The original path
    * joins in the old counts to compute absolute counts and membership changes.
    */
  def countChanges(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      target: DataFrame,
      countedSnapshot: Option[String],
      allowDirectMerge: Boolean
  ): Option[CountChanges] = {
    AppendOnlyProjection.signedDistinctProjection(spark, query, sources, countedSnapshot).flatMap { input =>
      val signed  = input.rows
      val fields  = signed.schema.fields.dropRight(1).toSeq
      val names   = fields.map(_.name.toLowerCase(java.util.Locale.ROOT))
      if (
        fields.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
        !fields.forall(f => CdfNetChangeGrouping.lossless(f.dataType)) ||
        !matchesBackingSchema(StructType(fields), target.schema)
      ) None
      else {
        val keys   = fields.map(f => quote(f.name))
        val weight = col(SignColumn)
        val deltas = signed
          .groupBy(keys.map(col): _*)
          .agg(sum(weight).as(ChangeColumn), (count(weight) =!= count(lit(1))).as(InvalidColumn))
          .filter(col(ChangeColumn).isNull || col(InvalidColumn) || col(ChangeColumn) =!= 0)
        if (allowDirectMerge && input.hasGenerator) Some(CountChanges(deltas, directMerge = true))
        else {
          val prev      = target.alias("old_counts")
          val changes   = deltas.alias("changed_counts")
          val matchKeys = keys.map(k => changes.col(k).eqNullSafe(prev.col(k))).reduce(_ && _)
          val before    = coalesce(prev.col(CountColumn), lit(0L))
          val after     = before + changes.col(ChangeColumn)
          val nextCount = when(
            changes.col(InvalidColumn) || after.isNull || after < 0L || after > Long.MaxValue,
            raise_error(lit(InvalidCount))
          ).otherwise(after).cast(LongType)
          val sign = when(before === 0L && nextCount > 0L, lit(1))
            .when(before > 0L && nextCount === 0L, lit(-1))
            .otherwise(lit(0))
          val rows = changes
            .join(prev, matchKeys, "left_outer")
            .select((keys.map(changes.col) :+ nextCount.as(CountColumn) :+ sign.as(SignColumn)): _*)
          Some(CountChanges(rows, directMerge = false))
        }
      }
    }
  }

  def directCountMerge(target: String, source: String, rows: DataFrame): String = {
    val keys    = rows.columns.dropRight(2).map(quote)
    val count   = quote(CountColumn)
    val change  = s"d.${quote(ChangeColumn)}"
    val invalid = s"d.${quote(InvalidColumn)}"
    val before  = s"CAST(v.$count AS DECIMAL(38, 0))"
    val max     = s"CAST(${Long.MaxValue} AS DECIMAL(38, 0))"
    val valid   = s"NOT $invalid AND $change IS NOT NULL"
    val on      = keys.map(c => s"v.$c <=> d.$c").mkString(" AND ")
    val columns = (keys :+ count).mkString(", ")
    val error   = s"raise_error('$InvalidCount')"
    // Check the bounds before adding: an overflowing decimal sum can be NULL,
    // and an otherwise valid decimal delta can still overflow the backing BIGINT.
    val update = s"CASE WHEN $valid AND $before >= 0 AND $change > -$before AND $change <= $max - $before " +
      s"THEN CAST($before + $change AS BIGINT) ELSE $error END"
    val insert = s"CASE WHEN $valid AND $change > 0 AND $change <= $max " +
      s"THEN CAST($change AS BIGINT) ELSE $error END"
    val values = (keys.map(c => s"d.$c") :+ insert).mkString(", ")
    s"""MERGE INTO $target v USING $source d ON $on
       |WHEN MATCHED AND $valid AND $before >= 0 AND $change = -$before THEN DELETE
       |WHEN MATCHED THEN UPDATE SET $count = $update
       |WHEN NOT MATCHED THEN INSERT ($columns) VALUES ($values)""".stripMargin
  }

  private def scope(rows: DataFrame, keys: DataFrame, joinType: String): DataFrame = {
    val matchKeys =
      rows.columns.map(name => col(s"r.${quote(name)}").eqNullSafe(col(s"k.${quote(name)}"))).reduce(_ && _)
    rows.alias("r").join(keys.alias("k"), matchKeys, joinType)
  }

  def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
