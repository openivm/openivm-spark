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

  /** Staged propagation needs exact membership signs and absolute counts.
    * With CDF, MERGE already reads the old count and publishes both images.
    */
  def countChanges(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      target: DataFrame,
      countedSnapshot: Option[String],
      staged: Boolean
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
        if (!staged) {
          // A null sum (including decimal overflow with ANSI disabled) or a
          // null input weight must never look like a zero crossing.
          val delta = when(!deltas.col(invalid), deltas.col(change)).as(CountColumn)
          Some(deltas.select((keys.map(deltas.col) :+ delta): _*))
        } else {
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
  }

  /** Apply signed count changes in the target join itself. Validate before
    * narrowing from DECIMAL to BIGINT, including for unseen or deleted keys.
    */
  def mergeDeltas(target: String, stage: String, keys: Seq[String]): String = {
    val count = quote(CountColumn)
    val on    = keys.map(c => s"v.$c <=> d.$c").mkString(" AND ")
    val after = s"(v.$count + d.$count)"
    def positive(expr: String): String =
      s"""CASE WHEN $expr > 0 AND $expr <= ${Long.MaxValue}L THEN CAST($expr AS BIGINT)
         |ELSE CAST(raise_error('Invalid count in signed DISTINCT projection') AS BIGINT) END""".stripMargin
    val columns = (keys :+ count).mkString(", ")
    val values  = (keys.map(c => s"d.$c") :+ positive(s"d.$count")).mkString(", ")
    s"""MERGE INTO $target v USING $stage d ON $on
       |WHEN MATCHED AND $after = 0 THEN DELETE
       |WHEN MATCHED THEN UPDATE SET $count = ${positive(after)}
       |WHEN NOT MATCHED THEN INSERT ($columns) VALUES ($values)""".stripMargin
  }

  private def scope(rows: DataFrame, keys: DataFrame, joinType: String): DataFrame = {
    val matchKeys =
      rows.columns.map(name => col(s"r.${quote(name)}").eqNullSafe(col(s"k.${quote(name)}"))).reduce(_ && _)
    rows.alias("r").join(keys.alias("k"), matchKeys, joinType)
  }

  def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
