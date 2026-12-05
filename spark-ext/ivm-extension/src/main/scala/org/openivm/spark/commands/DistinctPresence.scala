package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{LongType, StructType}

import scala.util.control.NonFatal

private[commands] object DistinctPresence {
  val EnabledKey  = "spark.openivm.refresh.distinctPresence.enabled"
  val Property    = "_ivm_distinct_presence"
  val CountColumn = "openivm_distinct_count"
  val SignColumn  = "openivm_multiplicity"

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

  private def scope(rows: DataFrame, keys: DataFrame, joinType: String): DataFrame = {
    val matchKeys =
      rows.columns.map(name => col(s"r.${quote(name)}").eqNullSafe(col(s"k.${quote(name)}"))).reduce(_ && _)
    rows.alias("r").join(keys.alias("k"), matchKeys, joinType)
  }

  def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
