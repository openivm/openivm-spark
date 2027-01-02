package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExprId}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  LeafNode,
  LogicalPlan,
  Project,
  SubqueryAlias
}
import org.apache.spark.sql.functions.{lit, octet_length, raise_error, when}
import org.apache.spark.sql.types.{StringType, StructType}
import org.openivm.spark.common.RefreshTypeCode

/** Delta stores an empty text partition key as NULL. A refresh that later looks for the stored rows of the empty key
  * finds none and leaves them beside the new ones (#819). Only the shapes [[repaired]] names replace such rows, so no
  * other view may write an empty key: its write fails on the first such row, before it commits anything.
  */
private[commands] object EmptyTextPartitions {
  private val Code = "MATERIALIZED_VIEW_EMPTY_PARTITION_KEY"

  /** `false` lets every view store empty keys again, and so keep wrong rows silently. */
  val Refuse = "spark.openivm.emptyPartitionKeys.refuse.enabled"

  def columns(partitions: StructType): Seq[String] =
    partitions.fields.toSeq.filter(_.dataType.isInstanceOf[StringType]).map(_.name)

  /** Whether a refresh of the view `query` defines, partitioned by the text columns `keys`, replaces the stored rows of
    * an empty key and of NULL together, or refuses itself. Where [[Refuse]] is off, every view counts as such.
    */
  def repaired(
      spark: SparkSession,
      query: LogicalPlan,
      refreshType: Int,
      clocked: Boolean,
      subscribed: Boolean,
      keys: => Seq[String]
  ): Boolean = {
    // Only a group key: the stored value of an aggregate such as MIN can be an operand of the next refresh.
    def grouped(plan: LogicalPlan, ids: Seq[ExprId]): Boolean = plan match {
      case Project(list, child) =>
        val inner = ids.flatMap(id => list.find(_.exprId == id)).collect {
          case a: Attribute           => a.exprId
          case Alias(a: Attribute, _) => a.exprId
        }
        inner.size == ids.size && grouped(child, inner)
      case SubqueryAlias(_, child) => grouped(child, ids)
      case a: Aggregate =>
        ids.forall { id =>
          a.aggregateExpressions.find(_.exprId == id).exists {
            case Alias(value, _) => a.groupingExpressions.exists(_.semanticEquals(value))
            case value           => a.groupingExpressions.exists(_.semanticEquals(value))
          }
        }
      case _: Distinct => true
      case _           => false
    }
    def partitions = {
      val ids = keys.flatMap(key => query.output.find(_.name.equalsIgnoreCase(key))).map(_.exprId)
      if (ids.size == keys.size) Some(ids) else None
    }
    val plan        = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(query))
    def single      = plan.collectWithSubqueries { case leaf: LeafNode => leaf }.size == 1
    if (!spark.conf.get(Refuse, "true").toBoolean) true
    else refreshType match {
      case RefreshTypeCode.Static => true
      // These keep their rows where their inputs only grew.
      case RefreshTypeCode.FullRefresh =>
        !RollingSetAppend.candidate(spark, query) && !RangeAggregateState.candidate(query)
      case RefreshTypeCode.SimpleProjection => single && (!clocked || subscribed)
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute =>
        single && !clocked && partitions.exists(grouped(plan, _))
      case _ => false
    }
  }

  /** `rows`, whose evaluation fails on an empty value in one of `keys`. */
  def refusing(rows: DataFrame, keys: Seq[String], view: String): DataFrame = {
    val guarded = keys.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
    rows.select(rows.schema.fields.toSeq.map { field =>
      val value = rows.col(DistinctPresence.quote(field.name))
      if (!guarded(field.name.toLowerCase(java.util.Locale.ROOT))) value
      else
        when(octet_length(value) === 0, raise_error(lit(message(view, field.name))))
          .otherwise(value)
          .as(field.name, field.metadata)
    }: _*)
  }

  /** Runs `write`, whose refusal of an empty key it raises without the Spark job around it. */
  def explained[A](write: => A): A =
    try write
    catch {
      case error: Throwable =>
        val texts = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).take(32).map(_.getMessage)
        throw texts
          .collectFirst { case text if text != null && text.contains(Code) => text }
          .flatMap(text => s"$Code: [^\n]*?$End".r.findFirstIn(text))
          .fold[Throwable](error)(text => new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> text)))
    }

  private val End = "already stored such rows\\."

  private def message(view: String, column: String): String =
    s"$Code: The definition of materialized view $view gives rows in which its partition column `$column` is an empty " +
      "string. Delta stores an empty partition key as NULL, so later refreshes couldn't tell these rows from others. " +
      s"Nothing was written. Create the view with NULLIF(..., '') around the value of `$column`, or remove the empty " +
      "values from its inputs and REFRESH it again, with FULL if it already stored such rows."
}
