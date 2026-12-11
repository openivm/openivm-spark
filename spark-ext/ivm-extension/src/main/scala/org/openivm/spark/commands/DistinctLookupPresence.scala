package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, IsNotNull}
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, Filter, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.functions.{col, count, sum}
import org.openivm.spark.common.{CdfChangeBatch, CdfChangePropagation, MvProjectionSource, StagingDeltaView}

private[commands] object DistinctLookupPresence {
  val Enabled = "spark.openivm.refresh.leftJoinLookupPresence.enabled"

  /** One output key, one source column, and no predicates other than key IS NOT NULL. */
  def key(node: LogicalPlan, isSource: LogicalPlan => Boolean): Option[Attribute] = {
    def trace(
        plan: LogicalPlan,
        output: Attribute,
        distinct: Boolean,
        nonNull: Boolean
    ): Option[Attribute] =
      if (isSource(plan)) plan.output.find(a => distinct && nonNull && a.exprId == output.exprId)
      else
        plan match {
          case alias: SubqueryAlias                      => trace(alias.child, output, distinct, nonNull)
          case Distinct(child) if child.output.size == 1 => trace(child, output, distinct = true, nonNull = nonNull)
          case Project(columns, child) =>
            columns.find(_.exprId == output.exprId).flatMap {
              case a: Attribute           => trace(child, a, distinct, nonNull)
              case Alias(a: Attribute, _) => trace(child, a, distinct, nonNull)
              case _                      => None
            }
          case Filter(IsNotNull(a: Attribute), child) if a.exprId == output.exprId =>
            trace(child, output, distinct, nonNull = true)
          case _ => None
        }

    node.output match {
      case Seq(output) if CdfNetChangeGrouping.lossless(output.dataType) =>
        trace(node, output, distinct = false, nonNull = false)
      case _ => None
    }
  }

  def transitions(spark: SparkSession, batch: CdfChangeBatch, key: Attribute): DataFrame = {
    val name      = "lookup_key"
    val keyColumn = col("`" + key.name.replace("`", "``") + "`")
    val viewName  = StagingDeltaView.deltaViewName(batch.baseTable)
    val signed = spark
      .table("`" + viewName.replace("`", "``") + "`")
      .select(keyColumn.as(name), col(CdfChangePropagation.SignColumn).cast("long").as("sign"))
      .filter(col(name).isNotNull)
      .groupBy(col(name))
      .agg(sum(col("sign")).as("net"))
      .filter(col("net") =!= 0L)
    val current = MvProjectionSource
      .read(spark, batch.baseTable, Map("versionAsOf" -> batch.endVersionInclusive.toString))
      .select(keyColumn.as(name))
      .join(signed.select(col(name)), Seq(name), "left_semi")
      .groupBy(col(name))
      .agg(count("*").as("support"))
    // The old multiplicity is current support minus the signed change.
    // Only the first insertion and the last deletion change DISTINCT's output.
    signed
      .join(current, Seq(name), "left_outer")
      .filter(col("support").isNull || (col("support") === col("net")))
      .select(col(name).as(key.name))
  }
}
