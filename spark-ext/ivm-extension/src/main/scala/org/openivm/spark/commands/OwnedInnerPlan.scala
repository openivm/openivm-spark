package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** One child and its consumer; recognition and SQL rendering belong to the operator-specific planner. */
private[commands] trait OwnedInnerPlan {
  def innerSql: String
  def source: CdfCreateSnapshots.Source
  def inner: LogicalPlan
  def outerSql(child: TableIdentifier): String
  def outerPlan(child: TableIdentifier): LogicalPlan
  def bind(spark: SparkSession, rows: DataFrame): DataFrame

  def childProperties: Map[String, String] = {
    val required = inner.output.filterNot(_.nullable).map(_.name).toArray
    if (required.isEmpty) Map.empty
    else Map(MvColumnContract.Property -> new ObjectMapper().writeValueAsString(required))
  }

  final def admitsOuter(spark: SparkSession, child: TableIdentifier): Boolean = {
    val preview = outerPlan(child)
    val sources = (MvCommandHelper.collectSourceSchemas(preview)._1 :+ MvCommandHelper.metaName(child)).distinct
    ClockedCdf.prepare(spark, outerSql(child), preview, sources, sourceLocal = true).nonEmpty
  }
}
