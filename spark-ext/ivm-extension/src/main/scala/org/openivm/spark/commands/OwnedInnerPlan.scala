package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.openivm.spark.common.{MvCatalog, MvMetadata, RefreshPolicy}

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

  final def createChild(
      spark: SparkSession,
      child: TableIdentifier,
      cut: CdfCreateSnapshots.Captured,
      owner: Option[OwnedInnerView.Owner] = None,
      parentProperties: Map[String, String] = Map.empty
  ): MvMetadata = {
    require(cut.sources.contains(source), "Owned inner plan does not belong to the captured cut")
    val childCut = cut.snapshotsFor(Set(source.name))
    CreateMaterializedViewCommand(
      child,
      spark.sessionState.sqlParser.parsePlan(innerSql),
      childProperties ++ OwnedInnerLifecycle.inherited(parentProperties),
      ifNotExists = false,
      provider = None,
      originalQueryText = innerSql,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false,
      ownedInputCut = Some(childCut),
      ownedOwner = owner
    ).run(spark)
    MvCatalog.lookup(spark, child).getOrElse {
      throw new IllegalStateException("Owned inner CREATE did not publish its child metadata")
    }
  }
}
