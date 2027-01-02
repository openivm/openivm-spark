package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationRef, LeafNode, LocalRelation, OneRowRelation, WithCTE}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.StatementSnapshots

import scala.util.Try

private[commands] object WindowCompactSnapshot {
  val Config = "spark.openivm.refresh.windowCompactSnapshot.enabled"

  /** A whole-window replacement can read the original shared CTEs at the captured CDF end version. */
  def rows(
      spark: SparkSession,
      query: String,
      source: String,
      sourceSchema: StructType,
      endVersion: Long,
      expected: StructType
  ): Option[DataFrame] = Try {
    val plan = StatementSnapshots.analysis(spark, query)
    val sharesCte = plan match {
      case withCtes: WithCTE =>
        withCtes.collect { case ref: CTERelationRef => ref.cteId }.groupBy(identity).values.exists(_.size > 1)
      case _ => false
    }
    require(sharesCte && !plan.isStreaming && MvDeterminism.varyingExpressions(plan).isEmpty)
    require(!plan.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit))))
    require(WindowRankOne.outputOnlyRankFields(plan))
    require(plan.collect { case leaf: LeafNode => leaf }.forall {
      case _: CTERelationRef | _: LocalRelation | _: OneRowRelation => true
      case logical: LogicalRelation =>
        logical.relation match {
          case relation: HadoopFsRelation => relation.location.isInstanceOf[TahoeFileIndex]
          case _                          => false
        }
      case _ => false
    })
    val captured = CdfCreateSnapshots.capture(spark, Seq(source), Map(source -> sourceSchema), Nil, plan)
    require(captured.sources.size == 1 && captured.versions.get(source).contains(endVersion))
    val rows = captured.initialRows(spark, plan)
    require(rows.schema.map(f => f.name -> f.dataType) == expected.map(f => f.name -> f.dataType))
    rows
  }.toOption
}
