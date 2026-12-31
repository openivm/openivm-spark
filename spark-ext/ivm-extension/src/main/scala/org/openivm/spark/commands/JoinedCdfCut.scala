package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Sum}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode

/** Execution-only current images. Keep the analyzed aliases, column IDs and public view
  * projections intact; only replace the underlying unversioned Delta scans.
  */
private[commands] final class JoinedCdfCut(spark: SparkSession, val snapshots: Map[String, Snapshot]) {
  private lazy val sources = snapshots.map { case (name, snapshot) =>
    name -> CdfCreateSnapshots.Source(
      name,
      snapshot.deltaLog.dataPath.toString,
      snapshot.metadata.id,
      snapshot.version,
      snapshot.schema,
      tracked = true
    )
  }

  def snapshotTempViewName(name: String): String =
    CdfCreateSnapshots.snapshotTempViewName(sources.getOrElse(name, throw new IllegalArgumentException(name)))

  def snapshotTempViewNames: Map[String, String] =
    sources.keysIterator.map(name => name -> snapshotTempViewName(name)).toMap

  private lazy val scans = sources.values.groupBy(_.dataPath).map { case (path, inputs) =>
    require(inputs.map(s => s.tableId -> s.version).toSet.size == 1, "Conflicting joined CDF source cuts")
    val source = inputs.head
    val plan   = CdfCreateSnapshots.readSnapshot(spark, source).queryExecution.analyzed
    val leaves = plan.collect { case r: LogicalRelation => r }
    require(leaves.size == 1, s"Expected a single Delta scan for '${source.name}'")
    path -> (source, leaves.head)
  }

  def bind(plan: LogicalPlan): LogicalPlan =
    if (sources.isEmpty) plan
    else
      plan.transformDownWithSubqueries { case leaf: LogicalRelation =>
        val scan = for {
          files <- Option(leaf.relation).collect { case f: HadoopFsRelation => f }
          index <- Option(files.location).collect { case i: TahoeLogFileIndex if i.versionToUse.isEmpty => i }
        } yield index
        scan.fold(leaf) { index =>
          val path = index.deltaLog.dataPath.toString
          val (source, pinned) =
            scans.getOrElse(path, throw new IllegalStateException(s"Uncollected joined CDF input '$path'"))
          val registered = leaf.catalogTable.map(_.identifier).flatMap { id =>
            sources.get(id.database.fold(id.table)(db => s"$db.${id.table}"))
          }
          require(
            registered.forall(_.dataPath == path) && index.metadata.id == source.tableId &&
              index.partitionFilters.isEmpty && leaf.output.map(a => a.name -> a.dataType) ==
              pinned.output.map(a => a.name -> a.dataType),
            s"Joined CDF input '${source.name}' does not match its collected snapshot"
          )
          leaf.copy(relation = pinned.relation)
        }
      }

  def rows(name: String, input: DataFrame): DataFrame =
    sources.get(name).fold(input) { source =>
      val pinned = StreamingDatasetAccess.ofRows(spark, bind(input.queryExecution.analyzed))
      CdfCreateSnapshots.verifyRead(pinned, name, source.dataPath, source.tableId, source.version)
      pinned
    }
}

private[commands] object JoinedCdfCut {

  /** Whether a refresh of `refreshType` reads its inputs again after it collects their changes: it recomputes the rows
    * of the affected keys, or the affected groups of an aggregate other than SUM, COUNT or AVG.
    */
  def rereadsInputs(refreshType: Int, query: => Option[LogicalPlan]): Boolean = refreshType match {
    case RefreshTypeCode.AggregateHaving | RefreshTypeCode.WindowPartition | RefreshTypeCode.GroupRecompute |
        RefreshTypeCode.SemiAntiRecompute =>
      true
    case RefreshTypeCode.AggregateGroup | RefreshTypeCode.SimpleAggregate =>
      query.exists(_.exists(_.expressions.exists(_.exists {
        case aggregate: AggregateExpression =>
          aggregate.isDistinct || !(aggregate.aggregateFunction match {
            case _: Sum | _: Count | _: Average => true
            case _                              => false
          })
        case _ => false
      })))
    case _ => false
  }
}
