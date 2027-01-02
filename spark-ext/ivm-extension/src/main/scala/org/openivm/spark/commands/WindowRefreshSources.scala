package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.openivm.spark.common.{MvProjectionSource, PathInputs}

import java.util.Locale

private[commands] object WindowRefreshSources {

  /** Public MV projections are source boundaries, like registered tables. A Delta table read by path is named by
    * [[PathInputs]].
    */
  def identifier(plan: LogicalPlan): Option[TableIdentifier] = plan match {
    case input: OwnedInnerInput                              => Some(input.identifier)
    case alias: SubqueryAlias                                => identifier(alias.child)
    case view: View if MvProjectionSource.isProjection(view) => Some(view.desc.identifier)
    case PathInputs.Scan(_)                                  => PathInputs.identifier(plan)
    case relation: LogicalRelation                           => relation.catalogTable.map(_.identifier)
    case relation: DataSourceV2Relation =>
      relation.identifier.flatMap { id =>
        val namespace = id.namespace()
        if (namespace.length > 1) None else Some(TableIdentifier(id.name(), namespace.headOption))
      }
    case _ => None
  }

  /** The window proofs bind signed inputs by short name, so reject ambiguous short names. */
  def resolve(spark: SparkSession, sources: Seq[String]): Option[LogicalPlan => Option[String]] = {
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> spark.sessionState.sqlParser.parseTableIdentifier(source))
    if (ids.map(_._2.table.toLowerCase(Locale.ROOT)).distinct.size != ids.size) None
    else
      Some(plan =>
        identifier(plan).flatMap { id =>
          ids.collectFirst {
            case (source, candidate)
                if resolver(candidate.table, id.table) &&
                  candidate.database.zip(id.database).forall { case (a, b) => resolver(a, b) } =>
              source
          }
        }
      )
  }
}
