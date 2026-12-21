package org.openivm.spark.commands

import com.fasterxml.jackson.core.JsonProcessingException
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Cast, ExprId, Expression, UpCast}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.DataType
import org.openivm.spark.common.{MvCatalog, MvMetadata, PublicOutputNames}

/** Whether a registered public view is the row-local projection that CREATE and policy publication generate over
  * a materialized view's backing table. The expectation comes from the stored catalog row: its layout, its
  * public output names and the columns of its analyzed query, resolved in the namespace that owns the query.
  * Neither the view's own marker nor an earlier lookup of the same view can vouch for it. A property that
  * cannot be decoded, or a query that cannot be analyzed, proves nothing.
  */
private[commands] object PublicProjectionLayout {

  def generatedFor(spark: SparkSession, view: View, upstream: MvMetadata): Boolean =
    upstream.usesBackingDataTable && RefreshPolicyTransition.wrapper(upstream) == ((None, None)) &&
      sameName(spark, view.desc.identifier, upstream.name) &&
      view.desc.properties.get(PublicOutputNames.CatalogProperty) ==
      upstream.properties.get(PublicOutputNames.CatalogProperty) &&
      decode(upstream).exists { names =>
        publicColumns(spark, upstream, names).exists(columns => projects(spark, view, columns, names))
      }

  private def sameName(spark: SparkSession, left: TableIdentifier, right: TableIdentifier): Boolean = {
    val resolver = spark.sessionState.conf.resolver
    val (a, b)   = (MvCatalog.qualifiedName(spark, left), MvCatalog.qualifiedName(spark, right))
    resolver(a.table, b.table) && a.database.zip(b.database).exists { case (x, y) => resolver(x, y) }
  }

  private def decode(upstream: MvMetadata): Option[PublicOutputNames] =
    try Some(PublicOutputNames.of(upstream.properties))
    catch { case _: IllegalArgumentException | _: JsonProcessingException => None }

  /** The columns CREATE exposes, in order: the analyzed query output under its public names. Unqualified
    * sources resolve in the namespace of the materialized view, not in the caller's.
    */
  private def publicColumns(
      spark: SparkSession,
      upstream: MvMetadata,
      names: PublicOutputNames
  ): Option[Seq[(String, DataType)]] =
    try
      Some(SparkSessionAccess.withIsolatedSession(spark) { owner =>
        upstream.name.catalog.foreach(owner.catalog.setCurrentCatalog)
        upstream.name.database.foreach(owner.catalog.setCurrentDatabase)
        owner.sql(upstream.querySql).queryExecution.analyzed.output.map(a => names.publicName(a.name) -> a.dataType)
      })
    catch { case _: AnalysisException => None }

  /** The public names are the resolver's concern, because consumers bind through it; the backing columns keep
    * the case-insensitive lookup that CREATE uses. Delta stores nested fields as nullable, so CREATE casts a
    * column back to the query's type whenever only the nullability differs, and a type matches regardless of it.
    */
  private def projects(
      spark: SparkSession,
      view: View,
      columns: Seq[(String, DataType)],
      names: PublicOutputNames
  ): Boolean = {
    val resolver = spark.sessionState.conf.resolver
    val fields   = view.desc.schema.fields
    val child    = view.child
    fields.length == columns.length && child.output.length == fields.length &&
    origins(child).exists { origin =>
      child.output.zip(fields).zip(columns).forall { case ((attribute, field), (name, dataType)) =>
        resolver(field.name, name) && DataType.equalsIgnoreNullability(field.dataType, dataType) &&
        DataType.equalsIgnoreNullability(attribute.dataType, dataType) &&
        origin.get(attribute.exprId).exists { lineage =>
          lineage.column.equalsIgnoreCase(names.physical(name)) && lineage.conversions <= 1
        }
      }
    }
  }

  /** Whether `leaf` reads the whole table at its latest version. A time-travel or partial-path leaf returns
    * other rows than the table holds now, so it is not the live backing table.
    */
  private def liveDeltaScan(leaf: LogicalPlan): Boolean = leaf match {
    case relation: LogicalRelation =>
      relation.relation match {
        case files: HadoopFsRelation =>
          files.location match {
            case log: TahoeLogFileIndex => log.versionToUse.isEmpty && log.path == log.deltaLog.dataPath
            case delta: TahoeFileIndex  => delta.path == delta.deltaLog.dataPath
            case _                      => false
          }
        case _ => false
      }
    case relation: DataSourceV2Relation =>
      relation.table match {
        case delta: DeltaTableV2 => delta.timeTravelOpt.isEmpty && delta.path == delta.deltaLog.dataPath
        case _                   => false
      }
    case _ => false
  }

  /** The backing column an output derives from and how many times its type changed on the way. CREATE copies
    * the physical column or casts it once to the public type, so a second type change, even one that restores
    * the public type, rewrites values. Casts that keep the type, such as the ones Spark adds when it applies a
    * view's stored schema, do not count.
    */
  private final case class Lineage(column: String, conversions: Int)

  /** The lineage of every output. Anything else, such as a filter, a limit, a computed expression, a second
    * relation or a historical scan, leaves the plan without one.
    */
  private def origins(plan: LogicalPlan): Option[Map[ExprId, Lineage]] = plan match {
    case alias: SubqueryAlias => origins(alias.child)
    case relation if liveDeltaScan(relation) =>
      Some(relation.output.map(a => a.exprId -> Lineage(a.name, 0)).toMap)
    case project: Project =>
      origins(project.child).flatMap { inner =>
        val named = project.projectList.map(e => origin(e, inner).map(e.exprId -> _))
        if (named.forall(_.nonEmpty)) Some(named.flatten.toMap) else None
      }
    case _ => None
  }

  private def origin(expression: Expression, inner: Map[ExprId, Lineage]): Option[Lineage] = expression match {
    case alias: Alias                  => origin(alias.child, inner)
    case attribute: AttributeReference => inner.get(attribute.exprId)
    case cast: Cast                    => converted(cast.child, cast.dataType, inner)
    case cast: UpCast                  => converted(cast.child, cast.dataType, inner)
    case _                             => None
  }

  private def converted(child: Expression, target: DataType, inner: Map[ExprId, Lineage]): Option[Lineage] =
    origin(child, inner).map { lineage =>
      if (child.dataType.catalogString == target.catalogString) lineage
      else lineage.copy(conversions = lineage.conversions + 1)
    }
}
