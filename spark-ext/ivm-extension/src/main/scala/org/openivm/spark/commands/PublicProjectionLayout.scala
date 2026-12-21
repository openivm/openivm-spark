package org.openivm.spark.commands

import com.fasterxml.jackson.core.JsonProcessingException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Cast, ExprId, Expression, UpCast}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.DataType
import org.openivm.spark.common.{MvCatalog, MvMetadata, PublicOutputNames}

import scala.util.control.NonFatal

/** Whether a registered public view is the row-local projection that CREATE and policy publication generate over
  * a materialized view's backing table. The expectation comes from the stored catalog row: its layout, its
  * public output names and the columns of its analyzed query. The query is analyzed only where it binds to the
  * source tables the row recorded at CREATE, with no session-local view in the way. Neither the view's own
  * marker nor an earlier lookup of the same view can vouch for it.
  */
private[commands] object PublicProjectionLayout {

  sealed trait Verdict

  /** The view is the generated projection. */
  case object Generated extends Verdict

  /** The row is sound and the view is something else, so the peer is a substitute. */
  case object Substituted extends Verdict

  /** The row cannot be bound to the sources it was created over, so it proves nothing about the view. */
  case object Unproved extends Verdict

  def verdict(spark: SparkSession, view: View, upstream: MvMetadata): Verdict =
    if (
      !upstream.usesBackingDataTable || RefreshPolicyTransition.wrapper(upstream) != ((None, None)) ||
      !sameName(spark, view.desc.identifier, upstream.name) ||
      view.desc.properties.get(PublicOutputNames.CatalogProperty) !=
        upstream.properties.get(PublicOutputNames.CatalogProperty)
    ) Substituted
    else
      decode(upstream).flatMap(names => publicColumns(spark, upstream, names).map(names -> _)) match {
        case Some((names, columns)) => if (projects(spark, view, columns, names)) Generated else Substituted
        case None                   => Unproved
      }

  private def sameName(spark: SparkSession, left: TableIdentifier, right: TableIdentifier): Boolean = {
    val resolver = spark.sessionState.conf.resolver
    val (a, b)   = (MvCatalog.qualifiedName(spark, left), MvCatalog.qualifiedName(spark, right))
    resolver(a.table, b.table) && a.database.zip(b.database).exists { case (x, y) => resolver(x, y) }
  }

  private def decode(upstream: MvMetadata): Option[PublicOutputNames] =
    try Some(PublicOutputNames.of(upstream.properties))
    catch { case _: IllegalArgumentException | _: JsonProcessingException => None }

  /** The columns CREATE exposes, in order: the analyzed query output under its public names. CREATE resolved the
    * query in the current database of its caller, which the row does not record. The namespace of the view and
    * those of its stored sources are the candidates, and the first one that resolves the query to exactly the
    * stored sources is the binding CREATE used.
    */
  private def publicColumns(
      spark: SparkSession,
      upstream: MvMetadata,
      names: PublicOutputNames
  ): Option[Seq[(String, DataType)]] = {
    val sourceDatabases = upstream.sourceTables.map(_.split('.')).collect { case Array(database, _) => Some(database) }
    val candidates = (if (upstream.name.database.isEmpty) Seq(None) else Seq(upstream.name.database)) ++ sourceDatabases
    candidates.distinct.iterator.map(columnsIn(spark, upstream, names, _)).collectFirst { case Some(columns) =>
      columns
    }
  }

  private def columnsIn(
      spark: SparkSession,
      upstream: MvMetadata,
      names: PublicOutputNames,
      database: Option[String]
  ): Option[Seq[(String, DataType)]] =
    try
      SparkSessionAccess.withIsolatedSession(spark) { owner =>
        // A session-local view of the caller must not stand in for a table that CREATE read.
        val catalog = owner.sessionState.catalog
        catalog.listLocalTempViews("*").foreach(view => catalog.dropTempView(view.table))
        upstream.name.catalog.foreach(owner.catalog.setCurrentCatalog)
        database.foreach(owner.catalog.setCurrentDatabase)
        val analyzed = owner.sql(upstream.querySql).queryExecution.analyzed
        if (boundTo(spark, analyzed, upstream))
          Some(analyzed.output.map(a => names.publicName(a.name) -> a.dataType))
        else None
      }
    catch { case NonFatal(_) => None }

  private def boundTo(spark: SparkSession, analyzed: LogicalPlan, upstream: MvMetadata): Boolean = {
    def key(name: String): String =
      if (spark.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(java.util.Locale.ROOT)
    MvCommandHelper.collectSourceSchemas(analyzed)._1.map(key).toSet == upstream.sourceTables.map(key).toSet
  }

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

  /** Whether `leaf` reads the whole table at its latest version. A time-travel, partition-path or other partial
    * leaf returns other rows than the table holds now, so it is not the live backing table. Delta keeps a partition
    * restriction on the file index rather than in a Catalyst filter.
    */
  private def liveDeltaScan(leaf: LogicalPlan): Boolean = leaf match {
    case relation: LogicalRelation =>
      relation.relation match {
        case files: HadoopFsRelation =>
          files.location match {
            case log: TahoeLogFileIndex =>
              log.versionToUse.isEmpty && log.partitionFilters.isEmpty && log.path == log.deltaLog.dataPath
            case _ => false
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
