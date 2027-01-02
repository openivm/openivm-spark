package org.openivm.spark.common

import java.util.Locale

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, ExprId, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  Project,
  Sort,
  SubqueryAlias,
  View,
  Window
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}
import org.openivm.spark.common.DeltaCommits._

/** Delta column mapping gives every column a physical identity: an ID and a physical name. Dropping a column and
  * adding one with the same name and type, or swapping two columns by renames, keeps the logical schema. Every
  * existing row then reads another physical column, and no change row records that. A change range that crosses such
  * a commit cannot be applied on top of rows read before it.
  */
private[spark] object SourceColumnIdentity {

  /** Typed reason of a change range whose columns changed physical identity. */
  val Reason = "source_column_identity_changed"

  private val IdKey           = "delta.columnMapping.id"
  private val PhysicalNameKey = "delta.columnMapping.physicalName"

  /** Lower-case names of the top-level columns of `before` that `after` no longer has, or whose physical identity,
    * or that of a nested field, differs. Without column mapping a column's physical name is its own name.
    */
  def changed(before: StructType, after: StructType): Set[String] = {
    val current = byName(after)
    before.fields.collect {
      case field if !current.get(lower(field.name)).exists(same(field, _)) => lower(field.name)
    }.toSet
  }

  /** Lower-case names of the `columns` of `latest`, or of all its columns when `None`, that one of the `history`
    * schemas lacks or gives another physical identity, as dropping a column and adding it again, swapping two columns
    * by renames or renaming a column away and back does. Other columns never count, and a column `latest` lacks is the
    * logical schema check's to report.
    */
  def unstable(history: Seq[StructType], latest: StructType, columns: Option[Set[String]]): Set[String] = {
    val read = byName(latest).filter { case (name, _) => columns.forall(_.contains(name)) }
    history.flatMap { schema =>
      val fields = byName(schema)
      read.collect { case (name, field) if !fields.get(name).exists(same(_, field)) => name }
    }.toSet
  }

  /** [[unstable]] across the schemas `log`'s table had from version `version` to its latest snapshot. Throws when that
    * version is newer than the table's latest one or the log after it can no longer be read.
    */
  def remappedSince(log: DeltaLog, version: Long, columns: Option[Set[String]]): Set[String] = {
    val latest = log.update()
    require(latest.version >= version, s"version $version is newer than the table's latest version ${latest.version}")
    val schemas =
      if (latest.version == version) Vector.empty
      else
        log
          .commits(version + 1L, failOnDataLoss = true)
          .takeWhile(_._1 <= latest.version)
          .flatMap(_._2.collect { case metadata: Metadata => metadata.schema })
          .toVector
    if (schemas.isEmpty) Set.empty
    else unstable(StatementSnapshots.version(log, version).metadata.schema +: schemas, latest.metadata.schema, columns)
  }

  /** Lower-case names of the columns of `source`'s Delta table that `plan` reads, or `None` when that cannot be
    * shown. A public MV projection contributes the backing names of its output columns. An operator that consumes
    * whole input rows, such as a set operation or DISTINCT, reads every column of its inputs, and a column that
    * Spark's column pruning drops, such as one a `SELECT *` in a CTE brings in and a later projection drops, is not
    * read (#319).
    */
  def referenced(plan: LogicalPlan, source: String): Option[Set[String]] =
    try {
      val target      = lower(source)
      val columns     = mutable.ArrayBuffer.empty[(Attribute, String)]
      val used        = mutable.HashSet.empty[ExprId]
      lazy val pruned = UsedAttributes(plan)

      def named(id: TableIdentifier): Boolean = lower(id.database.fold(id.table)(db => s"$db.${id.table}")) == target
      def visit(node: LogicalPlan, root: Boolean): Unit = {
        if (root) node.output.foreach(attribute => used += attribute.exprId)
        node match {
          case view: View if MvProjectionSource.isProjection(view) && named(view.desc.identifier) =>
            val names = PublicOutputNames.of(view.desc.properties)
            view.output.foreach(attribute => columns += attribute -> names.physical(attribute.name))
          case relation: LogicalRelation if relation.catalogTable.exists(table => named(table.identifier)) =>
            relation.output.foreach(attribute => columns += attribute -> attribute.name)
          case scan @ PathInputs.Scan(path) if lower(PathInputs.name(path)) == target =>
            scan.output.foreach(attribute => columns += attribute -> attribute.name)
          case relation: DataSourceV2Relation
              if relation.identifier.exists(id => lower((id.namespace() :+ id.name()).mkString(".")) == target) =>
            relation.output.foreach(attribute => columns += attribute -> attribute.name)
          case _ => ()
        }
        node.references.foreach(attribute => used += attribute.exprId)
        node match {
          case _: Project | _: Aggregate | _: Filter | _: Join | _: Sort | _: SubqueryAlias | _: View | _: Window |
              _: LocalLimit | _: GlobalLimit =>
            ()
          case _ => node.children.foreach(_.output.foreach(attribute => used += attribute.exprId))
        }
        node.expressions.foreach(_.foreach {
          case subquery: SubqueryExpression => visit(subquery.plan, root = true)
          case _                            => ()
        })
        node.children.foreach(visit(_, root = false))
      }
      visit(plan, root = true)
      if (columns.isEmpty) None
      else
        Some(columns.collect {
          case (attribute, name) if used.contains(attribute.exprId) && pruned(attribute.exprId) => lower(name)
        }.toSet)
    } catch { case NonFatal(_) => None }

  private def same(left: StructField, right: StructField): Boolean = {
    def physical(field: StructField): String =
      if (field.metadata.contains(PhysicalNameKey)) field.metadata.getString(PhysicalNameKey) else field.name
    def id(field: StructField): Option[Long] =
      if (field.metadata.contains(IdKey)) Some(field.metadata.getLong(IdKey)) else None
    physical(left) == physical(right) && (id(left).isEmpty || id(right).isEmpty || id(left) == id(right)) &&
    sameNested(left.dataType, right.dataType)
  }

  // A type change is the logical schema check's to report.
  private def sameNested(left: DataType, right: DataType): Boolean = (left, right) match {
    case (l: StructType, r: StructType) =>
      val current = byName(r)
      l.fields.forall(field => current.get(lower(field.name)).exists(same(field, _)))
    case (l: ArrayType, r: ArrayType) => sameNested(l.elementType, r.elementType)
    case (l: MapType, r: MapType)     => sameNested(l.keyType, r.keyType) && sameNested(l.valueType, r.valueType)
    case _                            => true
  }

  private def byName(struct: StructType): Map[String, StructField] =
    struct.fields.map(field => lower(field.name) -> field).toMap

  private def lower(value: String): String = value.toLowerCase(Locale.ROOT)
}
