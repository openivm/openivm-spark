package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.{AliasIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, Expression, NamedExpression, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, Filter, LogicalPlan, Project, SubqueryAlias, Union, UnresolvedWith, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{MvProjectionSource, StagingDeltaView}
import org.openivm.spark.parser.SparkParserCompat

import scala.util.control.NonFatal

private[commands] object AppendOnlyProjection {
  val EnabledKey = "spark.openivm.refresh.appendOnlyProjection.enabled"
  val DistinctUnionEnabledKey = "spark.openivm.refresh.appendDistinctUnion.enabled"

  private val ContextExpressions = Set(
    "current_date",
    "current_timestamp",
    "localtimestamp",
    "now",
    "current_user",
    "session_user",
    "current_database",
    "current_catalog",
    "current_schema",
    "current_timezone"
  )

  private def rowLocal(expression: Expression): Boolean =
    expression.deterministic && !SubqueryExpression.hasSubquery(expression) &&
      !expression.exists(e => ContextExpressions.contains(e.prettyName))

  private def quoteIdent(name: String): String = s"`${name.replace("`", "``")}`"

  /** Reuse the resolved SELECT over the registered append rows. A chain of projections
    * and filters preserves bag multiplicity, including duplicate outputs and NULLs.
    */
  def project(spark: SparkSession, query: String, source: String): Option[DataFrame] =
    rebindQuery(spark, query, source, distinct = false, replacementRows = changeRows(spark, source))

  def distinctDelta(spark: SparkSession, query: String, source: String): Option[DataFrame] =
    rebindQuery(spark, query, source, distinct = true, replacementRows = changeRows(spark, source)).map(_.distinct())

  def distinctAt(spark: SparkSession, query: String, source: String, version: Long): Option[DataFrame] =
    rebindQuery(spark, query, source, distinct = true,
      replacementRows = MvProjectionSource.read(spark, source, Map("versionAsOf" -> version.toString))).map(_.distinct())

  def supportsDistinct(spark: SparkSession, analyzed: LogicalPlan, source: String): Boolean =
    InlineCTE(alwaysInline = true)(analyzed) match {
      case Distinct(child) => replaceSource(spark, child, source)(Some(_)).isDefined
      case _               => false
    }

  /** DISTINCT over row-local UNION ALL can read only append rows. Reuse the
    * compiler's physical projection so the hidden group keys stay consistent.
    */
  def distinctUnion(
      spark: SparkSession,
      query: String,
      physicalQuery: String,
      sources: Seq[String],
      keys: Seq[String],
      target: DataFrame
  ): Option[DataFrame] = try {
    val parser   = spark.sessionState.sqlParser
    val analyzed = InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed)
    val visible  = analyzed.output.map(_.name)
    val fields   = target.schema.fields.toSeq
    val appends = sources.map { source =>
      parser.parseMultipartIdentifier(source) -> StagingDeltaView.deltaViewName(source)
    }.toMap

    def forwardsColumns(project: Project): Boolean =
      project.projectList.size == project.child.output.size &&
        project.projectList.zip(project.child.output).forall {
          case (alias: Alias, column) => alias.name == column.name && alias.child == column
          case (expression, column)  => expression == column
        }

    @scala.annotation.tailrec
    def unwrap(node: LogicalPlan): LogicalPlan = node match {
      case p: Project if forwardsColumns(p) => unwrap(p.child)
      case alias: SubqueryAlias             => unwrap(alias.child)
      case _                                => node
    }

    def rowLocalUnion(node: LogicalPlan): Boolean = node match {
      case p: Project if p.projectList.forall(rowLocal) => rowLocalUnion(p.child)
      case f: Filter if rowLocal(f.condition)         => rowLocalUnion(f.child)
      case alias: SubqueryAlias                       => rowLocalUnion(alias.child)
      case union: Union                               => union.children.forall(rowLocalUnion)
      case leaf                                       => physicalTable(leaf).isDefined
    }

    val supported = unwrap(analyzed) match {
      case Distinct(child) => child.exists(_.isInstanceOf[Union]) && rowLocalUnion(child)
      case _               => false
    }
    val reserved = Set("openivm_multiplicity", "openivm_timestamp")
    if (
      !supported || visible.isEmpty || visible.distinct != visible || keys.size != visible.size ||
      keys.toSet != visible.toSet || visible.exists(name => reserved.contains(name.toLowerCase(java.util.Locale.ROOT))) ||
      fields.exists(f => !CdfNetChangeGrouping.lossless(f.dataType)) ||
      fields.exists(f => !visible.contains(f.name) && !f.name.matches("openivm_group_key_[0-9]+"))
    ) return None

    val reboundSources = scala.collection.mutable.Set.empty[Seq[String]]
    def rebindTables(plan: LogicalPlan, scope: Set[String]): LogicalPlan = plan match {
      case withCtes: UnresolvedWith =>
        var ctes = scope
        val rebound = SparkParserCompat.rebindCtes(withCtes, {
          case alias: SubqueryAlias =>
            val definition = rebindTables(alias, ctes)
            ctes += alias.identifier.name
            definition
          case _ => throw new IllegalArgumentException("Expected a named GROUP BY CTE")
        })
        rebound.copy(child = rebindTables(withCtes.child, ctes))
      case relation: UnresolvedRelation if appends.contains(relation.multipartIdentifier) =>
        val identifier = relation.multipartIdentifier
        reboundSources += identifier
        SubqueryAlias(
          AliasIdentifier(identifier.last, identifier.dropRight(1)),
          relation.copy(multipartIdentifier = Seq(appends(identifier)))
        )
      case relation: UnresolvedRelation =>
        require(relation.multipartIdentifier.size == 1 && scope.contains(relation.multipartIdentifier.head),
          "Unexpected source in the DISTINCT UNION projection")
        relation
      case node =>
        require(!node.expressions.exists(SubqueryExpression.hasSubquery), "Unexpected subquery in DISTINCT UNION")
        node.mapChildren(child => rebindTables(child, scope))
    }

    val bound = rebindTables(parser.parsePlan(physicalQuery), Set.empty)
    if (reboundSources.toSet != appends.keySet) return None
    val rows = StreamingDatasetAccess.ofRows(spark, bound)
    if (rows.schema.fields.map(f => f.name -> f.dataType).toSeq != fields.map(f => f.name -> f.dataType)) return None
    val matches = keys.map { key =>
      col(s"openivm_new.${quoteIdent(key)}").eqNullSafe(col(s"openivm_existing.${quoteIdent(key)}"))
    }.reduce(_ && _)
    Some(rows.alias("openivm_new").join(target.alias("openivm_existing"), matches, "left_anti"))
  } catch {
    case NonFatal(_) => None
  }

  private def changeRows(spark: SparkSession, source: String): DataFrame =
    spark.table(quoteIdent(StagingDeltaView.deltaViewName(source)))

  private def rebindQuery(spark: SparkSession, query: String, source: String, distinct: Boolean,
      replacementRows: => DataFrame): Option[DataFrame] = try {
    val delta = replacementRows
    val analyzed = InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed)
    val body = analyzed match {
      case Distinct(child) if distinct => child
      case _ if distinct               => return None
      case _                           => analyzed
    }
    replaceSource(spark, body, source) { leaf =>
      val input = delta.select(leaf.output.map(a => delta.col(quoteIdent(a.name))): _*)
      val replacement = input.queryExecution.analyzed
      if (replacement.output.map(_.dataType) == leaf.output.map(_.dataType)) Some(replacement) else None
    }.map(StreamingDatasetAccess.ofRows(spark, _))
  } catch {
    case NonFatal(_) => None
  }

  private def replaceSource(spark: SparkSession, plan: LogicalPlan, source: String)(
      replacement: LogicalPlan => Option[LogicalPlan]
  ): Option[LogicalPlan] = {
    val sourceId = spark.sessionState.sqlParser.parseTableIdentifier(source)
    val resolve = spark.sessionState.conf.resolver

    def replace(node: LogicalPlan): Option[LogicalPlan] = node match {
      case p: Project if p.projectList.forall(rowLocal) =>
        replace(p.child).map { child =>
          val bindings = AttributeMap(p.child.output.zip(child.output))
          val project  = p.projectList.map(expression => rebind(expression, bindings).asInstanceOf[NamedExpression])
          Project(project, child)
        }
      case f: Filter if rowLocal(f.condition) =>
        replace(f.child).map { child =>
          Filter(rebind(f.condition, AttributeMap(f.child.output.zip(child.output))), child)
        }
      case alias: SubqueryAlias => replace(alias.child).map(child => alias.copy(child = child))
      case leaf =>
        physicalTable(leaf).filter(id => id.database == sourceId.database && resolve(id.table, sourceId.table))
          .flatMap(_ => replacement(leaf))
    }
    replace(plan)
  }

  private def physicalTable(leaf: LogicalPlan): Option[TableIdentifier] = leaf match {
    case v: View if MvProjectionSource.isProjection(v) => Some(v.desc.identifier)
    case r: LogicalRelation                           => r.catalogTable.map(_.identifier)
    case _                                            => None
  }

  private def rebind(expression: Expression, bindings: AttributeMap[Attribute]): Expression =
    expression.transform { case attribute: Attribute => bindings(attribute) }
}
