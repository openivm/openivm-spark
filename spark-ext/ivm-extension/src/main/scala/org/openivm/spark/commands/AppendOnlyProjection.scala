package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  AttributeMap,
  Expression,
  NamedExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, Filter, LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{MvProjectionSource, StagingDeltaView}

import scala.util.control.NonFatal

private[commands] object AppendOnlyProjection {
  val EnabledKey = "spark.openivm.refresh.appendOnlyProjection.enabled"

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
        val physical = leaf match {
          case v: View if MvProjectionSource.isProjection(v) => Some(v.desc.identifier)
          case r: LogicalRelation                            => r.catalogTable.map(_.identifier)
          case _                                             => None
        }
        physical.filter(id => id.database == sourceId.database && resolve(id.table, sourceId.table))
          .flatMap(_ => replacement(leaf))
    }
    replace(plan)
  }

  private def rebind(expression: Expression, bindings: AttributeMap[Attribute]): Expression =
    expression.transform { case attribute: Attribute => bindings(attribute) }
}
