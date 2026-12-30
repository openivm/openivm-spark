package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedWith}
import org.openivm.spark.common.MvMetadata

import java.util.Locale
import scala.collection.mutable
import scala.util.control.NonFatal

private[commands] object MvCreationNamespace {
  final case class Value(catalog: String, namespace: String) {
    def isCurrent(spark: SparkSession): Boolean =
      spark.catalog.currentCatalog().equalsIgnoreCase(catalog) &&
        spark.catalog.currentDatabase.equalsIgnoreCase(namespace)

    def applyTo(spark: SparkSession, viewName: String): Unit =
      try {
        spark.catalog.setCurrentCatalog(catalog)
        spark.catalog.setCurrentDatabase(namespace)
      } catch {
        case NonFatal(error) =>
          throw new IllegalStateException(
            s"Cannot safely reanalyze materialized view '$viewName': its stored creation catalog/namespace " +
              s"'$catalog.$namespace' cannot be selected",
            error
          )
      }
  }

  def properties(spark: SparkSession): Map[String, String] =
    Map(
      MvMetadata.CreationCatalogKey   -> spark.catalog.currentCatalog(),
      MvMetadata.CreationNamespaceKey -> spark.catalog.currentDatabase
    )

  /** Legacy definitions are usable only when their SQL has no unqualified table references. */
  def resolve(spark: SparkSession, meta: MvMetadata): Option[Value] = {
    val catalog   = meta.properties.get(MvMetadata.CreationCatalogKey)
    val namespace = meta.properties.get(MvMetadata.CreationNamespaceKey)
    (catalog, namespace) match {
      case (Some(c), Some(n)) if c.nonEmpty && n.nonEmpty => Some(Value(c, n))
      case (None, None) =>
        val unresolved =
          try unqualifiedRelations(spark, meta.querySql)
          catch {
            case NonFatal(error) =>
              throw new IllegalStateException(
                s"Cannot safely refresh materialized view '${meta.name}': its legacy registration has no stored " +
                  "creation catalog/namespace, and its definition cannot be checked for unqualified sources",
                error
              )
          }
        if (unresolved.nonEmpty)
          throw new IllegalStateException(
            s"Cannot safely refresh materialized view '${meta.name}': its legacy registration has no stored " +
              s"creation catalog/namespace and its definition contains unqualified relation(s): " +
              unresolved.distinct.sorted.mkString(", ")
          )
        None
      case _ =>
        throw new IllegalStateException(
          s"Cannot safely refresh materialized view '${meta.name}': its stored creation catalog/namespace is incomplete"
        )
    }
  }

  private def unqualifiedRelations(spark: SparkSession, sql: String): Seq[String] = {
    val plan    = spark.sessionState.sqlParser.parsePlan(sql)
    val results = mutable.ArrayBuffer.empty[String]

    def visitExpressions(plan: LogicalPlan, visibleCtes: Set[String]): Unit =
      plan.expressions.foreach(_.foreach {
        case subquery: SubqueryExpression => visit(subquery.plan, visibleCtes)
        case _                            =>
      })

    def visit(plan: LogicalPlan, visibleCtes: Set[String]): Unit = plan match {
      case withCtes: UnresolvedWith =>
        var scope = visibleCtes
        withCtes.cteRelations.foreach { case (name, definition) =>
          visit(definition, scope)
          scope += name.toLowerCase(Locale.ROOT)
        }
        visit(withCtes.child, scope)
      case relation: UnresolvedRelation =>
        if (relation.multipartIdentifier.size == 1) {
          val name = relation.multipartIdentifier.head
          if (!visibleCtes(name.toLowerCase(Locale.ROOT))) results += name
        }
        visitExpressions(relation, visibleCtes)
      case other =>
        other.children.foreach(visit(_, visibleCtes))
        other.innerChildren.collect { case child: LogicalPlan => child }.foreach(visit(_, visibleCtes))
        visitExpressions(other, visibleCtes)
    }

    visit(plan, Set.empty)
    results.toVector
  }
}
