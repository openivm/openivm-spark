package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.MvMetadata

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

  /** Legacy definitions retain their pre-metadata session namespace resolution behavior. */
  def resolve(spark: SparkSession, meta: MvMetadata): Option[Value] = {
    val catalog   = meta.properties.get(MvMetadata.CreationCatalogKey)
    val namespace = meta.properties.get(MvMetadata.CreationNamespaceKey)
    (catalog, namespace) match {
      case (Some(c), Some(n)) if c.nonEmpty && n.nonEmpty => Some(Value(c, n))
      case (None, None)                                   => None
      case _ =>
        throw new IllegalStateException(
          s"Cannot safely refresh materialized view '${meta.name}': its stored creation catalog/namespace is incomplete"
        )
    }
  }
}
