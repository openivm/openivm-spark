package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.plans.logical.SubqueryAlias
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.StreamingDatasetAccess

object WaveBatchConversion {
  def resolve(spark:SparkSession,cat:DeltaCatalog,tables:Seq[CatalogTable]):Option[Seq[DataFrame]] = Some {
    tables.map { t =>
      val id = Identifier.of(Array(t.database),t.identifier.table)
      val loaded = cat.loadCatalogTable(id,t)
      val relation = DataSourceV2Relation.create(loaded,Some(cat),Some(id))
      StreamingDatasetAccess.ofRows(spark,SubqueryAlias(Seq(cat.name(),t.database,t.identifier.table),relation))
    }
  }
}
