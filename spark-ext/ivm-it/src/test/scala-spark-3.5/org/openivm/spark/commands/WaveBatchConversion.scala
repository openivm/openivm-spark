package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.delta.catalog.DeltaCatalog

object WaveBatchConversion {
  def resolve(spark:SparkSession,cat:DeltaCatalog,tables:Seq[CatalogTable]):Option[Seq[DataFrame]] = {
    require(!cat.getClass.getMethods.exists(_.getName=="loadCatalogTable"))
    None
  }
}
