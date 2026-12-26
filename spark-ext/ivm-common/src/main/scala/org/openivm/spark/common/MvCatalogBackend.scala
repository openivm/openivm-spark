package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier

private[common] trait MvCatalogBackend {
  def ensureTables(spark: SparkSession): Unit
  def prepareCreate(spark: SparkSession, name: TableIdentifier): Unit                                            = ()
  def publishDependencies(spark: SparkSession, name: TableIdentifier, sources: Seq[String], proof: String): Unit = ()
  def upsert(spark: SparkSession, meta: MvMetadata): Unit
  def lookup(spark: SparkSession, name: TableIdentifier): Option[MvMetadata]
  def lookupReadOnly(spark: SparkSession, name: TableIdentifier): Option[MvMetadata]
  def list(spark: SparkSession): Seq[MvMetadata]

  /** [[list]] without creating a missing catalog: a catalog no view was published to lists none. */
  def listReadOnly(spark: SparkSession): Seq[MvMetadata] = list(spark)
  def viewsForSource(spark: SparkSession, table: String): Seq[MvMetadata]
  def advance(spark: SparkSession, name: TableIdentifier, newVersion: Long): Unit
  def advanceWithCdfWatermarks(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      watermarks: Map[String, Long],
      properties: Map[String, String]
  ): Unit
  def updateProperties(spark: SparkSession, name: TableIdentifier, properties: Map[String, String]): Unit
  def replaceSchemaFingerprint(
      spark: SparkSession,
      name: TableIdentifier,
      from: String,
      to: String,
      properties: Map[String, String]
  ): Unit
  def remove(spark: SparkSession, name: TableIdentifier): Unit

  /** The metadata a view last published, read without claiming its state: for a statement that only reads another
    * view, which the application maintaining it may hold.
    */
  def lookupPublished(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = lookupReadOnly(spark, name)
}

private[common] object MvCatalogBackend {
  def forSession(spark: SparkSession): MvCatalogBackend =
    if (FeatureGate.deltaCatalogEnabled(spark)) DeltaMvCatalogBackend
    else RocksDbMvCatalogBackend
}
