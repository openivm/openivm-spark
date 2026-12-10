package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StructType

/** Row-local public projections commute with signed changes to their backing
  * Delta table. HAVING/Top-K views are deliberately not marked with this contract.
  */
object MvProjectionSource {
  val CatalogProperty: String = "_ivm_public_projection_v1"

  private[spark] val TemporalSourceProperty     = "_ivm_temporal_sources_v1"
  private[spark] val TemporalGenerationProperty = "_ivm_temporal_generation_v1"
  private[spark] final case class PublishedSnapshot(path: String, tableId: String, version: Long)

  private[spark] trait ReadBarrier { self: LogicalPlan =>
    def publicationChild: LogicalPlan
    def checkPublication(): Unit
    def guardPublication(plan: LogicalPlan): LogicalPlan
  }

  private[spark] trait PublicationRead extends ReadBarrier { self: LogicalPlan =>
    def snapshot: PublishedSnapshot
  }

  private[spark] def barrier(plan: LogicalPlan): Option[ReadBarrier] = plan match {
    case alias: SubqueryAlias => barrier(alias.child)
    case read: ReadBarrier    => Some(read)
    case _                    => None
  }

  private[spark] def publication(plan: LogicalPlan): Option[PublicationRead] = plan match {
    case alias: SubqueryAlias  => publication(alias.child)
    case read: PublicationRead => Some(read)
    case _                     => None
  }

  private[spark] def completedSnapshot(spark: SparkSession, source: String): Option[PublishedSnapshot] = {
    import org.apache.spark.sql.catalyst.TableIdentifier
    val id = spark.sessionState.sqlParser.parseMultipartIdentifier(source) match {
      case Seq(table)                      => Some(TableIdentifier(table))
      case Seq(db, table)                  => Some(TableIdentifier(table, Some(db)))
      case Seq("spark_catalog", db, table) => Some(TableIdentifier(table, Some(db)))
      case _                               => None
    }
    val catalog = spark.sessionState.catalog
    id.filter(catalog.tableExists).flatMap { name =>
      val props     = catalog.getTableMetadata(name).properties
      val publishes = props.contains(TemporalGenerationProperty)
      val dependsOnPublication = props.contains(TemporalSourceProperty) ||
        (!publishes && DeltaTableVersion.deltaLogOption(spark, source).exists { log =>
          log.update().metadata.configuration.contains(TemporalSourceProperty)
        })
      if (!publishes && !dependsOnPublication) None
      else {
        val analyzed = spark.table(source).queryExecution.analyzed
        barrier(analyzed)
          .getOrElse {
            throw new IllegalStateException(s"OPENIVM_TEMPORAL_UNAVAILABLE $source: no verified publication barrier")
          }
          .checkPublication()
        if (!publishes) None
        else
          Some(publication(analyzed).getOrElse {
            throw new IllegalStateException(s"OPENIVM_TEMPORAL_UNAVAILABLE $source: no verified publication")
          }.snapshot)
      }
    }
  }

  def isProjection(view: View): Boolean =
    !view.isTempView && view.desc.properties.get(CatalogProperty).contains("true")

  def projection(plan: LogicalPlan): Option[View] = plan match {
    case alias: SubqueryAlias => projection(alias.child)
    case read: PublicationRead =>
      read.publicationChild match {
        case view: View if view.desc.properties.contains(TemporalGenerationProperty) => Some(view)
        case _                                                                       => None
      }
    case read: ReadBarrier                => projection(read.publicationChild)
    case view: View if isProjection(view) => Some(view)
    case _                                => None
  }

  def projectionView(spark: SparkSession, source: String): Option[View] =
    try projection(spark.table(source).queryExecution.analyzed)
    catch { case _: AnalysisException => None }

  def isProjection(spark: SparkSession, source: String): Boolean = projectionView(spark, source).nonEmpty

  def outputNames(spark: SparkSession, source: String): PublicOutputNames =
    projectionView(spark, source).fold(PublicOutputNames.Empty)(view => PublicOutputNames.of(view.desc.properties))

  /** Backing columns carry the view's [[PublicOutputNames]] physical names; rows staged through the public
    * schema keep public names, so a missing physical name falls back to the public one.
    */
  def project(
      raw: DataFrame,
      schema: StructType,
      metadataColumns: Seq[String] = Nil,
      names: PublicOutputNames = PublicOutputNames.Empty
  ): DataFrame = {
    val columns = schema.fields.map { field =>
      val physicalMatches =
        names.physicalFor(field.name).toSeq.flatMap(name => raw.schema.fields.filter(_.name.equalsIgnoreCase(name)))
      val matches =
        if (physicalMatches.nonEmpty) physicalMatches
        else raw.schema.fields.filter(_.name.equalsIgnoreCase(field.name)).toSeq
      require(matches.length == 1, s"Public MV column '${field.name}' did not resolve uniquely on backing state")
      val physical = matches.head
      val value    = col(quote(physical.name))
      val typed    = if (physical.dataType == field.dataType) value else value.cast(field.dataType)
      typed.as(field.name, field.metadata)
    }
    raw.select((columns.toSeq ++ metadataColumns.map(name => col(quote(name)))): _*)
  }

  /** Delta's DataFrameReader cannot time-travel or read CDF through a Spark VIEW.
    * Resolve the same backing log, then reapply the persisted public schema.
    * This reads catalog/Delta metadata only; it never opens OpenIVM state.
    * A change-feed read carries a size estimate (see [[ChangeFeedStatistics]]).
    */
  def read(spark: SparkSession, source: String, options: Map[String, String]): DataFrame = {
    val named = spark.table(source)
    val frame = readProjection(spark, named, options).getOrElse {
      val raw = spark.read.format("delta").options(options).table(source)
      wrap(spark, raw, named.queryExecution.analyzed)
    }
    if (options.get("readChangeFeed").exists(_.equalsIgnoreCase("true"))) ChangeFeedStatistics.sized(spark, frame)
    else frame
  }

  def readProjection(spark: SparkSession, logical: DataFrame, options: Map[String, String]): Option[DataFrame] = {
    val plan = logical.queryExecution.analyzed
    projection(plan).map { view =>
      val log = DeltaTableVersion.deltaLogFromPlan(view.child).filter(_.tableExists).getOrElse {
        throw new IllegalStateException(
          s"Public MV projection '${view.desc.identifier}' has no committed Delta backing"
        )
      }
      val fence = publication(plan)
      val bounded = fence.fold(options) { read =>
        read.checkPublication()
        val published = read.snapshot
        val physical  = log.update()
        require(
          log.dataPath.toString == published.path && physical.metadata.id == published.tableId &&
            physical.version == published.version,
          "OPENIVM_TEMPORAL_UNAVAILABLE published MV backing changed"
        )
        val cdf   = options.get("readChangeFeed").exists(_.equalsIgnoreCase("true"))
        val bound = if (cdf) options.get("endingVersion") else options.get("versionAsOf")
        require(
          bound.forall(_.toLong <= published.version) && (!cdf || bound.nonEmpty),
          "OPENIVM_TEMPORAL_UNAVAILABLE read is not bounded by the published version"
        )
        if (bound.isEmpty) options + ("versionAsOf" -> published.version.toString) else options
      }
      val raw = spark.read.format("delta").options(bounded).load(log.dataPath.toString)
      val metadata =
        if (options.get("readChangeFeed").exists(_.equalsIgnoreCase("true")))
          Seq("_change_type", "_commit_version", "_commit_timestamp")
        else Nil
      val projected = project(raw, logical.schema, metadata, PublicOutputNames.of(view.desc.properties))
      wrap(spark, projected, plan)
    }
  }

  private[spark] def wrap(spark: SparkSession, frame: DataFrame, named: LogicalPlan): DataFrame =
    barrier(named).fold(frame) { read =>
      read.checkPublication()
      StreamingDatasetAccess.ofRows(spark, read.guardPublication(frame.queryExecution.analyzed))
    }

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
