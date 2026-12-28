package org.openivm.spark.common

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, CatalystScan, Filter, PrunedFilteredScan}
import org.apache.spark.sql.types.StructType

import scala.util.control.NonFatal

/** Size estimates for Delta change-feed scans.
  *
  * Delta's change-feed relation has no size estimate, so Spark assumes `spark.sql.defaultSizeInBytes`
  * (larger than any table) and never treats a delta as the small side of a join, a broadcast candidate or
  * a runtime-filter source. [[sized]] gives each change-feed scan the bytes of the files it reads: the
  * change-data files of commits that wrote them, else the data files the commit added and removed. Those
  * sizes come from [[DeltaCommitSummaries]], which commit classification already loaded for the range, so
  * no data file is opened or listed and the log is not read again.
  */
private[spark] object ChangeFeedStatistics {

  /** Implemented by a change-feed relation that carries a size estimate. */
  sealed trait SizedChangeFeed { self: BaseRelation =>
    def delegate: BaseRelation
  }

  private final case class SizedCatalystScan(delegate: BaseRelation with CatalystScan, override val sizeInBytes: Long)
      extends BaseRelation
      with CatalystScan
      with SizedChangeFeed {
    override def sqlContext: SQLContext                                  = delegate.sqlContext
    override def schema: StructType                                      = delegate.schema
    override def needConversion: Boolean                                 = delegate.needConversion
    override def unhandledFilters(filters: Array[Filter]): Array[Filter] = delegate.unhandledFilters(filters)
    override def buildScan(requiredColumns: Seq[Attribute], filters: Seq[Expression]): RDD[Row] =
      delegate.buildScan(requiredColumns, filters)
    override def toString: String = delegate.toString
  }

  private final case class SizedPrunedFilteredScan(
      delegate: BaseRelation with PrunedFilteredScan,
      override val sizeInBytes: Long
  ) extends BaseRelation
      with PrunedFilteredScan
      with SizedChangeFeed {
    override def sqlContext: SQLContext                                  = delegate.sqlContext
    override def schema: StructType                                      = delegate.schema
    override def needConversion: Boolean                                 = delegate.needConversion
    override def unhandledFilters(filters: Array[Filter]): Array[Filter] = delegate.unhandledFilters(filters)
    override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] =
      delegate.buildScan(requiredColumns, filters)
    override def toString: String = delegate.toString
  }

  /** Whether `relation` is a Delta change-feed scan, with or without a size estimate. */
  def isChangeFeed(relation: BaseRelation): Boolean = relation match {
    case _: SizedChangeFeed | _: CDCReader.DeltaCDFRelation | _: CollectedChangeFeed => true
    case _                                                                           => false
  }

  /** The size estimate a change-feed scan carries, or `None` when it has none. */
  def estimatedBytes(relation: BaseRelation): Option[Long] = relation match {
    case _: SizedChangeFeed        => Some(relation.sizeInBytes)
    case feed: CollectedChangeFeed => feed.estimatedBytes
    case _                         => None
  }

  /** Bytes the scan reads, from the commit summaries refresh planning already loaded for its range. */
  private def estimate(relation: CDCReader.DeltaCDFRelation): Option[Long] =
    for {
      start <- relation.startingVersion
      end   <- relation.endingVersion
      size <- estimate(
        relation.snapshotWithSchemaMode.snapshot,
        start,
        end,
        relation.sqlContext.sparkSession.sessionState.conf.fileCompressionFactor
      )
    } yield size

  /** Bytes a change-feed scan of `snapshot`'s table reads from version `start` through `end`. */
  private[common] def estimate(snapshot: Snapshot, start: Long, end: Long, factor: Double): Option[Long] =
    if (end < start) None
    else
      DeltaCommitSummaries
        .range(snapshot.deltaLog, snapshot.metadata.id, start, end)
        .foldLeft(Option(0L)) { case (total, (_, commit)) =>
          for (t <- total; c <- commit.changeFeedBytes) yield t + c
        }
        .map(size => math.max(1L, (size * factor).toLong))

  private def sizedRelation(relation: CDCReader.DeltaCDFRelation, size: Long): Option[BaseRelation] =
    (relation: BaseRelation) match {
      case scan: CatalystScan       => Some(SizedCatalystScan(scan, size))
      case scan: PrunedFilteredScan => Some(SizedPrunedFilteredScan(scan, size))
      case _                        => None
    }

  /** `plan` with every change-feed scan sized. Catalog statistics of the source table do not describe a
    * change feed, so they are dropped from the scan.
    */
  def sized(plan: LogicalPlan): LogicalPlan =
    plan.transformUp { case scan: LogicalRelation =>
      scan.relation match {
        case feed: CDCReader.DeltaCDFRelation =>
          val estimated =
            try estimate(feed).flatMap(sizedRelation(feed, _))
            catch { case NonFatal(_) => None }
          estimated.fold(scan)(relation =>
            scan.copy(relation = relation, catalogTable = scan.catalogTable.map(_.copy(stats = None)))
          )
        case _ => scan
      }
    }

  /** `frame` with every change-feed scan sized, or `frame` itself when it has none to size. */
  def sized(spark: SparkSession, frame: DataFrame): DataFrame = {
    val analyzed = frame.queryExecution.analyzed
    val result   = sized(analyzed)
    if (result eq analyzed) frame else StreamingDatasetAccess.ofRows(spark, result)
  }
}
