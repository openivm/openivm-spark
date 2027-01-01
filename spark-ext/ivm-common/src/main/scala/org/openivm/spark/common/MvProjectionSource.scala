package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StringType, StructType}

/** Row-local public projections commute with signed changes to their backing
  * Delta table. HAVING/Top-K views are deliberately not marked with this contract.
  */
object MvProjectionSource {
  val CatalogProperty: String = "_ivm_public_projection_v1"

  def isProjection(view: View): Boolean =
    !view.isTempView && view.desc.properties.get(CatalogProperty).contains("true")

  def projection(plan: LogicalPlan): Option[View] = plan match {
    case alias: SubqueryAlias             => projection(alias.child)
    case view: View if isProjection(view) => Some(view)
    case _                                => None
  }

  def projectionView(spark: SparkSession, source: String): Option[View] =
    // A path or a catalog table is no view; analyzing it would list its log only to find that out.
    if (PathInputs.pathOf(source).isDefined) None
    else
      StatementRelations.registered(spark, Seq(source)).get(source) match {
        case Some(plan)                                                      => projection(plan)
        case None if DeltaTableVersion.catalogTable(spark, source).isDefined => None
        case None =>
          try projection(StatementRelations.table(spark, source).queryExecution.analyzed)
          catch { case _: AnalysisException => None }
      }

  def isProjection(spark: SparkSession, source: String): Boolean = projectionView(spark, source).nonEmpty

  def outputNames(spark: SparkSession, source: String): PublicOutputNames =
    projectionView(spark, source).fold(PublicOutputNames.Empty)(view => PublicOutputNames.of(view.desc.properties))

  private[spark] def outputNames(plan: LogicalPlan): PublicOutputNames =
    projection(plan).fold(PublicOutputNames.Empty)(view => PublicOutputNames.of(view.desc.properties))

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
  def read(spark: SparkSession, source: String, options: Map[String, String]): DataFrame =
    read(spark, source, options, StatementSnapshots.table(spark, source))

  private[spark] def read(
      spark: SparkSession,
      source: String,
      options: Map[String, String],
      resolved: DataFrame,
      cdfEnd: Option[Snapshot] = None
  ): DataFrame = {
    val feed = options.get("readChangeFeed").exists(_.equalsIgnoreCase("true"))
    // A source without a change data feed is read from its Delta log (LogInputs).
    val logInput = if (feed) LogInputs.logOf(spark, source) else None
    // The table the statement already resolved names the log, so the check neither analyzes nor lists it again.
    def table: DataFrame =
      (if (feed) DeltaTableVersion.deltaLogFromPlan(resolved.queryExecution.analyzed) else None)
        .fold(spark.read.format("delta").options(options).table(source)) { log =>
          InlineDeletionVectors.read(spark, log, options, StatementSnapshots.latest(log).version)(read =>
            spark.read.format("delta").options(read).table(source)
          )
        }
    val frame = logInput.fold(
      cdfEnd.fold(readProjection(spark, resolved, options).getOrElse(table))(
        readCollected(spark, source, options, resolved, _)
      )
    )(log => LogInputs.changes(spark, log, options, cdfEnd.map(_.version)))
    if (feed && logInput.isEmpty) ChangeFeedStatistics.sized(spark, frame)
    else frame
  }

  // The data source may plan a bounded CDF read through another relation or a newer schema.
  private def readCollected(
      spark: SparkSession,
      source: String,
      options: Map[String, String],
      resolved: DataFrame,
      end: Snapshot
  ): DataFrame = {
    require(
      options.get("readChangeFeed").exists(_.equalsIgnoreCase("true")) &&
        options.get("endingVersion").contains(end.version.toString),
      s"Source '$source' did not bind the collected CDF range ending at version ${end.version}: " +
        s"read options end at ${options.getOrElse("endingVersion", "the latest version")}"
    )
    val feed = CollectedChangeFeed.read(spark, source, options("startingVersion").toLong, end)
    projection(resolved.queryExecution.analyzed).fold(feed) { view =>
      require(
        DeltaTableVersion.deltaLogFromPlan(view.child).exists(_.dataPath == end.deltaLog.dataPath),
        s"Source '$source' did not bind the collected CDF range: its public projection no longer reads " +
          s"${end.deltaLog.dataPath}"
      )
      project(feed, resolved.schema, ChangeFeedColumns, PublicOutputNames.of(view.desc.properties))
    }
  }

  private val ChangeFeedColumns = Seq("_change_type", "_commit_version", "_commit_timestamp")

  private def containsText(dataType: DataType): Boolean = dataType match {
    case _: StringType          => true
    case ArrayType(element, _)  => containsText(element)
    case MapType(key, value, _) => containsText(key) || containsText(value)
    case s: StructType          => s.fields.exists(f => containsText(f.dataType))
    case _                      => false
  }

  // The row-based feed round-trips through JVM strings, collapsing malformed keys to U+FFFD.
  private[common] def readRegisteredChanges(
      spark: SparkSession,
      source: String,
      schema: StructType,
      from: Long,
      to: Long,
      columns: Option[Set[String]],
      resolved: Option[DataFrame] = None,
      end: Option[Snapshot] = None
  ): DataFrame = {
    val input = resolved.getOrElse(StatementSnapshots.table(spark, source))
    val hasText =
      schema.fields.exists(f => columns.forall(_.exists(_.equalsIgnoreCase(f.name))) && containsText(f.dataType))
    val exact =
      if (
        hasText && Seq(spark.sessionState.conf, SQLConf.get).forall(c => !c.ignoreCorruptFiles && !c.ignoreMissingFiles)
      ) {
        val plan     = input.queryExecution.analyzed
        lazy val log = DeltaTableVersion.deltaLogFromPlan(plan)
        end.orElse(log.map(StatementSnapshots.at(_, to))).map { snapshot =>
          require(snapshot.version == to, s"Expected change-feed end $to, got ${snapshot.version}")
          if (end.nonEmpty) {
            CollectedChangeFeed.requireBound(spark, source, from, snapshot)
            if (projection(plan).nonEmpty)
              require(
                log.exists(_.dataPath == snapshot.deltaLog.dataPath),
                s"Source '$source' no longer reads collected backing ${snapshot.deltaLog.dataPath}"
              )
          }
          val names = outputNames(plan)
          val cols  = schema.fieldNames.toSeq.map(names.physical) ++ ChangeFeedColumns
          project(CollectedChangeFeed.changes(spark, snapshot, from, to, cols), schema, ChangeFeedColumns, names)
        }
      } else None
    exact.getOrElse {
      val options = Map("readChangeFeed" -> "true", "startingVersion" -> from.toString, "endingVersion" -> to.toString)
      read(spark, source, options, input, end)
    }
  }

  def readProjection(spark: SparkSession, logical: DataFrame, options: Map[String, String]): Option[DataFrame] = {
    val plan = logical.queryExecution.analyzed
    projection(plan).map { view =>
      val log = DeltaTableVersion.deltaLogFromPlan(view.child).filter(_.tableExists).getOrElse {
        throw new IllegalStateException(
          s"Public MV projection '${view.desc.identifier}' has no committed Delta backing"
        )
      }
      val raw =
        if (!options.get("readChangeFeed").exists(_.equalsIgnoreCase("true")))
          spark.read.format("delta").options(options).load(log.dataPath.toString)
        else
          InlineDeletionVectors.read(spark, log, options, StatementSnapshots.latest(log).version)(read =>
            spark.read.format("delta").options(read).load(log.dataPath.toString)
          )
      val metadata =
        if (options.get("readChangeFeed").exists(_.equalsIgnoreCase("true"))) ChangeFeedColumns
        else Nil
      project(raw, logical.schema, metadata, PublicOutputNames.of(view.desc.properties))
    }
  }

  /** `source`'s rows over `raw`, rows of its backing Delta table that the caller read. */
  private[spark] def projectRows(spark: SparkSession, source: String, raw: DataFrame): DataFrame = {
    val logical = spark.table(source)
    val plan    = logical.queryExecution.analyzed
    val view    = projection(plan)
    val backing = DeltaTableVersion.deltaLogFromPlan(view.fold(plan)(_.child)).map(_.dataPath)
    require(
      backing.nonEmpty && backing == DeltaTableVersion.deltaLogFromPlan(raw.queryExecution.analyzed).map(_.dataPath),
      s"Source '$source' no longer reads the Delta table its rows came from"
    )
    view.fold(raw)(v => project(raw, logical.schema, Nil, PublicOutputNames.of(v.desc.properties)))
  }

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"
}
