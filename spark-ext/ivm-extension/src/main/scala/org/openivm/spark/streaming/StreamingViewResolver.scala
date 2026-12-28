package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.catalyst.expressions.{Alias, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, UnresolvedWith, View}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.openivm.spark.common.{DeltaSourcePolicy, SessionCatalogLookup}

import scala.jdk.CollectionConverters._
import scala.util.Try

/** Expands explicit STREAM and raw lookup boundaries, using Spark's stored-view resolution. */
private[streaming] object StreamingViewResolver {

  private val SessionCatalogName = "spark_catalog"

  /** Resolve view namespaces and output casts before replacing their Delta leaves.
    *
    * @param spark caller's catalog and SQL configuration
    * @param plan parsed query, including relation-local reader options
    */
  def expand(spark: SparkSession, plan: LogicalPlan): LogicalPlan =
    expandPlan(spark, plan)

  private def expandPlan(spark: SparkSession, plan: LogicalPlan): LogicalPlan = {
    val children = plan.mapChildren(child => expandPlan(spark, child))
    val withCtes = children match {
      case unresolved: UnresolvedWith =>
        val rebound = org.openivm.spark.parser.SparkParserCompat.rebindCtes(
          unresolved,
          child => expandPlan(spark, child)
        )
        rebound.copyTagsFrom(unresolved)
        rebound
      case other => other
    }
    val withSubqueries = withCtes.transformExpressionsUp { case expression: SubqueryExpression =>
      expression.withNewPlan(expandPlan(spark, expression.plan))
    }
    withSubqueries match {
      case relation: UnresolvedRelation if relation.isStreaming || !relation.options.isEmpty =>
        resolveBoundary(spark, relation)
      case other => other
    }
  }

  // Spark resolves the last committed batch again on restart. On a local
  // inbox it can launch one task per old file just to list paths. Batch the
  // listings across the available slots without changing the reader, archive
  // or shuffle settings. The source retains this session after analysis.
  private def textStream(spark: SparkSession, path: String, options: Map[String, String]): LogicalPlan = {
    def read(session: SparkSession) =
      session.readStream.format("text").options(options).load(path).queryExecution.analyzed
    val key   = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
    val conf  = spark.sessionState.conf
    val slots = spark.sparkContext.defaultParallelism
    val uri   = new Path(path).toUri
    def local = Option(uri.getScheme).getOrElse(
      FileSystem.getDefaultUri(spark.sessionState.newHadoopConf()).getScheme
    ) == "file" && uri.getAuthority == null
    if (
      !spark.sparkContext.isLocal || conf.getAllConfs.contains(
        key
      ) || slots >= conf.parallelPartitionDiscoveryParallelism || !local
    )
      read(spark)
    else
      SparkSessionAccess.withIsolatedSession(spark) { session =>
        session.conf.set(key, slots.toString)
        read(session)
      }
  }

  private def resolveBoundary(spark: SparkSession, relation: UnresolvedRelation): LogicalPlan = {
    val options = relation.options.asCaseSensitiveMap().asScala.toMap
    val policy  = StreamingRawDelta.parse(options, relation.isStreaming)
    relation.multipartIdentifier match {
      case Seq(format, path) if format.equalsIgnoreCase("text") && new Path(path).isAbsolute =>
        if (policy.nonEmpty) StreamingTableErrors.invalid("changeFeedMode requires a raw Delta source")
        return textStream(spark, path, options)
      case _ =>
    }
    if (policy.isEmpty && isSessionCatalogTable(spark, relation.multipartIdentifier)) return relation
    val batch =
      try
        spark
          .sql(s"SELECT * FROM ${StreamingTableMetadata.quoteMultipart(relation.multipartIdentifier)}")
          .queryExecution
          .analyzed
      catch {
        // Missing physical tables retain the existing catalog/Fabric resolution path.
        case error: AnalysisException
            if policy.isEmpty && Option(error.getMessage).exists(_.contains("[TABLE_OR_VIEW_NOT_FOUND]")) =>
          return relation
      }
    if (policy.isEmpty && !batch.exists(_.isInstanceOf[View]) && !catalogView(spark, relation.multipartIdentifier))
      return relation

    val name = relation.multipartIdentifier.mkString(".")
    if (batch.exists(_.expressions.exists(SubqueryExpression.hasSubquery)))
      StreamingTableErrors.invalid(s"STREAM view $name does not support subquery expressions")
    batch.transformUp {
      case view: View => view.child
      case leaf: LogicalRelation =>
        leaf.relation match {
          case files: HadoopFsRelation =>
            files.location match {
              case delta: TahoeFileIndex =>
                delta match {
                  case log: TahoeLogFileIndex if log.versionToUse.nonEmpty =>
                    StreamingTableErrors.invalid(s"STREAM view $name does not support Delta time-travel leaves")
                  case _ =>
                }
                if (delta.path != delta.deltaLog.dataPath)
                  StreamingTableErrors.invalid(s"STREAM view $name does not support partial Delta path leaves")
                bindLeaf(
                  spark,
                  leaf,
                  delta.deltaLog,
                  delta.metadata.id,
                  leaf.catalogTable.map(_.identifier.quotedString),
                  options,
                  policy,
                  relation.isStreaming,
                  name
                )
              case _ => unsupported(name, leaf)
            }
          case _ => unsupported(name, leaf)
        }
      case leaf: DataSourceV2Relation =>
        leaf.table match {
          case delta: DeltaTableV2 =>
            if (delta.timeTravelOpt.nonEmpty)
              StreamingTableErrors.invalid(s"STREAM view $name does not support Delta time-travel leaves")
            if (delta.path != delta.deltaLog.dataPath)
              StreamingTableErrors.invalid(s"STREAM view $name does not support partial Delta path leaves")
            val tableName = for {
              catalog    <- leaf.catalog
              identifier <- leaf.identifier
            } yield (Seq(catalog.name()) ++ identifier.namespace().toSeq :+ identifier.name())
              .map(part => s"`${part.replace("`", "``")}`")
              .mkString(".")
            bindLeaf(
              spark,
              leaf,
              delta.deltaLog,
              delta.initialSnapshot.metadata.id,
              tableName.orElse(delta.catalogTable.map(_.identifier.quotedString)),
              options,
              policy,
              relation.isStreaming,
              name
            )
          case _ => unsupported(name, leaf)
        }
      case leaf if leaf.children.isEmpty => unsupported(name, leaf)
    }
  }

  /** Whether the session catalog records `nameParts` as a table rather than a view.
    *
    * Tables never expand, so they skip analysis: analyzing a Delta table refreshes its
    * snapshot under the table's lock, serializing every STREAM boundary that reads it.
    *
    * @param spark caller's catalog and current namespace
    * @param nameParts relation name as written in the query
    */
  private[streaming] def isSessionCatalogTable(spark: SparkSession, nameParts: Seq[String]): Boolean = {
    val catalog          = spark.sessionState.catalog
    val currentIsSession = spark.catalog.currentCatalog().equalsIgnoreCase(SessionCatalogName)
    val identifier = nameParts match {
      case Seq(table) if currentIsSession           => Some(TableIdentifier(table))
      case Seq(database, table) if currentIsSession => Some(TableIdentifier(table, Some(database)))
      case Seq(name, database, table) if name.equalsIgnoreCase(SessionCatalogName) =>
        Some(TableIdentifier(table, Some(database), Some(name)))
      case _ => None
    }
    identifier.exists { tableIdentifier =>
      !catalog.isTempView(nameParts) &&
      Try(SessionCatalogLookup.getTableMetadata(spark, tableIdentifier)).toOption.exists { table =>
        table.tableType == CatalogTableType.MANAGED || table.tableType == CatalogTableType.EXTERNAL
      }
    }
  }

  /** Whether the catalog entry `nameParts` names is a view. A name in the session catalog is read through
    * [[SessionCatalogLookup]]: Spark 3.5's catalog API looks it up there directly, which a managed lakehouse refuses
    * for a schema's own name (#430).
    */
  private def catalogView(spark: SparkSession, nameParts: Seq[String]): Boolean =
    SessionCatalogLookup
      .sessionIdentifier(spark, nameParts)
      .filterNot(id => spark.sessionState.catalog.isTempView(id)) match {
      case Some(id) => SessionCatalogLookup.getTableMetadata(spark, id).tableType == CatalogTableType.VIEW
      case None =>
        spark.catalog.getTable(StreamingTableMetadata.quoteMultipart(nameParts)).tableType.equalsIgnoreCase("VIEW")
    }

  private def bindLeaf(
      spark: SparkSession,
      batch: LogicalPlan,
      log: DeltaLog,
      id: String,
      tableName: Option[String],
      options: Map[String, String],
      policy: Option[DeltaSourcePolicy],
      streaming: Boolean,
      viewName: String
  ): LogicalPlan = {
    val path = log.dataPath.toString
    val input = policy match {
      case None =>
        val reader = spark.readStream.format("delta").options(options)
        tableName.map(reader.table).getOrElse(reader.load(path)).queryExecution.analyzed
      case Some(raw) =>
        val snapshot = log.update()
        StreamingRawDelta.validate(snapshot, id, raw)
        StreamingRawDelta.requireRaw(spark, path, id)
        if (streaming) {
          val settings = StreamingRawDelta.native(options) ++ StreamingRawDelta.settings(raw)
          spark.readStream
            .format(StreamingRawDelta.Provider)
            .options(settings.updated(StreamingRawDelta.TableId, id))
            .load(path)
            .queryExecution
            .analyzed
        } else {
          val qualified = StreamingTableMetadata.normalizePath(spark, log.dataPath)
          LogicalRelation(
            new StreamingDeltaLookup(spark.sqlContext, batch.schema, qualified, id, raw, snapshot.version)
          )
        }
    }
    if (
      input.output.size != batch.output.size ||
      input.output.zip(batch.output).exists { case (actual, expected) =>
        actual.name != expected.name || actual.dataType != expected.dataType
      }
    )
      StreamingTableErrors.invalid(
        s"STREAM view $viewName reader options change the underlying Delta schema; " +
          "the stored view schema must match the streaming source"
      )
    // Keep the resolved view's references, qualifiers, casts and branch occurrence order.
    Project(
      input.output.zip(batch.output).map { case (actual, expected) =>
        Alias(actual, expected.name)(
          exprId = expected.exprId,
          qualifier = expected.qualifier,
          explicitMetadata = Some(expected.metadata)
        )
      },
      input
    )
  }

  private def unsupported(viewName: String, leaf: LogicalPlan): Nothing =
    StreamingTableErrors.invalid(
      s"STREAM view $viewName requires physical Delta leaves; unsupported/non-Delta leaf ${leaf.nodeName}"
    )
}
