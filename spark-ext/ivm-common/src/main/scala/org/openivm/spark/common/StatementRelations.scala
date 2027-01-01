package org.openivm.spark.common

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.util.Locale

import scala.collection.mutable
import scala.util.Try

/** The relations a statement reads by name, analyzed again only when the catalog or a Delta log changed.
  *
  * Analyzing a name makes three metastore calls for each table and view behind it, and all of them run inside Spark's
  * synchronized Hive client. A refresh resolves the same names many times: to verify its upstreams, to classify its
  * definition, to bind its inputs and to check, before it writes, that they are still the tables it collected.
  *
  * While a statement runs on this thread (see [[StatementSnapshots]]), an analysis of a name is kept for the session
  * that made it. It never answers on its own: every read first takes the catalog entries the kept analysis was built
  * from out of the catalog again, in one call for all names of a database, and compares them. So a relation that was
  * dropped, replaced or altered since, by this statement or by anyone else, is analyzed again, exactly as
  * `spark.table` would. Only Delta tables of the session catalog, and views over nothing else, are kept. A name the
  * catalog reports under another database is kept only when that is the database the session learned a managed
  * lakehouse keeps the name's schema under ([[SessionCatalogLookup.stored]]).
  */
private[spark] object StatementRelations {

  /** `name` as `spark.table` reads it now. */
  def table(spark: SparkSession, name: String): DataFrame = tables(spark, Seq(name))(name)

  /** Each of `names` as `spark.table` reads it now, over one reading of the catalog entries of the kept ones. A name
    * that is not kept is analyzed when it is asked for, and fails there as `spark.table` does.
    */
  def tables(spark: SparkSession, names: Seq[String]): String => DataFrame = {
    // A table the statement resolved as part of a query is kept too, and checked below as any other kept one.
    for {
      kept <- StatementSnapshots.relations(spark).toSeq
      name <- names.distinct
      id   <- identifier(spark, name) if !kept.contains(id)
      rows <- StatementSnapshots.resolved(spark, id)
    } keep(spark, kept, id, rows.queryExecution.analyzed)
    val asked   = System.currentTimeMillis()
    val current = registered(spark, names).filter { case (_, plan) => atHead(plan, asked) }
    name =>
      current.get(name) match {
        case Some(plan) => StreamingDatasetAccess.ofRows(spark, plan)
        case None =>
          val rows = spark.table(name)
          val plan = rows.queryExecution.analyzed
          for (kept <- StatementSnapshots.relations(spark); id <- identifier(spark, name))
            keep(spark, kept, id, plan)
          rows
      }
  }

  private def keep(
      spark: SparkSession,
      kept: mutable.Map[TableIdentifier, LogicalPlan],
      id: TableIdentifier,
      plan: LogicalPlan
  ): Unit =
    if (entries(plan).exists(_.headOption.exists(isEntry(spark, _, id)))) kept(id) = plan else kept -= id

  /** The Delta log of each of `names` that the statement resolved to a table, not a view, since its last lock. As for
    * [[StatementSnapshots.resolved]], a caller checks the names again before it writes what it read.
    */
  def resolvedLogs(spark: SparkSession, names: Seq[String]): Map[String, DeltaLog] =
    (for {
      name <- names.distinct
      id   <- identifier(spark, name)
      rows <- StatementSnapshots.resolved(spark, id)
      plan = rows.queryExecution.analyzed if !plan.exists(_.isInstanceOf[View])
      log <- DeltaTableVersion.deltaLogFromPlan(plan)
    } yield name -> log).toMap

  /** The kept analyses of those of `names` that the catalog still registers as they were analyzed. The Delta tables
    * they read are the ones the names resolve to now, but may have newer commits than the analysis read.
    */
  def registered(spark: SparkSession, names: Seq[String]): Map[String, LogicalPlan] =
    StatementSnapshots.relations(spark).filter(_.nonEmpty).fold(Map.empty[String, LogicalPlan]) { kept =>
      val held = for {
        name  <- names.distinct
        id    <- identifier(spark, name)
        plan  <- kept.get(id)
        built <- entries(plan)
      } yield (name, plan, built)
      if (held.isEmpty) Map.empty
      else {
        val live = DeltaTableVersion
          .registrations(spark, held.flatMap(_._3.map(table => local(table.identifier))).distinct)
          .map(table => local(table.identifier) -> registration(table))
          .toMap
        held.collect {
          case (name, plan, built)
              if built.forall(table => live.get(local(table.identifier)).contains(registration(table))) =>
            name -> plan
        }.toMap
      }
    }

  /** The session-catalog relation `name` addresses now, in the current database when it names none. */
  private def identifier(spark: SparkSession, name: String): Option[TableIdentifier] = {
    val catalog = spark.sessionState.catalog
    Try(spark.sessionState.sqlParser.parseMultipartIdentifier(name)).toOption
      .flatMap(SessionCatalogLookup.sessionIdentifier(spark, _))
      .filterNot(id => id.database.isEmpty && catalog.isTempView(id))
      .map { id =>
        val database = id.database.getOrElse(catalog.getCurrentDatabase)
        if (spark.sessionState.conf.caseSensitiveAnalysis) TableIdentifier(id.table, Some(database))
        else TableIdentifier(id.table.toLowerCase(Locale.ROOT), Some(database.toLowerCase(Locale.ROOT)))
      }
  }

  // Whether `entry` is the catalog's own entry for `id`: under the database `id` names, or under the one the session
  // learned a lakehouse keeps that schema under.
  private def isEntry(spark: SparkSession, entry: CatalogTable, id: TableIdentifier): Boolean =
    entry.identifier.table.equalsIgnoreCase(id.table) &&
      entry.identifier.database.exists { database =>
        Seq(id, SessionCatalogLookup.stored(spark, id)).flatMap(_.database).exists(_.equalsIgnoreCase(database))
      }

  private def local(id: TableIdentifier): TableIdentifier = TableIdentifier(id.table, id.database)

  /** What an analysis takes from a catalog entry. It reads CHAR and VARCHAR columns as strings that record their
    * type, which an entry straight from the metastore does not do yet.
    */
  private def registration(table: CatalogTable): Seq[Any] =
    Seq(
      table.tableType,
      table.provider,
      table.storage.locationUri,
      table.viewText,
      CharVarcharUtils.replaceCharVarcharWithStringInSchema(table.schema),
      table.properties,
      table.createTime
    )

  /** The catalog entries `plan`, the analysis of one name, was built from, the name's own first. None when it also read
    * anything else, whose change its entries would not show.
    */
  private def entries(plan: LogicalPlan): Option[Seq[CatalogTable]] = plan match {
    case view: View if !view.isTempView && session(view.desc) => entries(view.child).map(view.desc +: _)
    case _: View                                              => None
    case relation: LogicalRelation =>
      fileIndex(relation).flatMap(_ => relation.catalogTable).filter(session).map(Seq(_))
    case node if node.children.isEmpty || node.expressions.exists(SubqueryExpression.hasSubquery) => None
    case node =>
      val below = node.children.map(entries)
      if (below.forall(_.isDefined)) Some(below.flatten.flatten) else None
  }

  private def session(table: CatalogTable): Boolean =
    table.identifier.database.nonEmpty && table.identifier.catalog.forall(_.equalsIgnoreCase("spark_catalog"))

  /** The files of a Delta table read at its latest version. */
  private def fileIndex(relation: LogicalRelation): Option[TahoeLogFileIndex] = relation.relation match {
    case files: HadoopFsRelation =>
      files.location match {
        case index: TahoeLogFileIndex if !index.isTimeTravelQuery => Some(index)
        case _                                                    => None
      }
    case _ => None
  }

  /** Whether every Delta table `plan` reads is still at the version the analysis read, looked at after `asked`. */
  private def atHead(plan: LogicalPlan, asked: Long): Boolean =
    Try(plan.collect { case relation: LogicalRelation => fileIndex(relation) }.flatten.forall { index =>
      val head = index.deltaLog.update(checkIfUpdatedSinceTs = Some(asked))
      head.version == index.snapshotAtAnalysis.version && head.metadata.id == index.snapshotAtAnalysis.metadata.id
    }).getOrElse(false)
}
