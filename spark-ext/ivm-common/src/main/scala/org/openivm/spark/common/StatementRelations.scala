package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.net.URI
import java.util.Locale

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
  * `spark.table` would. Only Delta tables of the session catalog, and views over nothing else, are kept. A managed
  * lakehouse reports a name under its internal database; its entry is compared there.
  */
private[spark] object StatementRelations {

  /** `name` as `spark.table` reads it now. */
  def table(spark: SparkSession, name: String): DataFrame = tables(spark, Seq(name))(name)

  /** Each of `names` as `spark.table` reads it now, over one reading of the catalog entries of the kept ones. A name
    * that is not kept is analyzed when it is asked for, and fails there as `spark.table` does. Without `live`, a
    * table is read at the version the statement last saw of it (see [[StatementSnapshots.latest]]).
    */
  def tables(spark: SparkSession, names: Seq[String], live: Boolean = true): String => DataFrame = {
    val asked = System.currentTimeMillis()
    def look(log: DeltaLog): Snapshot =
      if (live) StatementSnapshots.head(log, Some(asked)) else StatementSnapshots.latest(log)
    val kept = registered(spark, names)
    if (live) StatementSnapshots.lookAt(kept.values.flatMap(DeltaTableVersion.deltaLogFromPlan), asked)
    val current = kept.filter { case (_, plan) => atHead(plan, look) }
    name =>
      current.get(name) match {
        case Some(plan) => StatementSnapshots.frameOf(spark, plan)
        case None =>
          val rows = StatementSnapshots.resolved(spark, name)
          StatementSnapshots.rememberFrame(keep(spark, name, rows.queryExecution.analyzed), rows)
      }
  }

  /** Looks at the relations `names`, the catalog entries `entries`, the entries and the latest commits of `sources`, and
    * the latest commits of `logs` at the same time, for a planning statement that is about to ask for them one by one
    * (see [[StatementSnapshots.planning]]). Resolving a relation looks at its table's commits as well. What fails is
    * looked up again, and fails, where it is asked for.
    *
    * @return whether the statement now has a query of each of `names`
    */
  def lookAhead(
      spark: SparkSession,
      names: Seq[String],
      entries: Seq[TableIdentifier] = Nil,
      sources: Seq[TableIdentifier] = Nil,
      logs: Seq[Path] = Nil
  ): Boolean = {
    val kept                 = StatementSnapshots.relations(spark).fold(Set.empty[TableIdentifier])(_.keySet.toSet)
    val asked                = names.distinct.filterNot(identifier(spark, _).exists(kept))
    val analyzed             = StatementSnapshots.analyses(spark, asked)
    val conf                 = spark.sessionState.newHadoopConf()
    def uri(path: Path): URI = path.getFileSystem(conf).makeQualified(path).toUri.normalize()
    val paths                = logs.map(path => uri(path) -> path).toMap
    val tables = (entries ++ sources).distinct.filter(StatementSnapshots.knownEntry(spark, _).isEmpty).map { id =>
      id -> LookupCache.start(spark) {
        val table = SessionCatalogLookup.getTableMetadata(spark, id)
        if (
          sources.contains(id) && table.tableType != CatalogTableType.VIEW &&
          !paths.contains(uri(new Path(table.location)))
        )
          DeltaTableVersion.registeredLog(spark, table).foreach(_.update())
        table
      }
    }
    val heads = paths.values.toVector.map(path => LookupCache.start(spark)(DeltaLog.forTable(spark, path).update()))
    tables.foreach { case (id, table) => table.answer().foreach(StatementSnapshots.rememberEntry(spark, id, _)) }
    heads.foreach(_.answer())
    val found = analyzed()
    found.foreach { case (name, plan) => keep(spark, name, plan) }
    found.size == asked.size
  }

  private def keep(spark: SparkSession, name: String, plan: LogicalPlan): LogicalPlan = {
    for (kept <- StatementSnapshots.relations(spark); id <- identifier(spark, name)) {
      val built = entries(plan)
      if (built.exists(_.headOption.exists(isEntry(spark, _, id)))) {
        kept(id) = plan
        built.toSeq.flatten.foreach(table => StatementSnapshots.rememberEntry(spark, local(table.identifier), table))
      } else kept -= id
    }
    plan
  }

  /** The analysis of `name` for a reader of its catalog entries and the Delta logs behind them, not of its rows: the
    * kept one while the catalog still registers it and each of its tables is still the one it read.
    */
  def analysis(spark: SparkSession, name: String): LogicalPlan =
    registered(spark, Seq(name))
      .get(name)
      .filter(readsTables(_)(StatementSnapshots.latest, (head, read) => head.metadata.id == read.metadata.id))
      .getOrElse(table(spark, name).queryExecution.analyzed)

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
      .flatMap(parts => SessionCatalogLookup.sessionIdentifier(spark, parts).orElse(lakehouse(spark, parts)))
      .filterNot(id => id.database.isEmpty && catalog.isTempView(id))
      .map { id =>
        val database = id.database.getOrElse(catalog.getCurrentDatabase)
        if (spark.sessionState.conf.caseSensitiveAnalysis) id.copy(database = Some(database))
        else
          TableIdentifier(
            id.table.toLowerCase(Locale.ROOT),
            Some(database.toLowerCase(Locale.ROOT)),
            id.catalog.map(_.toLowerCase(Locale.ROOT))
          )
      }
  }

  /** `<lakehouse>.<schema>.<table>`, which a schema-enabled lakehouse resolves in a current catalog that calls itself
    * the session catalog. Another name of the same shape doesn't resolve there at all.
    */
  private def lakehouse(spark: SparkSession, parts: Seq[String]): Option[TableIdentifier] = parts match {
    case Seq(name, schema, table)
        if spark.catalog.currentCatalog().equalsIgnoreCase("spark_catalog") &&
          !spark.sessionState.catalogManager.isCatalogRegistered(name) =>
      Some(TableIdentifier(table, Some(schema), Some(name)))
    case _ => None
  }

  private def isEntry(spark: SparkSession, entry: CatalogTable, id: TableIdentifier): Boolean =
    entry.identifier.table.equalsIgnoreCase(id.table) &&
      (id.catalog.exists(!_.equalsIgnoreCase("spark_catalog")) ||
        entry.identifier.database.exists(database => id.database.exists(_.equalsIgnoreCase(database))) ||
        Try(SessionCatalogLookup.tableMetadata(spark, id)).toOption.flatten
          .exists(table => local(table.identifier) == local(entry.identifier)))

  private def local(id: TableIdentifier): TableIdentifier = TableIdentifier(id.table, id.database)

  /** What an analysis takes from a catalog entry. */
  private[spark] def registration(table: CatalogTable): Seq[Any] =
    Seq(
      table.tableType,
      table.provider,
      table.storage.locationUri,
      table.viewText,
      table.schema,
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
  private[common] def fileIndex(relation: LogicalRelation): Option[TahoeLogFileIndex] = relation.relation match {
    case files: HadoopFsRelation =>
      files.location match {
        case index: TahoeLogFileIndex if !index.isTimeTravelQuery => Some(index)
        case _                                                    => None
      }
    case _ => None
  }

  /** Whether every Delta table `plan` reads is still at the version the analysis read. */
  private def atHead(plan: LogicalPlan, latest: DeltaLog => Snapshot): Boolean =
    readsTables(plan)(
      latest,
      (head, read) => head.version == read.version && head.metadata.id == read.metadata.id
    )

  private def readsTables(
      plan: LogicalPlan
  )(latest: DeltaLog => Snapshot, same: (Snapshot, SnapshotDescriptor) => Boolean) =
    Try(plan.collect { case relation: LogicalRelation => fileIndex(relation) }.flatten.forall { index =>
      same(latest(index.deltaLog), index.snapshotAtAnalysis)
    }).getOrElse(false)
}
