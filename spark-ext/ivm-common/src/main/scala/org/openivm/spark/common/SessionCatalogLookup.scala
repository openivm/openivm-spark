package org.openivm.spark.common

import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.{
  CatalogTable,
  ExternalCatalog,
  ExternalCatalogWithListener,
  HiveTableRelation
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.SparkSessionAccess

/** Session-catalog reads of a relation by the name a statement or OpenIVM's own catalog spells (#430).
  *
  * A managed lakehouse (Fabric) keeps a schema's entries under an internal database and expands the schema's own name,
  * such as `dbo`, only where SQL resolves it: a direct lookup by that name fails ("Missing namespace parts in
  * non-system context", "Failed to decode multipart name"). Each read asks under the name it is given first. When the
  * catalog refuses it for any reason but a missing database, the read asks again under the identifier SQL resolves the
  * name to. A relation SQL cannot analyze, such as a view pinned to a version log cleanup removed (#344), is read under
  * the listed database whose location SQL reports for the schema. A relation SQL reports missing is absent. One that
  * no database answers for is registered, and a read of its entry fails with the catalog's refusal.
  *
  * The database a refused schema resolves to is the same for every relation in it while a session runs, so a session
  * learns it from its first refusal and asks every later read in that schema under it directly: one round trip, where
  * a refusal costs three. Clones of the session share what it learns.
  */
private[spark] object SessionCatalogLookup {

  /** Whether the session catalog registers a table or view as `id`. */
  def tableExists(spark: SparkSession, id: TableIdentifier): Boolean = {
    val catalog = spark.sessionState.catalog
    read(spark, id)(catalog.tableExists) {
      case (Resolved(entry), _) => catalog.tableExists(entry)
      case (_: Missing, _)      => false
      case (Unreadable, _)      => true
    }
  }

  /** The session catalog's entry for `id`. Fails as the catalog does when it registers nothing as `id`. */
  def getTableMetadata(spark: SparkSession, id: TableIdentifier): CatalogTable =
    read(spark, id)(catalogEntry(spark, _)) {
      case (Resolved(entry), _)  => catalogEntry(spark, entry)
      case (Missing(missing), _) => throw missing
      case (Unreadable, refused) => throw refused
    }

  /** `SessionCatalog.getTableMetadata` of `id`, in one metastore call when the catalog registers it. */
  def catalogEntry(spark: SparkSession, id: TableIdentifier): CatalogTable =
    registered(spark, id).getOrElse(spark.sessionState.catalog.getTableMetadata(id))

  /** The entry `SessionCatalog.getTableMetadata` returns for `id`, read in one metastore call. The catalog's own
    * lookup asks first whether the database exists and then whether the table does, each in a call of its own, and
    * Spark's Hive client runs one call at a time for the whole application. None when the catalog registers no such
    * entry or refuses the read: the catalog's own lookup then tells which. A schema the session learned a lakehouse
    * refuses under its own name is asked for under the database it is kept under ([[stored]]).
    */
  def registered(spark: SparkSession, id: TableIdentifier): Option[CatalogTable] =
    entry(spark, id).map { named =>
      named.copy(schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(named.schema))
    }

  // The metastore's entry for `id`, in one call, as `SessionCatalog.getTablesByName` hands an entry out.
  private def entry(spark: SparkSession, id: TableIdentifier): Option[CatalogTable] =
    if (!asked(spark, id)) None
    else
      try {
        val at = stored(spark, id)
        val found =
          spark.sessionState.catalog.externalCatalog.getTable(database(spark, at), spelled(spark, at.table))
        Some(underCatalog(spark, found))
      } catch { case NonFatal(_) => None }

  /** `SessionCatalog.getTablesByName` of `ids`, all of one database, without its call for whether the database
    * exists. The entries of a schema a lakehouse keeps under another database carry that database ([[stored]]).
    *
    * A managed lakehouse's metastore (Fabric) fails a lookup of several names where it answers each of them alone.
    * A catalog seen to do so is asked for each name alone from then on, in one call a name, and a name that call
    * does not answer has no entry here.
    */
  def registeredAmong(spark: SparkSession, ids: Seq[TableIdentifier]): Seq[CatalogTable] = {
    val catalog   = spark.sessionState.catalog
    val metastore = unwrapped(catalog.externalCatalog)
    val databases = ids.map(id => database(spark, stored(spark, id))).distinct
    def each      = ids.flatMap(entry(spark, _))
    if (ids.isEmpty || !ids.forall(asked(spark, _))) catalog.getTablesByName(ids)
    else if (databases.size != 1 || alone.contains(metastore)) {
      each
    } else
      try {
        val found = catalog.externalCatalog.getTablesByName(databases.head, ids.map(id => spelled(spark, id.table)))
        found.map(underCatalog(spark, _))
      } catch {
        case NonFatal(_) =>
          val found = each
          if (found.isEmpty) catalog.getTablesByName(ids)
          else {
            alone.add(metastore)
            found
          }
      }
  }

  // The metastores that failed a lookup of several names and then answered one of them alone.
  private val alone =
    java.util.Collections.newSetFromMap(
      java.util.Collections.synchronizedMap(new java.util.WeakHashMap[AnyRef, java.lang.Boolean]())
    )

  private def unwrapped(catalog: ExternalCatalog): ExternalCatalog = catalog match {
    case listening: ExternalCatalogWithListener => listening.unwrapped
    case other                                  => other
  }

  /** `id` under the database the session learned a lakehouse keeps its schema under, else `id` as it is: the name
    * the catalog's entry for the relation carries, and the one it answers in a lookup SQL does not resolve.
    */
  def stored(spark: SparkSession, id: TableIdentifier): TableIdentifier =
    learned(spark, id.catalog, id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase))
      .fold(id)(database => TableIdentifier(id.table, Some(database)))

  private val SessionCatalogName = "spark_catalog"

  // Whether the metastore is asked for `id` itself: a name of the session catalog.
  private def asked(spark: SparkSession, id: TableIdentifier): Boolean =
    id.catalog.forall(_.equalsIgnoreCase(SessionCatalogName))

  // A name as the session catalog asks its metastore for it.
  private def spelled(spark: SparkSession, name: String): String =
    if (spark.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)

  private def database(spark: SparkSession, id: TableIdentifier): String =
    spelled(spark, id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase))

  // An entry as the session catalog hands it out: under its catalog's name, unless the session keeps V1 names bare.
  private def underCatalog(spark: SparkSession, entry: CatalogTable): CatalogTable =
    if (spark.sessionState.conf.getConfString("spark.sql.legacy.v1IdentifierNoCatalog", "false").toBoolean) entry
    else {
      val catalog = spelled(spark, entry.identifier.catalog.getOrElse(SessionCatalogName))
      entry.copy(identifier = entry.identifier.copy(catalog = Some(catalog)))
    }

  /** The session catalog's entry for `id`, or None when it registers nothing as `id` or knows no such database. */
  def tableMetadata(spark: SparkSession, id: TableIdentifier): Option[CatalogTable] =
    try Some(getTableMetadata(spark, id))
    catch {
      case _: NoSuchTableException                                                         => None
      case absent: AnalysisException if names(absent, id)                                  => None
      case absent: Throwable if NonFatal(absent) && LakehouseRoots.missingDatabase(absent) => None
    }

  /** The name the session catalog keeps database `name` under, or None when it knows no such database. A managed
    * lakehouse reports a schema's internal database, and refuses the schema's own name in this lookup too.
    */
  def databaseName(spark: SparkSession, name: String): Option[String] = {
    val catalog = spark.sessionState.catalog
    def asked: Option[String] =
      try Some(catalog.getDatabaseMetadata(name).name)
      catch {
        case missing: Throwable if NonFatal(missing) && LakehouseRoots.missingDatabase(missing) => None
        case refused: Throwable if refusal(refused) =>
          val listed = listedDatabase(spark, name).getOrElse(throw refused)
          learn(spark, None, name, listed)
          Some(listed)
      }
    learned(spark, None, name).fold(asked) { database =>
      try Some(catalog.getDatabaseMetadata(database).name)
      catch {
        case failed: Throwable if NonFatal(failed) =>
          forget(spark, None, name)
          asked
      }
    }
  }

  /** The session-catalog relation a one-, two- or `spark_catalog`-qualified three-part SQL name addresses. */
  def sessionIdentifier(spark: SparkSession, parts: Seq[String]): Option[TableIdentifier] = {
    def session = spark.catalog.currentCatalog().equalsIgnoreCase("spark_catalog")
    parts match {
      case Seq(catalog, database, table) if catalog.equalsIgnoreCase("spark_catalog") =>
        Some(TableIdentifier(table, Some(database)))
      case Seq(database, table) if session && !spark.sessionState.catalogManager.isCatalogRegistered(database) =>
        Some(TableIdentifier(table, Some(database)))
      case Seq(table) if session => Some(TableIdentifier(table))
      case _                     => None
    }
  }

  private sealed trait Resolution
  private final case class Resolved(entry: TableIdentifier)  extends Resolution
  private final case class Missing(error: AnalysisException) extends Resolution
  private case object Unreadable                             extends Resolution

  // Per session lineage, the database a managed lakehouse keeps a refused schema under: (catalog, schema) -> database.
  private val schemas =
    java.util.Collections.synchronizedMap(
      new java.util.WeakHashMap[AnyRef, ConcurrentHashMap[(String, String), String]]()
    )

  private def learnedSchemas(spark: SparkSession): ConcurrentHashMap[(String, String), String] =
    schemas.computeIfAbsent(
      SparkSessionAccess.lineage(spark),
      (_: AnyRef) => new ConcurrentHashMap[(String, String), String]()
    )

  private def schemaKey(spark: SparkSession, catalog: Option[String], schema: String): (String, String) =
    (catalog.getOrElse(spark.catalog.currentCatalog()).toLowerCase(Locale.ROOT), schema.toLowerCase(Locale.ROOT))

  private def learned(spark: SparkSession, catalog: Option[String], schema: String): Option[String] =
    Option(learnedSchemas(spark).get(schemaKey(spark, catalog, schema)))

  private def learn(spark: SparkSession, catalog: Option[String], schema: String, database: String): Unit =
    learnedSchemas(spark).put(schemaKey(spark, catalog, schema), database)

  private def forget(spark: SparkSession, catalog: Option[String], schema: String): Unit =
    learnedSchemas(spark).remove(schemaKey(spark, catalog, schema))

  /** `lookup` of `id`, under the database the session learned for its schema when it has, else under `id` itself. A
    * refusal of `id` goes to `resolved` with SQL's resolution of `id`. A learned database that fails is forgotten.
    */
  private def read[A](spark: SparkSession, id: TableIdentifier)(lookup: TableIdentifier => A)(
      resolved: (Resolution, Throwable) => A
  ): A = {
    val schema = id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase)
    def asked: A =
      try lookup(id)
      catch { case refused: Throwable if refusal(refused) => resolved(resolve(spark, id, refused), refused) }
    learned(spark, id.catalog, schema).fold(asked) { database =>
      try lookup(TableIdentifier(id.table, Some(database)))
      catch {
        case failed: Throwable if NonFatal(failed) && !failed.isInstanceOf[NoSuchTableException] =>
          forget(spark, id.catalog, schema)
          asked
      }
    }
  }

  private def refusal(error: Throwable): Boolean =
    NonFatal(error) && !error.isInstanceOf[NoSuchTableException] && !LakehouseRoots.missingDatabase(error)

  private def quoted(id: TableIdentifier): String =
    (id.catalog.toSeq ++ id.database.toSeq :+ id.table).map(part => s"`${part.replace("`", "``")}`").mkString(".")

  /** Resolves `id`, which the catalog refused, as SQL resolves it. A name without a database is in the current one,
    * which a refresh under a statement's name sets to the schema that statement spells. A database that SQL keeps the
    * refused schema under is learned for the session.
    */
  private def resolve(spark: SparkSession, id: TableIdentifier, refused: Throwable): Resolution = {
    val asked = id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase)
    val analyzed =
      try Right(spark.table(quoted(id)).queryExecution.analyzed)
      catch {
        case error: AnalysisException => Left(error)
        case NonFatal(error) =>
          refused.addSuppressed(error)
          throw refused
      }
    def listed: Option[Resolution] =
      listedDatabase(spark, asked).map(db => Resolved(TableIdentifier(id.table, Some(db))))
    val resolution = analyzed match {
      case Left(error) if names(error, id) => Missing(error)
      case Left(_)                         => listed.getOrElse(Unreadable)
      case Right(plan)                     =>
        // SQL resolving the refused name to the very database the catalog refused leaves the refusal standing.
        entry(plan)
          .filterNot(_.database.exists(_.equalsIgnoreCase(asked)))
          .map[Resolution](found => Resolved(found))
          .orElse(listed)
          .getOrElse(throw refused)
    }
    resolution match {
      case Resolved(found) if found.table.equalsIgnoreCase(id.table) =>
        found.database.foreach(learn(spark, id.catalog, asked, _))
      case _ => ()
    }
    resolution
  }

  /** The database the session catalog keeps schema `name` under, found without resolving a relation in it: the listed
    * database whose location is the one `DESCRIBE SCHEMA` reports for `name`, as SQL resolves it.
    */
  private def listedDatabase(spark: SparkSession, name: String): Option[String] = {
    val catalog                       = spark.sessionState.catalog
    def location(uri: String): String = new Path(uri).toUri.normalize().toString.stripSuffix("/")
    Try(location(LakehouseRoots.describedLocation(spark, Seq(name)))).toOption.flatMap { described =>
      catalog.listDatabases().find { database =>
        !database.equalsIgnoreCase(name) &&
        Try(location(catalog.getDatabaseMetadata(database).locationUri.toString)).toOption.contains(described)
      }
    }
  }

  /** Whether `error` reports the relation `id` names, or its database, missing, rather than a relation it reads. */
  private def names(error: AnalysisException, id: TableIdentifier): Boolean = {
    val message                    = Option(error.getMessage).getOrElse("").toLowerCase(Locale.ROOT)
    def part(name: String): String = s"`${name.replace("`", "``").toLowerCase(Locale.ROOT)}`"
    (message.contains("[table_or_view_not_found]") && message.contains(part(id.table))) ||
    (message.contains("[schema_not_found]") && id.database.exists(db => message.contains(part(db))))
  }

  /** The catalog entry an analyzed relation reads, as the session catalog names it. */
  private def entry(plan: LogicalPlan): Option[TableIdentifier] = plan match {
    case alias: SubqueryAlias           => entry(alias.child)
    case view: View if !view.isTempView => Some(local(view.desc.identifier))
    case read: LogicalRelation          => read.catalogTable.map(table => local(table.identifier))
    case read: HiveTableRelation        => Some(local(read.tableMeta.identifier))
    case read: DataSourceV2Relation =>
      for (catalog <- read.catalog if catalog.name.equalsIgnoreCase("spark_catalog"); id <- read.identifier)
        yield TableIdentifier(id.name, id.namespace.lastOption)
    case _ => None
  }

  private def local(id: TableIdentifier): TableIdentifier = TableIdentifier(id.table, id.database)
}
