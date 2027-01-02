package org.openivm.spark.commands

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.net.URI
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.util.Try

import org.apache.commons.codec.binary.Base32
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.{
  CatalogDatabase,
  CatalogTable,
  CatalogTableType,
  ExternalCatalog,
  ExternalCatalogWithListener
}

/** Test only. What a lakehouse catalog raises for a schema's own name in a direct lookup (#430). */
final class InvalidSchemaException(message: String) extends RuntimeException(message)

/** Test only. Keeps the entries of a schema the way a Fabric lakehouse does (#321): under an internal database, an
  * encoding of workspace, lakehouse and schema, which the schema's own name resolves to. Every table, view and
  * relation then reports the internal database, while a statement, and so the catalog row of a materialized view it
  * creates, spells the schema's name. A lakehouse expands that name only where SQL resolves it, and refuses it in a
  * direct lookup (Fabric run 17, #430): one OpenIVM makes in the session catalog, itself or through Spark's catalog
  * API, and one a spec makes in the session catalog. Call [[FabricLakehouseCatalog.alias]] before the schema is
  * created. A schema created in a lakehouse `Tables` folder (#91) also keeps its tables where a lakehouse does: each
  * one in the schema's folder under its name, as a managed table, whatever LOCATION its statement gives. Where OpenIVM
  * asks the catalog where a schema is, the catalog can miss the schema for a moment, or place it elsewhere, as a spec
  * arranges with [[FabricLakehouseCatalog.miss]] and [[FabricLakehouseCatalog.relocate]].
  */
object FabricLakehouseCatalog {

  // The catalog a lookup reaches the lakehouse through.
  private val Catalogs = Set(
    "org.apache.spark.sql.catalyst.catalog.ExternalCatalogWithListener",
    "org.apache.spark.sql.catalyst.catalog.SessionCatalog",
    "org.apache.spark.sql.hive.HiveSessionCatalog"
  )

  // What a direct lookup passes through on its way there: the catalog itself, Delta looking a table up in it by name,
  // and the runtime.
  private def relay(frame: String): Boolean =
    Catalogs.contains(frame) ||
      Seq("org.apache.spark.sql.delta.", "io.delta.", "scala.", "java.", "jdk.", "sun.", "com.sun.").exists(
        frame.startsWith
      )

  // Spark's catalog API, which looks a one- or two-part name up in the session catalog directly (Spark 3.5, 4.1).
  private val CatalogApi = Set("org.apache.spark.sql.internal.CatalogImpl", "org.apache.spark.sql.classic.Catalog")

  private val specClasses = new ConcurrentHashMap[String, java.lang.Boolean]()

  /** Whether the class of `frame` is a spec's rather than OpenIVM's own. */
  private def spec(frame: String): Boolean =
    specClasses.computeIfAbsent(
      frame,
      name => {
        val owner = name.indexOf("$$Lambda") match {
          case -1    => name
          case index => name.substring(0, index)
        }
        Try(
          Class.forName(owner, false, getClass.getClassLoader).getProtectionDomain.getCodeSource.getLocation.getPath
        ).toOption
          .exists(_.contains("test-classes"))
      }
    )

  private final class Aliasing(delegate: ExternalCatalog) extends InvocationHandler {
    @volatile var listed = Map.empty[String, String]
    @volatile var folded = Set.empty[String]

    val internal         = new ConcurrentHashMap[String, String]()
    val managed          = ConcurrentHashMap.newKeySet[String]()
    val refused          = new AtomicLong()
    val refusedDatabases = new AtomicLong()
    val misses           = new ConcurrentHashMap[String, AtomicLong]()
    val missed           = new ConcurrentHashMap[String, AtomicLong]()
    val moments          = new ConcurrentHashMap[String, Seq[StackTraceElement] => Boolean]()
    val relocated        = new ConcurrentHashMap[String, String]()

    // Whether OpenIVM is asking the catalog, through `DESCRIBE SCHEMA`, where a schema is.
    private def locating: Boolean =
      Thread.currentThread.getStackTrace.exists { frame =>
        frame.getClassName == "org.openivm.spark.common.LakehouseRoots$" && frame.getMethodName == "describedLocation"
      }

    // Whether this check that internal database `database` exists misses it, using up one miss a spec arranged or
    // falling in a moment a spec arranged.
    private def missing(database: String): Boolean =
      (Option(misses.get(database)).exists(left => locating && left.getAndUpdate(n => math.max(n - 1, 0L)) > 0) ||
        Option(moments.get(database)).exists(_(Thread.currentThread.getStackTrace.toSeq))) && {
        missed.computeIfAbsent(database, _ => new AtomicLong()).incrementAndGet()
        true
      }

    // SQL hands the catalog a name it resolved, so only a lookup the first caller past the catalog, its relays and
    // Spark's catalog API makes itself is direct: OpenIVM's, or a spec's in the session catalog. A spec may use Spark's
    // catalog API, as a notebook would.
    private def directLookup: Boolean = {
      val frames  = Thread.currentThread.getStackTrace.toSeq.map(_.getClassName)
      val at      = frames.indexWhere(Catalogs.contains)
      val callers = if (at < 0) Nil else frames.drop(at).filterNot(relay)
      val api     = callers.takeWhile(CatalogApi.contains).nonEmpty
      callers.dropWhile(CatalogApi.contains).headOption.exists { frame =>
        frame.startsWith("org.openivm.spark.") && (!api || !spec(frame))
      }
    }

    private def spelled(arg: AnyRef): Option[String] = arg match {
      case name: String              => Some(name).filter(internal.containsKey)
      case table: CatalogTable       => table.identifier.database.filter(internal.containsKey)
      case database: CatalogDatabase => Some(database.name).filter(internal.containsKey)
      case _                         => None
    }

    private def resolve(arg: AnyRef): AnyRef = arg match {
      case name: String =>
        listed
          .collectFirst { case (db, label) if label == name || (folded(db) && label.equalsIgnoreCase(name)) => db }
          .getOrElse(internal.getOrDefault(name, name))
      case table: CatalogTable =>
        table.identifier.database.flatMap(db => Option(internal.get(db))).fold[AnyRef](table) { db =>
          table.copy(identifier = table.identifier.copy(database = Some(db)))
        }
      case database: CatalogDatabase =>
        Option(internal.get(database.name)).fold[AnyRef](database)(name => database.copy(name = name))
      case other => other
    }

    private def place(arg: AnyRef): AnyRef = arg match {
      case table: CatalogTable
          if table.tableType != CatalogTableType.VIEW && table.identifier.database.exists(managed.contains) =>
        val folder = new Path(delegate.getDatabase(table.identifier.database.get).locationUri)
        val name = table.storage.locationUri
          .map(new Path(_).getName)
          .filter(_.equalsIgnoreCase(table.identifier.table))
          .getOrElse(table.identifier.table)
        table.copy(
          tableType = CatalogTableType.MANAGED,
          storage = table.storage.copy(locationUri = Some(new Path(folder, name).toUri))
        )
      case other => other
    }

    override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
      Option(args).flatMap(_.headOption).flatMap(spelled).filter(_ => directLookup).foreach { name =>
        throw (
          // A database lookup fails decoding the name (Fabric run 17), a lookup in a database parsing it (#430).
          if (method.getName == "getDatabase" || method.getName == "databaseExists") {
            refusedDatabases.incrementAndGet()
            new RuntimeException(
              s"Failed to decode multipart name: '$name'. Cause: com.google.common.io.BaseEncoding$$DecodingException: " +
                s"Invalid input length ${name.length}"
            )
          } else {
            refused.incrementAndGet()
            new InvalidSchemaException(s"Missing namespace parts in non-system context: $name")
          }
        )
      }
      val resolved = Option(args).fold(Array.empty[AnyRef])(_.map(resolve))
      val database = resolved.headOption.collect { case name: String => name }
      // Spark then reports the schema missing itself, as it does when a lakehouse catalog misses one.
      if (method.getName == "databaseExists" && database.exists(missing)) java.lang.Boolean.FALSE
      else {
        val placed = if (method.getName == "createTable") resolved.map(place) else resolved
        val result =
          try method.invoke(delegate, placed: _*)
          catch { case e: InvocationTargetException => throw e.getCause }
        result match {
          case names: Seq[_] if method.getName == "listDatabases" && listed.nonEmpty =>
            names.map(name => listed.getOrElse(name.toString, name.toString))
          case found: CatalogDatabase if method.getName == "getDatabase" && listed.contains(found.name) =>
            val name = listed(found.name)
            found.copy(name = if (folded(found.name)) name.toLowerCase(Locale.ROOT) else name)
          case found: CatalogTable if method.getName == "getTable" && listed.values.exists(_ == args(0)) =>
            found.copy(identifier = found.identifier.copy(database = Some(args(0).toString)))
          case found: CatalogDatabase if method.getName == "getDatabase" =>
            Option(relocated.get(found.name))
              .filter(_ => locating)
              .fold[AnyRef](found)(to => found.copy(locationUri = new URI(to)))
          case other => other
        }
      }
    }
  }

  /** Keeps `schema`'s entries under `internal` from now on, and refuses a direct lookup by `schema`. */
  def alias(spark: SparkSession, schema: String, internal: String): Unit =
    aliasing(spark).internal.put(schema, internal)

  /** Fabric lists the expanded namespace and echoes the spelling used to read each table. */
  def listAs(spark: SparkSession, schema: String, expanded: String, foldLookup: Boolean = false): Unit = {
    val handler = aliasing(spark)
    val db      = internalName(handler, schema)
    handler.listed += db -> expanded
    if (foldLookup) handler.folded += db
  }

  /** How many direct lookups of a relation by a schema's own name the lakehouse refused so far, in every session. */
  def refusedRelationLookups(spark: SparkSession): Long = aliasing(spark).refused.get

  def refusedDatabaseLookups(spark: SparkSession): Long = aliasing(spark).refusedDatabases.get

  /** Makes the next `times` lookups OpenIVM makes of where `schema` is find it missing, as a lakehouse catalog does for
    * a moment; zero ends that.
    */
  def miss(spark: SparkSession, schema: String, times: Long): Unit = {
    val handler = aliasing(spark)
    handler.misses.computeIfAbsent(internalName(handler, schema), _ => new AtomicLong()).set(times)
  }

  /** How many lookups OpenIVM made of where `schema` is found it missing so far. */
  def missed(spark: SparkSession, schema: String): Long = {
    val handler = aliasing(spark)
    Option(handler.missed.get(internalName(handler, schema))).fold(0L)(_.get)
  }

  /** Makes each check whether `schema` exists that a caller makes while `moment` holds for its stack find it missing,
    * as a lakehouse catalog misses a schema for a moment; None ends that.
    */
  def missWhile(spark: SparkSession, schema: String, moment: Option[Seq[StackTraceElement] => Boolean]): Unit = {
    val handler = aliasing(spark)
    val name    = internalName(handler, schema)
    moment.fold(handler.moments.remove(name))(handler.moments.put(name, _))
    ()
  }

  /** Makes the lookups OpenIVM makes of where `schema` is find it at `location`, as after the schema moved there; None
    * restores its own location.
    */
  def relocate(spark: SparkSession, schema: String, location: Option[String]): Unit = {
    val handler = aliasing(spark)
    val name    = internalName(handler, schema)
    location.fold(handler.relocated.remove(name))(handler.relocated.put(name, _))
    ()
  }

  private def internalName(handler: Aliasing, schema: String): String =
    Option(handler.internal.get(schema)).getOrElse(schema)

  private def aliasing(spark: SparkSession): Aliasing = synchronized {
    val listener = spark.sharedState.externalCatalog
    val field    = classOf[ExternalCatalogWithListener].getDeclaredField("delegate")
    field.setAccessible(true)
    field.get(listener) match {
      case installed if Proxy.isProxyClass(installed.getClass) =>
        Proxy.getInvocationHandler(installed).asInstanceOf[Aliasing]
      case delegate: ExternalCatalog =>
        val aliasing = new Aliasing(delegate)
        field.set(
          listener,
          Proxy.newProxyInstance(classOf[ExternalCatalog].getClassLoader, Array(classOf[ExternalCatalog]), aliasing)
        )
        aliasing
    }
  }

  /** Creates lakehouse schema `db`, whose entries the catalog keeps under the internal database it returns: the
    * schema's path in lowercase base32hex, as a lakehouse names it. Given the lakehouse `Tables` folder, the schema
    * is its folder `db` and keeps its tables there.
    */
  def schema(spark: SparkSession, db: String, tables: Option[String] = None): String = {
    val internal = new Base32(true)
      .encodeAsString(s"default%contoso%lakehouse%$db".getBytes("UTF-8"))
      .toLowerCase(Locale.ROOT)
      .replace("=", "")
    alias(spark, db, internal)
    tables.foreach(_ => aliasing(spark).managed.add(internal))
    spark.sql(s"CREATE DATABASE $db" + tables.fold("")(root => s" LOCATION '$root/$db'"))
    internal
  }
}
