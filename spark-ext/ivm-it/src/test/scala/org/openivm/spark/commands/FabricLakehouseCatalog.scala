package org.openivm.spark.commands

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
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
  * one in the schema's folder under its name, as a managed table, whatever LOCATION its statement gives.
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
    val internal = new ConcurrentHashMap[String, String]()
    val managed  = ConcurrentHashMap.newKeySet[String]()
    val refused  = new AtomicLong()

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
      case name: String => Option(internal.get(name)).getOrElse(name)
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
          if (method.getName == "getDatabase" || method.getName == "databaseExists")
            new RuntimeException(
              s"Failed to decode multipart name: '$name'. Cause: com.google.common.io.BaseEncoding$$DecodingException: " +
                s"Invalid input length ${name.length}"
            )
          else {
            refused.incrementAndGet()
            new InvalidSchemaException(s"Missing namespace parts in non-system context: $name")
          }
        )
      }
      val resolved = Option(args).fold(Array.empty[AnyRef])(_.map(resolve))
      try method.invoke(delegate, (if (method.getName == "createTable") resolved.map(place) else resolved): _*)
      catch { case e: InvocationTargetException => throw e.getCause }
    }
  }

  /** Keeps `schema`'s entries under `internal` from now on, and refuses a direct lookup by `schema`. */
  def alias(spark: SparkSession, schema: String, internal: String): Unit =
    aliasing(spark).internal.put(schema, internal)

  /** How many direct lookups of a relation by a schema's own name the lakehouse refused so far, in every session. */
  def refusedRelationLookups(spark: SparkSession): Long = aliasing(spark).refused.get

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
