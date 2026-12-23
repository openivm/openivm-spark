package org.openivm.spark.commands

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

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

/** Test only. Keeps the entries of a schema the way a Fabric lakehouse does (#321): under an internal database, an
  * encoding of workspace, lakehouse and schema, which the schema's own name resolves to. Every table, view and
  * relation then reports the internal database, while a statement, and so the catalog row of a materialized view it
  * creates, spells the schema's name. Call [[FabricLakehouseCatalog.alias]] before the schema is created. A schema
  * created in a lakehouse `Tables` folder (#91) also keeps its tables where a lakehouse does: each one in the schema's
  * folder under its name, as a managed table, whatever LOCATION its statement gives.
  */
object FabricLakehouseCatalog {

  private final class Aliasing(delegate: ExternalCatalog) extends InvocationHandler {
    val internal = new ConcurrentHashMap[String, String]()
    val managed  = ConcurrentHashMap.newKeySet[String]()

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
      val resolved = Option(args).fold(Array.empty[AnyRef])(_.map(resolve))
      try method.invoke(delegate, (if (method.getName == "createTable") resolved.map(place) else resolved): _*)
      catch { case e: InvocationTargetException => throw e.getCause }
    }
  }

  /** Keeps `schema`'s entries under `internal` from now on. */
  def alias(spark: SparkSession, schema: String, internal: String): Unit =
    aliasing(spark).internal.put(schema, internal)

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
