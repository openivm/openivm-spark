package org.openivm.spark.common

import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.{
  DatabaseEvent,
  ExternalCatalogEvent,
  ExternalCatalogEventListener,
  ExternalCatalogWithListener,
  RenameTableEvent,
  RenameTablePreEvent,
  TableEvent
}

import scala.collection.mutable
import scala.util.control.NonFatal

/**
 * Catalog lookups shared by the steps of ONE refresh command on one thread.
 *
 * A refresh resolves the same session-catalog names (target, sources, staging
 * tables) many times. Each resolution is a metastore `getTable` taken under the
 * process-wide `HiveExternalCatalog` lock, so concurrent refreshes queue on
 * repeated reads of names that did not change.
 *
 * Only name resolution is memoized: the `DeltaLog` a name points at, and a
 * positive `tableExists`. Snapshot and version reads (`DeltaLog.update()`) stay
 * live. Negative answers are never kept. A scope lives for one outermost
 * command invocation and is discarded when it returns or throws, so every new
 * refresh reads the catalog afresh; there is no cross-refresh state.
 *
 * Every table or database DDL issued through this driver's shared external
 * catalog (any session, any thread) synchronously evicts the affected names
 * from all live scopes, including a lookup that was in flight when the event
 * fired. Metastore writes from another process are not observed during the
 * lifetime of one command; they are seen by the next command.
 *
 * Temp views, `global_temp` and non-session catalogs are never memoized.
 */
object RefreshCatalogMemo {

  private val SessionCatalogName = "spark_catalog"

  private final case class Key(kind: String, database: String, table: String)

  private final class Scope {
    private val entries               = mutable.HashMap.empty[Key, Any]
    private val tableInvalidations    = mutable.HashMap.empty[(String, String), Long]
    private val databaseInvalidations = mutable.HashMap.empty[String, Long]
    private var epoch                 = 0L

    def get(key: Key): (Option[Any], Long) = synchronized((entries.get(key), epoch))

    def put(key: Key, value: Any, observedEpoch: Long): Unit = synchronized {
      val invalidatedAfter =
        tableInvalidations.get((key.database, key.table)).exists(_ > observedEpoch) ||
          databaseInvalidations.get(key.database).exists(_ > observedEpoch)
      if (!invalidatedAfter) entries.put(key, value)
      ()
    }

    def invalidateTable(database: String, table: String): Unit = synchronized {
      epoch += 1
      tableInvalidations.put((database, table), epoch)
      entries.keys.filter(k => k.database == database && k.table == table).toList.foreach(entries.remove)
    }

    def invalidateDatabase(database: String): Unit = synchronized {
      epoch += 1
      databaseInvalidations.put(database, epoch)
      entries.keys.filter(_.database == database).toList.foreach(entries.remove)
    }
  }

  private val current = new ThreadLocal[Scope]
  private val live    = ConcurrentHashMap.newKeySet[Scope]()
  private val watched = java.util.Collections.newSetFromMap(
    new java.util.WeakHashMap[ExternalCatalogWithListener, java.lang.Boolean]()
  )

  private object Invalidator extends ExternalCatalogEventListener {
    override def onEvent(event: ExternalCatalogEvent): Unit = event match {
      case e: RenameTablePreEvent =>
        invalidateTable(e.database, e.name); invalidateTable(e.database, e.newName)
      case e: RenameTableEvent =>
        invalidateTable(e.database, e.name); invalidateTable(e.database, e.newName)
      case e: TableEvent    => invalidateTable(e.database, e.name)
      case e: DatabaseEvent => live.forEach(_.invalidateDatabase(lower(e.database)))
      case _                => ()
    }

    private def invalidateTable(database: String, table: String): Unit =
      live.forEach(_.invalidateTable(lower(database), lower(table)))
  }

  /** Runs one refresh command with a fresh lookup scope; a nested command reuses its caller's scope. */
  def withScope[A](spark: SparkSession)(body: => A): A =
    if (current.get() != null) body
    else {
      val scope = new Scope
      watch(spark)
      live.add(scope)
      current.set(scope)
      try body
      finally {
        current.remove()
        live.remove(scope)
      }
    }

  /** `spark.catalog.tableExists(tableRef)`, reusing a positive answer within the current scope. */
  def tableExists(spark: SparkSession, tableRef: String)(lookup: => Boolean): Boolean =
    memoized(spark, "exists", tableRef, (exists: Boolean) => exists)(lookup)

  private[common] def deltaLog[A](spark: SparkSession, kind: String, tableRef: String)(
      lookup: => Option[A]
  ): Option[A] =
    memoized(spark, kind, tableRef, (log: Option[A]) => log.isDefined)(lookup)

  private def memoized[V](spark: SparkSession, kind: String, tableRef: String, keep: V => Boolean)(
      lookup: => V
  ): V = {
    val scope = current.get()
    if (scope == null) lookup
    else
      sessionTable(spark, tableRef) match {
        case None => lookup
        case Some((database, table)) =>
          val key             = Key(kind, database, table)
          val (cached, epoch) = scope.get(key)
          cached match {
            case Some(value) => value.asInstanceOf[V]
            case None =>
              val value = lookup
              if (keep(value)) scope.put(key, value, epoch)
              value
          }
      }
  }

  private def watch(spark: SparkSession): Unit = spark.sharedState.externalCatalog match {
    case catalog: ExternalCatalogWithListener =>
      watched.synchronized {
        if (watched.add(catalog)) catalog.addListener(Invalidator)
      }
    case _ => ()
  }

  private def sessionTable(spark: SparkSession, tableRef: String): Option[(String, String)] =
    try {
      val inSessionCatalog = spark.catalog.currentCatalog().equalsIgnoreCase(SessionCatalogName)
      val parts            = spark.sessionState.sqlParser.parseMultipartIdentifier(tableRef)
      val qualified = parts match {
        case Seq(table) if inSessionCatalog && !spark.sessionState.catalog.isTempView(parts) =>
          Some((spark.catalog.currentDatabase, table))
        case Seq(database, table) if inSessionCatalog => Some((database, table))
        case Seq(catalog, database, table) if catalog.equalsIgnoreCase(SessionCatalogName) =>
          Some((database, table))
        case _ => None
      }
      val globalTemp = spark.conf.get("spark.sql.globalTempDatabase", "global_temp")
      qualified
        .filterNot { case (database, _) => database.equalsIgnoreCase(globalTemp) }
        .map { case (database, table) => (lower(database), lower(table)) }
    } catch { case NonFatal(_) => None }

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)
}
