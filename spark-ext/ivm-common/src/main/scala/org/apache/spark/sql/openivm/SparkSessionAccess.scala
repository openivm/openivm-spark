/*
 * Bridge into Spark's `private[sql]` API surface.
 *
 * Used by RefreshMaterializedViewCommand to give
 * every refresh its own SessionState (in particular, its own temp-view
 * namespace) without sharing those session-local objects with sibling
 * refreshes running in parallel waves.  The clone shares SparkContext
 * and the table-cache manager, so the cost is dominated by a copy of
 * SQLConf and the temp-catalog map.
 */
package org.apache.spark.sql.openivm

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.connector.catalog.{Table, V1Table}
import org.openivm.spark.common.FeatureGate

import scala.util.control.NonFatal

object SparkSessionAccess {

  def v1CatalogTable(table: Table): Option[CatalogTable] = table match {
    case entry: V1Table => Some(entry.catalogTable)
    case _              => None
  }

  /** One key of the live SparkContext configuration. `SparkContext.getConf`
    * copies every entry on each call; per-shard state paths read a few keys.
    */
  def contextConfOption(spark: SparkSession, key: String): Option[String] =
    spark.sparkContext.conf.getOption(key)

  def contextConfBoolean(spark: SparkSession, key: String, default: Boolean): Boolean =
    spark.sparkContext.conf.getBoolean(key, default)

  /** The live SparkContext configuration, for reading only. `SparkContext.getConf` copies every entry on each call,
    * and a rule or a parser that reads one flag runs many times per statement.
    */
  def contextConf(spark: SparkSession): SparkConf = spark.sparkContext.conf

  private val lineages = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[SparkSession, AnyRef]())

  /** Runs `body` with the session's SQL settings in force in the tasks of every job it starts.
    *
    * A SQL execution hands its session's settings to its tasks. A job started outside one, as an action on the RDD of
    * a plan is, leaves the tasks of every stage but the last with Spark's defaults, while the last stage sees the
    * session's. An expression that reads a setting in its tasks, as a runtime bloom filter reads its size limits,
    * then disagrees with itself between two stages of one query wherever the session changes that setting.
    */
  def withSessionSettings[A](spark: SparkSession)(body: => A): A =
    SparkSessionCloneCompatibility.withSqlConfPropagated(spark)(body)

  /** The rows `rows` computes, for a caller that keeps them or reads them later. Adaptive execution runs every stage
    * but the last while the plan is turned into an RDD, so those run under [[withSessionSettings]] here.
    */
  def internalRows(rows: DataFrame): RDD[InternalRow] =
    withSessionSettings(rows.sparkSession)(rows.queryExecution.toRdd)

  /** A token that a session shares with the clones [[cloneSession]] makes of it, which copy its settings and so see
    * the same catalogs. A cache that holds for a session's settings can be kept per lineage.
    */
  def lineage(spark: SparkSession): AnyRef = lineages.computeIfAbsent(spark, (_: SparkSession) => new Object)

  /** Returns a cloned SparkSession that shares this one's SparkContext and
    * table cache while copying its SQLConf, registered temp views, UDFs,
    * and session-state catalog. Already inherited namespace state is not
    * reapplied through public catalog setters, which can reject native names.
    * The clone joins this session's [[lineage]].
    */
  def cloneSession(spark: SparkSession): SparkSession = {
    val currentCatalog  = spark.catalog.currentCatalog()
    val currentDatabase = spark.catalog.currentDatabase
    val cloned          = SparkSessionCloneCompatibility.cloneSession(spark)
    if (cloned.catalog.currentCatalog() != currentCatalog)
      cloned.catalog.setCurrentCatalog(currentCatalog)
    if (cloned.catalog.currentDatabase != currentDatabase)
      cloned.catalog.setCurrentDatabase(currentDatabase)
    lineages.put(cloned, lineage(spark))
    cloned
  }

  /** Run `body` with `spark` installed as the thread-local active session,
    * restoring the caller's prior active session afterwards.
    *
    * We intentionally do NOT touch Spark's default session: the active
    * session is thread-local and therefore request-scoped, while mutating the
    * process-wide default session would leak across concurrent Privy workers.
    */
  def withActiveSession[A](spark: SparkSession)(body: => A): A = {
    val previous = SparkSession.getActiveSession
    SparkSession.setActiveSession(spark)
    try body
    finally
      previous match {
        case Some(session) => SparkSession.setActiveSession(session)
        case None          => SparkSession.clearActiveSession()
      }
  }

  /** Clone `spark`, install the clone as the active session for this thread,
    * and run `body` with that isolated session. The clone's temporary views are
    * forgotten when `body` ends (see [[releaseTempViews]]).
    */
  def withIsolatedSession[A](spark: SparkSession)(body: SparkSession => A): A = {
    val cloned = cloneSession(spark)
    // Only OpenIVM's own work runs on the clone, so only its plans get the text scan guard (#562).
    cloned.conf.set(FeatureGate.TextScanGuardScopeKey, "true")
    try
      withActiveSession(cloned) {
        body(cloned)
      }
    finally releaseTempViews(cloned)
  }

  /** Remove every temporary view name from a discarded clone.
    *
    * A clone outlives its operation: pool threads started under it inherit it as
    * their active session, and Delta snapshots loaded under it keep it as their
    * session. A view still registered in it would keep its plan alive, and with
    * it the snapshots that plan read and the sessions those snapshots hold, whose
    * own views hold earlier snapshots and sessions. Only the clone's name map
    * changes: the caller's views and the shared cache are untouched.
    */
  private def releaseTempViews(cloned: SparkSession): Unit =
    try {
      val catalog = cloned.sessionState.catalog
      catalog.listLocalTempViews("*").foreach(view => catalog.dropTempView(view.table))
    } catch { case NonFatal(_) => () }
}
