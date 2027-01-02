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
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{Table, V1Table}
import org.openivm.spark.common.FeatureGate

import scala.util.control.NonFatal

object SparkSessionAccess {

  def v1CatalogTable(table: Table): Option[CatalogTable] = table match {
    case entry: V1Table => Some(entry.catalogTable)
    case _              => None
  }

  /** The live SparkContext configuration, to read only. `SparkContext.getConf` copies every entry on each call, which
    * adds up in rules that run for each plan.
    */
  def contextConf(spark: SparkSession): SparkConf = spark.sparkContext.conf

  /** One key of the live SparkContext configuration. `SparkContext.getConf`
    * copies every entry on each call; per-shard state paths read a few keys.
    */
  def contextConfOption(spark: SparkSession, key: String): Option[String] =
    spark.sparkContext.conf.getOption(key)

  def contextConfBoolean(spark: SparkSession, key: String, default: Boolean): Boolean =
    spark.sparkContext.conf.getBoolean(key, default)

  private val lineages = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[SparkSession, AnyRef]())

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

  /** `plan` as `spark` analyzes it, without the query that a Dataset of it starts. A managed service can ask for the
    * rights to a query's tables each time one is analyzed, a remote call; a reader of a plan's names, schemas or logs
    * runs nothing that needs them.
    */
  def analyze(spark: SparkSession, plan: LogicalPlan): LogicalPlan =
    withActiveSession(spark)(spark.sessionState.analyzer.executeAndCheck(plan, new QueryPlanningTracker))

  /** `body` for another thread, to run there as `spark` and with the Spark properties, such as the job group, that this
    * thread has now.
    */
  def captured[A](spark: SparkSession)(body: => A): () => A = {
    val context    = spark.sparkContext
    val properties = new java.util.Properties
    val current    = context.getLocalProperties
    current.stringPropertyNames.forEach(name => properties.setProperty(name, current.getProperty(name)))
    () => {
      val previous = context.getLocalProperties
      context.setLocalProperties(properties)
      try withActiveSession(spark)(body)
      finally context.setLocalProperties(previous)
    }
  }

  /** Runs `body` with the job group `group` and, of the Spark properties this thread has or inherited, only
    * `properties`.
    */
  def withOwnProperties[A](spark: SparkSession, group: String, properties: Map[String, String] = Map.empty)(
      body: => A
  ): A = {
    val context  = spark.sparkContext
    val previous = context.getLocalProperties
    context.setLocalProperties(new java.util.Properties)
    try {
      context.setJobGroup(group, group)
      properties.foreach { case (key, value) => context.setLocalProperty(key, value) }
      body
    } finally context.setLocalProperties(previous)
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
