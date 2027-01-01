package org.openivm.spark.common

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, CTESubstitution, TimeTravelSpec, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{Command, InsertIntoStatement, LogicalPlan, View}
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}

import scala.collection.mutable
import scala.util.Try

/** One look for new commits of each Delta table per statement.
  *
  * Reading a table's latest snapshot lists its `_delta_log`, a remote round trip on object storage. A statement reads
  * each input many times: to classify the definition, measure its clock window, bind its reads and check identities.
  * While a statement runs on this thread, [[latest]] lists a table's log only when no snapshot of it has been loaded
  * since the statement began or last took a lock, whether by an earlier read, an analysis or a commit, and otherwise
  * returns that snapshot. A lock serializes the statement with the writers it excludes, so a snapshot loaded before
  * the lock never stands in for one after it. Outside a statement every read lists.
  *
  * Analysis resolves each table a text names, which loads the table's latest snapshot again. [[analyzed]], [[frame]]
  * and [[table]] resolve a table the statement already resolved in the same session since its last lock as Spark
  * resolves a table named twice in one query: the same relation, with new attributes, read at the same snapshot. A
  * relation stops standing in once its log loads another snapshot, as a commit of the statement's own does. It
  * still stands in after its name is dropped or bound to another table or view, so a check that a name still
  * binds to what the statement read resolves the name with `spark.table`. Spark's key for a resolved table does not
  * hold a read's options, so a read with options, such as a change feed, neither stands in for another read of its
  * table nor has one stand in for it, in a view's or a CTE's body as in the query itself.
  */
object StatementSnapshots {
  private type Relations = mutable.Map[(Seq[String], Option[TimeTravelSpec]), LogicalPlan]

  private final class Scope(var since: Long, val scansLatest: Boolean) {
    val plans           = mutable.ArrayBuffer.empty[(SparkSession, String, LogicalPlan)]
    val versions        = mutable.Map.empty[(String, Long), Snapshot]
    val relations       = mutable.ArrayBuffer.empty[(SparkSession, Relations)]
    val values          = mutable.Map.empty[Any, Any]
    val cdfMetadataFrom = mutable.Map.empty[Snapshot, Long]
    // Per session, the analyses [[StatementRelations]] keeps. It checks each against the catalog before every use, so
    // they outlast a lock.
    val registrations = mutable.Map.empty[SparkSession, mutable.Map[TableIdentifier, LogicalPlan]]
  }

  private val scope = new ThreadLocal[Scope]

  /** Runs `body` as one statement, or as part of the statement this thread is already running. */
  def apply[T](body: => T): T = statement(scansLatest = false)(body)

  /** Runs `body` as one statement that plans a scan of each input's latest snapshot, as a CREATE does to write its
    * view, or as part of the statement this thread is already running. Spark's statistics of such a scan are Delta's
    * size of the snapshot, which aggregates the snapshot's state when no checksum records it.
    */
  def scanningLatest[T](body: => T): T = statement(scansLatest = true)(body)

  /** Whether the statement running on this thread plans a scan of each input's latest snapshot. */
  def scansLatest: Boolean = Option(scope.get).exists(_.scansLatest)

  private def statement[T](scansLatest: Boolean)(body: => T): T =
    if (scope.get != null) body
    else {
      scope.set(new Scope(System.currentTimeMillis(), scansLatest))
      try body
      finally scope.remove()
    }

  /** `value` computed once for `key` in the statement running on this thread, so that every step of the statement that
    * asks for it agrees on one result; computed on every call outside a statement.
    */
  def once[T](key: Any)(value: => T): T =
    Option(scope.get).fold(value)(current => current.values.getOrElseUpdate(key, value).asInstanceOf[T])

  /** Marks a lock just taken: the reads that follow look for commits again, even one that a read in the same
    * millisecond, before the lock, missed.
    */
  def locked(): Unit = Option(scope.get).foreach { current =>
    current.since = System.currentTimeMillis() + 1L
    current.plans.clear()
    current.relations.clear()
    current.cdfMetadataFrom.clear()
  }

  /** The analyses of relations the running statement keeps for `spark`, or None outside a statement. */
  private[common] def relations(spark: SparkSession): Option[mutable.Map[TableIdentifier, LogicalPlan]] =
    Option(scope.get).map(_.registrations.getOrElseUpdate(spark, mutable.Map.empty))

  /** The checked CDF interval through `head` contained no metadata change. Delta's CDF reader needs only the
    * starting metadata, never the starting rows. This witness must not be used by ordinary time travel.
    */
  private[common] def rememberCdfMetadata(head: Snapshot, first: Long): Unit =
    Option(scope.get).foreach { current =>
      current.cdfMetadataFrom.update(head, math.min(first, current.cdfMetadataFrom.getOrElse(head, first)))
    }

  private[common] def hasCdfMetadata(head: Snapshot, start: Long): Boolean =
    start <= head.version && Option(scope.get).flatMap(_.cdfMetadataFrom.get(head)).exists(_ <= start)

  /** `log`'s latest snapshot, as the running statement sees it. */
  def latest(log: DeltaLog): Snapshot = {
    val snapshot =
      Option(scope.get).fold(log.update())(current => log.update(checkIfUpdatedSinceTs = Some(current.since)))
    afterReadForTesting(log)
    snapshot
  }

  /** `log`'s snapshot at `version`, loaded once per statement. A committed version never changes, so every step of a
    * statement that reads it, before or after a lock, shares one snapshot and one replay of its log. Without Delta
    * checksums each replay is a Spark job. Outside a statement every read loads the version again.
    */
  def at(log: DeltaLog, version: Long): Snapshot =
    Option(scope.get).fold(log.getSnapshotAt(version)) { current =>
      val loaded = log.unsafeVolatileSnapshot
      if (loaded.version == version) loaded
      else current.versions.getOrElseUpdate((log.dataPath.toString, version), log.getSnapshotAt(version))
    }

  /** Called with each log [[latest]] read, after the read. Tests stage a concurrent writer there, at the point where a
    * statement has looked at a table whether or not that look listed its log.
    */
  @volatile private[spark] var afterReadForTesting: DeltaLog => Unit = (_: DeltaLog) => ()

  /** `sql` as `spark` analyzes it, analyzed once per statement in a session until it takes a lock. */
  def analyzed(spark: SparkSession, sql: String): LogicalPlan =
    Option(scope.get).fold(spark.sql(sql).queryExecution.analyzed) { current =>
      current.plans.collectFirst { case (session, text, plan) if (session eq spark) && text == sql => plan }.getOrElse {
        val plan = rows(current, spark, spark.sessionState.sqlParser.parsePlan(sql)).queryExecution.analyzed
        current.plans += ((spark, sql, plan))
        plan
      }
    }

  /** `spark.sql(sql)`, a new analysis that reads each table the statement already resolved as it resolved it. */
  def frame(spark: SparkSession, sql: String): DataFrame =
    Option(scope.get).fold(spark.sql(sql))(rows(_, spark, spark.sessionState.sqlParser.parsePlan(sql)))

  /** `spark.table(name)`, read as the statement already resolved it. */
  def table(spark: SparkSession, name: String): DataFrame =
    Option(scope.get).fold(spark.table(name)) { current =>
      rows(current, spark, UnresolvedRelation(spark.sessionState.sqlParser.parseMultipartIdentifier(name)))
    }

  /** [[table]] of `id` when the statement has resolved that session-catalog table since its last lock and its log has
    * loaded no other snapshot since. It takes no look at the catalog: the name may be bound to another table by now,
    * so a caller checks the name again before it writes what it read.
    */
  private[common] def resolved(spark: SparkSession, id: TableIdentifier): Option[DataFrame] = {
    val same = spark.sessionState.conf.resolver
    val name = "spark_catalog" +: id.database.toSeq :+ id.table
    // The statement may spell a lakehouse schema by its name where `id` names the database its entries are under.
    def stored(parts: Seq[String]): Seq[String] = parts match {
      case Seq(catalog, database, table) =>
        val entry = SessionCatalogLookup.stored(spark, TableIdentifier(table, Some(database)))
        catalog +: entry.database.toSeq :+ entry.table
      case other => other
    }
    val entry = stored(name)
    for {
      current    <- Option(scope.get)
      (_, known) <- current.relations.find(_._1 eq spark)
      parts <- known.collectFirst {
        case ((parts, None), relation)
            if (parts.corresponds(name)(same(_, _)) || stored(parts).corresponds(entry)(same(_, _))) &&
              unchanged(relation) =>
          parts
      }
    } yield rows(current, spark, UnresolvedRelation(parts))
  }

  private def rows(current: Scope, spark: SparkSession, parsed: LogicalPlan): DataFrame = {
    val relations = current.relations.collectFirst { case (session, known) if session eq spark => known }.getOrElse {
      val known: Relations = mutable.Map.empty
      current.relations += ((spark, known))
      known
    }
    val substituted = CTESubstitution(parsed)
    StreamingDatasetAccess.ofRows(spark, if (shared(substituted)) resolve(spark, substituted, relations) else parsed)
  }

  // A write, a stream or a read with options, in the query or a CTE's body, resolves its tables itself.
  private def shared(substituted: LogicalPlan): Boolean =
    !substituted.exists(node => node.isInstanceOf[Command] || node.isInstanceOf[InsertIntoStatement]) &&
      !readsWithOptions(substituted)

  private def readsWithOptions(parsed: LogicalPlan): Boolean =
    parsed.collectWithSubqueries {
      case relation: UnresolvedRelation if relation.isStreaming || !relation.options.isEmpty => relation
    }.nonEmpty

  // Whether `relation` reads a table with options, which its key in Spark's relation cache does not record.
  private def withOptions(relation: LogicalPlan): Boolean = relation.exists {
    case scan: DataSourceV2Relation     => !scan.options.isEmpty
    case unresolved: UnresolvedRelation => unresolved.isStreaming || !unresolved.options.isEmpty
    case _                              => false
  }

  // Whether a persistent view that `plan` reads reads a table with options in its body.
  private def viewReadsWithOptions(spark: SparkSession, plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries { case view: View if !view.isTempView => view.desc.viewText }.flatten.exists { text =>
      readsWithOptions(CTESubstitution(spark.sessionState.sqlParser.parsePlan(text)))
    }

  /** `substituted`, a query whose CTEs are substituted, with its tables resolved, each from `relations` while it holds
    * there. Spark resolves the tables of one query through a relation cache of the same keys, so a cached table
    * resolves exactly as a second mention of it would: views, CHAR padding and pinned versions included. A table read
    * with options is kept out of `relations`, and a query that fails with them or whose persistent views read a table
    * with options is resolved again without them, as Spark resolves it.
    */
  private def resolve(spark: SparkSession, substituted: LogicalPlan, relations: Relations): LogicalPlan =
    SparkSessionAccess.withActiveSession(spark) {
      val tables = spark.sessionState.analyzer.ResolveRelations
      def resolved(plan: LogicalPlan): LogicalPlan =
        tables(plan).transformAllExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
          case subquery: SubqueryExpression => subquery.withNewPlan(resolved(subquery.plan))
        }
      def attempt(known: Iterable[((Seq[String], Option[TimeTravelSpec]), LogicalPlan)]) =
        AnalysisContext.withNewAnalysisContext {
          val cache = AnalysisContext.get.relationCache
          cache ++= known
          val plan = resolved(substituted)
          plan -> cache.toList.filterNot { case (_, relation) => withOptions(relation) }
        }
      // A view's body is checked as it resolves, so a table that stood in for one it reads with options can fail it.
      val shared = Try(attempt(relations.filter { case ((_, pinned), relation) =>
        pinned.isDefined || unchanged(relation)
      })).toOption.filterNot { case (plan, _) => viewReadsWithOptions(spark, plan) }
      shared match {
        case Some((plan, cached)) =>
          relations.clear()
          relations ++= cached
          plan
        case None =>
          val (alone, own) = attempt(Nil)
          relations ++= own
          alone
      }
    }

  // Whether each Delta table of `relation` still has the snapshot it was resolved at as its log's latest load.
  private def unchanged(relation: LogicalPlan): Boolean = relation.collectLeaves().forall {
    case scan: DataSourceV2Relation =>
      scan.table match {
        case delta: DeltaTableV2 => delta.deltaLog.unsafeVolatileSnapshot eq delta.initialSnapshot
        case _                   => true
      }
    case _ => true
  }
}
