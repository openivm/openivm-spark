package org.openivm.spark.common

import org.apache.hadoop.fs.FileStatus
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, CTESubstitution, TimeTravelSpec, UnresolvedRelation}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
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

  private final class Scope(var since: Long, val scansLatest: Boolean, val remembers: Boolean) {
    val plans           = mutable.ArrayBuffer.empty[(SparkSession, String, LogicalPlan)]
    val versions        = mutable.Map.empty[(String, Long), Snapshot]
    val relations       = mutable.ArrayBuffer.empty[(SparkSession, Relations)]
    val values          = mutable.Map.empty[Any, Any]
    val cdfMetadataFrom = mutable.Map.empty[Snapshot, Long]
    // Per session, the analyses [[StatementRelations]] keeps. It checks each against the catalog before every use, so
    // they outlast a lock.
    val registrations = mutable.Map.empty[SparkSession, mutable.Map[TableIdentifier, LogicalPlan]]
    // With the [[LookupCache]]: the Datasets made of those analyses, the ID the log's table had when each version was
    // loaded, and how often the cache answered.
    val frames = new java.util.IdentityHashMap[LogicalPlan, DataFrame]()
    val tables = mutable.Map.empty[(String, Long), String]
    val counts = mutable.Map.empty[String, Long]
    var admitted = false
    // While `settled` (see [[settle]]): the catalog entries read and, by log, the listed commits from a version on.
    val entries = mutable.Map.empty[(AnyRef, TableIdentifier), CatalogTable]
    val commits = mutable.Map.empty[String, Listing]
    var settled = false
    // Since when a check that lists a log again each time may share a look, while `settled`.
    var checked = since
    // The sessions whose `relations` the catalog still has as they were resolved, since the last [[renew]].
    val current = mutable.Set.empty[SparkSession]
  }

  /** The commit files from `start` on of the log of table `tableId`. */
  private final case class Listing(start: Long, tableId: String, files: LookupCache.Lookup[Vector[(Long, FileStatus)]])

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

  /** Whether the statement running on this thread uses the [[LookupCache]]. */
  private[spark] def remembers: Boolean = Option(scope.get).exists(_.remembers)

  private def statement[T](scansLatest: Boolean)(body: => T): T =
    if (scope.get != null) body
    else {
      scope.set(new Scope(System.currentTimeMillis(), scansLatest, LookupCache.enabled))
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
    current.checked = current.since
    current.plans.clear()
    current.relations.clear()
    current.cdfMetadataFrom.clear()
    current.commits.clear()
    written()
  }

  /** From here to its first write, or its next lock, a statement that uses the [[LookupCache]] looks at each catalog
    * entry, and at each log for its checks, once between two [[renew]]s. After that every check looks again.
    */
  def settle(): Unit = Option(scope.get).filter(_.remembers).foreach(_.settled = true)

  /** The statement checks here whether what it read still holds, as it does before it writes: from here on, a settled
    * statement looks again wherever one without the [[LookupCache]] would.
    */
  def renew(): Unit = settled.foreach { current =>
    current.checked = System.currentTimeMillis() + 1L
    current.entries.clear()
    current.plans.clear()
    current.current.clear()
  }

  /** A query of each relation the statement reads succeeded, so a later look at a plan over them needs no query: a
    * managed service asks for the user's rights to the tables of each query it analyzes, a remote call.
    */
  private[spark] def admit(): Unit = Option(scope.get).filter(_.remembers).foreach(_.admitted = true)

  /** Whether the statement running on this thread may analyze a plan without a query (see [[admit]]). */
  private[spark] def admitted: Boolean = Option(scope.get).exists(_.admitted)

  /** Ends what [[settle]] began: the statement writes. */
  def written(): Unit = Option(scope.get).foreach { current =>
    current.settled = false
    current.entries.clear()
  }

  private def settled: Option[Scope] = Option(scope.get).filter(_.settled)

  /** Adds `n` to what the statement says it took from the [[LookupCache]] (see [[counts]]). */
  private[common] def count(kind: String, n: Long = 1L): Unit =
    Option(scope.get).foreach(current => current.counts(kind) = current.counts.getOrElse(kind, 0L) + n)

  /** How often the statement running on this thread used the [[LookupCache]], by kind. Empty without it. */
  private[spark] def counts: Map[String, Long] =
    Option(scope.get).filter(_.remembers).fold(Map.empty[String, Long])(_.counts.toMap)

  /** The session catalog's entry for `id`, which `read` looks up, read once while the statement is settled. */
  private[common] def entry(spark: SparkSession, id: TableIdentifier)(read: => CatalogTable): CatalogTable =
    knownEntry(spark, id).getOrElse {
      val table = read
      rememberEntry(spark, id, table)
      table
    }

  private[common] def knownEntry(spark: SparkSession, id: TableIdentifier): Option[CatalogTable] =
    settled.flatMap(_.entries.get(entryKey(spark, id))).map { table => count("entries_kept"); table }

  /** Whether the session catalog has an entry for `id`. A settled statement reads it, as a later look at it needs it. */
  private[common] def hasEntry(spark: SparkSession, id: TableIdentifier): Boolean =
    settled.isDefined && Try(SessionCatalogLookup.getTableMetadata(spark, id)).isSuccess

  private[common] def rememberEntry(spark: SparkSession, id: TableIdentifier, table: CatalogTable): Unit =
    settled.foreach(_.entries.update(entryKey(spark, id), table))

  private def entryKey(spark: SparkSession, id: TableIdentifier): (AnyRef, TableIdentifier) = {
    def part(name: String) =
      if (spark.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(java.util.Locale.ROOT)
    val database = id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase)
    val catalog  = id.catalog.filterNot(_.equalsIgnoreCase("spark_catalog"))
    SparkSessionAccess.lineage(spark) -> TableIdentifier(part(id.table), Some(part(database)), catalog.map(part))
  }

  /** `log`'s latest snapshot for a check that lists the log again each time, or again since `asked`, unless the
    * statement is settled.
    */
  private[spark] def head(log: DeltaLog, asked: Option[Long] = None): Snapshot =
    log.update(checkIfUpdatedSinceTs = settled.map(_.checked).orElse(asked))

  /** The commit files of `log` from version `start` on, as `log.getChangeLogFiles` lists them, listed once while the
    * statement is settled. A reader that stops at a version `through` shares a listing made since the last lock that
    * has every commit up to there, also later: they no longer change.
    */
  private[common] def commitFiles(
      log: DeltaLog,
      start: Long,
      failOnDataLoss: Boolean,
      through: Option[Long] = None
  ): Iterator[(Long, FileStatus)] = {
    def live                                            = log.getChangeLogFiles(start, failOnDataLoss = failOnDataLoss)
    def consecutive(files: Vector[(Long, FileStatus)]) = files.indices.forall(i => files(i)._1 == start + i)
    // A listing stands for the log of its own table only, up to a commit it has: `through`, or the latest one.
    def kept(current: Scope): Option[Vector[(Long, FileStatus)]] =
      for {
        listing <- current.commits.get(log.dataPath.toString).filter(_.start <= start)
        head     = latest(log)
        end      = through.getOrElse(head.version)
        files   <- listing.files.answer().map(_.dropWhile(_._1 < start))
        if listing.tableId == head.metadata.id && consecutive(files) && files.size >= end - start + 1L
      } yield {
        count("listings_kept")
        files
      }
    def listed(current: Scope): Option[Vector[(Long, FileStatus)]] =
      settled.flatMap(_ => list(current, log, start).files.answer())
    Option(scope.get)
      .filter(_.remembers)
      .flatMap(current => kept(current).orElse(listed(current)))
      // Delta's own listing reports the commit that is missing.
      .filter(files => !failOnDataLoss || consecutive(files))
      .fold(live)(_.iterator)
  }

  private def list(current: Scope, log: DeltaLog, start: Long): Listing = {
    val files   = LookupCache.start(SparkSession.active)(log.getChangeLogFiles(start).toVector)
    val listing = Listing(start, latest(log).metadata.id, files)
    current.commits(log.dataPath.toString) = listing
    listing
  }

  /** Lists at the same time the logs of `logs` that a settled statement is about to check one after the other. */
  private[common] def lookAt(logs: Iterable[DeltaLog]): Unit =
    settled.filter(_ => logs.size > 1).foreach { current =>
      while (System.currentTimeMillis() < current.checked) Thread.onSpinWait()
      logs.toSeq.distinct
        .map(log => LookupCache.start(SparkSession.active)(log.update(checkIfUpdatedSinceTs = Some(current.checked))))
        .foreach(_.answer())
    }

  /** Starts listing the commits of `log`, a source the settled statement last read at version `cursor`, from there on. */
  private[spark] def lookAhead(log: DeltaLog, cursor: Long): Unit =
    settled.filter(_ => cursor >= 0L && latest(log).version > cursor).foreach(list(_, log, cursor))

  /** When version `version` of `snapshot`'s log was committed, as the snapshot at that version reports it, or None
    * without the [[LookupCache]] and where only that snapshot can tell.
    */
  private[common] def committedAt(snapshot: Snapshot, version: Long): Option[Long] = {
    val inCommit = snapshot.metadata.configuration.exists { case (key, value) =>
      key.startsWith("delta.enableInCommitTimestamps") && value.equalsIgnoreCase("true")
    }
    if (!remembers || inCommit) None
    else
      commitFiles(snapshot.deltaLog, version, failOnDataLoss = false, Some(version))
        .take(1)
        .collectFirst { case (`version`, file) => file.getModificationTime }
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

  /** `log.getSnapshotAt(version)`, which a statement that uses the [[LookupCache]] loads once (see [[at]]). */
  private[spark] def version(log: DeltaLog, version: Long): Snapshot =
    if (remembers) at(log, version) else log.getSnapshotAt(version)

  /** `log`'s snapshot at `version`, loaded once per statement. A committed version never changes, so every step of a
    * statement that reads it, before or after a lock, shares one snapshot and one replay of its log. Without Delta
    * checksums each replay is a Spark job. Outside a statement every read loads the version again.
    */
  def at(log: DeltaLog, version: Long): Snapshot =
    Option(scope.get).fold(log.getSnapshotAt(version)) { current =>
      val loaded = log.unsafeVolatileSnapshot
      if (loaded.version == version) loaded
      else {
        val key = (log.dataPath.toString, version)
        if (current.remembers) {
          // Another table can be at the path by now, with a version of the same number.
          val table = latest(log).metadata.id
          if (!current.tables.get(key).contains(table)) current.versions.remove(key)
          current.tables(key) = table
        }
        current.versions.getOrElseUpdate(key, log.getSnapshotAt(version))
      }
    }

  /** Called with each log [[latest]] read, after the read. Tests stage a concurrent writer there, at the point where a
    * statement has looked at a table whether or not that look listed its log.
    */
  @volatile private[spark] var afterReadForTesting: DeltaLog => Unit = (_: DeltaLog) => ()

  /** `sql` as `spark` analyzes it, analyzed once per statement in a session until it takes a lock. */
  def analyzed(spark: SparkSession, sql: String): LogicalPlan =
    Option(scope.get).fold(spark.sql(sql).queryExecution.analyzed) { current =>
      current.plans.collectFirst { case (session, text, plan) if (session eq spark) && text == sql => plan }.getOrElse {
        val plan = this.plan(spark, sql)
        current.plans += ((spark, sql, plan))
        plan
      }
    }

  /** `spark.sql(sql)`, a new analysis that reads each table the statement already resolved as it resolved it. */
  def frame(spark: SparkSession, sql: String): DataFrame =
    Option(scope.get).fold(spark.sql(sql))(rows(_, spark, spark.sessionState.sqlParser.parsePlan(sql)))

  /** `spark.sql(sql).queryExecution.analyzed`, which a statement makes without a query once its relations are
    * [[admitted]], and a settled one shares with its other reads of `sql`'s tables.
    */
  def analysis(spark: SparkSession, sql: String): LogicalPlan = {
    def query = spark.sql(sql).queryExecution.analyzed
    if (!admitted) query
    else if (settled.isDefined) plan(spark, sql)
    else
      try SparkSessionAccess.analyze(spark, spark.sessionState.sqlParser.parsePlan(sql))
      catch { case _: AnalysisException | _: LinkageError => query }
  }

  /** The analyzed plan of [[frame]], for a reader of the plan itself. */
  def plan(spark: SparkSession, sql: String): LogicalPlan = {
    def query = frame(spark, sql).queryExecution.analyzed
    Option(scope.get).filter(_.admitted).fold(query) { current =>
      try SparkSessionAccess.analyze(spark, bound(current, spark, spark.sessionState.sqlParser.parsePlan(sql)))
      catch { case _: AnalysisException | _: LinkageError => query }
    }
  }

  /** The Dataset of `plan`, an analysis the statement keeps. */
  private[common] def frameOf(spark: SparkSession, plan: LogicalPlan): DataFrame =
    Option(scope.get).filter(_.remembers).fold(StreamingDatasetAccess.ofRows(spark, plan)) { current =>
      Option(current.frames.get(plan)).filter(_.sparkSession eq spark).getOrElse {
        rememberFrame(plan, StreamingDatasetAccess.ofRows(spark, plan))
      }
    }

  /** Keeps `frame`, a Dataset of `plan`, for [[frameOf]]. */
  private[common] def rememberFrame(plan: LogicalPlan, frame: DataFrame): DataFrame = {
    Option(scope.get).filter(_.remembers).foreach(_.frames.put(plan, frame))
    frame
  }

  /** `StreamingDatasetAccess.ofRows(spark, plan)` of each of `plans`. With the [[LookupCache]] they are made at the same
    * time: a managed service can look up the rights to a Dataset's tables when one is made.
    */
  private[spark] def framesOf(spark: SparkSession, plans: Seq[LogicalPlan]): Seq[DataFrame] =
    if (!remembers || plans.size < 2) plans.map(StreamingDatasetAccess.ofRows(spark, _))
    else plans.map(plan => LookupCache.start(spark)(StreamingDatasetAccess.ofRows(spark, plan))).map(_.await())

  /** Starts a query of each of the relations `names` on its own reader thread. The result waits for them and has the
    * analyses of those that did not fail; the statement's later reads of their tables share them.
    */
  private[common] def analyses(spark: SparkSession, names: Seq[String]): () => Seq[(String, LogicalPlan)] =
    settled.fold(() => Seq.empty[(String, LogicalPlan)]) { current =>
      val started = names.map { name =>
        name -> LookupCache.start(spark) {
          val relation    = UnresolvedRelation(spark.sessionState.sqlParser.parseMultipartIdentifier(name))
          val (plan, own) = resolveAlone(spark, relation)
          StreamingDatasetAccess.ofRows(spark, plan) -> own
        }
      }
      () =>
        started.flatMap { case (name, query) =>
          query.answer().map { case (rows, own) =>
            val plan = rows.queryExecution.analyzed
            relationsOf(current, spark) ++= own
            rememberFrame(plan, rows)
            name -> plan
          }
        }
    }

  /** `spark.table(name)`, read as the statement already resolved it. */
  def table(spark: SparkSession, name: String): DataFrame =
    Option(scope.get).fold(spark.table(name)) { current =>
      rows(current, spark, UnresolvedRelation(spark.sessionState.sqlParser.parseMultipartIdentifier(name)))
    }

  /** `spark.table(name)`, resolved again, which the statement's later reads of the table share. */
  private[common] def resolved(spark: SparkSession, name: String): DataFrame =
    Option(scope.get).fold(spark.table(name)) { current =>
      val table = UnresolvedRelation(spark.sessionState.sqlParser.parseMultipartIdentifier(name))
      rows(current, spark, table, again = true)
    }

  private def rows(current: Scope, spark: SparkSession, parsed: LogicalPlan, again: Boolean = false): DataFrame =
    StreamingDatasetAccess.ofRows(spark, bound(current, spark, parsed, again))

  // `parsed` with its tables resolved as the statement resolved them, or as it is when it resolves them itself.
  private def bound(
      current: Scope,
      spark: SparkSession,
      parsed: LogicalPlan,
      again: Boolean = false
  ): LogicalPlan = {
    val substituted = CTESubstitution(parsed)
    if (shared(substituted)) resolve(spark, substituted, relationsOf(current, spark), again) else parsed
  }

  private def relationsOf(current: Scope, spark: SparkSession): Relations = {
    val relations = current.relations.collectFirst { case (session, known) if session eq spark => known }.getOrElse {
      val known: Relations = mutable.Map.empty
      current.relations += ((spark, known))
      known
    }
    if (current.settled && current.current.add(spark)) dropChanged(spark, relations)
    relations
  }

  // Forgets each relation that the catalog no longer has as it was resolved.
  private def dropChanged(spark: SparkSession, relations: Relations): Unit = {
    val entries = relations.toSeq.flatMap { case (key, relation) => entryOf(relation).map(key -> _) }
    val live = DeltaTableVersion
      .registrations(spark, entries.map(entry => TableIdentifier(entry._2.identifier.table, entry._2.identifier.database)))
      .map(table => (table.identifier.database, table.identifier.table) -> StatementRelations.registration(table))
      .toMap
    entries.foreach { case (key, entry) =>
      val now = live.get((entry.identifier.database, entry.identifier.table))
      if (!now.contains(StatementRelations.registration(entry))) relations -= key
    }
  }

  private def entryOf(relation: LogicalPlan): Option[CatalogTable] = relation.collectFirst {
    case view: View if !view.isTempView => view.desc
    case scan: DataSourceV2Relation if scan.table.isInstanceOf[DeltaTableV2] =>
      scan.table.asInstanceOf[DeltaTableV2].catalogTable.orNull
  }.flatMap(Option(_))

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
  private def resolve(
      spark: SparkSession,
      substituted: LogicalPlan,
      relations: Relations,
      again: Boolean
  ): LogicalPlan =
    SparkSessionAccess.withActiveSession(spark) {
      def attempt(known: Iterable[((Seq[String], Option[TimeTravelSpec]), LogicalPlan)]) =
        resolveAlone(spark, substituted, known)
      // A view's body is checked as it resolves, so a table that stood in for one it reads with options can fail it.
      val shared =
        if (again) None
        else
          Try(attempt(relations.filter { case ((_, pinned), relation) =>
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

  // `substituted` with its tables resolved, each from `known` if it has it, and every table resolved so.
  private def resolveAlone(
      spark: SparkSession,
      substituted: LogicalPlan,
      known: Iterable[((Seq[String], Option[TimeTravelSpec]), LogicalPlan)] = Nil
  ): (LogicalPlan, List[((Seq[String], Option[TimeTravelSpec]), LogicalPlan)]) = {
    val tables = spark.sessionState.analyzer.ResolveRelations
    def resolved(plan: LogicalPlan): LogicalPlan =
      tables(plan).transformAllExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
        case subquery: SubqueryExpression => subquery.withNewPlan(resolved(subquery.plan))
      }
    AnalysisContext.withNewAnalysisContext {
      val cache = AnalysisContext.get.relationCache
      cache ++= known
      val plan = resolved(substituted)
      plan -> cache.toList.filterNot { case (_, relation) => withOptions(relation) }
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
