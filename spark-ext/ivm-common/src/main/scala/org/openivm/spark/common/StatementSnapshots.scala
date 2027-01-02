package org.openivm.spark.common

import org.apache.hadoop.fs.FileStatus
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, CTESubstitution, TimeTravelSpec, UnresolvedRelation}
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType, CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{Command, InsertIntoStatement, LogicalPlan, View}
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.Action
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}

import scala.collection.mutable
import scala.util.Try
import scala.util.control.{ControlThrowable, NonFatal}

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
object StatementSnapshots extends Logging {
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
    // Whether the statement uses the [[LookupCache]] and, if so, the Datasets made of those analyses, the ID the log's
    // table had when each version was loaded, and how often the cache answered.
    var remembers = false
    val frames    = new java.util.IdentityHashMap[LogicalPlan, DataFrame]()
    val tables    = mutable.Map.empty[(String, Long), String]
    val counts    = mutable.Map.empty[String, Long]
    var admitted  = false
    // While the statement plans (see [[planning]]), and why it must start over (see [[refreshing]]).
    var looks: Option[Looks]       = None
    var startsOver: Option[String] = None
    var rehearsal                  = Option.empty[Rehearsal]
  }

  /** A statement that only plans (see [[rehearsing]]), the folders of the tables that this driver's own refreshes
    * write, and whether it should end.
    */
  private final class Rehearsal(val own: Set[String], val stopped: () => Boolean)

  /** What a statement found since `since`, while it plans: catalog entries and, by log, the ID of its table, None when
    * it has none, and the commits listed from a version on. An entry or a table can be read again meanwhile, so the
    * first of each name or log is kept as well, for [[planned]].
    */
  private final class Looks(val since: Long) {
    val entries  = mutable.Map.empty[(AnyRef, TableIdentifier), CatalogTable]
    val first    = mutable.Map.empty[(AnyRef, TableIdentifier), CatalogTable]
    val tables   = mutable.Map.empty[String, (DeltaLog, Option[String])]
    val listings = mutable.Map.empty[String, Listing]
    val files    = new java.util.IdentityHashMap[FileStatus, LookupCache.Lookup[Vector[Action]]]()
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

  /** Runs `body`, a refresh, as one statement: with the [[LookupCache]] if the session enables it and the refresh `uses`
    * it. One that reads another table than it planned with (see [[planned]]) or is about to write while it still plans
    * (see [[writes]]) has changed nothing yet, and runs again as a new statement without the cache.
    */
  private[spark] def refreshing[T](uses: => Boolean)(body: => T): T = apply {
    val current = scope.get
    if (current.remembers || !LookupCache.enabled || !uses) body
    else
      try {
        current.remembers = true
        val result =
          try body
          finally {
            current.remembers = false
            current.admitted = false
            current.looks = None
            current.frames.clear()
          }
        if (current.startsOver.isDefined) throw StartsOver
        result
      } catch {
        // Also where something on the way put its own failure in place of this one.
        case failure: Throwable if current.startsOver.isDefined && ((failure eq StartsOver) || NonFatal(failure)) =>
          logInfo(s"[openivm] a refresh starts over without the lookup cache: ${current.startsOver.getOrElse("")}")
          current.startsOver = None
          startsOverForTesting()
          without(current)(apply(body))
      }
  }

  /** Runs `body`, a refresh, as far as it reads no rows and writes nothing, and discards what it found: the
    * [[LookupCache]] and Delta keep the commits and the versions it read. It ends at its first write, at its first read
    * of a table's rows (see [[reads]]) and at the first look after it is `stopped`. `own` are the folders of the tables
    * that this driver's own refreshes write.
    *
    * @return why it ended, or None when `body` returned
    */
  private[spark] def rehearsing(own: Set[String], stopped: () => Boolean)(body: => Unit): Option[String] = {
    require(scope.get == null, "A statement is running on this thread")
    statement(scansLatest = false) {
      val current = scope.get
      current.remembers = true
      current.rehearsal = Some(new Rehearsal(own, stopped))
      try body
      catch { case failure: Throwable if current.startsOver.isDefined && !fatal(failure) => () }
      current.startsOver
    }
  }

  private def fatal(failure: Throwable): Boolean = (failure ne StartsOver) && !NonFatal(failure)

  /** Whether the statement running on this thread is a rehearsal (see [[rehearsing]]). */
  private[spark] def rehearses: Boolean = Option(scope.get).exists(_.rehearsal.isDefined)

  /** The statement is about to read a table's rows, or to ask what other refreshes wait for. */
  private[spark] def reads(): Unit =
    Option(scope.get).filter(_.rehearsal.isDefined).foreach(startOver(_, "it is about to read rows"))

  private object StartsOver extends ControlThrowable

  private def startOver(current: Scope, reason: String): Nothing = {
    current.startsOver = Some(reason)
    throw StartsOver
  }

  /** Runs `body`, a test's stand-in for another session, outside the refresh on this thread that uses the
    * [[LookupCache]]: what `body` writes is not the refresh's own.
    */
  private[spark] def outside[T](body: => T): T = {
    val current = scope.get
    if (current == null || !current.remembers) body else without(current)(body)
  }

  private def without[T](current: Scope)(body: => T): T = {
    scope.remove()
    try body
    finally scope.set(current)
  }

  /** Called when a refresh runs again without the [[LookupCache]], which no refresh that recovers nothing should. */
  @volatile private[spark] var startsOverForTesting: () => Unit = () => ()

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
    if (current.looks.isDefined) startOver(current, "it takes another lock while it plans")
    current.since = System.currentTimeMillis() + 1L
    current.plans.clear()
    current.relations.clear()
    current.cdfMetadataFrom.clear()
  }

  /** From here to [[planned]] a statement that uses the [[LookupCache]] only plans: it looks at each catalog entry, and
    * lists each log, once, and not before this point.
    */
  private[spark] def planning(): Unit = Option(scope.get).filter(_.remembers).foreach { current =>
    current.relations.clear()
    current.looks = Some(new Looks(System.currentTimeMillis() + 1L))
  }

  /** Ends what [[planning]] began, before the checks that precede a write: from here on the statement looks wherever one
    * without the [[LookupCache]] does, and nothing it found before counts as its [[latest]] look. It looks again, at the
    * same time, at each table and catalog entry it planned with, and starts over if one is not the same by now.
    */
  private[spark] def planned(spark: SparkSession): Unit =
    for (current <- Option(scope.get) if current.rehearsal.isEmpty; looks <- current.looks) {
      current.since = System.currentTimeMillis() + 1L
      current.looks = None
      while (System.currentTimeMillis() < current.since) Thread.onSpinWait()
      val tables = looks.tables.toSeq.map { case (path, (log, id)) =>
        path -> LookupCache.start(spark)(tableId(log.update(checkIfUpdatedSinceTs = Some(current.since))) == id)
      }
      val entries = looks.first.toSeq.map { case ((_, id), table) =>
        (id, table) ->
          LookupCache.start(spark)(leadsTo(SessionCatalogLookup.getTableMetadata(spark, id)) == leadsTo(table))
      }
      def changed[A](looked: Seq[(A, LookupCache.Lookup[Boolean])]): Seq[A] =
        looked.collect { case (what, same) if !same.answer().contains(true) => what }
      // The session catalog can describe an entry differently in its two lookups, and it was read by either one.
      def listed(id: TableIdentifier, table: CatalogTable) =
        id.catalog.isEmpty && DeltaTableVersion.registrations(spark, Seq(id)).exists(leadsTo(_) == leadsTo(table))
      val others = changed(tables) ++
        changed(entries).collect { case (id, table) if !listed(id, table) => id.unquotedString }
      if (others.nonEmpty) startOver(current, s"it planned with what is another table now: ${others.mkString(", ")}")
    }

  private def tableId(snapshot: Snapshot): Option[String] =
    if (snapshot.version < 0L) None else Some(snapshot.metadata.id)

  // What a catalog entry makes of its name, without what a commit or a comment changes.
  private def leadsTo(table: CatalogTable): Seq[Any] =
    if (table.tableType == CatalogTableType.VIEW)
      Seq(
        table.viewText,
        table.schema.fieldNames.toSeq,
        table.properties.filter(_._1.startsWith(CatalogTable.VIEW_PREFIX))
      )
    else
      Seq(
        table.provider.map(_.toLowerCase(java.util.Locale.ROOT)),
        table.storage.locationUri.map(uri => CatalogUtils.URIToString(uri).stripSuffix("/"))
      )

  /** The statement is about to write to a table, the catalog or OpenIVM's state. One that still plans has not checked
    * what it writes against a new look, so it starts over (see [[refreshing]]), also where a caller drops the failure.
    */
  private[spark] def writes(): Unit =
    Option(scope.get).filter(current => current.looks.isDefined || current.startsOver.isDefined).foreach { current =>
      startOver(current, current.startsOver.getOrElse("it is about to write while it plans"))
    }

  private def looks: Option[Looks] = Option(scope.get).flatMap(_.looks)

  /** A query of each relation the statement reads succeeded, so a later look at a plan over them needs no query: a
    * managed service asks for the user's rights to the tables of each query it analyzes, a remote call.
    */
  private[spark] def admit(): Unit = Option(scope.get).filter(_.remembers).foreach(_.admitted = true)

  /** Whether the statement running on this thread may analyze a plan without a query (see [[admit]]). */
  private[spark] def admitted: Boolean = Option(scope.get).exists(_.admitted)

  /** Adds `n` to what the statement says it took from the [[LookupCache]] (see [[counts]]). */
  private[common] def count(kind: String, n: Long = 1L): Unit =
    Option(scope.get).foreach(current => current.counts(kind) = current.counts.getOrElse(kind, 0L) + n)

  /** How often the statement running on this thread used the [[LookupCache]], by kind. Empty without it. */
  private[spark] def counts: Map[String, Long] =
    Option(scope.get).filter(_.remembers).fold(Map.empty[String, Long])(_.counts.toMap)

  /** The session catalog's entry for `id`, which `read` looks up, read once while the statement plans. */
  private[common] def entry(spark: SparkSession, id: TableIdentifier)(read: => CatalogTable): CatalogTable =
    knownEntry(spark, id).getOrElse {
      val table = read
      rememberEntry(spark, id, table)
      table
    }

  private[common] def knownEntry(spark: SparkSession, id: TableIdentifier): Option[CatalogTable] =
    looks.flatMap(_.entries.get(entryKey(spark, id))).map { table => count("entries_kept"); table }

  /** Whether the session catalog has an entry for `id`. A planning statement reads it, as a later look at it needs it. */
  private[common] def hasEntry(spark: SparkSession, id: TableIdentifier): Boolean =
    looks.isDefined && Try(SessionCatalogLookup.getTableMetadata(spark, id)).isSuccess

  private[common] def rememberEntry(spark: SparkSession, id: TableIdentifier, table: CatalogTable): Unit = {
    checkStopped()
    looks.foreach { current =>
      val key = entryKey(spark, id)
      current.entries.update(key, table)
      current.first.getOrElseUpdate(key, table)
    }
  }

  private def checkStopped(): Unit =
    for (current <- Option(scope.get); rehearsal <- current.rehearsal if rehearsal.stopped())
      startOver(current, "it was stopped")

  // Storage can know the time of a commit by the second only, and Delta takes a log whose newest commit has the same
  // number and time for the one it loaded. So a log that another table could still replace in that second is not kept.
  private def checkSettled(log: DeltaLog, snapshot: Snapshot): Unit =
    for (current <- Option(scope.get); rehearsal <- current.rehearsal) {
      val settled = snapshot.version < 0L || rehearsal.own(log.dataPath.toString) ||
        snapshot.logSegment.lastCommitFileModificationTimestamp < current.since - 2000L
      if (!settled) {
        DeltaLog.invalidateCache(SparkSession.active, log.dataPath)
        startOver(current, s"${log.dataPath} has just changed")
      }
      checkStopped()
    }

  private def entryKey(spark: SparkSession, id: TableIdentifier): (AnyRef, TableIdentifier) = {
    def part(name: String) =
      if (spark.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(java.util.Locale.ROOT)
    val database = id.database.getOrElse(spark.sessionState.catalog.getCurrentDatabase)
    val catalog  = id.catalog.filterNot(_.equalsIgnoreCase("spark_catalog"))
    SparkSessionAccess.lineage(spark) -> TableIdentifier(part(id.table), Some(part(database)), catalog.map(part))
  }

  /** `log`'s latest snapshot for a check that lists the log again each time, or again since `asked`, unless the
    * statement plans.
    */
  private[spark] def head(log: DeltaLog, asked: Option[Long] = None): Snapshot =
    saw(log, log.update(checkIfUpdatedSinceTs = looks.map(_.since).orElse(asked)))

  private def saw(log: DeltaLog, snapshot: Snapshot): Snapshot = {
    checkSettled(log, snapshot)
    looks.foreach(_.tables.getOrElseUpdate(log.dataPath.toString, log -> tableId(snapshot)))
    snapshot
  }

  /** The commit files of `log` from version `start` on, as `log.getChangeLogFiles` lists them, listed once while the
    * statement plans.
    */
  private[common] def commitFiles(log: DeltaLog, start: Long, failOnDataLoss: Boolean): Iterator[(Long, FileStatus)] = {
    def live                                           = log.getChangeLogFiles(start, failOnDataLoss = failOnDataLoss)
    def consecutive(files: Vector[(Long, FileStatus)]) = files.indices.forall(i => files(i)._1 == start + i)
    // A listing stands for the log of its own table only, and once that has more commits it is made again.
    def known(current: Looks): Option[Vector[(Long, FileStatus)]] =
      for {
        listing <- current.listings.get(log.dataPath.toString).filter(_.start <= start)
        head = latest(log)
        files <- listing.files.answer().map(_.dropWhile(_._1 < start))
        if listing.tableId == head.metadata.id && files.lastOption.fold(start - 1L)(_._1) >= head.version
      } yield files
    looks
      .flatMap { current =>
        val kept = known(current)
        if (kept.isDefined) count("listings_kept") else list(current, log, start)
        kept.orElse(known(current))
      }
      // Delta's own listing reports the commit that is missing.
      .filter(files => !failOnDataLoss || consecutive(files))
      .fold(live)(_.iterator)
  }

  /** What `read` starts for `file`, once for the listing of the planning statement that `file` comes from, and whether
    * it had been started.
    */
  private[common] def listedOnce(
      file: FileStatus
  )(read: => LookupCache.Lookup[Vector[Action]]): (LookupCache.Lookup[Vector[Action]], Boolean) =
    looks.fold(read -> false) { current =>
      Option(current.files.get(file)).map(_ -> true).getOrElse {
        val started = read
        current.files.put(file, started)
        started -> false
      }
    }

  private def list(current: Looks, log: DeltaLog, start: Long): Listing = {
    val files   = LookupCache.start(SparkSession.active)(log.getChangeLogFiles(start).toVector)
    val listing = Listing(start, latest(log).metadata.id, files)
    current.listings(log.dataPath.toString) = listing
    listing
  }

  /** Lists at the same time the logs of `logs` that [[head]] is about to look at, as of `asked`, one after the other. */
  private[common] def lookAt(logs: Iterable[DeltaLog], asked: Long): Unit = {
    val open = logs.toSeq.distinct
    if (remembers && open.size > 1) {
      val since = looks.fold(asked)(_.since)
      while (System.currentTimeMillis() < since) Thread.onSpinWait()
      open
        .map(log => LookupCache.start(SparkSession.active)(log.update(checkIfUpdatedSinceTs = Some(since))))
        .foreach(_.answer())
    }
  }

  /** Starts listing the commits of `log`, a source the planning statement last read at version `cursor`, from there on. */
  private[spark] def lookAhead(log: DeltaLog, cursor: Long): Unit =
    looks.filter(_ => cursor >= 0L && latest(log).version > cursor).foreach(list(_, log, cursor))

  /** When version `version` of `snapshot`'s log was committed, as the snapshot at that version reports it, or None
    * without the [[LookupCache]] and where only that snapshot can tell.
    */
  private[common] def committedAt(snapshot: Snapshot, version: Long): Option[Long] = {
    val inCommit = snapshot.metadata.configuration.exists { case (key, value) =>
      key.startsWith("delta.enableInCommitTimestamps") && value.equalsIgnoreCase("true")
    }
    if (!remembers || inCommit) None
    else
      commitFiles(snapshot.deltaLog, version, failOnDataLoss = false)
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
    saw(log, snapshot)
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
      if (loaded.version == version) saw(log, loaded)
      else {
        val key = (log.dataPath.toString, version)
        if (current.remembers) {
          // Another table can be at the path by now, with a version of the same number.
          val table = head(log).metadata.id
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

  /** `spark.sql(sql).queryExecution.analyzed`. Once its relations are [[admitted]] a statement makes it without a query,
    * over each relation it already resolved that the catalog and the relation's Delta logs still have as it was
    * resolved: it looks at all of them at the same time, and while it plans not again.
    */
  def analysis(spark: SparkSession, sql: String): LogicalPlan =
    Option(scope.get).filter(_.admitted).fold(spark.sql(sql).queryExecution.analyzed) { current =>
      if (current.looks.isEmpty) dropChanged(spark, relationsOf(current, spark))
      plan(spark, sql)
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
    Option(scope.get).filter(_.looks.isDefined).fold(() => Seq.empty[(String, LogicalPlan)]) { current =>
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

  private def relationsOf(current: Scope, spark: SparkSession): Relations =
    current.relations.collectFirst { case (session, known) if session eq spark => known }.getOrElse {
      val known: Relations = mutable.Map.empty
      current.relations += ((spark, known))
      known
    }

  // Forgets each relation that the catalog or one of its Delta logs no longer has as it was resolved, and each that
  // reads anything else, over one look at all of them.
  private def dropChanged(spark: SparkSession, relations: Relations): Unit = {
    val asked = System.currentTimeMillis()
    val built = relations.toSeq.map { case (key, relation) => (key, tablesOf(relation), viewsOf(relation)) }
    val logs  = built.flatMap(_._2.toSeq.flatten.map(_.deltaLog)).distinct
    val heads = logs.map(log => LookupCache.start(spark)(log.update(checkIfUpdatedSinceTs = Some(asked))))
    def id(table: CatalogTable) = TableIdentifier(table.identifier.table, table.identifier.database)
    def entries(tables: Option[Seq[DeltaTableV2]], views: Seq[CatalogTable]) =
      tables.toSeq.flatten.flatMap(_.catalogTable) ++ views
    val live = DeltaTableVersion
      .registrations(spark, built.flatMap { case (_, tables, views) => entries(tables, views).map(id) }.distinct)
      .map(table => id(table) -> StatementRelations.registration(table))
      .toMap
    val latest = logs.zip(heads.map(_.answer())).toMap
    built.foreach { case (key, tables, views) =>
      val same = tables.exists(_.forall { table =>
        latest(table.deltaLog).exists { head =>
          (head eq table.initialSnapshot) ||
          (key._2.isDefined && head.metadata.id == table.initialSnapshot.metadata.id)
        }
      }) && entries(tables, views).forall(table => live.get(id(table)).contains(StatementRelations.registration(table)))
      if (!same) relations -= key
    }
  }

  /** The Delta tables `relation` reads, or None when it also reads anything else. */
  private def tablesOf(relation: LogicalPlan): Option[Seq[DeltaTableV2]] = {
    val leaves = relation.collectLeaves().map {
      case scan: DataSourceV2Relation => scan.table match { case delta: DeltaTableV2 => Some(delta); case _ => None }
      case _                          => None
    }
    if (relation.exists { case view: View => view.isTempView; case _ => false } || leaves.exists(_.isEmpty)) None
    else Some(leaves.flatten)
  }

  private def viewsOf(relation: LogicalPlan): Seq[CatalogTable] = relation.collect { case view: View => view.desc }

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
