package org.openivm.spark.commands

import com.fasterxml.jackson.core.SerializableString
import com.fasterxml.jackson.core.io.CharacterEscapes
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.expressions.{Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, DeltaTable, Snapshot}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common._

import java.io.FileNotFoundException
import java.time.Instant
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** One subscription per physical input and MV, independent of the session's staging ledger. */
private[commands] object DeltaInputs extends Logging {
  import CdfCreateSnapshots.{Captured, Source}
  import DeltaSourcePolicy.{Declaration, Property}
  import DistinctPresence.quote
  import RewriteLineage.sha256Utf8

  private val json = new ObjectMapper()

  // A cut also travels as a Delta table property in SQL, so its JSON spells a quote as an escape. Signatures hash
  // the plain encoding they were recorded with.
  private val cutJson = {
    val mapper = new ObjectMapper()
    mapper.getFactory.setCharacterEscapes(new CharacterEscapes {
      private val ascii = {
        val codes = CharacterEscapes.standardAsciiEscapesForJSON()
        codes('\'') = CharacterEscapes.ESCAPE_STANDARD
        codes
      }
      override def getEscapeCodesForAscii: Array[Int]             = ascii
      override def getEscapeSequence(ch: Int): SerializableString = null
    })
    mapper
  }

  private[commands] final class MissingDeltaInputHistoryException(message: String, cause: Throwable)
      extends FileNotFoundException(message)
      with InputRebaselineRequired {
    initCause(cause)
  }

  /** The change data feed of a `cdf` input is off, so no refresh can read its changes. */
  private[commands] final class ChangeFeedDisabled(message: String) extends IllegalStateException(message)

  private def disabled(log: DeltaLog, source: String, view: Option[String], next: String): ChangeFeedDisabled =
    new ChangeFeedDisabled(
      s"The change data feed of Delta input ${PathInputs.display(source)}" +
        view.fold("")(v => s" of materialized view $v") +
        s" is disabled, so no refresh can read its changes. After ALTER TABLE delta.`${log.dataPath}` " +
        s"SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true'), $next. No source cursor or target rows were advanced."
    )

  /** The commit at `version` changed an input's change data feed. No change data covers what was written while it
    * was off, so only a rebuild from the inputs' current snapshots can follow it.
    */
  private final class ChangeFeedGap(version: Long)
      extends IllegalStateException(
        s"its change data feed changed at version $version, and no change data covers the commits made while it was off"
      )

  // Whether the commit at `version` turned the change data feed of `log` off or on. History it cannot read is not.
  private def changeFeedToggled(log: DeltaLog, version: Long): Boolean = {
    def enabled(metadata: org.apache.spark.sql.delta.actions.Metadata): Boolean =
      metadata.configuration.get("delta.enableChangeDataFeed").exists(_.trim.equalsIgnoreCase("true"))
    version > 0L && Try {
      val (at, actions) = log.getChanges(version, failOnDataLoss = true).next()
      val before        = enabled(StatementSnapshots.version(log, version - 1L).metadata)
      at == version && actions.exists {
        case metadata: org.apache.spark.sql.delta.actions.Metadata => enabled(metadata) != before
        case _                                                     => false
      }
    }.getOrElse(false)
  }

  /** History of an input that Delta's log cleanup removed while the view still needed it (#313). */
  private final class CleanedInputHistory(read: Long, earliest: Long, cause: Throwable)
      extends FileNotFoundException(
        s"Delta's log cleanup removed the input's commits before version $earliest, but the view last read " +
          s"version $read"
      ) {
    initCause(cause)
  }

  private def skipRecoveryAdvice(view: String, source: String, autoMayProve: Boolean): String = {
    val history =
      if (autoMayProve) "the snapshot may no longer prove which skipped changes the view accepted"
      else "the baseline log history was cleaned"
    s"Input '$source' uses skipChangeCommits=true and $history. The explicit recovery is " +
      s"${OpenIvmInputRebaselineRequiredException.remedy(view)}; it preserves accepted rows when they can be " +
      s"reconstructed and otherwise refuses. For one snapshot-backed skipping input with missing skipped files or expired unread commits, " +
      s"SET ${FeatureGate.FreshSnapshotOnExpiredSkipKey}=true before REFRESH to discard prior accepted history " +
      "and start a new baseline from the current snapshot."
  }

  private def skippedHistoryFailure(
      view: String,
      missing: MissingDeltaInputHistoryException
  ): OpenIvmInputRebaselineRequiredException = {
    val rebaseline = new OpenIvmInputRebaselineRequiredException(
      view,
      s"${missing.getMessage} Restore the missing Delta history and retry. Otherwise, " +
        s"${OpenIvmInputRebaselineRequiredException.remedy(view)}. " +
        OpenIvmInputRebaselineRequiredException.Restating
    )
    rebaseline.initCause(missing)
    rebaseline
  }

  // Name the removed history, not Delta's streaming advice about checkpoint locations and failOnDataLoss.
  private def cleanedHistory(log: DeltaLog, read: Long, cause: Throwable): Throwable =
    Try(log.getChanges(0L, failOnDataLoss = false).map(_._1).take(1).toList).toOption.flatMap(_.headOption) match {
      case Some(earliest) if earliest > read => new CleanedInputHistory(read, earliest, cause)
      case _                                 => cause
    }

  private def historyDetail(cause: Throwable): String = cause match {
    case _: CleanedInputHistory | _: ChangeFeedGap => cause.getMessage
    case _ =>
      val files = """[A-Za-z0-9_.-]+\.(?:parquet|bin|json)\b""".r
      Iterator
        .iterate(cause)(_.getCause)
        .takeWhile(_ != null)
        .take(32)
        .flatMap(e => Option(e.getMessage).flatMap(files.findFirstIn))
        .map(name => s"file $name is unavailable")
        .toSeq
        .headOption
        .getOrElse("required Delta history is unavailable")
  }

  private final case class MissingHistory(
      view: String,
      source: String,
      mode: String,
      start: Long,
      end: Long,
      cause: Throwable,
      skip: Boolean = false
  ) extends RuntimeException(cause) {
    private val detail = if (skip) Option(cause.getMessage).getOrElse(cause.toString) else historyDetail(cause)
    private val prevention =
      if (CdfChangeAvailability.isRetentionRefusal(Option(cause.getMessage).getOrElse("")))
        " Raise the input's delta.deletedFileRetentionDuration above the interval between refreshes."
      else if (cause.isInstanceOf[CleanedInputHistory])
        " Raise the input's delta.logRetentionDuration above the interval between refreshes so that log cleanup " +
          "keeps the history a refresh reads."
      else ""
    def failure(recovery: String): Exception = {
      val advice =
        if (skip && cause.isInstanceOf[CleanedInputHistory]) skipRecoveryAdvice(view, source, autoMayProve = false)
        else if (skip) s"$recovery ${skipRecoveryAdvice(view, source, autoMayProve = true)}"
        else s"$recovery ${OpenIvmInputRebaselineRequiredException.resumeAdvice(view)}$prevention"
      val missing = new MissingDeltaInputHistoryException(
        s"Delta input history is unavailable for materialized view '$view', input '$source', mode '$mode', " +
          s"range ($start,$end]: ${detail.stripSuffix(".")}. $advice " +
          "No source cursor or target rows were advanced.",
        cause
      )
      if (!skip) missing else skippedHistoryFailure(view, missing)
    }
  }

  /** How one input of a view is read. `read` holds the input columns the view's query reads, when known. */
  final case class Rule(
      policy: DeltaSourcePolicy,
      managed: Boolean,
      projection: Option[RetainedProjection],
      read: Option[Set[String]] = None
  ) {
    def columns: Seq[String] = projection.toSeq.flatMap(_.columns)
  }

  private val inputOf: LogicalPlan => Option[String] = {
    case leaf @ (_: LogicalRelation | _: DataSourceV2Relation) =>
      WindowRefreshSources.identifier(leaf).map(MvCommandHelper.metaName)
    case v: View if MvProjectionSource.isProjection(v) => Some(MvCommandHelper.metaName(v.desc.identifier))
    case _                                             => None
  }

  private def projections(query: LogicalPlan): Map[String, RetainedProjection] =
    RetainedProjection.derive(query, inputOf)

  private def floors(query: LogicalPlan): Map[String, Expression] = RetainedProjection.floors(query, inputOf)

  // A subscription keeps exactly the floor its capture froze, or a refresh later raised, derived then as now or as
  // views created before floors followed UNION ALL branches did. One recorded without a floor never gains one.
  private def recordedFloor(projection: RetainedProjection, derived: Seq[Expression], node: JsonNode) = {
    val saved = node.path("retained_floor")
    if (saved.isMissingNode) projection
    else {
      val floor = derived.find(_.sql == saved.path("predicate").asText())
      require(floor.nonEmpty && saved.path("micros").isIntegralNumber, "Retained input clock floor changed")
      val raised = saved.path("raised").asBoolean(false)
      val counted = Option(node.get("retained_floor_counted")).map { count =>
        val micros = count.get("micros").asLong()
        // A count recorded without the floor it expected a quarter at is due again at once.
        RetainedFloor.Count(
          micros,
          count.get("held").asLong(),
          count.get("dropped").asLong(),
          count.path("due_micros").asLong(micros)
        )
      }
      projection.copy(floor = floor.map(RetainedFloor(_, Some(saved.get("micros").asLong()), raised, counted)))
    }
  }

  private def floorReport(floor: RetainedFloor): ObjectNode = {
    val node = json.createObjectNode()
    node.put("predicate", floor.sql)
    node.put("margin_micros", RetainedFloor.MarginMicros)
    floor.micros match {
      case Some(micros) =>
        node.put("micros", micros)
        node.put("instant", DateTimeUtils.microsToInstant(micros).toString)
        floor.bound(SQLConf.get.sessionLocalTimeZone).foreach(bound => node.put("bound", bound.sql))
        if (floor.raised) node.put("raised", true)
      case None => node.put("frozen", "at capture, minus the margin")
    }
    node
  }

  private[commands] def floorReport(projection: Option[RetainedProjection]): Option[ObjectNode] =
    projection.flatMap(_.floor).map(floorReport)

  private[commands] def occurrences(query: LogicalPlan): Seq[(String, LogicalPlan)] = {
    def visit(plan: LogicalPlan): Seq[(String, LogicalPlan)] = plan match {
      case _: LogicalRelation | _: DataSourceV2Relation =>
        WindowRefreshSources.identifier(plan).map(id => MvCommandHelper.metaName(id) -> plan).toSeq
      case v: View if MvProjectionSource.isProjection(v) => Seq(MvCommandHelper.metaName(v.desc.identifier) -> v)
      case n =>
        val subs = n.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan })
        (n.children ++ subs).flatMap(visit)
    }
    visit(query)
  }

  // A maintenance prefix proves bag equality, not scan order. Protect every
  // input below a sensitive operator, including repeated uses through CTEs.
  private def orderedInputs(query: LogicalPlan): Seq[String] = {
    def stable(node: LogicalPlan): Boolean = node match {
      case a: Aggregate => CompactCdfWrite.orderIndependent(a)
      case d: Distinct  => d.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
      case _: SubqueryAlias | _: Project | _: Filter | _: Join | _: Union | _: Generate | _: ResolvedHint | _: View |
          _: Sort =>
        true
      case _ => node.children.isEmpty
    }
    query.collectWithSubqueries {
      case node if !stable(node) => occurrences(node).map(_._1)
    }.flatten
  }

  // The outer SQL does not expose pins in stored views. Binding those scans to a live cursor would change their rows.
  private[commands] def requireLiveInputs(query: LogicalPlan): Unit = {
    val pinned = query.collectWithSubqueries {
      case DeltaTable(index: TahoeLogFileIndex) => index.versionToUse.nonEmpty
      case relation: DataSourceV2Relation =>
        relation.table match {
          case delta: DeltaTableV2 => delta.timeTravelOpt.nonEmpty
          case _                   => false
        }
    }
    require(!pinned.contains(true), "Delta input subscriptions do not support time-travel scans, including in views")
  }

  def resolve(
      spark: SparkSession,
      query: LogicalPlan,
      declarations: Seq[Declaration],
      sources: Seq[String],
      view: Option[TableIdentifier] = None,
      recorded: Map[String, DeltaSourcePolicy] = Map.empty,
      defines: Boolean = true
  ): Map[String, Rule] = {
    requireLiveInputs(query)
    val listing = view.map(new Listing(spark, _, defines))
    val leaves  = occurrences(query).groupBy(_._1)
    require(leaves.keySet == sources.toSet, "Every Delta subscription must have a resolved physical input")
    // A default names the input it was derived from, so resolving its name again would only list that input's log.
    def derived(declaration: Declaration): Option[String] =
      if (!declaration.defaulted) None
      else
        leaves.keys.filter { name =>
          WindowRefreshSources
            .identifier(leaves(name).head._2)
            .exists(id => (id.catalog.toSeq ++ id.database.toSeq :+ id.table) == declaration.identifier)
        }.toList match {
          case only :: Nil => Some(only)
          case _           => None
        }
    val declared = declarations
      .flatMap { declaration =>
        val name = declaration.identifier.map(quote).mkString(".")
        val input =
          derived(declaration).fold(occurrences(spark.table(name).queryExecution.analyzed).map(_._1))(Seq(_))
        require(input.nonEmpty, s"Delta options on $name did not resolve to a table")
        input.map(physical => physical -> declaration.policy)
      }
      .groupBy(_._1)
    require(declared.keySet.subsetOf(leaves.keySet), "Delta options cannot be attached to a CTE or unresolved relation")
    lazy val retained = projections(query)
    lazy val bounded =
      if (FeatureGate.retainedClockFloorEnabled(spark)) floors(query) else Map.empty[String, Expression]
    val read            = SourceReadColumns.of(query)
    lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
    val resolved = sources.map { name =>
      val options = declared.getOrElse(name, Nil).map(_._2)
      require(
        options.isEmpty || (options.distinct.size == 1 && options.size == leaves(name).size),
        s"Every occurrence of $name must declare the same Delta source options"
      )
      val log = DeltaTableVersion
        .deltaLogOption(spark, name)
        .getOrElse(throw new IllegalArgumentException(s"Delta source ${PathInputs.display(name)} has no physical log"))
      val snapshot = StatementSnapshots.latest(log)
      require(snapshot.version >= 0L, s"Delta source $name has no committed version")
      val managed = DeltaSourcePolicy.isManaged(snapshot.metadata, snapshot.metadata.id, maintained)
      require(!managed || options.isEmpty, s"Raw Delta options are not allowed on managed input $name")
      val cdf = CdfChangePropagation.logHasCdf(log)
      val policy = options.headOption
        .map(written => if (written.mode == DeltaSourcePolicy.Auto) written.copy(mode = feedMode(cdf)) else written)
        .orElse(recorded.get(name))
        .getOrElse(defaultChoice(managed, cdf, leaves(name).head._2, log, snapshot, listing)._1)
      if (policy.mode == "cdf" && !cdf)
        throw disabled(log, name, view.map(MvCommandHelper.metaName), "retry the statement")
      val schema = leaves(name).head._2.schema
      require(
        !schema.fieldNames.exists(n =>
          Set("_change_type", "_commit_version", "_commit_timestamp")
            .contains(n.toLowerCase(java.util.Locale.ROOT))
        ),
        s"Source $name conflicts with Delta change metadata"
      )
      // A new subscription freezes this floor when it captures its input.
      def projection = retained(name).copy(floor = bounded.get(name).map(RetainedFloor(_, None)))
      (
        name,
        snapshot.metadata.id,
        Rule(policy, managed, if (policy.skip) Some(projection) else None, read.get(name))
      )
    }
    resolved.groupBy(_._2).values.foreach { same =>
      require(same.map(_._3.policy).distinct.size == 1, "Conflicting Delta source options on aliases of one table")
    }
    resolved.map { case (name, _, rule) => name -> rule }.toMap
  }

  /** Table property that decides whether a view that does not annotate an input skips the input's change commits. */
  val SkipChangeCommitsProperty = "openivm.skipChangeCommits"

  private def feedMode(cdf: Boolean): String = if (cdf) "cdf" else "log"

  // An input the definition does not annotate reads its change data feed when enabled, else its log. It stays exact
  // unless its table property, or else the session's list of databases, says to skip change commits. A managed input
  // always stays exact. The second value names what decided.
  private def defaultChoice(
      managed: Boolean,
      cdf: Boolean,
      leaf: LogicalPlan,
      log: DeltaLog,
      snapshot: Snapshot,
      listing: Option[Listing]
  ): (DeltaSourcePolicy, String) = {
    val (skip, origin) =
      if (managed) false -> "managed"
      else
        tableSkip(snapshot) match {
          case Some(value)                                   => value -> "table_property"
          case None if listing.exists(_.contains(leaf, log)) => true  -> "listed_database"
          case None                                          => false -> "default"
        }
    DeltaSourcePolicy(feedMode(cdf), skip) -> origin
  }

  private def tableSkip(snapshot: Snapshot): Option[Boolean] =
    snapshot.metadata.configuration.get(SkipChangeCommitsProperty).map { value =>
      val normalized = value.trim.toLowerCase(java.util.Locale.ROOT)
      require(normalized == "true" || normalized == "false", s"$SkipChangeCommitsProperty must be 'true' or 'false'")
      normalized == "true"
    }

  private def normalizedLocation(location: Path): String = location.toUri.normalize().toString.stripSuffix("/")

  // The location this session's catalog gives a namespace, as `DESCRIBE SCHEMA` resolves it: `dbo` in the current
  // lakehouse, `other.dbo` in lakehouse `other`. On OneLake the last location found serves while the catalog misses the
  // namespace for a moment (see [[LakehouseRoots.namespaceLocation]]).
  private def describedLocation(spark: SparkSession, parts: Seq[String]): Try[String] =
    LakehouseRoots.namespaceLocation(spark, parts).map(location => normalizedLocation(new Path(location)))

  private def namespaceLocation(spark: SparkSession, parts: Seq[String]): Option[String] =
    describedLocation(spark, parts).toOption

  // One entry of the session's list: as written, its name parts, and the location the catalog gives it or, when the
  // catalog reports it missing, that report.
  private final case class ListedEntry(
      entry: String,
      parts: Seq[String],
      location: Option[String],
      miss: Option[Throwable]
  ) {
    // This entry as `lookup` found it. A failure other than a missing database fails the statement.
    def as(lookup: Try[String]): ListedEntry = lookup match {
      case Success(found)                                          => copy(location = Some(found), miss = None)
      case Failure(error) if LakehouseRoots.missingDatabase(error) => copy(location = None, miss = Some(error))
      case Failure(error) =>
        throw new IllegalArgumentException(
          s"${FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey} lists '$entry', which this session's catalog " +
            "cannot resolve",
          error
        )
    }
  }

  /** Each entry of [[FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey]] with the location the session's catalog
    * gives it, or None when the catalog reports it missing. An entry that is not a database name, or that the catalog
    * cannot resolve for any other reason, fails the statement. On OneLake an entry found before keeps the location last
    * found while the catalog misses it.
    */
  private def listedEntries(spark: SparkSession): Seq[ListedEntry] = {
    val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    FeatureGate.deltaInputsSkipChangeCommitsDatabases(spark).map { entry =>
      val parts = Try(spark.sessionState.sqlParser.parseMultipartIdentifier(entry)).getOrElse(
        throw new IllegalArgumentException(s"$key lists '$entry', which is not a database name")
      )
      ListedEntry(entry, parts, None, None).as(describedLocation(spark, parts))
    }
  }

  // The session's list as one statement resolves it, in the session and in the clones it runs parts of itself in, so
  // that every input policy the statement decides, a refusal and the evidence it records agree on one result. An entry
  // looked up again keeps what that lookup found.
  private final class Listed(spark: SparkSession, initial: Seq[ListedEntry]) {
    private val again = scala.collection.mutable.Map.empty[String, ListedEntry]

    def entries: Seq[ListedEntry] = initial.map(entry => again.getOrElse(entry.entry, entry))
    def found: Seq[ListedEntry]   = entries.filter(_.location.nonEmpty)
    def missing: Seq[ListedEntry] = entries.filter(_.location.isEmpty)

    // `entry` looked up again, once in the statement, after the pauses a missed lakehouse schema waits.
    def lookAgain(entry: ListedEntry): ListedEntry =
      again.getOrElseUpdate(entry.entry, entry.as(LakehouseRoots.lookAgain(describedLocation(spark, entry.parts))))
  }

  private case object ListedKey

  private def listed(spark: SparkSession): Listed =
    StatementSnapshots.once(
      (ListedKey, SparkSessionAccess.lineage(spark), FeatureGate.deltaInputsSkipChangeCommitsDatabases(spark))
    )(new Listed(spark, listedEntries(spark)))

  /** Names in `node`, as `unresolved_listed_databases`, each listed database the catalog reported missing to the
    * statement that decided its inputs' options, or to this one. No input lies in one, so CREATE leaves it out of the
    * list. Nothing when the list itself cannot be read: a CREATE that consults it reports why.
    */
  def putUnresolvedListedDatabases(spark: SparkSession, node: ObjectNode): Unit = {
    val missing = Try(listed(spark).missing.map(_.entry)).getOrElse(Nil)
    if (missing.nonEmpty) {
      val array = node.putArray("unresolved_listed_databases")
      missing.foreach(array.add)
    }
  }

  // Whether a listed database named `parts`, which the catalog did not find, could hold an input whose catalog
  // database is `database` and whose table lies in `folder`: the listed name is that database, or, as a lakehouse
  // catalog names the input's lakehouse and schema in its database, spells them; elsewhere the input's folder carries
  // the listed name.
  private def mayHold(parts: Seq[String], database: Option[String], folder: Option[Path]): Boolean = {
    val name = parts.last
    database.exists(_.equalsIgnoreCase(name)) ||
    database
      .flatMap(LakehouseRoots.namesLakehouseSchema(parts, _))
      .getOrElse(
        folder.map(_.getName).exists(own => own.equalsIgnoreCase(name) || own.equalsIgnoreCase(s"$name.db"))
      )
  }

  /** The databases whose inputs a CREATE of `view` reads skipping change commits, as
    * [[FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey]] lists them and the statement resolves them. One that
    * resolves to the view's own database fails the statement. One the catalog reports missing holds no input unless it
    * could hold one, as `mayHold` tells. When the statement `defines` the view's options, it is then looked up again and,
    * still missing, fails the statement with [[ListedDatabaseUnresolvedException]] rather than leave that input exact.
    * For a view whose recorded options the statement keeps, it holds nothing.
    */
  private final class Listing(spark: SparkSession, view: TableIdentifier, defines: Boolean) {
    private val key         = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    private lazy val listed = DeltaInputs.listed(spark)
    private lazy val own = namespaceLocation(
      spark,
      view.catalog.toSeq ++ view.database.toSeq match {
        case Seq() => Seq(spark.catalog.currentDatabase)
        case parts => parts
      }
    )

    // The locations of the listed databases the statement found.
    private def locations: Set[String] = {
      val found = listed.found
      if (found.nonEmpty)
        own.flatMap(location => found.find(_.location.contains(location))).foreach { entry =>
          throw new IllegalArgumentException(
            s"$key lists '${entry.entry}', the database of materialized view ${view.unquotedString}. Its inputs " +
              s"there stay exact; set the table property $SkipChangeCommitsProperty='true' on a table that should " +
              "skip change commits."
          )
        }
      found.flatMap(_.location).toSet
    }

    /** Whether the Delta table of `leaf` lies in a listed database: by its catalog database or its folder. */
    def contains(leaf: LogicalPlan, log: DeltaLog): Boolean =
      listed.entries.nonEmpty && {
        val folder = Option(log.dataPath.getParent)
        val id     = WindowRefreshSources.identifier(leaf)
        lazy val database = id.flatMap(_.database).flatMap { db =>
          LakehouseRoots.catalogLocation(spark, db).map(location => normalizedLocation(new Path(location))).toOption
        }
        def in(found: Set[String]) =
          found.nonEmpty && (folder.map(normalizedLocation).exists(found) || database.exists(found))
        in(locations) || defines && {
          val candidates = listed.missing.filter(entry => mayHold(entry.parts, id.flatMap(_.database), folder))
          candidates.nonEmpty && {
            val again = candidates.map(listed.lookAgain)
            in(locations) || again.find(_.location.isEmpty).fold(false) { entry =>
              throw ListedDatabaseUnresolvedException(
                view.unquotedString,
                entry.entry,
                id.fold(log.dataPath.toString)(_.unquotedString),
                entry.miss
              )
            }
          }
        }
      }
  }

  /** The options a view with relation-local inputs recorded for each input, by physical input name. */
  def recordedPolicies(meta: MvMetadata): Map[String, DeltaSourcePolicy] =
    meta.properties.get(Property).fold(Map.empty[String, DeltaSourcePolicy]) { encoded =>
      readCut(encoded)
        .get("sources")
        .elements()
        .asScala
        .map { node =>
          node.get("name").asText() ->
            DeltaSourcePolicy(node.path("change_feed_mode").asText(), node.path("skip_change_commits").asBoolean())
        }
        .toMap
    }

  private[commands] def hasGroupedSkipChangeInput(
      meta: MvMetadata,
      query: LogicalPlan,
      changedSources: Set[String]
  ): Boolean = {
    val skipped = recordedPolicies(meta).collect {
      case (source, policy) if policy.skip && changedSources.contains(source) => source
    }.toSet
    skipped.nonEmpty && query
      .collectWithSubqueries {
        case aggregate: org.apache.spark.sql.catalyst.plans.logical.Aggregate
            if occurrences(aggregate).exists { case (source, _) => skipped.contains(source) } =>
          true
      }
      .contains(true)
  }

  /** The existing view whose recorded options `create` keeps: the view `IF NOT EXISTS` finds, which it never
    * redefines, or the view `OR REPLACE` finds with the same definition. `OR REPLACE` with another definition takes
    * the current defaults, as a new view does. A registration an interrupted CREATE left without metadata keeps
    * nothing: CREATE reclaims it and builds the view afresh.
    */
  def kept(spark: SparkSession, create: CreateMaterializedViewCommand): Option[MvMetadata] = {
    // Read-only, so CREATE still validates its feeds before anything initializes the catalog.
    def existing = lifecycleRegistration(spark, create.name)
    if (create.refreshExisting.isDefined) existing
    else if (create.orReplace) existing.filter(MaterializedViewReplacement.sameDefinition(spark, create, _))
    else if (create.ifNotExists) existing
    else None
  }

  // An unfinished registration needs CREATE's recovery proofs, not REFRESH. All other read failures still refuse.
  def lifecycleRegistration(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    try MvCatalog.lookupReadOnly(spark, name)
    catch {
      case error: IllegalStateException
          if Option(error.getMessage).exists(_.startsWith("Incomplete MV registration for ")) =>
        None
    }

  /** [[implicitDeclarations]] for `create`, keeping the options of the view it [[kept]]. */
  def implicitDeclarations(spark: SparkSession, create: CreateMaterializedViewCommand): Seq[Declaration] =
    implicitDeclarations(
      spark,
      create.name,
      create.originalQueryText,
      create.refreshPolicy,
      kept(spark, create),
      create.properties
    )

  /** How CREATE reads each Delta input of `queryText` in this session, as EXPLAIN reports it: whether the inputs are
    * relation-local and, per input, its change-feed mode, whether it skips change commits and what chose that:
    * `sql` (written in the definition), `table_property`, `listed_database`, `default`, `managed`, or `session` when
    * the view reads its inputs the usual way, and each listed database the catalog reports missing. `declarations` are
    * the options the definition writes, or those the session's defaults give it; without `defaults`, as for a
    * definition whose exact pins keep the usual path, the session's defaults give it none.
    */
  def explain(
      spark: SparkSession,
      view: TableIdentifier,
      queryText: String,
      policy: RefreshPolicy,
      declarations: Seq[Declaration] = Nil,
      properties: Map[String, String] = Map.empty,
      snapshotInputs: Boolean = false,
      defaults: Boolean = true
  ): String =
    try {
      val sql    = PublicOutputNames.plan(spark, queryText).fold(queryText)(_.physicalSql)
      val query  = StatementSnapshots.analyzed(spark, sql)
      val leaves = occurrences(query).groupBy(_._1).toSeq.sortBy(_._1)
      val implied =
        if (declarations.nonEmpty || !defaults) Nil
        else implicitDeclarations(spark, view, queryText, policy, None, properties)
      val written = declarations
        .filterNot(_.defaulted)
        .flatMap { declaration =>
          occurrences(spark.table(declaration.identifier.map(quote).mkString(".")).queryExecution.analyzed).map(_._1)
        }
        .toSet
      val rules =
        if (declarations.isEmpty && implied.isEmpty) Map.empty[String, Rule]
        else resolve(spark, query, declarations ++ implied, leaves.map(_._1), Some(view))
      val listing         = Some(new Listing(spark, view, defines = true))
      val root            = json.createObjectNode().put("relation_local", rules.nonEmpty)
      val inputs          = root.putArray("inputs")
      lazy val reads      = SourceReadColumns.of(query)
      lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
      lazy val decoded = Try(
        LatestDistinctSnapshot.plan(spark, expanded(query), leaves.map(_._1)).flatMap(LatestDistinctSnapshot.textSource)
      ).toOption.flatten
      // A refresh reads an unmanaged input replaced whole as the difference of its rows, in place (#478) or under a new
      // table ID (#503), whether it reads the input's change data feed or, without one, its Delta log.
      def usualDiff(name: String, schema: StructType): Boolean =
        FeatureGate.replacementDiffEnabled(spark) &&
          DeltaTableVersion.deltaLogOption(spark, name).exists { log =>
            val metadata = StatementSnapshots.latest(log).metadata
            !DeltaSourcePolicy.isManaged(metadata, metadata.id, maintained)
          } &&
          SourceColumns.readOnly(schema, reads.get(name)).fields.forall(f => setComparable(f.dataType))
      leaves.foreach { case (name, uses) =>
        val node = inputs.addObject().put("name", name)
        PathInputs.pathOf(name).foreach(path => node.put("location", path.toString))
        rules.get(name) match {
          case Some(rule) =>
            val origin =
              if (written(name)) "sql"
              else {
                val log = DeltaTableVersion.deltaLogOption(spark, name).get
                val cdf = CdfChangePropagation.logHasCdf(log)
                defaultChoice(rule.managed, cdf, uses.head._2, log, StatementSnapshots.latest(log), listing)._2
              }
            node
              .put("managed", rule.managed)
              .put("change_feed_mode", rule.policy.mode)
              .put("skip_change_commits", rule.policy.skip)
              .put("options", origin)
            val snapshot =
              snapshotInput(
                spark,
                snapshotInputs,
                rule,
                uses.head._2.schema,
                rule.policy.skip && decoded.contains(name)
              )
            if (snapshot) node.put("accepted_source", if (snapshotInputs) "snapshot" else FedSnapshot)
            else {
              if (rule.policy.skip) node.put("accepted_source", "retained")
              floorReport(rule.projection).foreach(node.set[JsonNode]("retained_floor", _))
            }
            if (!rule.managed)
              node.put("on_replace", onReplace(spark, rule, uses.head._2.schema, snapshot && snapshotInputs))
          case None =>
            val mode = if (policy == RefreshPolicy.Full) "snapshot" else ChangeFeedMode.fromSession(spark).value
            node
              .put("change_feed_mode", mode)
              .put("skip_change_commits", false)
              .put("options", "session")
              .put(
                "on_replace",
                if (mode == ChangeFeedMode.Cdf.value && usualDiff(name, uses.head._2.schema)) "snapshot_diff"
                else "rebaseline"
              )
        }
      }
      putUnresolvedListedDatabases(spark, root)
      json.writeValueAsString(root)
    } catch {
      case NonFatal(error) =>
        json.writeValueAsString(json.createObjectNode().put("error", String.valueOf(error.getMessage)))
    }

  /** The relation-local options CREATE declares for the unmanaged inputs of a definition that annotates none. A view
    * the statement finds keeps the options it recorded, or none: defaults never change an existing view. A new view
    * declares them when one of its inputs skips change commits, by its table property or the session's list of
    * databases, in CDF mode when one has no change data feed, which only its log can serve, and in intercept mode when
    * it reads a Delta table by path, whose writes DML interception cannot see. None for a `FULL` view, a time-travel
    * scan, an input that is not a Delta table, or a query the signed input program cannot serve; those keep the usual
    * path. A new view whose inputs the session's list may decide is the exception for an input the catalog reports
    * missing: the definition is read again after the pauses a missed listed database waits, and an input still
    * missing fails the statement, since the usual path would read it exactly once the catalog finds it.
    */
  def implicitDeclarations(
      spark: SparkSession,
      view: TableIdentifier,
      queryText: String,
      policy: RefreshPolicy,
      existing: Option[MvMetadata],
      properties: Map[String, String] = Map.empty,
      explaining: Boolean = false
  ): Seq[Declaration] = {
    val recorded = existing.map(recordedPolicies)
    val listing  = FeatureGate.deltaInputsSkipChangeCommitsDatabases(spark).nonEmpty
    val cdfMode  = ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf
    def byPath   = Try(PathInputs.readsByPath(spark.sessionState.sqlParser.parsePlan(queryText))).getOrElse(false)
    def read = Try {
      val sql   = PublicOutputNames.plan(spark, queryText).fold(queryText)(_.physicalSql)
      val query = StatementSnapshots.analyzed(spark, sql)
      sql -> query
    }
    val bounded = policy == RefreshPolicy.IncrementalStrict && AnyRowsLimit.enabled(spark)
    if (recorded.fold(policy == RefreshPolicy.Full || (!listing && !cdfMode && !byPath && !bounded))(_.isEmpty)) Nil
    else {
      val (sql, query) =
        if (!listing || existing.nonEmpty) read.get
        else read.recoverWith { case missed if unfound(missed) => LakehouseRoots.lookAgain(read) }.get
      val listed          = Some(new Listing(spark, view, defines = existing.isEmpty))
      val leaves          = occurrences(query).groupBy(_._1).toSeq.sortBy(_._1)
      lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
      // Preserve the catalog refusal rather than reporting a missing signed plan for an unresolved source.
      val refusals = scala.collection.mutable.ArrayBuffer.empty[ListedDatabaseUnresolvedException]
      val inputs = leaves.flatMap { case (name, uses) =>
        for {
          // The relation analyzed just above names its log; any other input is looked up by name.
          log <- DeltaTableVersion
            .deltaLogFromPlan(uses.head._2)
            .filter(_.tableExists)
            .orElse(DeltaTableVersion.deltaLogOption(spark, name))
          id <- WindowRefreshSources.identifier(uses.head._2)
        } yield {
          val snapshot = StatementSnapshots.latest(log)
          val managed  = DeltaSourcePolicy.isManaged(snapshot.metadata, snapshot.metadata.id, maintained)
          val cdf      = CdfChangePropagation.logHasCdf(log)
          val chosen = recorded.flatMap(_.get(name)).getOrElse {
            try defaultChoice(managed, cdf, uses.head._2, log, snapshot, listed)._1
            catch {
              case refused: ListedDatabaseUnresolvedException =>
                refusals += refused
                DeltaSourcePolicy(feedMode(cdf), skip = true)
            }
          }
          (name, id, managed, cdf, chosen)
        }
      }
      val unmanaged         = inputs.filterNot(_._3)
      lazy val boundedInput = bounded && AnyRowsLimit.plan(query).nonEmpty
      val declared = inputs.size == leaves.size && unmanaged.nonEmpty &&
        (recorded.nonEmpty || unmanaged.exists { case (name, _, _, cdf, chosen) =>
          chosen.skip || boundedInput || (if (cdfMode) !cdf else PathInputs.isName(name))
        })
      def servable = signedProgramServes(spark, sql, query, inputs.map(_._1), properties)
      val skipped  = unmanaged.collect { case (name, _, _, _, chosen) if chosen.skip => name }
      val live     = Try(requireLiveInputs(query)).isSuccess
      // EXPLAIN needs the real skipping declarations to report the rejected clock plan, never an exact substitute.
      val dryClock = explaining && FeatureGate.clockWindowEnabled(spark) && ClockWindow.clocked(query)
      if (skipped.nonEmpty && (!live || !declared || (recorded.isEmpty && !dryClock && !servable))) {
        refusals.headOption.foreach(refused => throw refused)
        if (!live || !declared)
          throw new SkipPlanRequired(skipped, if (!live) "time-travel input" else "no signed Delta input plan")
        throw skipRefusal(spark, query, inputs.map(_._1), skipped, properties)
      }
      if (!live || !declared || (recorded.isEmpty && skipped.isEmpty && !servable)) Nil
      else {
        refusals.headOption.foreach(refused => throw refused)
        // Written options annotate each occurrence of an input, so the defaults declare one per occurrence too.
        val counts = leaves.map { case (name, uses) => name -> uses.size }.toMap
        unmanaged.flatMap { case (name, id, _, _, inputPolicy) =>
          Seq.fill(counts(name))(
            Declaration(id.catalog.toSeq ++ id.database.toSeq :+ id.table, inputPolicy, defaulted = true)
          )
        }
      }
    }
  }

  // Whether `error` reports a relation the definition reads, or the database that holds it, missing.
  private def unfound(error: Throwable): Boolean =
    LakehouseRoots.missingDatabase(error) ||
      Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(8).exists { cause =>
        cause.isInstanceOf[NoSuchTableException] ||
        Option(cause.getMessage).exists(_.contains("[TABLE_OR_VIEW_NOT_FOUND]"))
      }

  /** Resolves the options CREATE gives the inputs that the written options leave unannotated, before OR REPLACE
    * releases what an earlier driver left of the view.
    */
  def requireListedInputs(spark: SparkSession, create: CreateMaterializedViewCommand): Unit =
    if (create.sourceOptions.nonEmpty && FeatureGate.deltaInputsSkipChangeCommitsDatabases(spark).nonEmpty) {
      val text  = create.originalQueryText
      val query = StatementSnapshots.analyzed(spark, PublicOutputNames.plan(spark, text).fold(text)(_.physicalSql))
      resolve(spark, query, create.sourceOptions, occurrences(query).map(_._1).distinct, Some(create.name))
      ()
    }

  def expanded(analyzed: LogicalPlan): LogicalPlan =
    analyzed.transformDownWithSubqueries {
      case v: View if !MvProjectionSource.isProjection(v) => v.child
    }

  // Whether relation-local inputs serve `query` over its Delta `inputs`: the signed input program maintains it.
  private def signedProgramServes(
      spark: SparkSession,
      sql: String,
      query: LogicalPlan,
      inputs: Seq[String],
      properties: Map[String, String]
  ): Boolean =
    RefreshEvidence.viewDefinitions(query).nonEmpty &&
      Try(
        ClockedCdf.prepare(spark, sql, expanded(query), inputs, sourceLocal = true, properties = properties)
      ).toOption.flatten.nonEmpty

  /** Whether a definition whose written options only pin reads exact keeps the usual path, as a definition without
    * options does. Each option must be `skipChangeCommits='false'` alone, under any policy except `FULL`;
    * relation-local inputs must be unable to serve the definition; and the usual path must read each pinned input
    * exactly: an unmanaged input, through its change data feed in CDF mode or, read by name, through the writes it
    * intercepts. The usual path skips no change commits, so every input of the definition is then read exactly. Any
    * other written option keeps the relation-local path, which refuses a definition it cannot serve.
    */
  def pinsKeepUsualPath(
      spark: SparkSession,
      view: TableIdentifier,
      queryText: String,
      policy: RefreshPolicy,
      declarations: Seq[Declaration],
      properties: Map[String, String] = Map.empty
  ): Boolean =
    policy != RefreshPolicy.Full && declarations.nonEmpty &&
      declarations.forall(d => !d.defaulted && d.policy.mode == DeltaSourcePolicy.Auto && !d.policy.skip) &&
      Try {
        val sql   = PublicOutputNames.plan(spark, queryText).fold(queryText)(_.physicalSql)
        val query = StatementSnapshots.analysis(spark, sql)
        requireLiveInputs(query)
        val inputs = occurrences(query).map(_._1).distinct
        val pinned = declarations.flatMap { declaration =>
          occurrences(spark.table(declaration.identifier.map(quote).mkString(".")).queryExecution.analyzed).map(_._1)
        }.distinct
        val cdfMode = ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf
        pinned.nonEmpty && pinned.forall(inputs.contains) && pinned.forall { name =>
          DeltaTableVersion.deltaLogOption(spark, name).exists { log =>
            val snapshot = log.update()
            !DeltaSourcePolicy.isManaged(spark, log.dataPath.toString, snapshot.metadata.id) &&
            (if (cdfMode) CdfChangePropagation.logHasCdf(log) else !PathInputs.isName(name))
          }
        } && !signedProgramServes(spark, sql, query, inputs, properties) &&
        (inputs.forall(pinned.contains) || !resolve(spark, query, declarations, inputs, Some(view)).values.exists(
          _.policy.skip
        ))
      }.getOrElse(false)

  def rejectedClock(
      spark: SparkSession,
      query: LogicalPlan,
      inputs: Seq[String],
      properties: Map[String, String]
  ): Option[Either[ClockWindow.Refusal, ClockWindow.Admission]] =
    if (!FeatureGate.clockWindowEnabled(spark) || !ClockWindow.clocked(query)) None
    else
      Some(
        ClockWindow.admit(
          spark,
          expanded(query),
          inputs,
          refuseOversized = false,
          properties = properties,
          maintain = FeatureGate.clockWindowMaintainedReadsEnabled(spark)
        )
      ).filter(ClockWindow.refusal(_).isDefined)

  def skipRefusal(
      spark: SparkSession,
      query: LogicalPlan,
      inputs: Seq[String],
      skipped: Seq[String],
      properties: Map[String, String]
  ): SkipPlanRequired = {
    val why = rejectedClock(spark, query, inputs, properties).flatMap(ClockWindow.refusal)
    new SkipPlanRequired(skipped, why.fold("no signed Delta input plan")(_.message))
  }

  final class SkipPlanRequired(inputs: Seq[String], reason: String)
      extends IllegalStateException(
        s"MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: OPENIVM_SKIP_PLAN_REQUIRED: ${inputs.sorted.mkString(", ")}: $reason"
      )

  /** No signed plan maintains this query over relation-local Delta inputs. */
  final class NoInputPlan
      extends IllegalStateException("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: no signed Delta input plan")

  def program(
      spark: SparkSession,
      sql: String,
      analyzed: LogicalPlan,
      sources: Seq[String],
      registered: Option[MvMetadata] = None,
      properties: Map[String, String] = Map.empty
  ): ClockedCdf.Program =
    ClockedCdf
      .prepare(
        spark,
        sql,
        expanded(analyzed),
        sources,
        sourceLocal = true,
        registered = registered,
        properties = properties
      )
      .getOrElse {
        val skipped =
          registered.toSeq.flatMap(meta => recordedPolicies(meta).collect { case (name, p) if p.skip => name })
        if (skipped.nonEmpty) throw new SkipPlanRequired(skipped, "no signed Delta input plan")
        throw new NoInputPlan
      }

  private val RawCopyProof  = "openivm_accepted_bytes_v1:"
  private val WinnerDecoder = "latest_distinct_cdf_decoder"
  private val RawWinner     = "bytes_v1"
  // A snapshot input whose appends its view takes as a feed. An engine that reads snapshot inputs only for views that
  // recompute from them takes this for a retained copy, finds no chain, and refuses instead of dropping the appends.
  private val FedSnapshot = "snapshot_feed"
  // The `accepted_source` of a skipping input read from its snapshot, corrected by its compensation, not from a copy.
  private[commands] val SnapshotSources: Set[String] = Set("snapshot", FedSnapshot)
  private val ViewRows                               = "view_rows"

  final class HistoryInView(view: String)
      extends IllegalStateException(
        s"[OPENIVM_HISTORY_IN_VIEW] $view keeps skipped changes only in its rows. " +
          s"DROP MATERIALIZED VIEW $view and CREATE it again to restart from the current snapshots."
      )

  def requireHistory(view: String, encoded: String): Unit =
    if (readCut(encoded).get("sources").elements().asScala.exists(_.path("accepted_source").asText() == ViewRows))
      throw new HistoryInView(view)

  def markHistory(encoded: String): String = {
    val state   = readCut(encoded)
    val entries = state.get("sources").elements().asScala.toVector
    if (entries.forall(n => SnapshotSources(n.path("accepted_source").asText()) && !n.has("retained_floor"))) {
      entries.foreach {
        case n: ObjectNode if !n.has("history_in_view") =>
          n.putObject("history_in_view").put("since", n.get("version").asLong())
        case _ =>
      }
      cutJson.writeValueAsString(state)
    } else encoded
  }

  // `legacy` is the source schema a recorded signature hashed whole, comments included, before signatures covered
  // only the columns a view reads. It keeps a retained chain's identity until the chain restarts. `released` holds
  // the frozen floor and the refresh clock before it that made this refresh recapture the input without a floor.
  // `raisedFrom` holds the floor this refresh raised the input's floor from and the retained rows that dropped.
  // A `snapshot` point keeps no chain: its accepted rows are the input's snapshot plus `compensation`, the net of
  // the change commits it skipped that its view's clock window can still select. `pruned` is the latest floor at
  // which a refresh could drop such rows from it.
  private final case class Point(
      source: Source,
      rule: Rule,
      baseline: Long,
      head: Option[RetainedDeltaRows.Head],
      rawWinner: Boolean = false,
      legacy: Option[StructType] = None,
      released: Option[(Long, Long)] = None,
      snapshot: Boolean = false,
      compensation: Option[SkippedCompensation.Layers] = None,
      pruned: Option[Long] = None,
      raisedFrom: Option[(Long, Long)] = None,
      since: Option[Long] = None,
      held: Boolean = false,
      rawCopy: Boolean = false,
      days: Option[RetainedProjectionDays] = None,
      projectionSeed: Option[Long] = None
  ) {
    val name: String = source.name
    require(
      head.forall(h => baseline <= h.version && h.version <= source.version) && !(snapshot && head.nonEmpty),
      "Invalid accepted input cut"
    )
    private def floor: Option[RetainedFloor] = rule.projection.flatMap(_.floor).filter(_.micros.nonEmpty)
    def signature: String = sha256Utf8(
      json.writeValueAsString(
        Array(
          name,
          source.dataPath,
          source.tableId,
          legacy.getOrElse(SourceColumns.withoutComments(SourceColumns.readOnly(source.schema, rule.read))).toDDL,
          rule.policy.mode,
          rule.policy.skip.toString,
          rule.managed.toString,
          json.writeValueAsString(rule.columns.asJava),
          rule.projection.flatMap(_.filterSql).getOrElse("")
        ) ++ floor.toSeq.flatMap(f => Seq(f.sql, f.micros.get.toString))
      )
    )
    def identity: String = sha256Utf8(s"$signature:$baseline")
    def needsRawCopy: Boolean =
      rule.policy.mode == "cdf" && WindowPartitionKeys.containsText(rule.projection.get.schema(source.schema))
    def newCopy: Point = copy(rawCopy = needsRawCopy)
    // Earlier writers already appended raw text under the unversioned proof. Its prefix cannot select a decoder.
    def rawAppends: Boolean =
      rawWinner || (rule.policy.mode == "cdf" && WindowPartitionKeys.containsText(source.schema))
    def proof(view: String): String =
      if (held) "openivm_view_v1:" + sha256Utf8(s"$view:$identity:${source.version}:${since.get}")
      else if (snapshot)
        "openivm_snapshot_v1:" + sha256Utf8(s"$view:$identity:${source.version}:${compensation.fold("")(_.key)}")
      else if (rawCopy) RawCopyProof + sha256Utf8(s"$RawCopyProof$view:$identity:${source.version}:${head.get.digest}")
      else "openivm_accepted_v1:" + sha256Utf8(s"$view:$identity:${source.version}:${head.get.digest}")

    // Bind the decoder to this cut, not merely the table. Keep the segment identity so a
    // snapshot-only seed can be reused, but an older reader cannot extend a byte-exact chain.
    def winnerSignature(view: String): String =
      sha256Utf8(s"$WinnerDecoder:$RawWinner:$view:$identity:${source.version}:${head.fold("")(_.digest)}")

    def retain(view: String, rows: DataFrame, version: Long): Point =
      copy(head = Some(RetainedDeltaRows.append(rule.projection.get.select(rows), view, identity, version, head)))

    /** The floor a refresh raised this input's floor to, below which its retained rows are gone. */
    def raisedFloor: Option[Long] = floor.filter(_.raised).flatMap(_.micros)

    /** This point with its floor raised to `higher` and its retained rows rewritten as one new chain: those the
      * raised floor still admits, and the rows `appended` accepted through `version`. The count instead when the
      * raised floor drops less than a quarter of its rows.
      */
    def raise(
        spark: SparkSession,
        view: String,
        higher: RetainedFloor,
        appended: Option[DataFrame],
        version: Long
    ): Either[RetainedFloor.Count, Point] = {
      val projection = rule.projection.get
      val previous   = head.get
      val rows = RetainedDeltaRows.read(spark, view, previous, identity, proof(view), projection.schema(source.schema))
      val raised = projection.copy(floor = Some(higher))
      // A count an earlier one predicts to pass decodes the rows once for the rewrite as well.
      val reuse = floor.exists(_.counted.nonEmpty)
      if (reuse) rows.persist(StorageLevel.DISK_ONLY)
      try {
        // Higher floors too, in the same pass, so the next count waits only as long as the rows held require.
        val ladder          = RetainedFloor.ladder(higher)
        val (held, dropped) = projection.dropped(rows, ladder)
        if (!RetainedFloor.worthRaising(held, dropped.head))
          Left(RetainedFloor.Count.of(ladder.flatMap(_.micros), held, dropped, floor.flatMap(_.counted)))
        else {
          val open = copy(
            rule = rule.copy(projection = Some(raised)),
            head = None,
            legacy = None,
            raisedFrom = floor.flatMap(_.micros).map(_ -> dropped.head)
          )
          val kept  = (raised.select(rows) +: appended.toSeq.map(raised.select)).reduce(_.unionByName(_))
          val chain = RetainedDeltaRows.append(kept, view, open.identity, version, None)
          Right(open.copy(head = Some(chain)))
        }
      } finally if (reuse) rows.unpersist(blocking = true)
    }

    /** This point with `count`, the count that keeps its floor where it is. */
    def withCount(count: Option[RetainedFloor.Count]): Point =
      copy(rule =
        rule.copy(projection = rule.projection.map(r => r.copy(floor = r.floor.map(_.copy(counted = count)))))
      )

    // The rows accepted since the last reset, projected: the snapshot there and every later append.
    private def accepted(spark: SparkSession, projection: RetainedProjection): DataFrame = {
      val raw  = CdfCreateSnapshots.readSnapshot(spark, source.copy(version = baseline))
      val seed = projection.select(raw)
      if (baseline == source.version) seed
      else {
        val log = DeltaTableVersion.deltaLogOption(spark, name).get
        val replay = DeltaSourceChanges.plan(
          log,
          source.tableId,
          baseline,
          source.version,
          rule.policy.mode,
          skip = true,
          managed = rule.managed,
          readColumns = rule.read
        )
        require(replay.overwrites.isEmpty, "Retained input baseline predates the last reset")
        if (replay.accepted.isEmpty) seed
        else {
          val changes = replay.read(spark, byteExact = rawAppends, collected = replay.agedFeed)
          seed.unionByName(projection.select(acceptedInserts(changes)))
        }
      }
    }

    def acceptedRows(spark: SparkSession): DataFrame = accepted(spark, rule.projection.get)

    def retained(spark: SparkSession, view: String, prove: Boolean = false): Option[(String, () => DataFrame)] =
      if (held) Some(name -> (() => throw new HistoryInView(view)))
      else if (snapshot)
        compensation.map { layers =>
          val projection = rule.projection.get
          lazy val frame = projection.restore(
            SkippedCompensation
              .applyTo(spark, projection.select(CdfCreateSnapshots.readSnapshot(spark, source)), layers, view),
            source.schema
          )
          name -> (() => frame)
        }
      else
        head.map { state =>
          RetainedDeltaRows.verify(spark, view, state, identity)
          val projection = rule.projection.get
          lazy val rows =
            RetainedDeltaRows.read(spark, view, state, identity, proof(view), projection.schema(source.schema))
          // Replaying the MV against retained rows alone cannot reveal a skipped input file.
          // Start at the last reset, not today's snapshot, which may have lost skipped deletes.
          if (prove) ClockedCdf.requireComplete(rows, accepted(spark, projection))
          lazy val frame = projection.restore(rows, source.schema)
          name -> (() => frame)
        }

    /** This snapshot point at its new `source`, with the compensation for the change commits `change` skipped. Each
      * signed row is kept only while `window`, at `prune`, still admits it: the window only narrows as the clock
      * advances, and the floor margin covers a later clock that falls back up to a day. Without `prune` this refresh
      * drops no row. `clock` is the instant the refresh evaluates its view at.
      *
      * The rows of this refresh's skipped commits become a generation of their own, so a refresh rewrites none of the
      * earlier ones (#510): rows the floor passed go with a whole generation, oldest first, or with a merge that keeps
      * the generations within their configured count. Plus rows sum directly. Signed rows need netting where a skipped
      * commit may cancel earlier rows; disjoint integral ranges exclude unrelated generations.
      * A refresh that skipped nothing reads no generation unless its floor rose.
      */
    def compensated(
        spark: SparkSession,
        view: String,
        location: String,
        change: Option[DeltaSourceChanges.Plan],
        window: Option[Expression],
        prune: Option[Long],
        clock: Long
    ): Point = {
      val reset = change.flatMap(_.overwrites.lastOption).map(_.version)
      if (
        reset.isEmpty && (held || (since.nonEmpty && FeatureGate.appendStateEnabled(spark) &&
          spark.conf.get(FeatureGate.HistoryInViewKey, "false").toBoolean &&
          (compensation.nonEmpty || change.exists(_.skipped.nonEmpty))))
      ) {
        compensation.foreach(SkippedCompensation.verify(spark, _, view))
        return copy(held = true, compensation = None)
      }
      // A reset restarts the accepted rows at its snapshot, so the earlier difference no longer applies.
      val prior      = if (reset.nonEmpty) None else compensation
      val skipped    = change.filter(_.hasSkippedRows)
      val projection = rule.projection.get
      val columns    = projection.columns
      val restarted = copy(
        baseline = reset.getOrElse(baseline),
        legacy = if (reset.isEmpty) legacy else None,
        since = since.filter(_ => reset.isEmpty),
        held = false
      )
      pruned.filter(_ => window.nonEmpty).foreach(RetainedFloor.requireCovers(view, name, _, clock))
      if (prior.isEmpty && skipped.isEmpty) return restarted.copy(compensation = None)
      // A write OpenIVM did not make refuses the refresh before it advances, even one that reads none of the rows.
      prior.foreach(SkippedCompensation.verify(spark, _, view))
      // The rows a compensation dropped stay gone, so it keeps the floor it dropped them under, even through a re-cut
      // that prunes nothing and after it drops its last row, until a reset restarts it.
      val floor =
        if (window.isEmpty) pruned.filter(_ => reset.isEmpty)
        else (pruned.toSeq ++ prune.toSeq).reduceOption(_ max _)
      val zone  = spark.sessionState.conf.sessionLocalTimeZone
      val bound = for (condition <- window; at <- prune) yield EvaluationClock.bind(condition, zone, at)
      def kept(rows: DataFrame): DataFrame      = bound.fold(rows)(SkippedCompensation.where(rows, _))
      def projected(rows: DataFrame): DataFrame = projection.select(kept(rows))
      val risen                                 = bound.nonEmpty && prune.exists(at => pruned.forall(_ < at))
      val earlier = prior.fold(Vector.empty[SkippedCompensation.Generation])(_.generations) match {
        case generations if risen => generations.dropWhile(SkippedCompensation.passed(spark, _, kept, view))
        case generations          => generations
      }
      val generations =
        if (skipped.isEmpty) earlier
        else {
          val generation = skipped.get.prepareSkipped(spark) { files =>
            val plus  = files.map(f => projected(f._1)).reduce(_.unionByName(_))
            val minus = files.map(f => projected(f._2)).reduce(_.unionByName(_))
            SkippedCompensation.writeNonEmpty(spark, location, SkippedCompensation.net(plus, minus))
          }
          generation match {
            case None => earlier
            case Some(added) =>
              val (before, overlap, after) =
                if (added.minus.contains(0L) && earlier.forall(_.minus.contains(0L)))
                  (earlier, Vector.empty, Vector.empty)
                else SkippedCompensation.affected(earlier, added)
              val fresh =
                if (overlap.isEmpty) Some(added)
                else {
                  val (p, m) = SkippedCompensation.sides(spark, overlap :+ added, columns, view)
                  val merged =
                    SkippedCompensation.writeNonEmpty(spark, location, SkippedCompensation.net(kept(p), kept(m)))
                  SkippedCompensation.discard(spark, added)
                  merged
                }
              SkippedCompensation.capped(
                spark,
                location,
                before ++ fresh ++ after,
                FeatureGate.compensationGenerations(spark),
                columns,
                kept,
                fresh.map(_.path).toSet,
                view
              )
          }
        }
      restarted.copy(compensation = SkippedCompensation.Layers.of(generations), pruned = floor)
    }

    /** This chain as a snapshot point at its `source`, reading the same rows: its compensation is the net of `accepted`,
      * the projected rows its chain and this refresh's additions hold at the cut, against its projected snapshot there.
      * A frozen floor stays, so its snapshot is read as its chain was captured. A `merge` keeps the snapshot's rows as
      * well: only the rows `accepted` holds beyond it are compensated.
      */
    def migrated(
        spark: SparkSession,
        location: String,
        accepted: DataFrame,
        merge: Boolean = false
    ): Point = {
      val projection = rule.projection.get
      val snapshot   = projection.select(CdfCreateSnapshots.readSnapshot(spark, source))
      // A merged copy can come from an already-pruned snapshot. Rewriting its compensation cannot restore those rows.
      val restarted =
        copy(head = None, snapshot = true, released = None, compensation = None, pruned = pruned.filter(_ => merge))
      val rows = SkippedCompensation.net(accepted, snapshot)
      restarted.copy(
        compensation = SkippedCompensation
          .writeNonEmpty(
            spark,
            location,
            if (merge) rows.filter(col(SkippedCompensation.Sign) === 1) else rows
          )
          .map(g => SkippedCompensation.Layers(Vector(g)))
      )
    }

    /** Whether evaluating at `clock` can select rows this input's frozen floor left out of its capture. */
    def floorAfter(clock: Long): Boolean = floor.exists(!_.covers(clock))

    /** Refuses evaluating at `clock` where it could select rows this input keeps none of: below its floor, as a capture
      * froze it or a refresh raised it, or below the floor its compensation dropped rows under.
      */
    def requireCovered(view: String, clock: Long): Unit =
      (floor.flatMap(_.micros).toSeq ++ pruned.toSeq).foreach(RetainedFloor.requireCovers(view, name, _, clock))

    // Recapture every accepted row without the floor, so an evaluation before it sees all of them.
    def release(spark: SparkSession, view: String, clock: Long): Point = {
      val projection = rule.projection.get.copy(floor = None)
      val open       = copy(rule = rule.copy(projection = Some(projection)), head = None, legacy = None)
      def unreadable(missing: Throwable) = new RetainedFloor.Regression(
        view,
        name,
        clock,
        floor.get.micros.get,
        s", and its accepted history since version $baseline is unreadable: ${missing.getMessage}",
        missing
      )
      val rows =
        try open.accepted(spark, projection)
        catch { case NonFatal(missing) => throw unreadable(missing) }
      val chain =
        try RetainedDeltaRows.append(rows, view, open.identity, source.version, None)
        catch {
          case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => throw unreadable(missing)
        }
      open.copy(head = Some(chain), released = Some(floor.get.micros.get -> clock))
    }

    /** This input's entry in a cut. `fed` says its view takes the appends of a snapshot input as a feed rather than
      * recomputing from its snapshot, which an engine without that support must refuse rather than misread.
      */
    def entry(
        view: String,
        start: Long,
        change: Option[DeltaSourceChanges.Plan],
        replacement: Option[Replacement] = None,
        fed: Boolean = false
    ): ObjectNode = {
      val node = json.createObjectNode()
      node.put("name", name)
      node.put("path", source.dataPath)
      node.put("table_id", source.tableId)
      node.put("version", source.version)
      node.put("tracked", true)
      node.put("binding", if (rule.policy.skip) "logical" else "exact")
      node.put("managed", rule.managed)
      node.put("change_feed_mode", rule.policy.mode)
      node.put("skip_change_commits", rule.policy.skip)
      node.put("start_version", start)
      node.put("baseline_version", baseline)
      if (rawWinner) node.put(WinnerDecoder, RawWinner)
      node.put("source_signature", if (rawWinner) winnerSignature(view) else signature)
      if (snapshot) {
        node.put("accepted_source", if (held) ViewRows else if (fed) FedSnapshot else "snapshot")
        since.foreach(v => node.putObject("history_in_view").put("since", v))
        node.put("retained_scan", proof(view))
        val names = node.putArray("retained_columns")
        rule.columns.foreach(names.add(_))
        // A snapshot input migrated from a chain keeps the floor that chain froze.
        floor.foreach(f => node.set[JsonNode]("retained_floor", floorReport(f)))
        compensation.foreach(_.record(node))
        pruned.foreach(node.put("compensation_floor_micros", _))
      }
      head.foreach { state =>
        node.put("history_id", state.id)
        node.put("history_version", state.version)
        node.put("history_sha256", state.digest)
        node.put("retained_scan", proof(view))
        val names = node.putArray("retained_columns")
        rule.columns.foreach(names.add(_))
        floor.foreach(f => node.set[JsonNode]("retained_floor", floorReport(f)))
        floor.flatMap(_.counted).foreach { count =>
          val note = node.putObject("retained_floor_counted")
          note.put("micros", count.micros)
          note.put("instant", DateTimeUtils.microsToInstant(count.micros).toString)
          note.put("held", count.held)
          note.put("dropped", count.dropped)
          note.put("due_micros", count.due)
          note.put("due_instant", DateTimeUtils.microsToInstant(count.due).toString)
        }
        released.foreach { case (micros, clock) =>
          val note = node.putObject("retained_floor_released")
          note.put("floor_instant", DateTimeUtils.microsToInstant(micros).toString)
          note.put("clock_instant", DateTimeUtils.microsToInstant(clock).toString)
        }
        raisedFrom.foreach { case (micros, dropped) =>
          val note = node.putObject("retained_floor_raised")
          note.put("from_instant", DateTimeUtils.microsToInstant(micros).toString)
          floor.flatMap(_.micros).foreach(to => note.put("to_instant", DateTimeUtils.microsToInstant(to).toString))
          note.put("pruned_rows", dropped)
        }
      }
      def ranges(key: String, intervals: Seq[(Long, Long)]): Unit = {
        val array = node.putArray(key)
        intervals.foreach { case (from, to) => array.addArray().add(from).add(to) }
      }
      ranges("accepted_ranges", change.toSeq.flatMap(_.accepted))
      ranges("skipped_ranges", change.toSeq.flatMap(_.skipped))
      ranges("maintenance_ranges", change.toSeq.flatMap(_.maintenance))
      change.filter(_.skippedCommits > 0L).foreach { plan =>
        node.put("skipped_commits", plan.skippedCommits)
        plan.firstSkipped.foreach { case (version, operation) =>
          node.putObject("first_skipped").put("version", version).put("operation", operation)
        }
      }
      val resets = node.putArray("overwrites")
      change.toSeq.flatMap(_.overwrites).foreach { reset =>
        val proof = resets.addObject()
        proof.put("version", reset.version)
        proof.put("operation", reset.operation)
        proof.put("scope", "whole_source")
        proof.put("previous_files", reset.previousFiles)
        proof.put("removed_files", reset.removedFiles)
        proof.put("added_files", reset.addedFiles)
      }
      days.flatMap(_.advance(change)).foreach(_.record(node))
      projectionSeed.filter(_ => change.forall(_.overwrites.isEmpty)).foreach(node.put("projection_seed", _))
      replacement.foreach(_.record(node))
      node
    }
  }

  // `read` holds the input columns the view recorded it reads, which its subscription identity covers.
  private[commands] def rulesFor(
      query: LogicalPlan,
      entries: Seq[JsonNode],
      read: Map[String, Set[String]]
  ): Map[String, Rule] = {
    lazy val retained = projections(query)
    lazy val bounded  = Seq(true, false).map(current => RetainedProjection.floors(query, inputOf, current))
    entries.map { node =>
      val name = node.get("name").asText()
      require(node.path("skip_change_commits").isBoolean && node.path("managed").isBoolean)
      val policy =
        DeltaSourcePolicy(node.path("change_feed_mode").asText(), node.get("skip_change_commits").asBoolean())
      val projection =
        if (policy.skip) Some(recordedFloor(retained(name), bounded.flatMap(_.get(name)), node)) else None
      val rule = Rule(policy, node.get("managed").asBoolean(), projection, read.get(name))
      require(
        !policy.skip || (node.path("retained_columns").isArray &&
          node.get("retained_columns").elements().asScala.map(_.asText()).toVector == rule.columns),
        "Retained input columns changed"
      )
      name -> rule
    }.toMap
  }

  private def point(
      spark: SparkSession,
      view: String,
      source: Source,
      node: JsonNode,
      rule: Rule,
      winner: Option[String],
      provenExact: Boolean
  ): Point = {
    require(
      node.path("name").asText == source.name && node.path("path").asText == source.dataPath &&
        node.path("table_id").asText == source.tableId && node.path("version").isIntegralNumber &&
        node.path("version").asLong() == source.version && node.path("skip_change_commits").isBoolean &&
        node.path("managed").isBoolean && node.path("baseline_version").isIntegralNumber,
      s"Delta input ${source.name} changed identity or lost its cursor"
    )
    val policy   = rule.policy
    val held     = node.path("accepted_source").asText() == ViewRows
    val snapshot = policy.skip && (held || SnapshotSources.contains(node.path("accepted_source").asText()))
    val since = Option(node.get("history_in_view")).map { mark =>
      val at = mark.path("since")
      require(
        snapshot && at.isIntegralNumber && at.canConvertToLong && at
          .asLong() >= node.get("baseline_version").asLong() &&
          at.asLong() <= source.version
      )
      at.asLong()
    }
    require(!held || (since.nonEmpty && !node.has("compensation")))
    val state =
      if (!policy.skip) None
      else if (snapshot) {
        require(!rule.managed && node.path("retained_columns").isArray && !node.has("history_id"))
        None
      } else {
        require(!rule.managed && node.path("history_version").isIntegralNumber && node.path("retained_columns").isArray)
        Some(
          RetainedDeltaRows.Head(
            node.get("history_id").asText(),
            node.get("history_version").asLong(),
            node.get("history_sha256").asText()
          )
        )
      }
    val raw = policy.mode == "cdf" && winner.contains(source.name)
    val result = Point(
      source,
      rule,
      node.get("baseline_version").asLong(),
      state,
      raw,
      days = RetainedProjectionDays.recorded(node),
      projectionSeed = Option(node.get("projection_seed")).map { at =>
        require(
          at.isIntegralNumber && at.canConvertToLong && at.asLong() >= node.path("baseline_version").asLong() &&
            at.asLong() <= source.version,
          "Invalid retained projection seed"
        )
        at.asLong()
      },
      snapshot = snapshot,
      since = since,
      held = held,
      rawCopy = state.nonEmpty && node.path("retained_scan").asText().startsWith(RawCopyProof),
      compensation = if (snapshot) SkippedCompensation.recorded(node) else None,
      pruned =
        Some(node.path("compensation_floor_micros")).filter(_ => snapshot).filter(_.isIntegralNumber).map(_.asLong())
    )
    if (result.rawCopy) require(result.needsRawCopy, "Incompatible retained CDF decoder")
    val marked = node.has(WinnerDecoder)
    if (marked)
      require(raw && node.path(WinnerDecoder).asText() == RawWinner, "Incompatible latest-distinct CDF decoder")
    else if (raw) {
      // CREATE and reset snapshots never crossed DeltaCDFRelation. Skipped commits do not
      // append to a retained chain, so the head (not the source cursor) proves a pure seed.
      // An exact input keeps no rows; its caller compares the target with the pinned cut.
      require(
        state.fold(source.version)(_.version) == result.baseline || (provenExact && !policy.skip),
        "Unverified latest-distinct CDF history; cannot mix decoded and byte-exact input"
      )
    }
    def signed(point: Point): Boolean =
      node.path("source_signature").asText() == (if (marked) point.winnerSignature(view) else point.signature) &&
        (!policy.skip || node.path("retained_scan").asText() == point.proof(view))
    // A signature recorded before signatures covered only the read columns hashed the whole schema as it was at
    // the cursor or, for a retained chain, at its baseline. Any other column or comment may have changed since.
    lazy val recorded = Seq(source.version, result.baseline).distinct.iterator.flatMap { version =>
      Try(DeltaTableVersion.schemaAt(spark, DeltaLog.forTable(spark, new Path(source.dataPath)), version)).toOption
        .filter(schema => MvCatalog.sameReadStructure(schema, source.schema, rule.read))
    }
    val accepted =
      (Iterator(result, result.copy(legacy = Some(source.schema))) ++ recorded.map(s => result.copy(legacy = Some(s))))
        .find(signed)
    require(
      result.baseline >= 0 && result.baseline <= source.version && accepted.nonEmpty &&
        node.path("binding").asText() == (if (policy.skip) "logical" else "exact"),
      "Delta input definition changed"
    )
    accepted.get
  }

  // The table ID of each input in a recorded cut. A whole-table replacement since then gives an input another one,
  // which only the input's history can prove.
  private def recordedIds(nodes: Seq[JsonNode]): Map[String, String] =
    nodes.map(n => n.get("name").asText() -> n.path("table_id").asText()).toMap

  private def vector(
      spark: SparkSession,
      view: String,
      query: LogicalPlan,
      cut: Captured,
      nodes: Seq[JsonNode],
      winner: Option[String],
      provenExact: Boolean,
      read: Map[String, Set[String]]
  ): Seq[Point] = {
    val byName = nodes.map(n => n.get("name").asText() -> n).toMap
    val rules  = rulesFor(query, nodes, read)
    require(
      nodes.size == byName.size && byName.keySet == cut.versions.keySet && cut.sources.forall(_.tracked),
      "Delta input vector does not cover the defining query"
    )
    cut.sources.map(source => point(spark, view, source, byName(source.name), rules(source.name), winner, provenExact))
  }

  /** Whether an older engine advanced an exact latest-distinct CDF cursor past its snapshot
    * baseline without marking it, e.g. across source maintenance or a whole-source reset.
    */
  def unmarkedExact(encoded: String, winner: Option[String]): Boolean =
    json.readTree(encoded).get("sources").elements().asScala.exists { node =>
      winner.contains(node.path("name").asText()) && node.path("change_feed_mode").asText() == "cdf" &&
      !node.path("skip_change_commits").asBoolean(true) && !node.has(WinnerDecoder) &&
      node.path("version").asLong(-1L) != node.path("baseline_version").asLong(-1L)
    }

  def replay(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      cut: Captured,
      nodes: Seq[JsonNode]
  ): Captured = {
    val view = MvCommandHelper.metaName(meta.name)
    currentScope(spark, meta, query, cut)
    val winner =
      if (nodes.exists(_.has(WinnerDecoder)))
        LatestDistinctSnapshot
          .plan(spark, expanded(query), meta.sourceTables)
          .flatMap(LatestDistinctSnapshot.textSource)
      else None
    val points = vector(spark, view, query, cut, nodes, winner, provenExact = false, recordedReads(meta, query))
    val rules  = points.map(p => p.name -> p.rule).toMap
    val scope  = DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, rules, Some(meta.properties))
    require(meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest), "Replay input scope changed")
    points.find(_.head.exists(RetainedDeltaRows.recordedIdentity(spark, view, _).isEmpty)).foreach { gone =>
      throw new RefreshEvidence.Unreplayable(
        RefreshEvidence.Unreplayable.RetainedInputPruned,
        s"The rows of ${gone.name} that this refresh read are no longer retained: a later refresh dropped them below " +
          "a raised floor, or replaced or stopped keeping that copy"
      )
    }
    cut.withInputs(points.flatMap(_.retained(spark, view)).toMap)
  }

  /** Deletes every copy of the view `meta` describes that the cut `meta` records no longer reaches: those its refresh
    * replaced when it raised an input's floor, released it, restarted it at a reset or moved it to its snapshot. Call
    * once that cut is committed, before state sync publishes it. A head whose newest segment is gone deletes nothing,
    * and the next refresh deletes whatever this one does not.
    */
  def retireReplaced(spark: SparkSession, meta: MvMetadata): Unit = {
    val view = MvCommandHelper.metaName(meta.name)
    try
      meta.properties.get(Property).foreach { encoded =>
        val heads = readCut(encoded).get("sources").elements().asScala.toVector.collect {
          case node if node.has("history_id") =>
            RetainedDeltaRows.Head(
              node.get("history_id").asText(),
              node.get("history_version").asLong(),
              node.get("history_sha256").asText()
            )
        }
        val identities = heads.map(head => RetainedDeltaRows.recordedIdentity(spark, view, head).map(head -> _))
        if (identities.forall(_.nonEmpty)) RetainedDeltaRows.retireUnreachable(spark, view, identities.flatten)
      }
    catch {
      case NonFatal(error) =>
        logWarning(s"[openivm-mv] view='$view' kept retained input rows its committed cut no longer reaches", error)
    }
  }

  // A skipping input keeps no copy of its rows: it is read from its snapshot at the view's cut, corrected by the net of
  // the change commits it skipped. It keeps a copy only where `spark.openivm.deltaInputs.retainedCopy.enabled` asks
  // for one, outside a view that recomputes its clock window, where set operations cannot compare the columns its view
  // reads, or where a latest-distinct subscription decodes its text from change data (`decoded`).
  private def snapshotInput(
      spark: SparkSession,
      recomputes: Boolean,
      rule: Rule,
      schema: StructType,
      decoded: Boolean
  ): Boolean =
    (recomputes || ((!decoded || rule.policy.mode == "log") && !FeatureGate.retainedCopyEnabled(
      spark
    ))) && rule.policy.skip && !rule.managed &&
      rule.projection.exists(p => SkippedCompensation.supports(p.schema(schema)))

  /** Captures each skipping input. `clock` is the instant the view's first evaluation reads: a floor is frozen
    * `RetainedFloor.MarginMicros` before it. Without a clock the input is captured whole. A skipping input that
    * [[snapshotInput]] admits keeps no copy: its accepted rows are its snapshot until it skips a change commit.
    * `snapshotInputs` says the view recomputes its clock window at each refresh, and `decoded` names an input a
    * latest-distinct subscription decodes from change data.
    */
  def create(
      spark: SparkSession,
      view: String,
      rules: Map[String, Rule],
      captured: Captured,
      scope: DeltaInputPlan.Scope,
      clock: Option[Instant],
      snapshotInputs: Boolean = false,
      decoded: Option[String] = None,
      beforeCapture: () => Unit = () => (),
      sample: Boolean = false
  ): Map[String, String] = {
    require(captured.sources.forall(_.tracked) && captured.versions.keySet == rules.keySet, "Untracked Delta input")
    RetainedDeltaRows.reclaim(spark, view, Set.empty)
    val floorMicros = clock.map(now => DateTimeUtils.instantToMicros(now) - RetainedFloor.MarginMicros)
    val points = captured.sources.sortBy(_.name).map { source =>
      val rule = rules(source.name)
      if (sample && rule.policy.skip)
        Point(source, rule, source.version, None, snapshot = true, since = Some(source.version), held = true)
      else if (snapshotInput(spark, snapshotInputs, rule, source.schema, decoded.contains(source.name)))
        Point(source, rule, source.version, None, snapshot = true)
      else {
        val frozen = rule.projection.map { projection =>
          projection.copy(floor = for (floor <- projection.floor; micros <- floorMicros) yield floor.at(micros))
        }
        val base = Point(source, rule.copy(projection = frozen), source.version, None)
        if (rule.policy.skip) {
          beforeCapture()
          val seed = if (decoded.contains(source.name)) base else base.newCopy
          seed.retain(view, CdfCreateSnapshots.readSnapshot(spark, source), source.version)
        } else base
      }
    }
    val certified = points.map { p =>
      if (!p.rule.policy.skip || p.rule.policy.mode != "log" || p.rule.managed) p
      else
        p.copy(days =
          RetainedProjectionDays.capture(StatementSnapshots.at(captured.verifiedLog(spark, p.source), p.source.version))
        )
    }
    val state = json.createObjectNode()
    state.put("definition", scope.digest)
    state.putNull("previous_clock_micros")
    val entries = state.putArray("sources")
    certified.foreach(p => entries.add(p.entry(view, p.source.version, None, fed = !snapshotInputs)))
    Map(Property -> cutJson.writeValueAsString(state)) ++ scope.replaced
  }

  private def readCut(encoded: String): JsonNode = {
    val state = json.readTree(encoded)
    // Preview cuts could persist raw text that standard CDF negatives cannot retract.
    require(!state.has("cdf_text_decoder"), "Incompatible Delta CDF text decoder; recreate the materialized view")
    state
  }

  def exactCdf(meta: MvMetadata): Boolean = {
    val inputs = readCut(meta.properties(Property)).get("sources")
    inputs.size() == 1 && inputs.get(0).path("change_feed_mode").asText() == "cdf" &&
    inputs.get(0).path("skip_change_commits").isBoolean && !inputs.get(0).get("skip_change_commits").asBoolean()
  }

  def advancedWindowCdf(encoded: String, sources: Set[String]): Boolean =
    sources.nonEmpty && readCut(encoded).get("sources").elements().asScala.exists { node =>
      sources(node.path("name").asText()) && node.path("change_feed_mode").asText() == "cdf" &&
      !node.path("skip_change_commits").asBoolean(true) &&
      node.path("version").asLong(-1L) != node.path("baseline_version").asLong(-1L)
    }

  def definition(properties: Map[String, String]): String =
    readCut(properties(Property)).get("definition").asText()

  // A union loses branch identity and a ranker loses its non-winners. Migrate their signed input bags, not the
  // target rows. A compensated snapshot must be read at its recorded version, before the schema-changing append.
  def adoptionRows(
      spark: SparkSession,
      meta: MvMetadata,
      prior: Captured,
      rules: Map[String, Rule],
      clock: Long
  ): Map[String, DataFrame] = {
    val view = MvCommandHelper.metaName(meta.name)
    val entries =
      readCut(meta.properties(Property)).get("sources").elements().asScala.map(e => e.get("name").asText() -> e).toMap
    prior.sources.map { source =>
      val name = source.name
      val p    = point(spark, view, source, entries(name), rules(name), None, provenExact = false)
      p.requireCovered(view, clock)
      val rows = p.retained(spark, view).map(_._2()).getOrElse(CdfCreateSnapshots.readSnapshot(spark, source))
      name -> rows
    }.toMap
  }

  def adoptedInputs(
      spark: SparkSession,
      meta: MvMetadata,
      prior: Captured,
      cut: Captured,
      rules: Map[String, Rule],
      rows: Map[String, DataFrame],
      receipt: ObjectNode,
      scope: DeltaInputPlan.Scope,
      previousMicros: Long
  ): String = {
    val view    = MvCommandHelper.metaName(meta.name)
    val state   = json.createObjectNode().put("definition", scope.digest).put("previous_clock_micros", previousMicros)
    val entries = state.putArray("sources")
    val previous =
      readCut(meta.properties(Property)).get("sources").elements().asScala.map(e => e.get("name").asText() -> e).toMap
    cut.sources.foreach { source =>
      val name       = source.name
      val old        = previous(name)
      val kind       = old.path("accepted_source").asText()
      val base       = Point(source, rules(name), source.version, None)
      val projection = rules(name).projection.get
      // The new baseline snapshot lacks retained-only rows. Never release a copy's floor by replaying it,
      // and never forget the clock below which a snapshot's compensation was already pruned.
      val p = if (SnapshotSources(kind)) {
        val pruned = Option(old.get("compensation_floor_micros")).map(_.asLong())
        base.migrated(spark, meta.location, projection.select(rows(name))).copy(pruned = pruned)
      } else {
        val kept = projection.copy(floor = projection.floor.map(_.copy(raised = true, counted = None)))
        base.copy(rule = rules(name).copy(projection = Some(kept))).newCopy.retain(view, rows(name), source.version)
      }
      val entry = p.entry(view, prior.versions(name), None, fed = kind == FedSnapshot)
      if (name == receipt.get("input").asText()) entry.set[JsonNode]("accepted_schema_change", receipt)
      entries.add(entry)
    }
    cutJson.writeValueAsString(state)
  }

  // A direct projection holds every accepted input column, including rows its source no longer has.
  // Seed the new chain from the committed target so a lost publication can recreate it without a source replay.
  def adoptedProjection(
      spark: SparkSession,
      meta: MvMetadata,
      rule: Rule,
      source: Source,
      target: Snapshot,
      receipt: ObjectNode,
      scope: DeltaInputPlan.Scope
  ): String = {
    val view  = MvCommandHelper.metaName(meta.name)
    val start = receipt.get("from_version").asLong()
    val point = Point(source, rule, source.version, None)
    val rows  = RefreshStartHeads.read(spark, target)
    val state = json.createObjectNode()
    state.put("definition", scope.digest)
    state.putNull("previous_clock_micros")
    val entry = point.newCopy.retain(view, rows, source.version).entry(view, start, None)
    entry.set[JsonNode]("accepted_schema_change", receipt)
    state.putArray("sources").add(entry)
    cutJson.writeValueAsString(state)
  }

  def currentScope(spark: SparkSession, meta: MvMetadata, query: LogicalPlan, cut: Captured): DeltaInputPlan.Scope = {
    requireLiveInputs(query)
    val state = readCut(meta.properties(Property))
    val rules = rulesFor(query, state.get("sources").elements().asScala.toVector, recordedReads(meta, query))
    val scope = DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, rules, Some(meta.properties))
    if (state.path("definition").asText() != scope.digest) requireReadContracts(spark, state, cut, rules)
    if (
      state.path("definition").asText() != scope.digest ||
      !meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest)
    ) throw subscriptionChanged(spark, meta, query)
    scope
  }

  /** The refusal of a view whose recorded Delta input subscription no longer matches it, once no check named the
    * change: its definition, a view it reads, an input's table, schema or change feed, or the SQL settings it records.
    * An earlier build also bound a subscription to where the driver that subscribed it kept its state, until a refresh
    * recorded its location-free digest on the view (#484, #511).
    */
  def subscriptionChanged(spark: SparkSession, meta: MvMetadata, query: LogicalPlan): AnalysisException = {
    val view = MvCommandHelper.sqlIdent(meta.name)
    val earlier =
      if (meta.properties.contains(DeltaInputPlan.PortableProperty)) ""
      else
        " If an OpenIVM build before this one subscribed the view, its subscription also names where that driver " +
          s"kept its state, its ${FeatureGate.StatePathKey} and state-sync destination: when only those changed, " +
          "refresh the view once from a driver with them instead, after which a driver with any of them keeps it."
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" -> (s"${RefreshPolicyTransition.SubscriptionErrorClass}: The Delta input subscription of " +
          s"materialized view $view no longer matches it: its definition, a view it reads, an input's table, schema " +
          s"or change data feed, or the SQL settings it records changed.${InputViews.named(InputViews.changed(meta, query))} " +
          "Nothing was changed. " +
          s"${RefreshPolicyTransition.wedgedRecovery(spark, view, meta)} to subscribe to its inputs again.$earlier")
      )
    )
  }

  // The digest covers each input's physical schema, so a column mapping change also lands here.
  // Name a commit that changed how an input is read before falling back to the generic refusal.
  private def requireReadContracts(
      spark: SparkSession,
      state: JsonNode,
      cut: Captured,
      rules: Map[String, Rule],
      view: Option[MvMetadata] = None
  ): Unit =
    state.get("sources").elements().asScala.foreach { entry =>
      val start    = entry.path("version").asLong(-1L)
      val name     = entry.path("name").asText()
      val recorded = entry.path("table_id").asText()
      cut.sources.find(s => s.name == name && start >= 0L).foreach { s =>
        val log = cut.verifiedLog(spark, s)
        // A replacement must follow the recorded version. A different ID at a shorter head cannot connect to it.
        if (recorded != s.tableId) {
          val at = math.min(start, s.version)
          val id =
            if (at == s.version) Some(s.tableId) else Try(StatementSnapshots.version(log, at).metadata.id).toOption
          id.filterNot(_ == recorded).foreach { found =>
            val recreated = new DeltaSourceChanges.RecreatedTable(s.dataPath, at, recorded, found)
            throw view.fold(recreated)(m =>
              recreated.named(MvCommandHelper.metaName(m.name), name, MaterializedDropPolicy.warning(spark, m))
            )
          }
        }
        val read = rules.get(name).flatMap(_.read)
        val cdf  = !rules.get(name).exists(_.policy.mode == "log")
        if (start < s.version)
          scala.util.Try(DeltaSourceChanges.requireReadContract(log, start, s.version, read, cdf)) match {
            case scala.util.Failure(change: DeltaSourceChanges.ReadContractChange) =>
              throw view.fold(change)(m =>
                change.named(MvCommandHelper.metaName(m.name), name, MaterializedDropPolicy.warning(spark, m))
              )
            case scala.util.Failure(replaced: DeltaSourceChanges.IncompatibleReplacement) =>
              throw view.fold(replaced)(m =>
                replaced.named(MvCommandHelper.metaName(m.name), name, MaterializedDropPolicy.warning(spark, m))
              )
            case _ => ()
          }
      }
    }

  /** Raises what a refresh of `meta` would for a commit since its last refresh that changed how one of its inputs is
    * read, named for the view: `CREATE ... IF NOT EXISTS` refuses such a view as a refresh does (#478).
    */
  def requireInputsRead(spark: SparkSession, meta: MvMetadata, query: LogicalPlan, cut: Captured): Unit = {
    val state = readCut(meta.properties(Property))
    val rules = rulesFor(query, state.get("sources").elements().asScala.toVector, recordedReads(meta, query))
    requireReadContracts(spark, state, cut, rules, Some(meta))
  }

  /** The input columns `meta` recorded its query reads, which its subscription identity covers: those an engine
    * before #319 recorded include every column a `SELECT *` brought in. Else the columns `query` reads.
    */
  private[commands] def recordedReads(meta: MvMetadata, query: LogicalPlan): Map[String, Set[String]] =
    SourceReadColumns.recordedOr(meta, query)

  def recorded(
      spark: SparkSession,
      view: String,
      query: LogicalPlan,
      read: Map[String, Set[String]],
      captured: Captured,
      encoded: String,
      digest: String,
      winner: Option[String] = None,
      proveRetained: Boolean = false,
      provenExact: Boolean = false
  ): Captured =
    validateRecorded(spark, view, query, read, captured, encoded, digest, winner, proveRetained, provenExact)()

  // Validate the vector eagerly. Only a committed cut owns the retained segments it references.
  def validateRecorded(
      spark: SparkSession,
      view: String,
      query: LogicalPlan,
      read: Map[String, Set[String]],
      captured: Captured,
      encoded: String,
      digest: String,
      winner: Option[String],
      proveRetained: Boolean,
      provenExact: Boolean = false,
      recoveryClock: Option[Long] = None
  ): () => Captured = {
    val state    = readCut(encoded)
    val entries  = state.get("sources").elements().asScala.toVector
    val versions = entries.map(n => n.get("name").asText() -> n.get("version").asLong()).toMap
    val intervals = captured.sources.map { source =>
      val version = versions(source.name)
      require(
        version >= 0 && version <= source.version,
        s"Captured source version is no longer available: ${source.name} at version $version " +
          s"(latest available ${source.version})"
      )
      CdfChangeBatch(source.name, version, source.version)
    }
    val cut    = captured.before(intervals).withTableIds(recordedIds(entries))
    val points = vector(spark, view, query, cut, entries, winner, provenExact, read)
    require(state.get("definition").asText() == digest, "Recovered Delta input definition changed")
    // Recovery publishes this cut before the same statement refreshes from it. Only a copy's unraised CREATE
    // floor can be released by recapturing its history on that second pass.
    recoveryClock.foreach { clock =>
      points.foreach { p =>
        if (p.snapshot) p.requireCovered(view, clock)
        else p.raisedFloor.foreach(RetainedFloor.requireCovers(view, p.name, _, clock))
      }
    }
    () =>
      cut
        .withInputs(points.flatMap(_.retained(spark, view, proveRetained)).toMap)
        .withCollectedHistory(
          spark,
          intervals
            .filter(b => b.startVersionExclusive < b.endVersionInclusive)
            .map(_.baseTable)
            .toSet
        )
  }

  /** A lost publication can leave a floor raise in the target's transaction but only the preceding chain in the
    * restored state. Recreate the missing root from that chain, never from the current source snapshot. Its ID is
    * local storage; the version, identity and digest of all its blocks must still match the recorded cut.
    */
  def recoverRaisedCopies(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      pinned: Captured,
      encoded: String,
      winner: Option[String],
      clock: Long
  ): String = {
    val view    = MvCommandHelper.metaName(meta.name)
    val state   = readCut(encoded)
    val entries = state.get("sources").elements().asScala.toVector
    val missing = entries.filter { n =>
      n.has("retained_floor_raised") && n.has("history_id") &&
      RetainedDeltaRows
        .recordedIdentity(
          spark,
          view,
          RetainedDeltaRows.Head(
            n.get("history_id").asText(),
            n.get("history_version").asLong(),
            n.get("history_sha256").asText()
          )
        )
        .isEmpty
    }
    if (missing.isEmpty) return encoded
    val read = recordedReads(meta, query)
    def points(nodes: Vector[JsonNode], original: String): Map[String, Point] = {
      val versions = nodes.map(n => n.get("name").asText() -> n.get("version").asLong()).toMap
      val cut      = pinned.atVersions(versions).withTableIds(recordedIds(nodes))
      vector(spark, view, query, cut, nodes, winner, unmarkedExact(original, winner), read).map(p => p.name -> p).toMap
    }
    val before = meta.properties(Property)
    val prior  = points(readCut(before).get("sources").elements().asScala.toVector, before)
    val next   = points(entries, encoded)
    next.values.foreach { p =>
      if (p.snapshot) p.requireCovered(view, clock)
      else p.raisedFloor.foreach(RetainedFloor.requireCovers(view, p.name, _, clock))
    }
    missing.foreach { node =>
      val p      = next(node.get("name").asText())
      val old    = prior(p.name)
      val expect = p.head.get
      val higher = p.rule.projection.flatMap(_.floor).filter(_.raised).get
      require(
        old.head.nonEmpty && old.baseline == p.baseline && old.source.tableId == p.source.tableId &&
          old.source.dataPath == p.source.dataPath && old.source.version == node.get("start_version").asLong() &&
          old.source.version <= p.source.version,
        "Missing predecessor of the raised input copy"
      )
      val appended =
        if (old.source.version == p.source.version) None
        else {
          val log = DeltaLog.forTable(spark, new Path(p.source.dataPath))
          val plan = DeltaSourceChanges.plan(
            log,
            p.source.tableId,
            old.source.version,
            p.source.version,
            p.rule.policy.mode,
            skip = true,
            managed = p.rule.managed,
            readColumns = p.rule.read
          )
          require(plan.overwrites.isEmpty, "Cannot reconstruct a raised copy across a reset")
          plan.accepted.lastOption.map { interval =>
            require(interval._2 == expect.version, "Accepted interval differs from the raised copy")
            acceptedInserts(plan.read(spark, byteExact = p.rawAppends, collected = plan.agedFeed))
          }
        }
      val rebuilt = old
        .copy(source = p.source)
        .raise(spark, view, higher, appended, expect.version)
        .fold(_ => throw new IllegalStateException("Cannot reproduce the recorded floor raise"), identity)
      val actual = rebuilt.head.get
      if (rebuilt.identity != p.identity || actual.digest != expect.digest) {
        RetainedDeltaRows.discard(spark, view, actual.id)
        throw new IllegalStateException("Reconstructed input copy differs from the recorded cut")
      }
      node.asInstanceOf[ObjectNode].put("history_id", actual.id)
    }
    cutJson.writeValueAsString(state)
  }

  private def acceptedInserts(feed: DataFrame): DataFrame = {
    val positive = org.apache.spark.sql.functions
      .when(NetProjection.changeWeight === 1, lit(true))
      .otherwise(org.apache.spark.sql.functions.raise_error(lit("Negative change in an append subscription")))
    feed.where(positive).drop("_change_type")
  }

  final case class Cut(
      pinned: Captured,
      intervals: Seq[CdfChangeBatch],
      active: Seq[CdfChangeBatch],
      feeds: Map[String, DataFrame],
      insertOnly: Boolean,
      overwrite: Boolean,
      skipped: Boolean,
      encoded: String,
      originalTables: Set[String],
      reconcileOwners: Boolean,
      recoveryReason: Option[String] = None,
      replaced: Set[String] = Set.empty,
      // How the cut replays each input, for state a clock-window view keeps of its whole reads.
      policies: Map[String, MaintainedReads.Policy] = Map.empty,
      preserveTarget: Boolean = false,
      projectionOverwrite: Boolean = false,
      retracting: Set[String] = Set.empty,
      appendFiles: Option[Map[String, DeltaSourceChanges.Plan]] = None,
      retainedProjection: Option[ClockedCdf.Result] = None
  )

  /** How a refresh read an input that a table replacement reset: as `feed`, the signed difference between the rows its
    * view last read, from its `prior` snapshot or the rows it retained, and the rows it reads now, `after`.
    */
  private final case class Replacement(
      from: Source,
      to: Source,
      prior: String,
      after: DataFrame,
      feed: DataFrame,
      deleted: Long,
      inserted: Long
  ) {
    def changed: Boolean = deleted > 0L || inserted > 0L

    def record(node: ObjectNode): Unit = {
      node.put("change_capture", "snapshot_diff")
      node.put("change_capture_reason", "input_replaced")
      val diff = node.putObject("snapshot_diff")
      diff.put("prior", prior)
      diff.put("from_version", from.version)
      diff.put("from_table_id", from.tableId)
      diff.put("to_version", to.version)
      diff.put("to_table_id", to.tableId)
      diff.put("deleted_rows", deleted)
      diff.put("inserted_rows", inserted)
      ()
    }
  }

  // A restart keeps the reset snapshot and the accepted tail, not the physical snapshot after skipped changes.
  private def skippingDifference(
      spark: SparkSession,
      p: Point,
      to: Source,
      change: DeltaSourceChanges.Plan,
      retained: Option[() => DataFrame],
      feed: => DataFrame
  ): (String, DataFrame, DataFrame, Seq[String]) = {
    val projection = p.rule.projection.get
    val reset      = change.overwrites.last.version
    val seed       = projection.select(CdfCreateSnapshots.readSnapshot(spark, to.copy(version = reset)))
    val rows =
      if (change.accepted.lastOption.exists(_._2 > reset))
        seed.unionByName(projection.select(acceptedInserts(feed)))
      else seed
    val earlier = retained.fold(
      projection.restore(projection.select(CdfCreateSnapshots.readSnapshot(spark, p.source)), p.source.schema)
    )(_())
    (if (p.snapshot) "snapshot" else "retained", earlier, projection.restore(rows, p.source.schema), projection.columns)
  }

  final case class ResetCheck(plans: Map[String, DeltaSourceChanges.Plan], approvals: Map[String, ObjectNode]) {
    def audit(encoded: String): String = if (approvals.isEmpty) encoded
    else {
      val state = readCut(encoded)
      state.get("sources").elements().asScala.foreach { entry =>
        approvals.get(entry.get("name").asText()).foreach { receipt =>
          require(
            entry.get("version").asLong() == receipt.get("to_version").asLong() && entry.get("table_id") == receipt
              .get("to_table_id"),
            "Reset approval does not match the published cut"
          )
          entry.asInstanceOf[ObjectNode].set[JsonNode]("accepted_reset", receipt)
        }
      }
      cutJson.writeValueAsString(state)
    }
  }

  // Check new work before reclamation or a retained-state write. Never turn a failed proof into permission to reset.
  def checkResets(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      pinned: Captured,
      positions: Map[String, Long],
      winner: Option[String],
      profile: RefreshProfile,
      resume: Boolean
  ): ResetCheck = {
    val accept = spark.conf.getOption(FeatureGate.SkipAcceptResetKey).toSeq.flatMap(_.split(",")).map(_.trim).toSet
    spark.conf.get(FeatureGate.SkipOnResetKey, "apply").trim.toLowerCase(java.util.Locale.ROOT) match {
      case "apply" if accept.isEmpty => return ResetCheck(Map.empty, Map.empty)
      case "fail"                    =>
      case _ =>
        throw new IllegalArgumentException(
          s"${FeatureGate.SkipOnResetKey} must be apply or fail; " +
            s"${FeatureGate.SkipAcceptResetKey} requires fail"
        )
    }
    val view      = MvCommandHelper.metaName(meta.name)
    val entries   = readCut(meta.properties(Property)).get("sources").elements().asScala.toVector
    val ids       = recordedIds(entries)
    val rules     = rulesFor(query, entries, recordedReads(meta, query))
    val plans     = Map.newBuilder[String, DeltaSourceChanges.Plan]
    val approvals = Map.newBuilder[String, ObjectNode]
    pinned.sources.filter(s => rules(s.name).policy.skip).foreach { to =>
      val name = to.name
      val from = to.copy(tableId = ids(name), version = positions(name))
      val rule = rules(name)
      val log  = pinned.verifiedLog(spark, to)
      if (
        from.tableId != to.tableId && (from.version >= to.version ||
          !DeltaSourceChanges.replacedFrom(from.tableId, from.version, StatementSnapshots.at(log, to.version)))
      )
        throw new DeltaSourceChanges.RecreatedTable(
          to.dataPath,
          math.min(from.version, to.version),
          from.tableId,
          to.tableId
        )
          .named(view, name, MaterializedDropPolicy.warning(spark, meta))
      require(from.version <= to.version, s"Delta input $name moved backwards")
      if (from.version < to.version) {
        val ambiguous = Vector.newBuilder[Long]
        def plan(mode: String) = {
          val actions = DeltaSourceChanges.plan(
            log,
            from.tableId,
            from.version,
            to.version,
            mode,
            skip = true,
            managed = rule.managed,
            readColumns = rule.read,
            verify = false,
            allowMissingSkipBaseline = resume && mode == rule.policy.mode,
            reviewAmbiguous = version => { ambiguous += version; () }
          )
          // Only a reset reads rows here: its last seed and the accepted tail, never earlier appends.
          if (actions.overwrites.nonEmpty) actions.verifyFeedFiles(includeReset = true)
          actions
        }
        val (change, feedGap) = skipGapPlan(log, rule.policy.mode, view, name)(plan)
        val unproved          = ambiguous.result()
        // Only normal collection or a re-cut may consume this interval; the log proof here only reviews resets.
        if (!feedGap) plans += name -> change
        change.overwrites.lastOption.foreach { reset =>
          val entry = entries.find(_.get("name").asText() == name).get
          val prior = point(spark, view, from, entry, rule, winner, provenExact = false)
          val (_, before, after, columns) = skippingDifference(
            spark,
            prior,
            to,
            change,
            prior.retained(spark, view).map(_._2),
            MvProjectionSource.project(
              change.read(spark, byteExact = true, collected = change.agedFeed),
              from.schema,
              Seq("_change_type"),
              MvProjectionSource.outputNames(spark, name)
            )
          )
          def comparable(rows: DataFrame): DataFrame =
            FloatingPointBits.comparable(rows.select(columns.map(c => col(quote(c))): _*))
          val deleted = comparable(before).exceptAll(comparable(after)).count()
          if (deleted > 0L || unproved.nonEmpty) {
            val receipt = json.createObjectNode()
            receipt.put("view", view)
            receipt.put("name", name)
            receipt.put("change_capture_reason", if (reset.replacement) "input_replaced" else "whole_source_overwrite")
            receipt.put("operation", reset.operation)
            receipt.put("reset_version", reset.version)
            receipt.put("from_table_id", from.tableId)
            receipt.put("from_version", from.version)
            receipt.put("to_table_id", to.tableId)
            receipt.put("to_version", to.version)
            receipt.put("deleted_rows", deleted)
            if (unproved.nonEmpty) {
              val versions = receipt.putArray("ambiguous_overwrites")
              unproved.foreach(versions.add)
            }
            val token = sha256Utf8(
              json.writeValueAsString(
                Seq(
                  meta.properties(MvMetadata.TargetDeltaTableIdKey),
                  sha256Utf8(meta.properties(Property)),
                  to.dataPath,
                  receipt.toString
                ).asJava
              )
            )
            receipt.put("acceptance", token)
            if (!accept(token)) {
              profile.recordNow("delta_input_reset_refused", receipt.toString)
              throw new DeltaSourceChanges.DestructiveReset(
                view,
                name,
                reset.operation,
                reset.version,
                from.tableId,
                from.version,
                to.tableId,
                to.version,
                deleted,
                token,
                unproved
              )
            }
            approvals += name -> receipt
          }
        }
      }
    }
    ResetCheck(plans.result(), approvals.result())
  }

  /** The columns of an input its view compares rows on: a skipping input's retained columns, or the columns an exact
    * input's view reads.
    */
  private def comparedColumns(p: Point): Seq[String] =
    if (p.rule.policy.skip) p.rule.columns
    else SourceColumns.readOnly(p.source.schema, p.rule.read).fieldNames.toSeq

  /** How a refresh reads a table replacement of an unmanaged input with `rule` and `schema`: as the exact difference
    * of its rows, or by rebuilding the view from its inputs' snapshots. `recomputed` is a snapshot input of a view
    * that recomputes its clock window at each refresh, which rebuilds.
    */
  private def onReplace(spark: SparkSession, rule: Rule, schema: StructType, recomputed: Boolean): String = {
    val columns =
      if (rule.policy.skip) rule.columns else SourceColumns.readOnly(schema, rule.read).fieldNames.toSeq
    val comparable = columns.forall(c => schema.find(_.name == c).forall(f => setComparable(f.dataType)))
    if (FeatureGate.replacementDiffEnabled(spark) && !recomputed && comparable) "snapshot_diff" else "rebuild"
  }

  private[commands] def setComparable(dataType: DataType): Boolean = SourceVersionDelta.setComparable(dataType)

  /** `after` less `before` as change rows in `schema`, with `_change_type` `delete` for each row of `before` that
    * `after` no longer has and `insert` for each row `after` adds, counting duplicates. Only `columns` are compared,
    * and floating-point values by their bits; the other columns are NULL in every change row.
    */
  private def snapshotDiff(
      before: DataFrame,
      after: DataFrame,
      schema: StructType,
      columns: Seq[String]
  ): DataFrame = {
    def shaped(rows: DataFrame): DataFrame = {
      val present = rows.schema.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
      rows.select(schema.fields.toSeq.map { field =>
        if (columns.contains(field.name) && present(field.name.toLowerCase(java.util.Locale.ROOT)))
          col(quote(field.name)).cast(field.dataType).as(field.name, field.metadata)
        else lit(null).cast(field.dataType).as(field.name, field.metadata)
      }: _*)
    }
    val (was, now) = (shaped(before), shaped(after))
    FloatingPointBits
      .exceptAll(was, now)
      .withColumn("_change_type", lit("delete"))
      .unionByName(FloatingPointBits.exceptAll(now, was).withColumn("_change_type", lit("insert")))
  }

  /** Why rebuilding from the captured input snapshots would not reproduce this subscription, if it would not. */
  private[commands] def rebuildRefusal(
      spark: SparkSession,
      meta: MvMetadata,
      target: Snapshot,
      query: LogicalPlan,
      captured: Captured,
      program: ClockedCdf.Program,
      winner: Option[String],
      checkWinner: Option[Captured => Unit],
      provenExact: Boolean,
      superseded: Option[String] = None
  ): Option[String] = {
    val view = MvCommandHelper.metaName(meta.name)
    val rules = rulesFor(
      query,
      readCut(meta.properties(Property)).get("sources").elements().asScala.toVector,
      recordedReads(meta, query)
    )
    if (program.usesRanges) Some("the refresh plan has range state")
    else if (winner.nonEmpty || checkWinner.nonEmpty || provenExact)
      Some("the refresh requires winner or exact-input proofs")
    else if (!captured.sources.forall(_.tracked)) Some("an input is not tracked")
    else if (captured.sources.exists(s => rules(s.name).policy.skip && !recuttable(rules(s.name), s.schema)))
      Some("an input that skips change commits cannot be read from its snapshot")
    else if (rules.values.exists(_.managed)) Some("an input is managed")
    else if (
      RetainedDeltaRows
        .pending(spark, view)
        .exists(intent =>
          !superseded.contains(intent) && !DeltaInputRefresh.unwrittenPriorIntent(meta, target, program, intent)
        )
    ) Some("a retained-state write is pending")
    else None
  }

  /** Why every refresh of `meta`'s view, which reads Delta inputs by subscription, refuses until ALTER MATERIALIZED
    * VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT re-cuts its inputs, as its refresh checks each input from the version
    * its cut records: files that the interval's accepted commits wrote are gone, as after OPTIMIZE and VACUUM, its log
    * was cleaned, the files of a change commit a skipping input skipped are gone, or a skipping input's compensation
    * was changed. Anything else is left to the refresh to report.
    */
  def resumeReason(spark: SparkSession, meta: MvMetadata): Option[String] =
    Try {
      val view = MvCommandHelper.metaName(meta.name)
      val reasons = readCut(meta.properties(Property)).get("sources").elements().asScala.flatMap { node =>
        val name    = node.path("name").asText()
        val version = node.path("version").asLong(-1L)
        val skip    = node.path("skip_change_commits").asBoolean(false)
        val log     = DeltaLog.forTable(spark, new Path(node.path("path").asText()))
        val end     = log.update().version
        val gap =
          if (version < 0L || version >= end) scala.util.Success(None)
          else
            Try(
              Some(
                DeltaSourceChanges.plan(
                  log,
                  node.path("table_id").asText(),
                  version,
                  end,
                  node.path("change_feed_mode").asText(),
                  skip,
                  node.path("managed").asBoolean(false)
                )
              )
            )
        gap match {
          case scala.util.Failure(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
            Some(s"input $name lost history after version $version")
          case scala.util.Failure(_) => None
          case scala.util.Success(plan) =>
            if (SkippedCompensation.recorded(node).exists(!SkippedCompensation.readable(spark, _, view)))
              Some(s"the compensation of input $name was changed")
            else
              plan
                .filter(_ => skip)
                .map(_.readableSkipped._2)
                .filter(_.nonEmpty)
                .map(unread => s"input $name skipped change commits whose files are gone: ${unread.mkString(", ")}")
        }
      }
      if (reasons.hasNext) Some(reasons.next()) else None
    }.toOption.flatten

  /** Implicit re-cuts need an unchanged accepted-input cut and either its retained copy for an unreadable gap or a
    * provably append-only readable gap.
    */
  def canImplicitlyRebaseline(spark: SparkSession, meta: MvMetadata): Boolean = {
    val view    = MvCommandHelper.metaName(meta.name)
    val entries = readCut(meta.properties(Property)).path("sources").elements().asScala.toVector
    val skipped = entries.filter(_.path("skip_change_commits").asBoolean(false))
    skipped.isEmpty || skipped.forall { entry =>
      val start      = entry.path("version").asLong(-1L)
      val targetOnly = entry.path("resumed").path("accepted_rows").asText() == "target_state"
      val hadSkips   = entry.path("skipped_commits").asLong(0L) > 0L
      val retained = Try {
        if (
          !entry.path("history_id").isTextual || !entry.path("history_version").isIntegralNumber ||
          !entry.path("history_sha256").isTextual
        ) false
        else {
          val head = RetainedDeltaRows.Head(
            entry.get("history_id").asText(),
            entry.get("history_version").asLong(),
            entry.get("history_sha256").asText()
          )
          RetainedDeltaRows.recordedIdentity(spark, view, head).nonEmpty
        }
      }.getOrElse(false)
      def plan(verify: Boolean): DeltaSourceChanges.Plan = {
        val log = DeltaLog.forTable(spark, new Path(entry.path("path").asText()))
        DeltaSourceChanges.plan(
          log,
          entry.path("table_id").asText(),
          start,
          log.update().version,
          entry.path("change_feed_mode").asText(),
          skip = true,
          managed = entry.path("managed").asBoolean(false),
          verify = verify
        )
      }
      if (start < 0L || targetOnly) false
      else if (retained) {
        val log         = DeltaLog.forTable(spark, new Path(entry.path("path").asText()))
        val verifiedGap = Try(plan(verify = true)).failed.toOption.exists(CdfChangeAvailability.isChangeDataUnavailable)
        val baselineReadable =
          Try(StatementSnapshots.version(log, start).metadata.id).toOption.contains(entry.path("table_id").asText())
        val commitsUnreadable =
          Try(log.getChanges(start + 1L, failOnDataLoss = true).map(_._1).toVector).failed.toOption
            .exists(CdfChangeAvailability.isChangeDataUnavailable)
        verifiedGap && (baselineReadable || commitsUnreadable)
      } else if (hadSkips) false
      else Try(plan(verify = false).provablyAppendOnly).getOrElse(false)
    }
  }

  /** Whether a skipping input can be read from its snapshot and a compensation for the commits it skipped. */
  private def recuttable(rule: Rule, schema: StructType): Boolean =
    !rule.managed && rule.projection.exists(p => SkippedCompensation.supports(p.schema(schema)))

  /** A skipping input re-cut at its current snapshot, and what the re-cut kept of its accepted rows. */
  private final case class Recut(point: Point, kept: Option[ObjectNode])

  // Across a feed toggle, prove the skipped interval from the log without relaxing other read-contract checks.
  private def skipGapPlan(log: DeltaLog, mode: String, view: String, source: String)(
      plan: String => DeltaSourceChanges.Plan
  ): (DeltaSourceChanges.Plan, Boolean) =
    try plan(mode) -> false
    catch {
      case change: DeltaSourceChanges.ReadContractChange if mode == "cdf" && changeFeedToggled(log, change.version) =>
        if (!CdfChangePropagation.logHasCdf(log)) throw disabled(log, source, Some(view), "retry the refresh")
        try plan("log") -> true
        catch {
          case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
            throw unprovenFeedGap(view, source, historyDetail(missing))
        }
    }

  private def unprovenFeedGap(view: String, source: String, why: String): OpenIvmInputRebaselineRequiredException =
    new OpenIvmInputRebaselineRequiredException(
      view,
      s"Materialized view $view cannot reconstruct input $source across its change feed gap: $why. " +
        "Restore the missing Delta history or retained input state and retry. No source cursor or target rows were advanced."
    )

  /** The skipping input `old` re-cut at `source`, its current snapshot. Its compensation carries forward, with that of
    * every change commit it skipped since `old` whose files remain, so it reads the rows it accepted without reading a
    * file it appended. A copy of the input becomes such a compensation exactly where the files of every append since it
    * remain. A resume refuses what cannot carry forward exactly: a skipped commit whose files are gone, a modified
    * compensation, or a copy whose later appends are gone. It never guesses which rows to accept.
    */
  private def recut(
      spark: SparkSession,
      meta: MvMetadata,
      view: String,
      location: String,
      old: Point,
      log: DeltaLog,
      source: Source,
      clock: Long,
      resume: Boolean
  ): Either[String, Recut] = {
    val name = source.name
    val gap =
      if (old.source.version == source.version) None
      else
        Some(Try {
          skipGapPlan(log, old.rule.policy.mode, view, name) { mode =>
            DeltaSourceChanges.plan(
              log,
              old.source.tableId,
              old.source.version,
              source.version,
              mode,
              skip = true,
              managed = false,
              old.rule.read,
              verify = false,
              allowMissingSkipBaseline = resume && mode == old.rule.policy.mode
            )
          }
        })
    val (readable, unread, unreadCount, acceptedCommits, unknownGap) = gap match {
      case Some(Success((plan, _))) =>
        val (readable, skipped) = plan.readableSkipped
        val accepted            = plan.accepted.map { case (from, to) => to - from + 1L }.sum
        (Some(readable), skipped, skipped.size.toLong, accepted, false)
      case Some(Failure(failure)) if resume && CdfChangeAvailability.isChangeDataUnavailable(failure) =>
        val expected = (old.source.version + 1L to source.version).toVector
        val present = Try(log.getChanges(old.source.version + 1L, failOnDataLoss = false).map(_._1).toVector)
          .getOrElse(Vector.empty)
        val versions = expected.filterNot(present.contains)
        if (versions.isEmpty) throw failure
        (None, versions.take(100), versions.size.toLong, 0L, true)
      case Some(Failure(failure)) => throw failure
      case None                   => (None: Option[DeltaSourceChanges.Plan], Vector.empty[Long], 0L, 0L, false)
    }
    val kept = json.createObjectNode().put("from_version", old.source.version)
    kept.put("accepted_commits", acceptedCommits)
    kept.put("unread_skipped_commits", unreadCount)
    val unreadVersions = kept.putArray("unread_skipped_versions")
    unread.take(100).foreach(v => unreadVersions.add(v))
    def carried(base: Point, accepted: String): Either[String, Recut] = {
      kept.put("accepted_rows", accepted)
      val point =
        base.copy(source = source).compensated(spark, view, location, readable, None, None, clock)
      Right(Recut(point, Some(kept)))
    }
    def loses(reason: String): Either[String, Recut] =
      if (!resume) Left(reason)
      else
        throw new OpenIvmInputRebaselineRequiredException(
          view,
          s"Materialized view $view cannot resume its inputs from their current snapshots exactly: $reason. Nothing " +
            s"was modified. No source cursor or target rows were advanced. Restore the missing Delta history and retry, or " +
            s"${OpenIvmInputRebaselineRequiredException.rebaselineRemedy(view)}. ${MaterializedDropPolicy.warning(spark, meta)}"
        )
    def mergedCopy(reason: String, useRetained: Boolean = true): Either[String, Recut] = {
      if (gap.exists(_.toOption.exists(_._2))) throw unprovenFeedGap(view, name, reason)
      else if (!resume) Left(reason)
      else {
        val accepted = Try {
          val rows =
            if (useRetained) old.retained(spark, view).map(_._2()).getOrElse(old.acceptedRows(spark))
            else old.acceptedRows(spark)
          old.rule.projection.get.select(rows)
        }
        accepted match {
          case Success(rows) =>
            kept.put("accepted_rows", "merged_copy")
            val point = old.copy(source = source, compensation = None).migrated(spark, location, rows, merge = true)
            Right(Recut(point, Some(kept)))
          case Failure(cause) =>
            val detail =
              if (unknownGap && old.head.isEmpty && old.compensation.isEmpty)
                s"$reason; no retained input copy is available to reconstruct the accepted rows ($cause)"
              else s"$reason; previously accepted rows cannot be reconstructed ($cause)"
            loses(detail)
        }
      }
    }
    val mergeSnapshot = unknownGap || unread.nonEmpty
    if (old.snapshot) {
      val intact = old.compensation.forall(SkippedCompensation.readable(spark, _, view))
      if (unknownGap)
        mergedCopy(
          s"input $name has an unreadable Delta version range (${old.source.version},${source.version}]",
          useRetained = intact
        )
      else if (!intact || mergeSnapshot) {
        val reason =
          if (!intact) s"the compensation of input $name was modified"
          else if (unknownGap)
            s"input $name has an unreadable Delta version range (${old.source.version},${source.version}]"
          else
            s"input $name skipped change commits whose files are gone in Delta versions ${unread.mkString(", ")}"
        mergedCopy(reason, useRetained = intact)
      } else carried(old, "compensated_snapshot")
    } else {
      val projection = old.rule.projection.get
      // What the copy accepted: its rows, or the snapshot of the last reset since it, and every append after them.
      val exact = Try {
        readable.foreach(_.verifyFeedFiles())
        val base = readable.flatMap(_.overwrites.lastOption).map(_.version) match {
          case Some(version) =>
            DeltaSourceChanges.verifyFiles(log, StatementSnapshots.version(log, version).allFiles.collect().toSeq)
            CdfCreateSnapshots.readSnapshot(spark, source.copy(version = version))
          case None => old.retained(spark, view).get._2()
        }
        readable
          .filter(_.accepted.nonEmpty)
          .map(plan => projection.select(acceptedInserts(plan.read(spark, byteExact = true))))
          .foldLeft(projection.select(base))(_.unionByName(_))
      }
      if (unknownGap)
        mergedCopy(s"input $name has an unreadable Delta version range (${old.source.version},${source.version}]")
      else if (mergeSnapshot)
        mergedCopy(s"input $name has an unreadable gap since version ${old.source.version}")
      else
        exact match {
          case scala.util.Success(accepted) =>
            kept.put("accepted_rows", "migrated_copy")
            val point = old.copy(source = source).migrated(spark, location, accepted)
            Right(Recut(point, Some(kept)))
          case scala.util.Failure(cause) =>
            mergedCopy(
              s"input $name keeps a copy whose appends since version ${old.source.version} are unreadable ($cause)"
            )
        }
    }
  }

  private final case class FreshBaseline(missingSkipped: Vector[Long], earliestCommit: Option[Long])

  private def rebuildFromCurrentSnapshots(
      spark: SparkSession,
      meta: MvMetadata,
      target: Snapshot,
      query: LogicalPlan,
      captured: Captured,
      previousClock: Option[Long],
      state: JsonNode,
      entries: Seq[JsonNode],
      intervals: Seq[CdfChangeBatch],
      program: ClockedCdf.Program,
      winner: Option[String],
      checkWinner: Option[Captured => Unit],
      provenExact: Boolean,
      superseded: Option[String] = None,
      resume: Boolean = false,
      fresh: Option[FreshBaseline] = None
  ): Either[String, Cut] = {
    val view = MvCommandHelper.metaName(meta.name)
    requireHistory(view, meta.properties(Property))
    val rules = rulesFor(query, entries, recordedReads(meta, query))
    val unsupported =
      rebuildRefusal(spark, meta, target, query, captured, program, winner, checkWinner, provenExact, superseded)

    unsupported match {
      case Some(reason) if !resume => Left(reason)
      case _ =>
        val unavailable = captured.sources.iterator
          .flatMap { source =>
            try {
              val log      = captured.verifiedLog(spark, source)
              val snapshot = StatementSnapshots.version(log, source.version)
              require(
                snapshot.version == source.version && snapshot.metadata.id == source.tableId,
                s"Delta input ${source.name} changed identity at ${source.version}"
              )
              DeltaSourceChanges.verifyFiles(log, snapshot.allFiles.collect().toSeq)
              None
            } catch {
              case missing: FileNotFoundException =>
                Some(
                  s"the captured snapshot for input ${source.name} at version ${source.version} is incomplete: " +
                    Option(missing.getMessage).getOrElse(missing.toString)
                )
            }
          }
          .take(1)
          .toSeq
          .headOption

        unavailable match {
          case Some(reason) => Left(reason)
          case None         =>
            // Recompute the clocked result from one pinned cut, never from an incomplete signed interval. A skipping
            // input keeps the rows it accepted: its snapshot there, compensated for the commits it skipped.
            lazy val published = vector(
              spark,
              view,
              query,
              captured
                .atVersions(entries.map(e => e.get("name").asText() -> e.get("version").asLong()).toMap)
                .withTableIds(recordedIds(entries)),
              entries,
              winner,
              provenExact,
              recordedReads(meta, query)
            ).map(p => p.name -> p).toMap
            val clock = DateTimeUtils.instantToMicros(program.now)
            // A re-cut carries forward only the rows each skipping input kept, so a clock that could select rows below
            // a floor they rely on refuses before any input is re-cut.
            val recuts = captured.sources.sortBy(_.name).map { source =>
              val rule = rules(source.name)
              try {
                if (rule.policy.skip) published(source.name).requireCovered(view, clock)
                if (fresh.nonEmpty) {
                  val old = published(source.name)
                  old.compensation.foreach(SkippedCompensation.verify(spark, _, view))
                  val evidence = json.createObjectNode().put("from_version", old.source.version)
                  evidence.put("accepted_rows", "fresh_snapshot")
                  fresh.get.earliestCommit match {
                    case Some(first) => evidence.put("first_readable_commit", first)
                    case None =>
                      evidence.put("unread_skipped_commits", fresh.get.missingSkipped.size)
                      val versions = evidence.putArray("unread_skipped_versions")
                      fresh.get.missingSkipped.take(100).foreach(v => versions.add(v))
                  }
                  Right(Recut(Point(source, rule, source.version, None, snapshot = true), Some(evidence)))
                } else if (!rule.policy.skip) Right(Recut(Point(source, rule, source.version, None), None))
                else
                  recut(
                    spark,
                    meta,
                    view,
                    meta.location,
                    published(source.name),
                    captured.verifiedLog(spark, source),
                    source,
                    clock,
                    resume
                  )
              } catch {
                case refusal: OpenIvmInputRebaselineRequiredException => throw refusal
                case NonFatal(failure) if resume && CdfChangeAvailability.isChangeDataUnavailable(failure) =>
                  val from = entries
                    .find(entry => entry.get("name").asText() == source.name)
                    .map(_.get("version").asLong())
                    .getOrElse(source.version)
                  throw new OpenIvmInputRebaselineRequiredException(
                    view,
                    s"Materialized view $view cannot resume input ${source.name} from Delta version $from through " +
                      s"${source.version} because the skipped change history is no longer readable: " +
                      s"${Option(failure.getMessage).getOrElse(failure.toString)}. No source cursor or target rows " +
                      s"were advanced. Restore the missing Delta history and retry, or " +
                      s"${OpenIvmInputRebaselineRequiredException
                          .rebaselineRemedy(view)}. ${MaterializedDropPolicy.warning(spark, meta)}"
                  )
              }
            }
            recuts.collectFirst { case Left(reason) => reason } match {
              case Some(reason) => Left(reason)
              case None =>
                val points         = recuts.collect { case Right(cut) => cut }
                val preserveTarget = points.exists(_.kept.exists(_.path("accepted_rows").asText() == "target_state"))
                val next           = json.createObjectNode()
                next.put("definition", state.get("definition").asText())
                previousClock.fold(next.putNull("previous_clock_micros"))(next.put("previous_clock_micros", _))
                val array = next.putArray("sources")
                val fed   = !program.plan.isInstanceOf[ClockWindow.Recompute]
                points.foreach { cut =>
                  val node = cut.point.entry(view, cut.point.source.version, None, fed = fed)
                  cut.kept.filter(_ => resume || fresh.nonEmpty).foreach(node.set[JsonNode]("resumed", _))
                  array.add(node)
                }
                if (points.exists(_.point.snapshot)) {
                  val (generations, bytes) = SkippedCompensation.live(spark, meta.location)
                  next.putObject("skipped_compensation").put("generations", generations).put("bytes", bytes)
                }
                val cut = Cut(
                  captured.withInputs(points.flatMap(_.point.retained(spark, view)).toMap),
                  intervals,
                  Seq.empty,
                  Map.empty,
                  insertOnly = false,
                  overwrite = !preserveTarget,
                  skipped = preserveTarget,
                  encoded = cutJson.writeValueAsString(next),
                  originalTables = Set.empty,
                  reconcileOwners = false,
                  recoveryReason =
                    Some(if (resume || fresh.nonEmpty) DeltaInputRefresh.Resumed else "delta_input_history_rebuilt"),
                  preserveTarget = preserveTarget
                )
                if (unsupported.nonEmpty && !preserveTarget) Left(unsupported.get) else Right(cut)
            }
        }
    }
  }

  private[commands] def missingHistoryFailure(
      view: String,
      encoded: String,
      source: String,
      interval: Option[CdfChangeBatch],
      cause: Throwable,
      recovery: String
  ): Exception = {
    val entries = readCut(encoded).get("sources").elements().asScala
    val entry = entries.find(_.path("name").asText() == source).getOrElse {
      throw new IllegalStateException(s"Delta input $source is missing from its recorded vector", cause)
    }
    interval match {
      case Some(batch) =>
        MissingHistory(
          view,
          source,
          entry.path("change_feed_mode").asText(),
          batch.startVersionExclusive,
          batch.endVersionInclusive,
          cause,
          entry.path("skip_change_commits").asBoolean(false)
        ).failure(recovery)
      case None =>
        val skip = entry.path("skip_change_commits").asBoolean(false)
        val advice =
          if (skip) skipRecoveryAdvice(view, source, autoMayProve = false)
          else s"$recovery ${OpenIvmInputRebaselineRequiredException.resumeAdvice(view)}"
        val missing = new MissingDeltaInputHistoryException(
          s"Delta input baseline snapshot is unavailable for materialized view '$view', input '$source', " +
            s"mode '${entry.path("change_feed_mode").asText()}', version ${entry.path("version").asLong()}: " +
            s"${historyDetail(cause)}. $advice " +
            "No source cursor or target rows were advanced.",
          cause
        )
        if (!skip) missing else skippedHistoryFailure(view, missing)
    }
  }

  private[commands] def freshAfterExpiredSkip(
      spark: SparkSession,
      meta: MvMetadata,
      target: Snapshot,
      query: LogicalPlan,
      captured: Captured,
      previousClock: Option[Long],
      program: ClockedCdf.Program,
      winner: Option[String],
      checkWinner: Option[Captured => Unit],
      provenExact: Boolean
  ): Option[Cut] = {
    val state   = readCut(meta.properties(Property))
    val entries = state.get("sources").elements().asScala.toVector
    for {
      entry <- entries.headOption if entries.size == 1 && captured.sources.size == 1
      source = captured.sources.head
      if source.name == entry.path("name").asText() && source.tableId == entry.path("table_id").asText()
      if SnapshotSources(entry.path("accepted_source").asText()) && entry.path("skip_change_commits").asBoolean() &&
        !entry.has("retained_floor") && !entry.path("managed").asBoolean()
      start = entry.path("version").asLong(-1L) if start >= 0L && start < source.version
      log   = captured.verifiedLog(spark, source)
      first = log.getChanges(0L, failOnDataLoss = false).map(_._1).take(1).toList.headOption
      reason <- first.filter(_ > start + 1L).map(v => FreshBaseline(Vector.empty, Some(v))).orElse {
        val plan = DeltaSourceChanges.plan(
          log,
          source.tableId,
          start,
          source.version,
          entry.path("change_feed_mode").asText(),
          skip = true,
          managed = false,
          readColumns = recordedReads(meta, query).get(source.name),
          verify = false,
          allowMissingSkipBaseline = true
        )
        Option(plan)
          .filter(_.overwrites.isEmpty)
          .map(_.missingSkippedFiles)
          .filter(_.nonEmpty)
          .map(versions => FreshBaseline(versions, None))
      }
      cut <- rebuildFromCurrentSnapshots(
        spark,
        meta,
        target,
        query,
        captured,
        previousClock,
        state,
        entries,
        Seq(CdfChangeBatch(source.name, start, source.version)),
        program,
        winner,
        checkWinner,
        provenExact,
        fresh = Some(reason)
      ).toOption
    } yield cut
  }

  private[commands] def rebuildAfterUnavailablePrior(
      spark: SparkSession,
      meta: MvMetadata,
      target: Snapshot,
      query: LogicalPlan,
      captured: Captured,
      previousClock: Option[Long],
      intervals: Seq[CdfChangeBatch],
      program: ClockedCdf.Program,
      winner: Option[String],
      checkWinner: Option[Captured => Unit],
      provenExact: Boolean,
      superseded: Option[String] = None,
      resume: Boolean = false
  ): Either[String, Cut] = {
    val state   = readCut(meta.properties(Property))
    val entries = state.get("sources").elements().asScala.toVector
    rebuildFromCurrentSnapshots(
      spark,
      meta,
      target,
      query,
      captured,
      previousClock,
      state,
      entries,
      intervals,
      program,
      winner,
      checkWinner,
      provenExact,
      superseded,
      resume
    )
  }

  def collect(
      spark: SparkSession,
      meta: MvMetadata,
      analyzed: LogicalPlan,
      captured: Captured,
      previousClock: Option[Long],
      program: ClockedCdf.Program,
      target: Snapshot,
      winner: Option[String] = None,
      checkWinner: Option[Captured => Unit] = None,
      provenExact: Boolean = false,
      exactText: Boolean = false,
      staging: Option[AgedCdf] = None,
      checked: Map[String, DeltaSourceChanges.Plan] = Map.empty,
      resume: Boolean = false
  ): Cut = {
    val plan     = program.plan
    val view     = MvCommandHelper.metaName(meta.name)
    val state    = readCut(meta.properties(Property))
    val entries  = state.get("sources").elements().asScala.toVector
    val versions = meta.changeWatermarks.collect { case (s, ChangeWatermark.DeltaVersion(v)) => s -> v }
    require(versions.keySet == captured.versions.keySet, "Missing Delta input baseline")
    val ids = recordedIds(entries)
    val intervals = captured.sources.flatMap { source =>
      val start    = versions(source.name)
      val recorded = ids.getOrElse(source.name, source.tableId)
      require(
        source.tracked && start <= source.version &&
          CdfCreateSnapshots.trackedAtCreate(meta.properties, source.name, source.dataPath, recorded, start),
        s"Delta input ${source.name} changed identity or moved backwards"
      )
      if (start < source.version) Some(CdfChangeBatch(source.name, start, source.version))
      // Only a commit after the version the view last read can replace the table it read.
      else if (recorded == source.tableId) None
      else
        throw new DeltaSourceChanges.RecreatedTable(source.dataPath, start, recorded, source.tableId)
          .named(view, source.name, MaterializedDropPolicy.warning(spark, meta))
    }
    if (intervals.nonEmpty && entries.exists(_.path("resumed").path("accepted_rows").asText() == "target_state")) {
      throw new OpenIvmInputRebaselineRequiredException(
        view,
        s"Materialized view $view cannot apply new Delta input changes after RESUME preserved its target without " +
          "a provable accepted-input cut. No source cursor or target rows were advanced. Restore the missing Delta " +
          "history and retry, or recreate the materialized view from current snapshots with CREATE OR REPLACE."
      )
    }
    val prior = captured.before(intervals).withTableIds(ids)
    val clock = DateTimeUtils.instantToMicros(program.now)
    val recomputes = program.plan match {
      case _: ClockWindow.Recompute => true
      case _                        => false
    }
    val committedPoints =
      vector(spark, view, analyzed, prior, entries, winner, provenExact, recordedReads(meta, analyzed))
    val points =
      committedPoints.map { p =>
        // Rows below a raised floor are gone, and only the floor a capture froze can be released.
        p.raisedFloor.foreach(RetainedFloor.requireCovers(view, p.name, _, clock))
        if (!p.floorAfter(clock)) p
        else if (p.snapshot) {
          // A snapshot input holds no history to recapture: its compensation kept no rows below its frozen floor.
          p.rule.projection
            .flatMap(_.floor)
            .flatMap(_.micros)
            .foreach(RetainedFloor.requireCovers(view, p.name, _, clock))
          p
        } else {
          logWarning(
            s"[openivm-mv] view='$view' input='${p.name}': the refresh clock ${program.now} is too far behind the " +
              "frozen floor of its retained rows, so this refresh recaptures that input without a floor"
          )
          p.release(spark, view, clock)
        }
      }
    val signature       = state.get("definition").asText()
    val old             = points.map(p => p.name -> p).toMap
    lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
    val logs = captured.sources.map { s =>
      val log  = captured.verifiedLog(spark, s)
      val rule = old(s.name).rule
      // `verifiedLog` just read the log, so its snapshot is the current one.
      require(
        DeltaSourcePolicy.isManaged(log.unsafeVolatileSnapshot.metadata, s.tableId, maintained) == rule.managed,
        "Delta input ownership changed"
      )
      // A whole-table replacement is read from its snapshot, not the change data feed. One that turned the feed off
      // still resets an input that has no later change to read.
      def resetOnly = versions(s.name) < s.version && Try(
        DeltaSourceChanges.plan(
          log,
          old(s.name).source.tableId,
          versions(s.name),
          s.version,
          "log",
          rule.policy.skip,
          rule.managed,
          rule.read
        )
      ).toOption.exists(_.resetsOnly)
      if (rule.policy.mode == "cdf" && !CdfChangePropagation.logHasCdf(log) && !resetOnly) {
        if (rule.policy.skip) {
          val resume = OpenIvmInputRebaselineRequiredException.remedy(view)
          throw disabled(log, s.name, Some(view), s"retry the refresh or $resume with readable input history")
        }
        val next =
          rebuildRefusal(spark, meta, target, analyzed, captured, program, winner, checkWinner, provenExact) match {
            case Some(reason) =>
              s"DROP MATERIALIZED VIEW $view and CREATE it again: a refresh cannot rebuild it because $reason. ${MaterializedDropPolicy
                  .warning(spark, meta)}"
            case None if meta.refreshPolicy == RefreshPolicy.Auto =>
              "the next refresh rebuilds the view once from its inputs' current snapshots"
            case None =>
              OpenIvmInputRebaselineRequiredException.resumeAdvice(view).stripSuffix(".")
          }
        throw disabled(log, s.name, Some(view), next)
      }
      s.name -> log
    }.toMap
    def recover(missing: MissingHistory): Cut = {
      requireHistory(view, meta.properties(Property))
      val rebuilt =
        if (resume || meta.refreshPolicy != RefreshPolicy.Full)
          try
            rebuildFromCurrentSnapshots(
              spark,
              meta,
              target,
              analyzed,
              captured,
              previousClock,
              state,
              entries,
              intervals,
              program,
              winner,
              checkWinner,
              provenExact,
              resume = resume
            )
          catch {
            case NonFatal(failure) if CdfChangeAvailability.isChangeDataUnavailable(failure) =>
              Left(s"snapshot recovery could not read the skipped input history (${failure.getMessage})")
          }
        else
          Left(
            s"Automatic recovery was not attempted because refresh policy is ${meta.refreshPolicy.sql}."
          )
      rebuilt match {
        case Right(cut) => cut
        case Left(reason) =>
          val recovery =
            if (meta.refreshPolicy == RefreshPolicy.Auto)
              s"AUTO snapshot recovery was refused because $reason."
            else reason
          throw missing.failure(recovery)
      }
    }
    lazy val sampleFull = program.plan match {
      case sample: AnyRowsLimit =>
        sample.limit == 0 || StatementClockProjection
          .previousRows(spark, meta.copy(lastVersion = target.version))
          .count() == sample.limit
      case _ => false
    }
    val rewriteProjection = !resume && intervals.size == 1 && points.size == 1 &&
      !points.head.rule.policy.skip && !points.head.rule.managed && captured.readsOnlySnapshots &&
      program.proofQuery.isEmpty && checkWinner.isEmpty && (plan match {
        case p: CalendarProjection.Projection => p.static && !p.frozen.exists(_.isInstanceOf[Union])
        case _                                => false
      }) && {
        val batch = intervals.head
        val to    = captured.sources.head
        val log   = logs(batch.baseTable)
        to.tableId == points.head.source.tableId &&
        ReplacedInput.mostly(log, batch.startVersionExclusive, batch.endVersionInclusive, spark) &&
        // A DELETE followed by an append can give back the same bag.
        (!FeatureGate.netZeroReloadSkipEnabled(spark) ||
          !DeltaCommitClassifier.reloadShaped(log, batch.startVersionExclusive, batch.endVersionInclusive))
      }
    val canRetainProjection = !resume && plan.isInstanceOf[CalendarProjection.Projection] &&
      program.proofQuery.isEmpty && winner.isEmpty && checkWinner.isEmpty &&
      points.forall(p =>
        p.rule.policy.skip && p.rule.policy.mode == "log" && !p.rule.managed && p.snapshot &&
          p.projectionSeed.nonEmpty
      )
    val changes =
      try {
        if (program.proofQuery.nonEmpty) {
          prior.sources.filterNot(source => resume && old(source.name).rule.policy.skip).foreach { source =>
            try {
              val log      = logs(source.name)
              val snapshot = StatementSnapshots.version(log, source.version)
              require(
                snapshot.version == source.version && snapshot.metadata.id == source.tableId,
                s"Delta input ${source.name} changed identity at ${source.version}"
              )
              DeltaSourceChanges.verifyFiles(log, snapshot.allFiles.collect().toSeq)
            } catch {
              case missing: FileNotFoundException =>
                intervals.find(_.baseTable == source.name) match {
                  case Some(batch) =>
                    val policy = old(source.name).rule.policy
                    throw MissingHistory(
                      view,
                      source.name,
                      policy.mode,
                      batch.startVersionExclusive,
                      batch.endVersionInclusive,
                      missing,
                      policy.skip
                    )
                  case None =>
                    throw new IllegalStateException(
                      s"Delta input baseline snapshot is unavailable for materialized view '$view', " +
                        s"input '${source.name}', mode '${old(source.name).rule.policy.mode}', " +
                        s"version ${source.version}: ${historyDetail(missing)}. " +
                        s"No source cursor or target rows were advanced. ${OpenIvmInputRebaselineRequiredException
                            .resumeAdvice(view)}",
                      missing
                    ) with InputRebaselineRequired
                }
            }
          }
        }
        intervals.map { b =>
          val p      = old(b.baseTable)
          val policy = p.rule.policy
          val change =
            try {
              def inspect(verify: Boolean) =
                DeltaSourceChanges.plan(
                  logs(b.baseTable),
                  p.source.tableId,
                  b.startVersionExclusive,
                  b.endVersionInclusive,
                  policy.mode,
                  policy.skip,
                  p.rule.managed,
                  p.rule.read,
                  verify = verify,
                  allowMissingSkipBaseline = resume
                )
              def needsFiles(actions: DeltaSourceChanges.Plan): Boolean =
                actions.overwrites.nonEmpty || (actions.accepted.nonEmpty && !actions.insertOnly) || !sampleFull
              checked.get(b.baseTable) match {
                case Some(actions) if rewriteProjection || canRetainProjection => actions
                case Some(actions)                                             =>
                  // The reset review already verified a reset, but not an ordinary interval.
                  if (actions.overwrites.isEmpty && needsFiles(actions)) actions.verifyFeedFiles()
                  actions
                case None if rewriteProjection || canRetainProjection => inspect(verify = false)
                case None if !sampleFull                              => inspect(verify = true)
                case None =>
                  val actions = inspect(verify = false)
                  if (needsFiles(actions)) inspect(verify = true) else actions
              }
            } catch {
              // Never read across it: commits made while the feed was off have no change data.
              case change: DeltaSourceChanges.ReadContractChange
                  if changeFeedToggled(logs(b.baseTable), change.version) =>
                throw MissingHistory(
                  view,
                  b.baseTable,
                  policy.mode,
                  b.startVersionExclusive,
                  b.endVersionInclusive,
                  new ChangeFeedGap(change.version),
                  policy.skip
                )
              // Log cleanup removes commit files the subscription has not read; Delta's change reader then reports a
              // data loss instead of a missing file (#313).
              case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
                throw MissingHistory(
                  view,
                  b.baseTable,
                  policy.mode,
                  b.startVersionExclusive,
                  b.endVersionInclusive,
                  cleanedHistory(logs(b.baseTable), b.startVersionExclusive, missing),
                  policy.skip
                )
            }
          b.baseTable -> change
        }.toMap
      } catch {
        case missing: MissingHistory => return recover(missing)
      }
    if (resume) changes.foreach { case (name, change) =>
      if (old(name).rule.policy.skip) {
        val unread = change.readableSkipped._2
        if (unread.nonEmpty)
          throw new OpenIvmInputRebaselineRequiredException(
            view,
            s"Materialized view $view cannot resume input $name because skipped Delta changes are not readable at " +
              s"versions ${unread.mkString(", ")}. Restore the missing Delta history and retry. No source cursor " +
              "or target rows were advanced."
          )
      }
    }
    CommandConcurrencyInjection.maybePauseAfterRefreshCollect()
    if (rewriteProjection) {
      val before = points.head
      val source = captured.sources.head
      val log    = logs(source.name)
      val head   = StatementSnapshots.at(log, source.version)
      val files = LockedDeltaScan
        .committedFiles(head, spark.sessionState.conf, whole = true)
        .getOrElse(head.allFiles.collect().toSeq)
      DeltaSourceChanges.verifyFiles(log, files)
      val change = changes(source.name)
      val current =
        before.copy(source = source, baseline = change.overwrites.lastOption.fold(before.baseline)(_.version))
      val report = json.createObjectNode().put("definition", signature)
      previousClock.fold(report.putNull("previous_clock_micros"))(report.put("previous_clock_micros", _))
      report.putArray("sources").add(current.entry(view, before.source.version, Some(change)))
      return Cut(
        captured,
        intervals,
        Nil,
        Map.empty,
        insertOnly = false,
        overwrite = change.overwrites.nonEmpty,
        skipped = false,
        cutJson.writeValueAsString(report),
        Set.empty,
        reconcileOwners = false,
        projectionOverwrite = true
      )
    }
    program.plan match {
      case bounded: AnyRowsLimit =>
        require(!resume && points.size == 1 && captured.sources.size == 1, "Invalid bounded LIMIT cut")
        val p        = points.head
        val source   = captured.sources.head
        val change   = changes.get(p.name)
        val reset    = change.flatMap(_.overwrites.lastOption)
        val retained = p.rule.policy.skip
        require(!retained || p.held, "Unproven bounded retained LIMIT state")
        val appendOnly = change.forall(c => c.accepted.isEmpty || c.insertOnly)
        require(!retained || reset.nonEmpty || appendOnly, "Retained LIMIT received non-append images")
        val full = reset.isEmpty && appendOnly && sampleFull
        lazy val payload = {
          val c = change.get
          MvProjectionSource.project(
            c.read(spark, byteExact = true, collected = c.agedFeed),
            source.schema,
            Seq("_change_type"),
            MvProjectionSource.outputNames(spark, p.name)
          )
        }
        val needFeed = !full && reset.isEmpty && change.exists(_.accepted.nonEmpty) && bounded.limit != 0
        val feed     = if (needFeed) Map(p.name -> payload) else Map.empty[String, DataFrame]
        val current = p.copy(
          source = source,
          baseline = reset.fold(p.baseline)(_.version),
          since = if (retained) Some(reset.fold(p.since.get)(_.version)) else None
        )
        val report = json.createObjectNode().put("definition", signature)
        report.putNull("previous_clock_micros")
        report.putArray("sources").add(current.entry(view, p.source.version, change, fed = true))
        val cut =
          if (!retained) captured
          else
            captured.withInput(
              p.name,
              () =>
                reset match {
                  case None => throw new HistoryInView(view)
                  case Some(at) =>
                    val base = CdfCreateSnapshots.readSnapshot(spark, source.copy(version = at.version))
                    if (change.exists(_.accepted.nonEmpty)) base.unionByName(acceptedInserts(payload)) else base
                }
            )
        return Cut(
          cut,
          intervals,
          if (needFeed) intervals else Nil,
          feed,
          appendOnly,
          reset.nonEmpty,
          change.exists(_.skipped.nonEmpty),
          cutJson.writeValueAsString(report),
          Set.empty,
          reconcileOwners = false
        )
      case _ => ()
    }
    val now                            = captured.sources.map(s => s.name -> s).toMap
    def location(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")
    // The snapshot an exact input's view last read, while its log still holds it and every file it reads exists.
    def priorReadable(name: String, p: Point): Boolean =
      Try {
        val snapshot = StatementSnapshots.version(logs(name), p.source.version)
        snapshot.version == p.source.version && snapshot.metadata.id == p.source.tableId && {
          DeltaSourceChanges.verifyFiles(logs(name), snapshot.allFiles.collect().toSeq)
          true
        }
      }.getOrElse(false)
    def replaceable(name: String, change: DeltaSourceChanges.Plan): Boolean = {
      val p = old(name)
      FeatureGate.replacementDiffEnabled(spark) && !p.held && !p.rule.managed && !(p.snapshot && recomputes) &&
      !change.agedFeed && change.overwrites.forall(_.replacement) &&
      now.get(name).exists(s => location(s.dataPath) == location(p.source.dataPath)) &&
      comparedColumns(p).forall(c => p.source.schema.find(_.name == c).forall(f => setComparable(f.dataType))) &&
      // A snapshot input's earlier rows are its earlier snapshot, corrected by its compensation.
      (if (p.rule.policy.skip && !p.snapshot) p.head.nonEmpty else priorReadable(name, p))
    }
    // A table replaced in place, by CREATE OR REPLACE TABLE or REPLACE TABLE, is read as the exact difference between
    // the rows its view last read and the rows it reads now, so the view stays incremental. Any other reset, or a
    // replacement whose earlier rows are no longer readable, rebuilds the view from its inputs' snapshots.
    val resets = changes.collect { case (name, change) if change.overwrites.nonEmpty => name }.toSet
    if (resets.nonEmpty && points.exists(p => p.held && !resets(p.name))) throw new HistoryInView(view)
    val overwrite    = resets.nonEmpty && !resets.forall(name => replaceable(name, changes(name)))
    val replaced     = if (overwrite) Set.empty[String] else resets
    lazy val reads   = plan.beforeImagePlans
    lazy val ordered = reads.flatMap(orderedInputs).map(name => old(name).source.tableId).toSet
    val candidates = changes.filter { case (name, change) =>
      !overwrite && !replaced(name) && !old(name).rule.policy.skip && change.maintenance.nonEmpty && reads.nonEmpty
    }
    val (original, relocated) = candidates.partition { case (name, _) => ordered(old(name).source.tableId) }
    val originalTables        = original.keySet.map(name => old(name).source.tableId)
    val exactBefore           = relocated.map { case (name, change) => name -> change.beforeImageVersion }
    val targetHistory = canRetainProjection && !overwrite && replaced.isEmpty && originalTables.isEmpty &&
      changes.values.forall(c => c.overwrites.isEmpty && c.acceptedAppendFiles.nonEmpty) &&
      (points.exists(_.held) || changes.values.exists(c =>
        c.missingSkippedFiles.nonEmpty ||
          c.missingAppendFiles.exists(_.nonEmpty)
      ))
    if (targetHistory) {
      val proofs = points.flatMap(p => p.days.flatMap(_.advance(changes.get(p.name))).map(p.name -> _)).toMap
      val inputs = ClockedCdf.Inputs(
        spark,
        meta.copy(lastVersion = target.version),
        program.previous(meta.properties),
        captured,
        intervals,
        _ => throw new IllegalStateException("Retained projection owns its feed"),
        true,
        _ => false,
        calendarFeedTarget = Some(target)
      )
      val projection = plan.asInstanceOf[CalendarProjection.Projection]
      val instruction = if (projection.static && changes.values.forall(_.missingAppendFiles.exists(_.isEmpty))) {
        val feeds = changes.map { case (name, change) =>
          name -> MvProjectionSource.project(
            change.read(spark, byteExact = true),
            old(name).source.schema,
            Seq("_change_type"),
            MvProjectionSource.outputNames(spark, name)
          )
        }
        projection.retainedReadableChanges(
          inputs.copy(
            batches = intervals.filter(b => changes.get(b.baseTable).exists(_.accepted.nonEmpty)),
            read = b => feeds(b.baseTable)
          )
        )
      } else projection.retainedChanges(inputs, proofs, changes)
      instruction match {
        case None =>
          throw new OpenIvmInputRebaselineRequiredException(
            view,
            s"Cannot preserve the accepted bag of $view: retained day proof is missing, a skipped correction " +
              "overlaps an unread append or entering day, or accepted future rows are not held in the output. " +
              "Restore the missing input history and retry. No source cursor or target rows were advanced."
          )
        case Some(update) =>
          val published = points.map(p =>
            p.copy(
              source = now(p.name),
              head = None,
              snapshot = true,
              compensation = None,
              pruned = None,
              since = p.since.orElse(Some(p.source.version)),
              held = true
            )
          )
          val report = json.createObjectNode().put("definition", signature)
          previousClock.fold(report.putNull("previous_clock_micros"))(report.put("previous_clock_micros", _))
          val array = report.putArray("sources")
          published.foreach(p => array.add(p.entry(view, versions(p.name), changes.get(p.name), fed = true)))
          return Cut(
            captured.withInputs(published.flatMap(_.retained(spark, view)).toMap),
            intervals,
            Nil,
            Map.empty,
            true,
            false,
            changes.values.exists(_.skipped.nonEmpty),
            cutJson.writeValueAsString(report),
            Set.empty,
            reconcileOwners = false,
            retainedProjection = Some(update)
          )
      }
    }
    val retained = points.flatMap(_.retained(spark, view)).toMap
    // A rewrite can change the winner even with no signed rows. Use the
    // stored output as the prior only for a proved maintenance prefix.
    val compare   = original.collect { case (name, change) if change.retiresOriginalFiles => name }.toSet
    val reconcile = compare.nonEmpty && compare.forall(name => original(name).compactedBeforeImage)
    // A lookup's consumed version may be old even when the first change is
    // fresh. A maintenance-only peer can also appear in the prior plan.
    val needPrior = !overwrite && (reads.nonEmpty || plan.refreshType == RefreshTypeCode.GroupRecompute)
    val aged =
      try {
        changes.filter { case (name, change) =>
          val p = old(name)
          try {
            !(p.snapshot && recomputes) && !replaced(name) && (!overwrite || p.rule.policy.skip) && (change.agedFeed ||
              (needPrior && !p.rule.policy.skip && change.pastRetention(exactBefore.getOrElse(name, p.source.version))))
          } catch {
            case NonFatal(failure) if CdfChangeAvailability.isChangeDataUnavailable(failure) =>
              throw MissingHistory(
                view,
                name,
                p.rule.policy.mode,
                p.source.version,
                captured.versions(name),
                failure,
                p.rule.policy.skip
              )
          }
        }.keySet
      } catch {
        case missing: MissingHistory => return recover(missing)
      }
    lazy val proof = staging.getOrElse(throw new IllegalStateException("Missing aged input staging scope"))
    if (needPrior) aged.filterNot(name => old(name).rule.policy.skip).foreach { name =>
      proof.register(logs(name), old(name).source.tableId, name)
    }
    // After a proved reset only skipping inputs need their accepted rows. A snapshot point of a view that recomputes
    // its clock window reads its snapshot, so it needs no feed: a commit that appended to it only marks its interval
    // active. A replaced exact input's difference already holds the rows accepted after its replacement.
    def appended(name: String, change: DeltaSourceChanges.Plan): Boolean =
      change.accepted.nonEmpty && (!overwrite || old(name).rule.policy.skip)
    val feeds = changes.collect {
      case (name, change)
          if compare(name) ||
            (appended(name, change) && !(old(name).snapshot && recomputes) &&
              (old(name).rule.policy.skip || !replaced(name))) =>
        val p = old(name)
        // A retained copy must use the same decoder as Point.accepted when replaying its history.
        val byteExact = p.rawAppends || exactText || p.snapshot
        try {
          val rows = MvProjectionSource.project(
            change.read(spark, byteExact = byteExact, collected = aged(name)),
            p.source.schema,
            Seq("_change_type"),
            MvProjectionSource.outputNames(spark, name)
          )
          val feed = if (aged(name)) {
            val detached = proof.detach(rows)
            change.verifyFeedFiles()
            detached
          } else rows
          name -> feed
        } catch {
          case NonFatal(failure) if CdfChangeAvailability.isChangeDataUnavailable(failure) =>
            val interval = intervals.find(_.baseTable == name).get
            throw MissingHistory(
              view,
              name,
              p.rule.policy.mode,
              interval.startVersionExclusive,
              interval.endVersionInclusive,
              failure,
              p.rule.policy.skip
            ).failure("History disappeared during refresh.")
        }
    }
    // Each replaced input's difference, read once: its rows are the input's feed, counted for its evidence.
    val replacements = replaced.toSeq.sorted.map { name =>
      val p  = old(name)
      val to = now(name)
      val (prior, before, after, columns) =
        if (p.rule.policy.skip) skippingDifference(spark, p, to, changes(name), retained.get(name), feeds(name))
        else
          (
            "snapshot",
            CdfCreateSnapshots.readSnapshot(spark, p.source),
            CdfCreateSnapshots.readSnapshot(spark, to),
            comparedColumns(p)
          )
      val feed = MvProjectionSource
        .project(
          snapshotDiff(before, after, p.source.schema, columns),
          p.source.schema,
          Seq("_change_type"),
          MvProjectionSource.outputNames(spark, name)
        )
        .localCheckpoint(eager = true)
      val counts = feed.groupBy("_change_type").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
      name -> Replacement(
        p.source,
        to,
        prior,
        after,
        feed,
        counts.getOrElse("delete", 0L),
        counts.getOrElse("insert", 0L)
      )
    }.toMap
    val signed = feeds -- replaced ++ replacements.collect { case (name, r) if r.changed => name -> r.feed }
    val active = intervals.filter { b =>
      signed.contains(b.baseTable) || (old(b.baseTable).snapshot && changes
        .get(b.baseTable)
        .exists(appended(b.baseTable, _)))
    }
    val retracting = active.iterator
      .map(_.baseTable)
      .filterNot { name =>
        replacements.get(name).fold(changes(name).insertOnly)(_.deleted == 0L)
      }
      .toSet
    val insertOnly = active.nonEmpty && retracting.isEmpty
    val agedPrior  = staging.filter(_.sources.nonEmpty)
    val before = prior
      .atVersions(exactBefore)
      .withInputs(retained)
      .withCollectedHistory(spark, agedPrior.fold(Set.empty[String])(_.sources))
    // Mixed cuts must prove prior reads before even staging a retained segment.
    // Preview new projected appends ahead of their parent, just as the retained scan does.
    if ((originalTables.nonEmpty || agedPrior.nonEmpty) && (feeds.keySet ++ replaced).exists(retained.contains)) {
      val preview = retained.map { case (name, previous) =>
        val point = old(name)
        val rows =
          if (replaced(name)) () => replacements(name).after
          else if (!feeds.contains(name)) previous
          else
            () => {
              val projection = point.rule.projection.get
              projection
                .restore(projection.select(acceptedInserts(feeds(name))), point.source.schema)
                .unionByName(previous())
            }
        name -> rows
      }
      val probe = ClockedCdf.Inputs(
        spark,
        meta.copy(lastVersion = target.version),
        program.previous(meta.properties),
        captured.withInputs(preview, Some(before)),
        active,
        b => signed(b.baseTable),
        insertOnly,
        _ => false,
        originalTables = originalTables,
        reconcileOwners = reconcile,
        agedPrior = agedPrior
      )
      try require(program.changes(probe, target).isDefined, "Cannot verify the retained Delta input cut")
      catch {
        case missing: ClockedCdf.MissingPriorInputFile =>
          val reason =
            if (missing.raced)
              "History disappeared during refresh."
            else "The retained input requires its original history."
          throw missingHistoryFailure(
            view,
            meta.properties(Property),
            missing.source,
            intervals.find(_.baseTable == missing.source),
            missing.cause,
            reason
          )
      }
    }
    val additions = captured.sources.flatMap { s =>
      val p = old(s.name).copy(source = s)
      changes.get(s.name) match {
        case Some(change) if p.rule.policy.skip && !p.snapshot =>
          val reset    = change.overwrites.lastOption.map(_.version)
          val restart  = reset.fold(p)(v => p.copy(baseline = v, head = None, legacy = None))
          val base     = reset.map(v => CdfCreateSnapshots.readSnapshot(spark, s.copy(version = v)))
          val appended = change.accepted.lastOption.map(_._2).filter(_ > restart.baseline)
          val plus     = appended.map(_ => acceptedInserts(feeds(s.name)))
          (base.toSeq ++ plus).reduceOption(_.unionByName(_)).map { rows =>
            s.name -> (restart, rows, appended.getOrElse(restart.baseline))
          }
        case _ => None
      }
    }.toMap
    // The check follows the result, not the reader: binary input can still project text.
    for {
      check <- checkWinner
      name  <- captured.sources.map(_.name) if overwrite || feeds.contains(name) || replaced(name)
    } {
      val proposed = additions.get(name).fold(captured) { case (restart, rows, _) =>
        val projection = restart.rule.projection.get
        val appended   = projection.restore(projection.select(rows), restart.source.schema)
        val merged =
          if (restart.head.isEmpty) appended
          else old(name).retained(spark, view).get._2().unionByName(appended)
        captured.withInputs(Map(name -> (() => merged)))
      }
      check(proposed)
    }
    RetainedDeltaRows.reclaim(spark, view, points.flatMap(_.head.map(_.id)).toSet)
    // A chain no recorded head reaches, as of an input that now reads its snapshot, is no longer state.
    RetainedDeltaRows.retireUnreachable(
      spark,
      view,
      (committedPoints ++ points).flatMap(p => p.head.map(_ -> p.identity))
    )
    if (points.exists(_.rule.policy.skip))
      SkippedCompensation.reclaim(
        spark,
        meta.location,
        points.flatMap(_.compensation.toSeq.flatMap(_.generations)).toSet,
        FeatureGate.compensationRetentionMs(spark)
      )
    lazy val windows = program.plan match {
      case recompute: ClockWindow.Recompute => recompute.admission.windows
      case _                                => Map.empty[String, Expression]
    }
    // Outside a recomputed clock window, a skipping input's floor drops the compensation rows below it, at the rising
    // floor its clock, its previous clock and the actual time allow.
    lazy val floorWindows =
      if (FeatureGate.retainedClockFloorEnabled(spark)) floors(analyzed) else Map.empty[String, Expression]
    lazy val wall = DateTimeUtils.instantToMicros(Instant.now())
    val zone      = spark.sessionState.conf.sessionLocalTimeZone
    def pruning(name: String): (Option[Expression], Option[Long]) =
      if (recomputes) windows.get(name) -> Some(clock - RetainedFloor.MarginMicros)
      else floorWindows.get(name)       -> previousClock.flatMap(RetainedFloor.next(clock, _, wall))
    val legacyCut = !recomputes && meta.properties.contains(DeltaInputPlan.PortableProperty) &&
      FeatureGate.stateSyncIncrementalDisabled(spark) && FeatureGate.stateSyncUri(spark).nonEmpty
    // A chain this engine would not have kept becomes a snapshot input that reads the same rows.
    def migrates(p: Point): Boolean =
      !legacyCut && !recomputes && !p.snapshot && p.head.nonEmpty &&
        snapshotInput(spark, recomputes = false, p.rule, p.source.schema, p.rawWinner || winner.contains(p.name))
    // A copy's floor rises only with a clock that keeps moving forward from the view's previous evaluation.
    def raised(p: Point): Option[RetainedFloor] =
      if (!FeatureGate.retainedFloorPruningEnabled(spark) || p.snapshot || p.head.isEmpty) None
      else
        for {
          previous <- previousClock
          floor    <- p.rule.projection.flatMap(_.floor)
          higher   <- floor.raise(clock, previous, wall, zone)
          if floor.due(higher)
        } yield higher
    // `p` retaining the rows `appended` accepted through their version, with its floor raised once a quarter of its
    // retained rows fall below it. A restarted chain keeps no count of the rows it replaced.
    def advanced(p: Point, appended: Option[(DataFrame, Long)]): Point = {
      def accept(q: Point) = appended.fold(q) { case (rows, version) => q.retain(view, rows, version) }
      raised(p) match {
        case None => accept(if (p.head.isEmpty) p.withCount(None) else p)
        case Some(higher) =>
          p.raise(spark, view, higher, appended.map(_._1), appended.fold(p.head.get.version)(_._2))
            .fold(count => accept(p.withCount(Some(count))), identity)
      }
    }
    val current = captured.sources.sortBy(_.name).map { s =>
      val p = old(s.name).copy(source = s)
      additions.get(s.name) match {
        case addition if migrates(p) =>
          val projection = p.rule.projection.get
          lazy val chain = projection.select(retained(s.name)())
          val (base, accepted) = addition match {
            case Some((restart, rows, _)) =>
              val added = projection.select(rows)
              restart -> (if (restart.head.isEmpty) added else chain.unionByName(added))
            case None => p -> chain
          }
          base.migrated(spark, meta.location, accepted)
        case Some((restart, rows, version)) => advanced(restart, Some(rows -> version))
        case None if p.snapshot =>
          val change          = changes.get(s.name)
          val (window, prune) = pruning(s.name)
          val eligible        = if (resets.nonEmpty) p.copy(since = None) else p
          try eligible.compensated(spark, view, meta.location, change, window, prune, clock)
          catch {
            // A skipped commit's removed files must outlive the refresh that reads them, as appended files must.
            case NonFatal(failure) if CdfChangeAvailability.isChangeDataUnavailable(failure) =>
              throw MissingHistory(
                view,
                s.name,
                p.rule.policy.mode,
                versions(s.name),
                s.version,
                failure,
                p.rule.policy.skip
              ).failure(
                "The view reads the rows its input's skipped commits removed while its clock window can still select " +
                  "them."
              )
          }
        case None =>
          val reset = changes.get(s.name).flatMap(_.overwrites.lastOption)
          // An exact input keeps no chain, so it can sign the columns it reads from now on.
          val kept = p.copy(
            baseline = reset.fold(p.baseline)(_.version),
            legacy = if (p.rule.policy.skip && reset.isEmpty) p.legacy else None
          )
          advanced(kept, None)
      }
    }
    val published =
      if (!legacyCut) current
      else
        current.map { p =>
          if (!p.snapshot) p
          else {
            require(
              !p.held && p.pruned.isEmpty && p.rule.projection.flatMap(_.floor).isEmpty,
              "Cannot export a view-owned or floor-pruned accepted input for a legacy reader"
            )
            val rows = p.retained(spark, view).fold(CdfCreateSnapshots.readSnapshot(spark, p.source))(_._2())
            p.copy(snapshot = false, compensation = None, since = None).retain(view, rows, p.source.version)
          }
        }
    val after = published.flatMap(_.retained(spark, view)).toMap
    val next  = json.createObjectNode()
    next.put("definition", signature)
    previousClock.fold(next.putNull("previous_clock_micros"))(next.put("previous_clock_micros", _))
    val array = next.putArray("sources")
    published.foreach { p =>
      val node = p.entry(view, versions(p.name), changes.get(p.name), replacements.get(p.name), fed = !recomputes)
      if (resume && p.rule.policy.skip && p.source.version > versions(p.name)) {
        val change  = changes(p.name)
        val unread  = change.readableSkipped._2
        val resumed = node.putObject("resumed")
        resumed.put("from_version", versions(p.name))
        resumed.put("accepted_rows", "cdf_compensated")
        resumed.put("accepted_commits", change.accepted.map { case (from, to) => to - from + 1L }.sum)
        resumed.put("unread_skipped_commits", unread.size.toLong)
        val unreadVersions = resumed.putArray("unread_skipped_versions")
        unread.take(100).foreach(unreadVersions.add)
      }
      array.add(node)
    }
    if (published.exists(_.snapshot)) {
      // What the view keeps of its skipping inputs outside the synchronized state root.
      val (generations, bytes) = SkippedCompensation.live(spark, meta.location)
      next.putObject("skipped_compensation").put("generations", generations).put("bytes", bytes)
    }
    Cut(
      captured.withInputs(after, Some(before)),
      intervals,
      active,
      signed,
      insertOnly,
      overwrite,
      changes.values.exists(_.skipped.nonEmpty),
      cutJson.writeValueAsString(next),
      originalTables,
      reconcile,
      recoveryReason = if (resume) Some(DeltaInputRefresh.Resumed) else None,
      replaced = replaced,
      retracting = retracting,
      appendFiles =
        if (
          recomputes && !resume && !sampleFull && !rewriteProjection &&
          changes.values.forall(_.onlyNewFiles)
        ) Some(changes)
        else None,
      policies = old.map { case (name, p) =>
        name -> new MaintainedReads.Policy(
          p.rule.policy.mode,
          p.rule.policy.skip,
          p.rule.read,
          () => p.rule.managed,
          retainedCopy = p.head.nonEmpty
        )
      }
    )
  }
}
