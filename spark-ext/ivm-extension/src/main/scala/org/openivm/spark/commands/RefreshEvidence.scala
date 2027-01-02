package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Sample, View}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.Snapshot
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeFeedMode,
  ChangePropagationFactory,
  ChangeWatermark,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  LogInputs,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  PublicOutputNames,
  RefreshProfileCatalog,
  RetainedDeltaRows,
  SqlSettingsDigestInput,
  StatementSnapshots
}

/** One durable row per successful CREATE or REFRESH naming what a parity check must evaluate to
  * reproduce the view's committed rows: the source snapshot vector and the statement clock.
  *
  * Rows are stored as step `refresh_evidence` of the refresh profile, so state sync mirrors them
  * with the rest of the view state and `SHOW OPENIVM REFRESH PROFILE` lists them. They are recorded
  * while either `spark.openivm.profile.refresh` or `spark.openivm.queryLog.enabled` is enabled, with
  * the same detail under both. With the query log alone they are the only profile rows.
  */
object RefreshEvidence extends Logging {
  val StepName: String = RefreshProfileCatalog.EvidenceStep
  val Format           = 1

  /** The profile steps whose details the evidence carries, which a profile keeps even when it records no others. */
  private[commands] val CarriedSteps: Set[String] = Set(MaintainedReads.Step, AnyRowsLimit.Step, AnyRowsLimit.ScanStep)

  /** Rows were written from one captured snapshot of every source. */
  val SnapshotBound = "snapshot_bound"

  /** Rows equal the query at the change-feed versions the view has consumed. */
  val ConsumedWatermark = "consumed_watermark"

  /** Rows were written from a read of the sources' latest state at write time. */
  val LiveRead = "live_read"

  private[commands] val RecordedOutcomes = Set(
    "source_versions_already_applied",
    "no_pending_deltas",
    "noop_fast_exit",
    "cdf_net_zero_skip",
    "full_refresh_executed",
    "runtime_empty_delta_skip",
    "incremental_executed",
    "committed_with_cleanup_warning",
    "correctness_repair_executed"
  )

  private val json = new ObjectMapper()

  /** A refresh whose evidence cannot reproduce its rows. `code` names the cause for a caller that reports it, such as
    * `VERIFY MATERIALIZED VIEW`. The message is the one a failed `require` raises.
    */
  final class Unreplayable private[commands] (val code: String, val reason: String)
      extends IllegalArgumentException(s"requirement failed: $reason")

  object Unreplayable {
    val EvidenceUnsupported   = "REFRESH_EVIDENCE_UNSUPPORTED"
    val EvidenceIncomplete    = "REFRESH_EVIDENCE_INCOMPLETE"
    val QueryChanged          = "QUERY_CHANGED"
    val SourcePolicyChanged   = "SOURCE_POLICY_CHANGED"
    val SettingsChanged       = "SETTINGS_CHANGED"
    val TimeZoneMismatch      = "SESSION_TIME_ZONE_MISMATCH"
    val InputNotPinned        = "INPUT_NOT_PINNED"
    val Nondeterministic      = "NONDETERMINISTIC_QUERY"
    val ClockNotRecorded      = "CLOCK_NOT_RECORDED"
    val ClockNotReplayable    = "CLOCK_NOT_REPLAYABLE"
    val ViewDefinitionChanged = "VIEW_DEFINITION_CHANGED"
    val SessionDependent      = "SESSION_DEPENDENT_QUERY"
    val TargetReplaced        = "TARGET_REPLACED"
    val PublicWrapperChanged  = "PUBLIC_WRAPPER_CHANGED"
    val RetainedInputPruned   = "RETAINED_INPUT_PRUNED"
  }

  private def refuse(condition: Boolean, code: String, reason: => String): Unit =
    if (!condition) throw new Unreplayable(code, reason)

  /** A refresh's defining query bound to the source snapshots and statement clock its evidence recorded. */
  private[commands] final class Replay private[RefreshEvidence] (
      spark: SparkSession,
      val query: LogicalPlan,
      inputs: CdfCreateSnapshots.Captured,
      clockMicros: Option[Long],
      names: PublicOutputNames,
      view: String
  ) {

    /** The public name of a column of [[query]]. */
    def publicName(column: String): String = if (names.isEmpty) column else names.publicName(column)

    /** `plan`, the defining query or a rewrite of it with the same output, evaluated over the recorded snapshots at
      * the recorded clock, with the view's public column names.
      */
    def rows(plan: LogicalPlan = query): DataFrame = {
      val rows = inputs.initialRows(spark, plan)
      val replayed = clockMicros.fold(rows) { micros =>
        val (bound, binding) = EvaluationClock.bindFrame(spark, rows, micros)
        refuse(
          binding.binding == EvaluationClock.Bound,
          Unreplayable.ClockNotReplayable,
          s"Cannot bind the recorded clock into $view"
        )
        bound
      }
      if (names.isEmpty) replayed else replayed.toDF(replayed.columns.toSeq.map(names.publicName): _*)
    }
  }

  private final case class Source(
      name: String,
      path: Option[String],
      tableId: Option[String],
      version: Option[Long],
      tracked: Boolean,
      binding: String
  )

  /** The defining query as analyzed before the operation writes any rows, so the evidence names the views
    * those rows were read through.
    */
  private[commands] def analyzedQuery(
      spark: SparkSession,
      profile: RefreshProfile,
      meta: MvMetadata
  ): Option[LogicalPlan] =
    if (profile.recordsEvidence) Try(StatementSnapshots.frame(spark, meta.querySql).queryExecution.analyzed).toOption
    else None

  /** Whether every view definition `written` reads is one `recorded` also read. */
  private[commands] def readsRecordedViews(recorded: LogicalPlan, written: LogicalPlan): Boolean =
    (viewEntries(recorded), viewEntries(written)) match {
      case (Some(known), Some(read)) => read.forall(known.contains)
      case _                         => false
    }

  private[commands] def recordRefresh(
      spark: SparkSession,
      profile: RefreshProfile,
      outcome: String,
      refreshType: String,
      meta: => Option[MvMetadata],
      capture: Option[CdfCreateSnapshots.Captured],
      clock: EvaluationClock,
      liveRead: Boolean,
      query: Option[LogicalPlan],
      reason: Option[String] = None,
      stagedCut: Map[String, Snapshot] = Map.empty
  ): Unit = safely(profile) {
    meta.foreach { m =>
      val (basis, sources) = capture match {
        case Some(snapshot)   => SnapshotBound     -> exact(snapshot)
        case None if liveRead => LiveRead          -> unbound(spark, m)
        case None             => ConsumedWatermark -> consumed(spark, profile.viewName, m, stagedCut)
      }
      write(spark, profile, "refresh", outcome, refreshType, m, basis, sources, clock, query, reason)
    }
  }

  private[commands] def recordCreate(
      spark: SparkSession,
      profile: RefreshProfile,
      refreshType: String,
      meta: => Option[MvMetadata],
      clock: EvaluationClock,
      query: LogicalPlan,
      capture: Option[CdfCreateSnapshots.Captured] = None
  ): Unit = safely(profile) {
    meta.foreach { m =>
      val recorded = createSnapshot(m)
      val (basis, sources) =
        if (m.properties.contains(CdfCreateSnapshots.Property)) SnapshotBound -> recorded
        else capture.fold(LiveRead -> unbound(spark, m))(snapshot => SnapshotBound -> exact(snapshot))
      write(spark, profile, "create", "create_executed", refreshType, m, basis, sources, clock, Some(query), None)
    }
  }

  /** The recorded evidence of `refreshId` for `view`, as JSON: the view's latest, read by itself, or one that the
    * refresh profile keeps for it.
    */
  def evidence(spark: SparkSession, view: String, refreshId: String): String = {
    val named  = MvCommandHelper.metaName(lookup(spark, view).name)
    val latest = RefreshProfileCatalog.latestEvidence(spark, named).filter(_.refreshId == refreshId).toSeq
    val rows =
      (if (latest.nonEmpty) latest else RefreshProfileCatalog.evidence(spark, named).filter(_.refreshId == refreshId))
        .map(_.detail)
    rows match {
      case Seq(row) => row
      case Seq() =>
        throw new IllegalStateException(
          s"No refresh evidence for $view refresh $refreshId; ${FeatureGate.ProfileRetentionKey} keeps older " +
            "evidence only for a view's latest refresh"
        )
      case _ => throw new IllegalStateException(s"Duplicate refresh evidence for $view refresh $refreshId")
    }
  }

  /** The refresh id of the CREATE that built the current incarnation of `view`, published in its
    * catalog entry together with its rows.
    */
  def createRefreshId(spark: SparkSession, view: String): String =
    lookup(spark, view).properties.getOrElse(
      MvMetadata.CreateRefreshIdKey,
      throw new IllegalStateException(s"$view was created before CREATE refresh ids were recorded")
    )

  /** The defining query of `view` evaluated at the source snapshots and clock `refreshId` recorded, with the
    * public column names of `view`.
    *
    * Fails when that refresh did not record an exact snapshot of every source, the clock it read,
    * or the query it evaluated, rather than substituting current values.
    */
  def expected(spark: SparkSession, view: String, refreshId: String): DataFrame =
    replay(spark, lookup(spark, view), json.readTree(evidence(spark, view, refreshId)), view, refreshId).rows()

  /** The defining query of `meta` bound to the source snapshots and clock that evidence `row` of `refreshId`
    * recorded; `view` names the view in messages.
    *
    * Refuses when that refresh did not record an exact snapshot of every source, the clock it read, or the query it
    * evaluated, rather than substituting current values.
    */
  private[commands] def replay(
      spark: SparkSession,
      meta: MvMetadata,
      row: JsonNode,
      view: String,
      refreshId: String
  ): Replay = {
    lazy val plan = spark.sql(meta.querySql).queryExecution.analyzed
    requireReplayable(spark, meta, row, plan)
    val sources        = row.get("sources").elements().asScala.toSeq
    val local          = meta.properties.contains(DeltaSourcePolicy.Property)
    val bindings       = if (local) Set("exact", "logical") else Set("exact", "consumed")
    val unboundSources = sources.filterNot(source => text(source, "binding").exists(bindings))
    refuse(
      unboundSources.isEmpty,
      Unreplayable.InputNotPinned,
      s"Refresh $refreshId did not record a snapshot of ${unboundSources.flatMap(text(_, "name")).mkString(", ")}"
    )
    refuse(
      !flag(row, "nondeterministic", refreshId),
      Unreplayable.Nondeterministic,
      s"$view has a nondeterministic query"
    )
    val clock = row.get("evaluation_clock")
    refuse(
      !flag(row, "clock_dependent", refreshId) || (clock != null && !clock.isNull),
      Unreplayable.ClockNotRecorded,
      s"Refresh $refreshId did not record the clock its query read"
    )
    val views = text(row, "views_sha256")
    refuse(
      views.nonEmpty,
      Unreplayable.EvidenceIncomplete,
      s"Refresh $refreshId did not record the definitions of the views its query reads"
    )
    refuse(
      viewDefinitions(plan) == views,
      Unreplayable.ViewDefinitionChanged,
      s"A view that $view reads changed after refresh $refreshId"
    )
    refuse(
      plan.collectWithSubqueries {
        case node if node.expressions.exists(_.find(FullSourceSnapshot.changesWithoutCommit).nonEmpty) => node
      }.isEmpty,
      Unreplayable.SessionDependent,
      s"$view reads a session value or function that refresh evidence does not record"
    )
    val schemas = meta.sourceTables.distinct.map(source => source -> spark.table(source).schema).toMap
    val recorded = sources.map { source =>
      CdfCreateSnapshots.Recorded(
        text(source, "name").get,
        text(source, "path").get,
        text(source, "table_id").get,
        source.get("version").asLong(),
        source.get("tracked").asBoolean()
      )
    }
    val cut    = CdfCreateSnapshots.recorded(spark, recorded, meta.sourceTables, schemas, plan)
    val inputs = if (!local) cut else DeltaInputs.replay(spark, meta, plan, cut, sources)
    val micros = if (clock == null || clock.isNull) None else Some(clock.get("micros").asLong())
    new Replay(spark, plan, inputs, micros, PublicOutputNames.of(meta.properties), view)
  }

  /** A caller inspecting a reference scan must check the actual RDD, not a user-settable name. */
  def verifyRetainedInput(
      spark: SparkSession,
      view: String,
      refreshId: String,
      source: String,
      rdd: org.apache.spark.rdd.RDD[_]
  ): Boolean = {
    val meta = lookup(spark, view)
    val row  = json.readTree(evidence(spark, view, refreshId))
    requireReplayable(spark, meta, row, spark.sql(meta.querySql).queryExecution.analyzed)
    val entries = row.get("sources").elements().asScala.filter(n => text(n, "name").contains(source)).toVector
    rdd match {
      case input: RetainedDeltaRows.InputRDD if entries.size == 1 =>
        val entry = entries.head
        text(entry, "binding").contains("logical") && text(entry, "retained_scan").contains(input.proof) &&
        input.name == input.proof
      case _ => false
    }
  }

  /** The public rows of `view` that `refreshId` committed. */
  def actual(spark: SparkSession, view: String, refreshId: String): DataFrame =
    committed(spark, lookup(spark, view), json.readTree(evidence(spark, view, refreshId)), view, refreshId)

  /** The public rows of `meta` that the refresh `refreshId`, recorded by evidence `row`, committed; `view` names the
    * view's public relation.
    */
  private[commands] def committed(
      spark: SparkSession,
      meta: MvMetadata,
      row: JsonNode,
      view: String,
      refreshId: String
  ): DataFrame = {
    requireReplayable(spark, meta, row, spark.sql(meta.querySql).queryExecution.analyzed)
    val tableId = DeltaTableVersion.deltaLogOption(spark, meta.location).map(_.update().metadata.id)
    refuse(
      text(row, "mv_path").contains(meta.location) && tableId.exists(id => text(row, "mv_table_id").contains(id)),
      Unreplayable.TargetReplaced,
      s"$view was replaced after refresh $refreshId"
    )
    refuse(
      row.has("public_filter") && row.has("public_suffix") &&
        (text(row, "public_filter"), text(row, "public_suffix")) == RefreshPolicyTransition.wrapper(meta),
      Unreplayable.PublicWrapperChanged,
      s"The public filter or limit of $view changed after refresh $refreshId"
    )
    RefreshPolicyTransition.publicSnapshot(
      spark,
      meta,
      spark.table(if (meta.name.catalog.isDefined) MvCommandHelper.sqlIdent(meta.name) else view).schema,
      PublicOutputNames.of(meta.properties),
      row.get("mv_version").asLong()
    )
  }

  private def requireReplayable(spark: SparkSession, meta: MvMetadata, row: JsonNode, plan: => LogicalPlan): Unit = {
    refuse(
      row.get("v").asInt() == Format,
      Unreplayable.EvidenceUnsupported,
      s"Unsupported refresh evidence format ${row.get("v")}"
    )
    refuse(
      text(row, "query_sha256").contains(sha256(meta.querySql)),
      Unreplayable.QueryChanged,
      "The defining query changed since that refresh"
    )
    if (meta.properties.contains(DeltaSourcePolicy.Property) || row.has("source_policy_sha256"))
      refuse(
        text(row, "source_policy_sha256").exists(meta.properties.get(MvMetadata.DefinitionIdentityKey).contains),
        Unreplayable.SourcePolicyChanged,
        "The Delta source policy changed since that refresh"
      )
    val scoped = row.path("plan_scoped_settings").asBoolean(false) && SqlSettingsDigestInput.hasCatalogOptions(spark)
    val plans  = if (scoped) Try(plan).toOption.toList else Nil
    refuse(
      text(row, "settings_digest").exists(
        FullSourceSnapshot.settingsCandidates(spark, plans = plans).map(sha256).contains
      ),
      Unreplayable.SettingsChanged,
      "The Spark version or SQL settings differ from that refresh"
    )
    val zone = spark.conf.get("spark.sql.session.timeZone")
    refuse(
      text(row, "session_time_zone").contains(zone),
      Unreplayable.TimeZoneMismatch,
      s"Set spark.sql.session.timeZone to ${text(row, "session_time_zone").getOrElse("")} (current $zone)"
    )
    refuse(
      !text(row, "basis").contains(LiveRead),
      Unreplayable.InputNotPinned,
      "That refresh read live sources without recording their snapshots"
    )
  }

  private def flag(row: JsonNode, field: String, refreshId: String): Boolean = {
    val value = row.get(field)
    refuse(
      value != null && value.isBoolean,
      Unreplayable.EvidenceIncomplete,
      s"Refresh $refreshId did not record whether its query is $field"
    )
    value.asBoolean()
  }

  private def lookup(spark: SparkSession, view: String): MvMetadata = {
    val parser = spark.sessionState.sqlParser
    val id = parser.parseMultipartIdentifier(view) match {
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case _                             => parser.parseTableIdentifier(view)
    }
    // A later application's first read restores the state the view's lakehouse publishes, as a command on it does.
    LakehouseRoots.bindForRead(spark, id, "Materialized view")
    MvCatalog
      .lookupReadOnly(spark, id)
      .getOrElse(throw new IllegalArgumentException(s"$view is not a materialized view"))
  }

  private def exact(capture: CdfCreateSnapshots.Captured): Seq[Source] =
    capture.sources.map(s => Source(s.name, Some(s.dataPath), Some(s.tableId), Some(s.version), s.tracked, "exact"))

  private def createSnapshot(meta: MvMetadata): Seq[Source] =
    meta.properties.get(CdfCreateSnapshots.Property).toSeq.flatMap { encoded =>
      json.readTree(encoded).elements().asScala.map { node =>
        Source(
          node.get("source").asText(),
          Some(node.get("path").asText()),
          Some(node.get("tableId").asText()),
          Some(node.get("version").asLong()),
          node.get("tracked").asBoolean(),
          "exact"
        )
      }
    }

  private def identity(spark: SparkSession, name: String): (Option[String], Option[String]) =
    DeltaTableVersion.deltaLogOption(spark, name) match {
      case Some(log) => Some(log.dataPath.toString) -> Some(StatementSnapshots.latest(log).metadata.id)
      case None      => None                        -> None
    }

  private def unbound(spark: SparkSession, meta: MvMetadata): Seq[Source] =
    meta.sourceTables.distinct.map { name =>
      val (path, tableId) = identity(spark, name)
      Source(name, path, tableId, None, tracked = true, "unbound")
    }

  /** The version each source's consumed changes reach. Under CDF it is the change feed version the view consumed. An
    * intercept refresh names the version each source's ledger recorded while the refresh collected its staged changes
    * under the source's lock, `stagedCut`, all of which it consumed (#358).
    */
  private def consumed(
      spark: SparkSession,
      viewKey: String,
      meta: MvMetadata,
      stagedCut: Map[String, Snapshot]
  ): Seq[Source] = {
    val sources = meta.sourceTables.distinct
    def unboundSource(name: String): Source = {
      val (path, tableId) = identity(spark, name)
      Source(name, path, tableId, None, tracked = true, "unbound")
    }
    if (ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf)
      sources.map { name =>
        stagedCut.get(name).fold(unboundSource(name)) { end =>
          val path = Some(end.deltaLog.dataPath.toString)
          Source(name, path, Some(end.metadata.id), Some(end.version), tracked = true, "consumed")
        }
      }
    else {
      val live      = CdfWatermarkCatalog.getAll(spark, viewKey, sources)
      val persisted = meta.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(v)) => source -> v }
      val recorded =
        createSnapshot(meta).filter(_.tracked).map(s => s.name.toLowerCase(java.util.Locale.ROOT) -> s).toMap
      val tracked = sources.map { name =>
        val version = (live.get(name) ++ persisted.get(name)).reduceOption(_ max _)
        recorded.get(name.toLowerCase(java.util.Locale.ROOT)).filter(_ => version.isDefined) match {
          case Some(source) => source.copy(name = name, version = version, binding = "consumed")
          case None         => unboundSource(name)
        }
      }
      tracked ++ createSnapshot(meta).filterNot(_.tracked).map(_.copy(version = None, binding = "unbound"))
    }
  }

  private def write(
      spark: SparkSession,
      profile: RefreshProfile,
      operation: String,
      outcome: String,
      refreshType: String,
      meta: MvMetadata,
      basis: String,
      sources: Seq[Source],
      clock: EvaluationClock,
      analyzed: Option[LogicalPlan],
      reason: Option[String]
  ): Unit = {
    val varying   = analyzed.toSeq.flatMap(MvDeterminism.varyingExpressions)
    val dependent = clock.dependent || analyzed.exists(EvaluationClock.dependsOn)
    // A clock-aware incremental program binds its timestamp before the writer
    // sees the plan. The committed view records that same instant across retries.
    val micros =
      if (dependent && clock == EvaluationClock.NotEvaluated)
        ClockedCdf.recordedInstant(meta).map(DateTimeUtils.instantToMicros)
      else clock.micros
    val binding =
      if (micros.nonEmpty) EvaluationClock.Bound
      else if (dependent) EvaluationClock.Unbound
      else clock.binding
    val node = json.createObjectNode()
    node.put("v", Format)
    node.put("operation", operation)
    node.put("view", MvCommandHelper.metaName(meta.name))
    node.put("refresh_id", profile.refreshId)
    node.put("outcome", outcome)
    reason.fold(node.putNull("reason"))(node.put("reason", _))
    node.put("refresh_type", refreshType)
    node.put("policy", meta.refreshPolicy.sql)
    node.put("basis", basis)
    node.put("query_sha256", sha256(meta.querySql))
    analyzed.flatMap(viewDefinitions).fold(node.putNull("views_sha256"))(node.put("views_sha256", _))
    node.put("mv_path", meta.location)
    identity(spark, meta.location)._2.fold(node.putNull("mv_table_id"))(node.put("mv_table_id", _))
    node.put("mv_version", meta.lastVersion)
    val (filter, suffix) = RefreshPolicyTransition.wrapper(meta)
    filter.fold(node.putNull("public_filter"))(node.put("public_filter", _))
    suffix.fold(node.putNull("public_suffix"))(node.put("public_suffix", _))
    node.put("session_time_zone", spark.conf.get("spark.sql.session.timeZone"))
    if (analyzed.isDefined) node.put("plan_scoped_settings", true)
    node.put("settings_digest", sha256(FullSourceSnapshot.settings(spark, plans = analyzed.toList)))
    // CREATE is the statement that consults the session's list of databases.
    if (operation == "create") DeltaInputs.putUnresolvedListedDatabases(spark, node)
    // The sources this view reads from their Delta logs because they have no change data feed.
    LogInputs.put(node, meta.properties)
    if (analyzed.isEmpty) {
      node.putNull("clock_dependent")
      node.putNull("nondeterministic")
      node.putNull("tie_dependent")
    } else {
      node.put("clock_dependent", dependent)
      node.put("nondeterministic", varying.exists(e => !MvDeterminism.isTimeDependent(e)) || analyzed.exists(sampled))
      // Whether a recompute can return other rows for the same input because ties break either way, as CREATE found.
      meta.properties
        .get(TieOrder.DependentKey)
        .flatMap(value => Try(value.toBoolean).toOption)
        .fold(node.putNull("tie_dependent"))((tied: Boolean) => node.put("tie_dependent", tied))
    }
    micros match {
      case Some(micros) =>
        val value = node.putObject("evaluation_clock")
        value.put("micros", micros)
        value.put("instant", DateTimeUtils.microsToInstant(micros).toString)
        EvaluationClock.pinned.foreach(at => value.put("pinned", DateTimeUtils.instantToMicros(at) == micros))
      case None => node.putNull("evaluation_clock")
    }
    node.put("clock_binding", binding)
    meta.properties.get(DeltaSourcePolicy.Property) match {
      case Some(encoded) =>
        val cut = json.readTree(encoded)
        node.put("basis", SnapshotBound)
        node.put("source_policy_sha256", cut.get("definition").asText())
        node.set[JsonNode]("previous_clock_micros", cut.get("previous_clock_micros"))
        node.set[JsonNode]("sources", cut.get("sources"))
        // The compensation tables the view keeps for its skipping inputs, outside the synchronized state root.
        Option(cut.get("skipped_compensation")).foreach(node.set[JsonNode]("skipped_compensation", _))
      case None =>
        val array = node.putArray("sources")
        sources.sortBy(source => (!source.tracked, source.name)).foreach { source =>
          val entry = array.addObject()
          entry.put("name", source.name)
          source.path.fold(entry.putNull("path"))(entry.put("path", _))
          source.tableId.fold(entry.putNull("table_id"))(entry.put("table_id", _))
          source.version.fold(entry.putNull("version"))(entry.put("version", _))
          entry.put("tracked", source.tracked)
          entry.put("binding", source.binding)
        }
    }
    if (AnyRowsLimit.recorded(meta)) {
      val sample = profile.details(AnyRowsLimit.Step).lastOption.map(s => json.readTree(s)).getOrElse {
        val n     = meta.properties(AnyRowsLimit.Property).toInt
        val held  = StatementClockProjection.previousRows(spark, meta).count()
        val value = json.createObjectNode().put("semantics", "any_rows").put("limit", n).put("held_rows", held)
        val scan  = profile.details(AnyRowsLimit.ScanStep).lastOption
        if (operation == "create" || scan.isDefined) {
          value.put("deficit", n);
          scan.fold(value.putNull("refill_rows_read"))(s => value.put("refill_rows_read", s.toLong))
        } else if (outcome == "noop_fast_exit" || outcome == "no_pending_deltas") {
          value.put("deficit", n - held); value.put("refill_rows_read", 0L)
        } else { value.putNull("deficit"); value.putNull("refill_rows_read") }
        value
      }
      node.set[JsonNode](AnyRowsLimit.Step, sample)
    }
    // A clock-window recompute records its bounds and each lookup's size, flagging one that outgrew its limit.
    ClockWindow.recorded(meta.properties).foreach(window => node.set[JsonNode]("clock_window", window))
    // And how this refresh brought the state of each input it maintains to the version it pinned.
    val maintained = profile.details(MaintainedReads.Step)
    if (maintained.nonEmpty) {
      val reads = node.putArray("maintained_reads")
      maintained.foreach(detail => reads.add(json.readTree(detail)))
    }
    // Whether the view took its new rows from its stored rows and its inputs' appends, or why not.
    profile
      .details(AppendState.Step)
      .lastOption
      .foreach(detail => node.set[JsonNode]("append_state", json.readTree(detail)))
    profile.recordNow(StepName, json.writeValueAsString(node))
  }

  /** An unseeded TABLESAMPLE draws a new seed each time Spark parses it and the plan does not say whether a seed was
    * given, so no sample is treated as replayable.
    */
  private def sampled(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries { case sample: Sample => sample }.nonEmpty

  private def safely(profile: RefreshProfile)(body: => Unit): Unit =
    if (profile.recordsEvidence)
      try body
      catch {
        case NonFatal(e) =>
          logWarning(
            s"[openivm-mv] refresh_evidence view='${profile.viewName}' refresh_id='${profile.refreshId}' " +
              s"not recorded: $e"
          )
      }

  private def viewEntry(desc: CatalogTable): Seq[String] = Seq(
    desc.identifier.unquotedString,
    desc.viewText.getOrElse(""),
    desc.viewCatalogAndNamespace.mkString("."),
    desc.viewSQLConfigs.toSeq.sorted.mkString(","),
    desc.viewQueryColumnNames.mkString(","),
    desc.schema.catalogString
  )

  private def viewEntries(plan: LogicalPlan): Option[Seq[Seq[String]]] = {
    val views = plan.collectWithSubqueries { case view: View => view.desc }
    if (views.exists(_.viewText.isEmpty)) None else Some(views.map(viewEntry))
  }

  /** The digest of each catalog view `plan` reads, by name, without the public views of materialized views. */
  private[commands] def inputViewDigests(plan: LogicalPlan): Map[String, String] =
    plan
      .collectWithSubqueries { case view: View if !MvProjectionSource.isProjection(view) => view.desc }
      .map(desc => desc.identifier.unquotedString -> sha256(json.writeValueAsString(viewEntry(desc).asJava)))
      .toMap

  /** Digest of the definitions of the views `plan` reads, or None when one has no SQL text. */
  private[commands] def viewDefinitions(plan: LogicalPlan): Option[String] =
    viewEntries(plan).map { entries =>
      val array = json.createArrayNode()
      entries.foreach { entry =>
        val row = array.addArray()
        entry.foreach(row.add(_))
      }
      sha256(json.writeValueAsString(array))
    }

  private def text(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filter(_.isTextual).map(_.asText())

  private def sha256(value: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .map("%02x".format(_))
      .mkString
}
