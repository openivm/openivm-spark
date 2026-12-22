package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.delta.{DeltaTable, Snapshot}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common._

import scala.jdk.CollectionConverters._

/** One subscription per physical input and MV, independent of the session's staging ledger. */
private[commands] object DeltaInputs {
  import CdfCreateSnapshots.{Captured, Source}
  import DeltaSourcePolicy.{Declaration, Property}
  import DistinctPresence.quote
  import RewriteLineage.sha256Utf8

  private val json = new ObjectMapper()

  final case class Rule(policy: DeltaSourcePolicy, managed: Boolean, projection: Option[RetainedProjection]) {
    def columns: Seq[String] = projection.toSeq.flatMap(_.columns)
  }

  private def projections(query: LogicalPlan): Map[String, RetainedProjection] =
    RetainedProjection.derive(
      query,
      {
        case leaf @ (_: LogicalRelation | _: DataSourceV2Relation) =>
          WindowRefreshSources.identifier(leaf).map(MvCommandHelper.metaName)
        case v: View if MvProjectionSource.isProjection(v) => Some(MvCommandHelper.metaName(v.desc.identifier))
        case _                                             => None
      }
    )

  private def occurrences(query: LogicalPlan): Seq[(String, LogicalPlan)] = {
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
  private def requireLiveInputs(query: LogicalPlan): Unit = {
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
      sources: Seq[String]
  ): Map[String, Rule] = {
    requireLiveInputs(query)
    val leaves = occurrences(query).groupBy(_._1)
    require(leaves.keySet == sources.toSet, "Every Delta subscription must have a resolved physical input")
    val declared = declarations
      .flatMap { declaration =>
        val name  = declaration.identifier.map(quote).mkString(".")
        val input = occurrences(spark.table(name).queryExecution.analyzed)
        require(input.nonEmpty, s"Delta options on $name did not resolve to a table")
        input.map { case (physical, _) => physical -> declaration.policy }
      }
      .groupBy(_._1)
    require(declared.keySet.subsetOf(leaves.keySet), "Delta options cannot be attached to a CTE or unresolved relation")
    lazy val retained = projections(query)
    val resolved = sources.map { name =>
      val options = declared.getOrElse(name, Nil).map(_._2)
      require(
        options.isEmpty || (options.distinct.size == 1 && options.size == leaves(name).size),
        s"Every occurrence of $name must declare the same Delta source options"
      )
      val log = DeltaTableVersion
        .deltaLogOption(spark, name)
        .getOrElse(throw new IllegalArgumentException(s"Delta source $name has no physical log"))
      val snapshot = log.update()
      require(snapshot.version >= 0L, s"Delta source $name has no committed version")
      val managed = DeltaSourcePolicy.isManaged(spark, log.dataPath.toString, snapshot.metadata.id)
      require(!managed || options.isEmpty, s"Raw Delta options are not allowed on managed input $name")
      val cdf     = CdfChangePropagation.logHasCdf(log)
      val default = if (cdf || (!managed && ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf)) "cdf" else "log"
      val policy  = options.headOption.getOrElse(DeltaSourcePolicy(default, skip = false))
      require(policy.mode != "cdf" || cdf, s"Delta change data feed is not enabled for $name")
      val schema = leaves(name).head._2.schema
      require(
        !schema.fieldNames.exists(n =>
          Set("_change_type", "_commit_version", "_commit_timestamp")
            .contains(n.toLowerCase(java.util.Locale.ROOT))
        ),
        s"Source $name conflicts with Delta change metadata"
      )
      (name, snapshot.metadata.id, Rule(policy, managed, if (policy.skip) Some(retained(name)) else None))
    }
    resolved.groupBy(_._2).values.foreach { same =>
      require(same.map(_._3.policy).distinct.size == 1, "Conflicting Delta source options on aliases of one table")
    }
    resolved.map { case (name, _, rule) => name -> rule }.toMap
  }

  def program(spark: SparkSession, sql: String, analyzed: LogicalPlan, sources: Seq[String]): ClockedCdf.Program = {
    val expanded = analyzed.transformDownWithSubqueries {
      case v: View if !MvProjectionSource.isProjection(v) => v.child
    }
    ClockedCdf
      .prepare(spark, sql, expanded, sources, sourceLocal = true)
      .getOrElse(throw new IllegalStateException("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: no signed Delta input plan"))
  }

  private final case class Point(source: Source, rule: Rule, baseline: Long, head: Option[RetainedDeltaRows.Head]) {
    val name: String = source.name
    require(
      head.forall(h => baseline <= h.version && h.version <= source.version),
      "Invalid accepted input cut"
    )
    def signature: String = sha256Utf8(
      json.writeValueAsString(
        Array(
          name,
          source.dataPath,
          source.tableId,
          source.schema.toDDL,
          rule.policy.mode,
          rule.policy.skip.toString,
          rule.managed.toString,
          json.writeValueAsString(rule.columns.asJava),
          rule.projection.flatMap(_.filterSql).getOrElse("")
        )
      )
    )
    def identity: String = sha256Utf8(s"$signature:$baseline")
    def proof(view: String): String =
      "openivm_accepted_v1:" + sha256Utf8(s"$view:$identity:${source.version}:${head.get.digest}")

    def retain(view: String, rows: DataFrame, version: Long): Point =
      copy(head = Some(RetainedDeltaRows.append(rule.projection.get.select(rows), view, identity, version, head)))

    def retained(spark: SparkSession, view: String): Option[(String, () => DataFrame)] = head.map { state =>
      RetainedDeltaRows.verify(spark, view, state, identity)
      lazy val frame = {
        val projection = rule.projection.get
        val rows = RetainedDeltaRows.read(spark, view, state, identity, proof(view), projection.schema(source.schema))
        projection.restore(rows, source.schema)
      }
      name -> (() => frame)
    }

    def entry(view: String, start: Long, change: Option[DeltaSourceChanges.Plan]): ObjectNode = {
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
      node.put("source_signature", signature)
      head.foreach { state =>
        node.put("history_id", state.id)
        node.put("history_version", state.version)
        node.put("history_sha256", state.digest)
        node.put("retained_scan", proof(view))
        val names = node.putArray("retained_columns")
        rule.columns.foreach(names.add(_))
      }
      def ranges(key: String, intervals: Seq[(Long, Long)]): Unit = {
        val array = node.putArray(key)
        intervals.foreach { case (from, to) => array.addArray().add(from).add(to) }
      }
      ranges("accepted_ranges", change.toSeq.flatMap(_.accepted))
      ranges("skipped_ranges", change.toSeq.flatMap(_.skipped))
      ranges("maintenance_ranges", change.toSeq.flatMap(_.maintenance))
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
      node
    }
  }

  private def rulesFor(query: LogicalPlan, entries: Seq[JsonNode]): Map[String, Rule] = {
    lazy val retained = projections(query)
    entries.map { node =>
      val name = node.get("name").asText()
      require(node.path("skip_change_commits").isBoolean && node.path("managed").isBoolean)
      val policy =
        DeltaSourcePolicy(node.path("change_feed_mode").asText(), node.get("skip_change_commits").asBoolean())
      val projection = if (policy.skip) Some(retained(name)) else None
      val rule       = Rule(policy, node.get("managed").asBoolean(), projection)
      require(
        !policy.skip || (node.path("retained_columns").isArray &&
          node.get("retained_columns").elements().asScala.map(_.asText()).toVector == rule.columns),
        "Retained input columns changed"
      )
      name -> rule
    }.toMap
  }

  private def point(view: String, source: Source, node: JsonNode, rule: Rule): Point = {
    require(
      node.path("name").asText == source.name && node.path("path").asText == source.dataPath &&
        node.path("table_id").asText == source.tableId && node.path("version").isIntegralNumber &&
        node.path("version").asLong() == source.version && node.path("skip_change_commits").isBoolean &&
        node.path("managed").isBoolean && node.path("baseline_version").isIntegralNumber,
      s"Delta input ${source.name} changed identity or lost its cursor"
    )
    val policy = rule.policy
    val state =
      if (!policy.skip) None
      else {
        require(!rule.managed && node.path("history_version").isIntegralNumber && node.path("retained_columns").isArray)
        Some(
          RetainedDeltaRows.Head(
            node.get("history_id").asText(),
            node.get("history_version").asLong(),
            node.get("history_sha256").asText()
          )
        )
      }
    val result = Point(source, rule, node.get("baseline_version").asLong(), state)
    require(
      result.baseline >= 0 && result.baseline <= source.version &&
        node.path("source_signature").asText() == result.signature &&
        (if (policy.skip)
           node.path("retained_scan").asText() == result.proof(view) && node.path("binding").asText() == "logical"
         else node.path("binding").asText() == "exact"),
      "Delta input definition changed"
    )
    result
  }

  private def vector(view: String, query: LogicalPlan, cut: Captured, nodes: Seq[JsonNode]): Seq[Point] = {
    val byName = nodes.map(n => n.get("name").asText() -> n).toMap
    val rules  = rulesFor(query, nodes)
    require(
      nodes.size == byName.size && byName.keySet == cut.versions.keySet && cut.sources.forall(_.tracked),
      "Delta input vector does not cover the defining query"
    )
    cut.sources.map(source => point(view, source, byName(source.name), rules(source.name)))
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
    val points = vector(view, query, cut, nodes)
    val scope =
      DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, points.map(p => p.name -> p.rule).toMap)
    require(meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest), "Replay input scope changed")
    cut.withInputs(points.flatMap(_.retained(spark, view)).toMap)
  }

  def create(
      spark: SparkSession,
      view: String,
      rules: Map[String, Rule],
      captured: Captured,
      scope: DeltaInputPlan.Scope
  ): Map[String, String] = {
    require(captured.sources.forall(_.tracked) && captured.versions.keySet == rules.keySet, "Untracked Delta input")
    RetainedDeltaRows.reclaim(spark, view, Set.empty)
    val points = captured.sources.sortBy(_.name).map { source =>
      val rule = rules(source.name)
      val base = Point(source, rule, source.version, None)
      if (rule.policy.skip) base.retain(view, CdfCreateSnapshots.readSnapshot(spark, source), source.version)
      else base
    }
    val state = json.createObjectNode()
    state.put("definition", scope.digest)
    state.putNull("previous_clock_micros")
    val entries = state.putArray("sources")
    points.foreach(p => entries.add(p.entry(view, p.source.version, None)))
    Map(Property -> json.writeValueAsString(state))
  }

  private def readCut(encoded: String): JsonNode = {
    val state = json.readTree(encoded)
    // Preview cuts could persist raw text that standard CDF negatives cannot retract.
    require(!state.has("cdf_text_decoder"), "Incompatible Delta CDF text decoder; recreate the materialized view")
    state
  }

  def definition(properties: Map[String, String]): String =
    readCut(properties(Property)).get("definition").asText()

  def currentScope(spark: SparkSession, meta: MvMetadata, query: LogicalPlan, cut: Captured): DeltaInputPlan.Scope = {
    requireLiveInputs(query)
    val state = readCut(meta.properties(Property))
    val rules = rulesFor(query, state.get("sources").elements().asScala.toVector)
    val scope = DeltaInputPlan.batch(spark, meta.name, meta.querySql, query, cut, rules)
    require(
      state.path("definition").asText() == scope.digest &&
        meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest),
      "Delta input query, schema, view, state ownership or subscription changed"
    )
    scope
  }

  def recorded(
      spark: SparkSession,
      view: String,
      query: LogicalPlan,
      captured: Captured,
      encoded: String,
      digest: String
  ): Captured = validateRecorded(spark, view, query, captured, encoded, digest)()

  // Validate the vector eagerly. Only a committed cut owns the retained segments it references.
  def validateRecorded(
      spark: SparkSession,
      view: String,
      query: LogicalPlan,
      captured: Captured,
      encoded: String,
      digest: String
  ): () => Captured = {
    val state    = readCut(encoded)
    val entries  = state.get("sources").elements().asScala.toVector
    val versions = entries.map(n => n.get("name").asText() -> n.get("version").asLong()).toMap
    val intervals = captured.sources.map { source =>
      val version = versions(source.name)
      require(version >= 0 && version <= source.version, "Captured source version is no longer available")
      CdfChangeBatch(source.name, version, source.version)
    }
    val cut    = captured.before(intervals)
    val points = vector(view, query, cut, entries)
    require(state.get("definition").asText() == digest, "Recovered Delta input definition changed")
    () => cut.withInputs(points.flatMap(_.retained(spark, view)).toMap)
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
      originalTables: Set[String]
  )

  def collect(
      spark: SparkSession,
      meta: MvMetadata,
      analyzed: LogicalPlan,
      captured: Captured,
      previousClock: Option[Long],
      program: ClockedCdf.Program,
      target: Snapshot
  ): Cut = {
    val plan     = program.plan
    val view     = MvCommandHelper.metaName(meta.name)
    val state    = readCut(meta.properties(Property))
    val entries  = state.get("sources").elements().asScala.toVector
    val versions = meta.changeWatermarks.collect { case (s, ChangeWatermark.DeltaVersion(v)) => s -> v }
    require(versions.keySet == captured.versions.keySet, "Missing Delta input baseline")
    val intervals = captured.sources.flatMap { source =>
      val start = versions(source.name)
      require(
        source.tracked && start <= source.version &&
          CdfCreateSnapshots.trackedAtCreate(meta.properties, source.name, source.dataPath, source.tableId, start),
        s"Delta input ${source.name} changed identity or moved backwards"
      )
      if (start == source.version) None else Some(CdfChangeBatch(source.name, start, source.version))
    }
    val prior     = captured.before(intervals)
    val points    = vector(view, analyzed, prior, entries)
    val signature = state.get("definition").asText()
    val old       = points.map(p => p.name -> p).toMap
    val logs = captured.sources.map { s =>
      val log  = DeltaTableVersion.deltaLogOption(spark, s.name).get
      val rule = old(s.name).rule
      require(
        DeltaSourcePolicy.isManaged(spark, s.dataPath, s.tableId) == rule.managed,
        "Delta input ownership changed"
      )
      require(
        rule.policy.mode != "cdf" || CdfChangePropagation.logHasCdf(log),
        "Delta change feed is no longer enabled"
      )
      s.name -> log
    }.toMap
    val changes = intervals.map { b =>
      val p      = old(b.baseTable)
      val policy = p.rule.policy
      b.baseTable -> DeltaSourceChanges.plan(
        logs(b.baseTable),
        p.source.tableId,
        b.startVersionExclusive,
        b.endVersionInclusive,
        policy.mode,
        policy.skip,
        p.rule.managed
      )
    }.toMap
    CommandConcurrencyInjection.maybePauseAfterRefreshCollect()
    val overwrite    = changes.values.exists(_.overwrites.nonEmpty)
    lazy val reads   = plan.beforeImagePlans
    lazy val ordered = reads.flatMap(orderedInputs).map(name => old(name).source.tableId).toSet
    val candidates = changes.filter { case (name, change) =>
      !overwrite && !old(name).rule.policy.skip && change.maintenance.nonEmpty && reads.nonEmpty
    }
    val (original, relocated) = candidates.partition { case (name, _) => ordered(old(name).source.tableId) }
    val originalTables        = original.keySet.map(name => old(name).source.tableId)
    val exactBefore           = relocated.map { case (name, change) => name -> change.beforeImageVersion }
    val retained              = points.flatMap(_.retained(spark, view)).toMap
    val before                = prior.atVersions(exactBefore).withInputs(retained)
    // A compaction alone can change a lookup winner. Compare the two images
    // with an empty signed feed before publishing the new baseline.
    val compare = original.collect { case (name, change) if change.retiresOriginalFiles => name }.toSet
    // After a proved reset only skipping inputs need their accepted rows.
    val feeds = changes.collect {
      case (name, change)
          if compare(name) || (change.accepted.nonEmpty && (!overwrite || old(name).rule.policy.skip)) =>
        val p = old(name)
        // Only transient owner discovery uses the raw images. Payloads come from the pinned snapshot.
        val raw = plan.byteExactOwnerProbes && !p.rule.policy.skip && p.rule.policy.mode == "cdf" &&
          WindowPartitionKeys.containsText(p.source.schema)
        name -> MvProjectionSource.project(
          if (raw) change.read(spark, byteExact = true) else change.read(spark),
          p.source.schema,
          Seq("_change_type"),
          MvProjectionSource.outputNames(spark, name)
        )
    }
    val active     = intervals.filter(b => feeds.contains(b.baseTable))
    val insertOnly = active.nonEmpty && active.forall(b => changes(b.baseTable).insertOnly)
    def appends(name: String): DataFrame = {
      val positive = org.apache.spark.sql.functions
        .when(NetProjection.changeWeight === 1, lit(true))
        .otherwise(org.apache.spark.sql.functions.raise_error(lit("Negative change in an append subscription")))
      feeds(name).where(positive).drop("_change_type")
    }
    // Mixed cuts must prove prior reads before even staging a retained segment.
    // Preview new projected appends ahead of their parent, just as the retained scan does.
    if (originalTables.nonEmpty && feeds.keys.exists(retained.contains)) {
      val preview = retained.map { case (name, previous) =>
        val point = old(name)
        val rows =
          if (!feeds.contains(name)) previous
          else
            () => {
              val projection = point.rule.projection.get
              projection.restore(projection.select(appends(name)), point.source.schema).unionByName(previous())
            }
        name -> rows
      }
      val probe = ClockedCdf.Inputs(
        spark,
        meta.copy(lastVersion = target.version),
        program.previous(meta.properties),
        captured.withInputs(preview, Some(before)),
        active,
        b => feeds(b.baseTable),
        insertOnly,
        _ => false,
        originalTables = originalTables
      )
      require(program.changes(probe, target).isDefined, "Cannot verify the retained Delta input cut")
    }
    RetainedDeltaRows.reclaim(spark, view, points.flatMap(_.head.map(_.id)).toSet)
    val current = captured.sources.sortBy(_.name).map { s =>
      val p = old(s.name).copy(source = s)
      changes.get(s.name) match {
        case Some(change) if p.rule.policy.skip =>
          val reset    = change.overwrites.lastOption.map(_.version)
          val restart  = reset.fold(p)(v => p.copy(baseline = v, head = None))
          val base     = reset.map(v => CdfCreateSnapshots.readSnapshot(spark, s.copy(version = v)))
          val appended = change.accepted.lastOption.map(_._2).filter(_ > restart.baseline)
          val plus     = appended.map(_ => appends(s.name))
          (base.toSeq ++ plus).reduceOption(_.unionByName(_)) match {
            case None       => p
            case Some(rows) => restart.retain(view, rows, appended.getOrElse(restart.baseline))
          }
        case Some(change) => p.copy(baseline = change.overwrites.lastOption.fold(p.baseline)(_.version))
        case None         => p
      }
    }
    val after = current.flatMap(_.retained(spark, view)).toMap
    val next  = json.createObjectNode()
    next.put("definition", signature)
    previousClock.fold(next.putNull("previous_clock_micros"))(next.put("previous_clock_micros", _))
    val array = next.putArray("sources")
    current.foreach(p => array.add(p.entry(view, versions(p.name), changes.get(p.name))))
    Cut(
      captured.withInputs(after, Some(before)),
      intervals,
      active,
      feeds,
      insertOnly,
      overwrite,
      changes.values.exists(_.skipped.nonEmpty),
      json.writeValueAsString(next),
      originalTables
    )
  }
}
