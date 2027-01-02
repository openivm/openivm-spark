package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.types._
import org.openivm.spark.common.{
  ChangeFeedMode,
  ChangePropagationFactory,
  DeltaSourcePolicy,
  FeatureGate,
  LakehouseRoots,
  LogInputs,
  NestedDistinctMembership,
  NestedGroupChanges,
  PublicOutputNames,
  RefreshPolicy,
  RefreshTypeCode,
  StatementSnapshots
}

import java.util.UUID

import org.slf4j.LoggerFactory
import scala.util.Try

/**
 * `EXPLAIN CREATE MATERIALIZED VIEW <name> [CLUSTER BY (...)] [REFRESH POLICY ...] AS <query>` (#4).
 *
 * A dry-run eligibility verdict modelled on Databricks'
 * `EXPLAIN CREATE MATERIALIZED VIEW`. It compiles + classifies the view exactly as a
 * real CREATE under the same policy would (via [[MvDryCompile]], which shares
 * [[MvCommandHelper.classifyEffectiveRefreshType]]) but materialises NOTHING —
 * no MV, no staging, no query-log rows. The `explain` STRING column holds one
 * JSON object describing the verdict; `plan` holds the same verdict as text, with
 * Databricks' `Incremental Update Eligibility` and `Detailed Incrementalization Info`
 * sections and one `CODE: message` line per reason.
 *
 * The view's empty output schema is registered in [[DryRunMvRegistry]] so a
 * later `EXPLAIN`/`SHOW REFRESH SQL` for a downstream MV in the same session
 * (a dbt DAG fired in dependency order) can resolve this one as a source.
 */
case class ExplainCreateMaterializedViewCommand(
    name: TableIdentifier,
    queryText: String,
    clusterColumns: Seq[String] = Seq.empty,
    refreshPolicy: RefreshPolicy = RefreshPolicy.Auto,
    sourceOptions: Seq[DeltaSourcePolicy.Declaration] = Nil,
    properties: Map[String, String] = Map.empty,
    inputDefaults: Boolean = true,
    validationOnly: Boolean = false,
    completedOrders: Seq[String] = Nil,
    partitionColumns: Seq[String] = Nil,
    completedGroupedOrders: Seq[String] = Nil
) extends LeafRunnableCommand {

  override val output: Seq[Attribute] = {
    val verdict = Seq(
      AttributeReference("explain", StringType, nullable = false)(),
      AttributeReference("plan", StringType, nullable = false)()
    )
    if (validationOnly) verdict :+ AttributeReference("validation_status", StringType, nullable = false)()
    else verdict
  }

  // Only a dry run reads the stand-ins of views that were only explained.
  override def run(spark: SparkSession): Seq[Row] =
    EvaluationClock.scoped(spark) {
      LakehouseRoots.command(spark, dryRun = true)(StatementSnapshots(DryRunMvRegistry.dryRun(statement(spark))))
    }

  private def statement(spark: SparkSession): Seq[Row] = {
    LakehouseRoots.bind(spark, name, "Materialized view")
    if (
      refreshPolicy != RefreshPolicy.IncrementalStrict ||
      (!queryText.toUpperCase(java.util.Locale.ROOT).contains("OVER") && !StrictGroupedOrder.mayContain(queryText))
    )
      return preparedStatement(spark)
    val planned = CreateMaterializedViewCommand(
      name,
      spark.sessionState.sqlParser.parsePlan(queryText),
      properties,
      ifNotExists = false,
      provider = None,
      originalQueryText = queryText,
      refreshPolicy = refreshPolicy
    ).withCompletedWindowOrder(spark)
    copy(
      queryText = planned.originalQueryText,
      completedOrders = planned.windowOrder.toSeq.flatMap(_.orders),
      completedGroupedOrders = planned.windowOrder.toSeq.flatMap(_.groupedOrders)
    )
      .preparedStatement(spark, pinned = planned.windowOrder.nonEmpty)
  }

  private def preparedStatement(spark: SparkSession, pinned: Boolean = false): Seq[Row] = {
    def next(command: ExplainCreateMaterializedViewCommand): Seq[Row] =
      if (pinned) command.preparedStatement(spark, pinned = true) else command.run(spark)
    if (properties.contains(MvColumnContract.UniqueKeyProperty)) MvColumnContract.declaredKey(properties)
    // So does an output named as a column of a change data feed, and an invalid lookup or probe limit.
    PublicOutputNames.requireNoChangeFeedOutputs(spark, MvCommandHelper.sqlIdent(name), queryText)
    if (properties.contains(ClockWindow.LookupLimitProperty)) ClockWindow.lookupLimit(spark, properties)
    if (properties.contains(ClockWindow.ProbeLimitProperty)) ClockWindow.probeLimit(spark, properties)
    // As CREATE does, give a definition that writes no options those the session's defaults declare, so every verdict
    // below classifies a defaulted input exactly as a written one. `delta_inputs` reports a default CREATE would refuse.
    if (sourceOptions.isEmpty && inputDefaults) {
      val declared =
        Try(
          DeltaInputs.implicitDeclarations(spark, name, queryText, refreshPolicy, None, properties, explaining = true)
        ).recover {
          case error: DeltaInputs.SkipPlanRequired => throw error
          case scala.util.control.NonFatal(_)      => Nil
        }.get
      if (declared.nonEmpty) return next(copy(sourceOptions = declared))
    }
    // As CREATE does, keep the usual path for exact pins that relation-local inputs cannot serve.
    if (DeltaInputs.pinsKeepUsualPath(spark, name, queryText, refreshPolicy, sourceOptions, properties))
      return next(copy(sourceOptions = Nil, inputDefaults = false))
    if (validationOnly)
      ExplainCreateMaterializedViewCommand.logger.warn(
        s"[openivm] validated only: no table created view='${MvCommandHelper.metaName(name)}'"
      )
    val operationId = s"preflight-${UUID.randomUUID()}"
    val viewName    = MvCommandHelper.metaName(name)
    val startedAt   = System.nanoTime()
    if (!validationOnly)
      OpenIvmInsightEvents.operationStarted(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight
      )
    try {
      val result =
        MvDryCompile.dryCompile(spark, name, queryText, clusterColumns, refreshPolicy, sourceOptions, properties)
      val classification = result.classification
      val incremental    = classification.refreshType != RefreshTypeCode.FullRefresh
      val recompute =
        if (incremental) Nil
        else
          Incrementalization.fullRecompute(
            classification.reason,
            result.analyzed,
            result.sourceTables,
            allowMultipleAntiJoins = ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf &&
              SemiJoins.provenMultipleAntiJoins(result.analyzed)
          )
      // A unique key the view declares counts as CREATE counts it: CREATE and every refresh check it on the rows.
      val declaredKey = MvColumnContract.uniqueKey(
        spark,
        properties,
        result.analyzed.output.map(a => a.name -> a.dataType),
        result.publicOutputs
      )
      val tieMemo  = new UniqueKeys.Memo(declaredKey, storedMapOrder = refreshPolicy == RefreshPolicy.IncrementalStrict)
      val windowed = classification.refreshType == RefreshTypeCode.ClockWindowRecompute
      val determinism = Incrementalization
        .determinism(spark, result.analyzed, MvDeterminism.varyingExpressions(result.frozen), tieMemo)
        .filterNot(f => classification.reason == AnyRowsLimit.Reason && f.code == TieOrder.LimitCode)
        // A clock-window view binds every clock to the instant of each refresh, so only its clock reasons go.
        .filterNot(f => f.clock && (recompute.exists(_.clock) || windowed))
      // The same refusals CREATE applies under this policy, most specific first: non-Delta inputs refuse every
      // maintained policy, STRICT refuses every nondeterministic definition, and the others refuse random or
      // unbound clock expressions in a maintained view unless explicitly allowed.
      val refused =
        if (refreshPolicy == RefreshPolicy.IncrementalStrict) determinism
        else if (incremental && !FeatureGate.allowNonDeterministic(spark))
          determinism.filter(_.code == Incrementalization.ExpressionCode)
        else Nil
      val proven = WindowPartitionKeys.provenPrefix(spark, tieMemo)
      def unscoped(plan: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan): Seq[Finding] =
        Incrementalization.windowOverWindow(
          plan,
          refreshPolicy,
          classification.refreshType,
          ChangePropagationFactory.forSession(spark),
          ordinaryCut = !result.clocked && sourceOptions.isEmpty,
          prefix = proven
        )
      val definitionWindows = unscoped(result.analyzed)
      // As CREATE does, a view keeps the sort keys its ordinal needs and doesn't output as hidden columns (#374).
      val carried =
        if (definitionWindows.isEmpty) None
        else
          HiddenOrdinalKeys
            .carry(
              spark,
              HiddenOrdinalKeys.source(spark, result.definitionLoad(), result.physicalLoad(), result.analyzed),
              proven
            )
            .filter(c => unscoped(c.plan).isEmpty)
      val unscopedWindows = (if (carried.isDefined) Nil else definitionWindows) ++ Incrementalization.untracedLookup(
        result.analyzed,
        refreshPolicy,
        classification.refreshType,
        ChangePropagationFactory.forSession(spark)
      ) ++ Incrementalization.deduplicatedLookup(
        spark,
        result.analyzed,
        refreshPolicy,
        classification.refreshType,
        ChangePropagationFactory.forSession(spark),
        Some(NestedDistinctMembership.proof(result.compiled.sql))
      ) ++ Incrementalization.nestedGroups(
        result.analyzed,
        refreshPolicy,
        classification.refreshType,
        Some(NestedGroupChanges.proof(result.compiled.sql))
      )
      // As CREATE does, the trace follows the plan a refresh runs: the load a backed view stores, which carries any
      // hidden keys, and otherwise the definition. A view is backed when that load outputs other columns than the
      // definition, or its public names differ from the ones its program writes.
      def refreshed = {
        val publicOutputs = PublicOutputNames.plan(spark, queryText).fold(PublicOutputNames.Empty)(_.names)
        val load = carried.map(_.plan).orElse(Try(spark.sql(result.physicalLoad()).queryExecution.analyzed).toOption)
        val backed = publicOutputs.nonEmpty || load.exists { plan =>
          plan.output.size != result.analyzed.output.size ||
          plan.output.zip(result.analyzed.output).exists { case (physical, logical) =>
            !physical.name.equalsIgnoreCase(logical.name) || physical.dataType != logical.dataType
          }
        } || (result.analyzed.output.exists { column =>
          val public = publicOutputs.publicName(column.name)
          public != public.toLowerCase(java.util.Locale.ROOT)
        } && !MvCommandHelper.catalogPreservesColumnCase(spark, name))
        load.filter(_ => backed).getOrElse(result.analyzed)
      }
      val propagation = ChangePropagationFactory.forSession(spark)
      val ordinaryCut = !result.clocked && sourceOptions.isEmpty
      val untracedWindows =
        if (
          unscopedWindows.nonEmpty ||
          !Incrementalization.scopedWindowRefresh(refreshPolicy, classification.refreshType, propagation, ordinaryCut)
        ) Nil
        else
          Incrementalization.untracedWindow(
            spark,
            refreshed,
            refreshPolicy,
            classification.refreshType,
            propagation,
            ordinaryCut,
            name,
            result.rewrittenStatements,
            result.sourceTables,
            result.sourceSchemas,
            // As CREATE records it, the ordinal's unique prefix comes from the plan it numbers: the carried load, or
            // else the definition.
            WindowPartitionKeys.ordinalPrefix(spark, carried.fold(result.analyzed)(_.plan), tieMemo).getOrElse(Nil),
            groupedPlan = GroupedWindowStatePlan
              .create(
                spark,
                viewName,
                queryText,
                result.sourceTables,
                result.sourceSchemas,
                OpenIvmCompilers.forSession(spark)
              )
              .nonEmpty
          )
      // As CREATE does, refuse a grouped join whose STRICT refresh can't key the groups it recomputes (#498).
      val untracedGroups =
        if (unscopedWindows.nonEmpty) Nil
        else
          Incrementalization.untracedGroup(
            spark,
            result.analyzed,
            refreshed,
            refreshPolicy,
            classification.refreshType,
            propagation,
            ordinaryCut,
            having = MvCommandHelper.extractHavingPredicateSql(result.analyzed).nonEmpty,
            name,
            result.rewrittenStatements,
            result.sourceTables,
            result.sourceSchemas
          )
      val sourceFreeClock =
        if (
          refreshPolicy == RefreshPolicy.IncrementalStrict && result.sourceTables.isEmpty && result.clocked &&
          !PublishedChanges.supportsNewExactSlice(
            spark,
            result.analyzed.schema,
            partitionColumns.nonEmpty,
            clusterColumns.nonEmpty,
            properties
          )
        ) Seq(PublishedChanges.SourceFreeClockRefusal)
        else Nil
      val listed = Incrementalization.inputs(result.analyzed) ++ refused ++ recompute ++ unscopedWindows ++
        untracedWindows ++ untracedGroups ++ sourceFreeClock
      val maintained = refreshPolicy == RefreshPolicy.Incremental || refreshPolicy == RefreshPolicy.IncrementalStrict
      // As CREATE does, a refused definition that reads the clock also says why CLOCK_WINDOW_RECOMPUTE cannot bound it.
      val rejectedInput = classification.reason == MvDryCompile.NoSignedInputPlanReason
      val blockers =
        if (rejectedInput || (listed.nonEmpty && maintained && !windowed))
          ClockWindow.withFinding(listed, result.clockWindow.flatMap(ClockWindow.refusal))
        else listed
      val warnings     = determinism.filterNot(refused.contains)
      val eligible     = blockers.isEmpty
      val tieCodes     = Set(TieOrder.WindowCode, TieOrder.AggregateCode, TieOrder.LimitCode, TieOrder.UnreadKeyCode)
      val tieDependent = classification.reason == AnyRowsLimit.Reason || determinism.exists(f => tieCodes(f.code))

      if (!validationOnly)
        OpenIvmInsightEvents.classification(
          spark = spark,
          operationId = operationId,
          materializedView = viewName,
          operation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight,
          compileRefreshType = classification.compileRefreshTypeName,
          effectiveRefreshType = classification.refreshTypeName,
          reason = classification.reason,
          emitsCascadeViewDelta = classification.emitsCascadeViewDelta,
          upstreamSnapshotTrigger = classification.upstreamSnapshotTrigger
        )

      // Register the empty schema-only stand-in so downstream dry compiles resolve. It has the public schema, so the
      // declared key goes by the names readers see.
      DryRunMvRegistry.register(
        spark,
        name,
        result.outputSchema,
        Try(TieOrder.outputKeys(spark, result.analyzed, memo = tieMemo)).getOrElse(Seq.empty) ++
          Seq(declaredKey.map(result.publicOutputs.publicName)).filter(_.nonEmpty)
      )

      // How INCREMENTAL and INCREMENTAL STRICT maintain a view that reads the clock; the verdict above is the default
      // policy's. A lookup over the limit is a warning: CREATE refuses it, and a refresh records one that outgrows it.
      val clockWindow = result.clockWindow.fold("") { verdict =>
        val node = verdict match {
          case Right(admission) =>
            val report   = admission.report
            val warnings = report.putArray("warnings")
            admission.oversized.foreach { lookup =>
              warnings.add(
                s"Lookup ${lookup.input} has ${lookup.bytes} bytes, more than " +
                  s"${admission.limitSetting} (${admission.limit}); CREATE refuses this definition." +
                  lookup.unmaintained.fold("")(why => s" It isn't kept as aggregate state because $why.")
              )
            }
            admission.oversizedProbes.foreach { probe =>
              warnings.add(
                s"Probe ${probe.input} has ${probe.bytes} bytes, more than " +
                  s"${admission.probeLimitSetting} (${admission.probeLimit}); CREATE refuses this definition."
              )
            }
            report
          case Left(refusal) =>
            ExplainCreateMaterializedViewCommand.mapper
              .createObjectNode()
              .put("strategy", RefreshTypeCode.ClockWindowRecomputeName)
              .put("refusal", refusal.message)
        }
        node.putArray("policies").add(RefreshPolicy.Incremental.sql).add(RefreshPolicy.IncrementalStrict.sql)
        s""""clock_window":${ExplainCreateMaterializedViewCommand.mapper.writeValueAsString(node)},"""
      }

      val json =
        s"""{"view":${ExplainCreateMaterializedViewCommand.jsonStr(viewName)},""" +
          (if (classification.reason == AnyRowsLimit.Reason) {
             val limit = AnyRowsLimit
               .plan(result.frozen)
               .getOrElse(throw new IllegalStateException("Missing bounded LIMIT plan"))
               .limit
             s""""any_rows_limit":{"semantics":"any_rows","limit":$limit,"held_rows":null,"deficit":null,"refill_rows_read":null},"""
           } else "") +
          (if (completedOrders.isEmpty) ""
           else
             s""""completed_window_orders":${ExplainCreateMaterializedViewCommand.jsonStrArray(completedOrders)},""") +
          (if (completedGroupedOrders.isEmpty) ""
           else
             s""""completed_grouped_orders":${ExplainCreateMaterializedViewCommand.jsonStrArray(
                 completedGroupedOrders
               )},""") +
          s""""policy":${ExplainCreateMaterializedViewCommand.jsonStr(refreshPolicy.sql)},""" +
          s""""eligible":$eligible,""" +
          s""""tie_dependent":$tieDependent,""" +
          s""""blockers":${ExplainCreateMaterializedViewCommand.jsonFindings(blockers)},""" +
          s""""warnings":${ExplainCreateMaterializedViewCommand.jsonFindings(warnings)},""" +
          s""""refresh_type":${classification.refreshType},""" +
          s""""refresh_type_name":${ExplainCreateMaterializedViewCommand.jsonStr(classification.refreshTypeName)},""" +
          s""""reason":${ExplainCreateMaterializedViewCommand.jsonStr(classification.reason)},""" +
          clockWindow +
          s""""source_tables":${ExplainCreateMaterializedViewCommand.jsonStrArray(result.sourceTables)},""" +
          // As CREATE does, CDF mode reads an unmaintained Delta input without a change data feed from its log.
          s""""log_inputs":${LogInputs.encode(
              if (
                refreshPolicy == RefreshPolicy.Full || sourceOptions.nonEmpty ||
                ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf
              ) Nil
              else Try(LogInputs.eligible(spark, result.sourceTables)).getOrElse(Nil)
            )},""" +
          s""""delta_inputs":${DeltaInputs.explain(
              spark,
              name,
              queryText,
              refreshPolicy,
              sourceOptions,
              properties,
              snapshotInputs = windowed,
              defaults = inputDefaults
            )},""" +
          classification.upstreamSnapshotTrigger.fold("")(detail =>
            s""""upstream_snapshot_trigger":${ExplainCreateMaterializedViewCommand.jsonStr(detail)},"""
          ) +
          s""""emits_cascade_view_delta":${classification.emitsCascadeViewDelta},""" +
          s""""graph_version":1,""" +
          s""""operation":"preflight",""" +
          s""""materialized_view":${ExplainCreateMaterializedViewCommand.jsonStr(viewName)},""" +
          s""""compile_refresh_type_name":${ExplainCreateMaterializedViewCommand
              .jsonStr(classification.compileRefreshTypeName)},""" +
          s""""direct_dependencies":${ExplainCreateMaterializedViewCommand.jsonStrArray(result.sourceTables)},""" +
          s""""cascade_capability":${ExplainCreateMaterializedViewCommand
              .jsonStr(if (classification.emitsCascadeViewDelta) "view_delta" else "snapshot_or_terminal")}}"""

      if (!validationOnly)
        OpenIvmInsightEvents.operationFinished(
          spark,
          operationId,
          viewName,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight,
          outcome = "preflight_completed",
          durationMs = (System.nanoTime() - startedAt) / 1000000L,
          failed = false
        )
      val plan = Incrementalization.explainText(blockers, warnings) +
        completedOrders.map(key => s"\nCompleted window ORDER BY with: $key").mkString +
        completedGroupedOrders.map(key => s"\nCompleted grouped winner order with: $key").mkString
      if (validationOnly) Seq(Row(json, plan, "validated only: no table created"))
      else Seq(Row(json, plan))
    } catch {
      case error: Throwable =>
        if (!validationOnly)
          OpenIvmInsightEvents.operationFinished(
            spark,
            operationId,
            viewName,
            org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight,
            outcome = "preflight_failed",
            durationMs = (System.nanoTime() - startedAt) / 1000000L,
            failed = true
          )
        throw error
    }
  }
}

object ExplainCreateMaterializedViewCommand {

  private[commands] val logger = LoggerFactory.getLogger(classOf[ExplainCreateMaterializedViewCommand])
  private[commands] val mapper = new com.fasterxml.jackson.databind.ObjectMapper()

  /** Minimal JSON string encoder (escapes `"` `\` and control chars). Avoids a
    * JSON library dependency; mirrors the manual emitter in `WorkloadFacts`.
    */
  private[commands] def jsonStr(s: String): String = {
    val sb = new StringBuilder(s.length + 2)
    sb.append('"')
    s.foreach {
      case '"'                 => sb.append("\\\"")
      case '\\'                => sb.append("\\\\")
      case '\n'                => sb.append("\\n")
      case '\r'                => sb.append("\\r")
      case '\t'                => sb.append("\\t")
      case c if c.toInt < 0x20 => sb.append("\\u%04x".format(c.toInt))
      case c                   => sb.append(c)
    }
    sb.append('"')
    sb.toString
  }

  private[commands] def jsonStrArray(xs: Seq[String]): String =
    xs.map(jsonStr).mkString("[", ",", "]")

  private[commands] def jsonFindings(findings: Seq[Finding]): String =
    findings.map(f => s"""{"code":${jsonStr(f.code)},"message":${jsonStr(f.message)}}""").mkString("[", ",", "]")
}
