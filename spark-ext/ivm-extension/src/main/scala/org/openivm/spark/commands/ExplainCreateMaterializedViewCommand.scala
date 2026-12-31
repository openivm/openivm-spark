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
    validationOnly: Boolean = false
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
    HiddenMvTarget.requireProperties(name, properties)
    HiddenMvTarget.requireAccess(spark, name)
    LakehouseRoots.bind(spark, name, "Materialized view")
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
      if (declared.nonEmpty) return copy(sourceOptions = declared).run(spark)
    }
    // As CREATE does, keep the usual path for exact pins that relation-local inputs cannot serve.
    if (DeltaInputs.pinsKeepUsualPath(spark, name, queryText, refreshPolicy, sourceOptions, properties))
      return copy(sourceOptions = Nil, inputDefaults = false).run(spark)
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
      val verdict = MvDefinitionEligibility.assess(
        spark,
        name,
        queryText,
        refreshPolicy,
        sourceOptions,
        properties,
        result
      )
      val blockers     = verdict.blockers
      val warnings     = verdict.warnings
      val eligible     = blockers.isEmpty
      val tieDependent = verdict.tieDependent
      val windowed     = classification.refreshType == RefreshTypeCode.ClockWindowRecompute
      val hiddenPairCandidate =
        if (windowed && FeatureGate.hiddenMvAutoAdmissionEnabled(spark))
          HiddenMvDefinition.admit(spark, name, queryText, result.analyzed, sourceOptions).fold("") { split =>
            val report = ExplainCreateMaterializedViewCommand.mapper.createObjectNode()
            report.put("parent_view", viewName)
            report.put("hidden_core_sql_sha256", org.openivm.spark.common.RewriteLineage.sha256Utf8(split.coreSql))
            report.putArray("parts").add("parent_view").add("hidden_core")
            s""""hidden_pair_candidate":${ExplainCreateMaterializedViewCommand.mapper.writeValueAsString(report)},"""
          }
        else ""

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
        Try(TieOrder.outputKeys(spark, result.analyzed, memo = verdict.tieMemo)).getOrElse(Seq.empty) ++
          Seq(verdict.declaredKey.map(result.publicOutputs.publicName)).filter(_.nonEmpty)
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
          s""""policy":${ExplainCreateMaterializedViewCommand.jsonStr(refreshPolicy.sql)},""" +
          s""""eligible":$eligible,""" +
          s""""tie_dependent":$tieDependent,""" +
          s""""blockers":${ExplainCreateMaterializedViewCommand.jsonFindings(blockers)},""" +
          s""""warnings":${ExplainCreateMaterializedViewCommand.jsonFindings(warnings)},""" +
          s""""refresh_type":${classification.refreshType},""" +
          s""""refresh_type_name":${ExplainCreateMaterializedViewCommand.jsonStr(classification.refreshTypeName)},""" +
          s""""reason":${ExplainCreateMaterializedViewCommand.jsonStr(classification.reason)},""" +
          clockWindow +
          hiddenPairCandidate +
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
      val plan = Incrementalization.explainText(blockers, warnings)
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
