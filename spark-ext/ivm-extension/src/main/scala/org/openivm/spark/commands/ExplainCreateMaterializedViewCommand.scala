package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.types._
import org.openivm.spark.common.{
  ChangePropagationFactory,
  DeltaSourcePolicy,
  FeatureGate,
  LakehouseRoots,
  RefreshPolicy,
  RefreshTypeCode
}

import java.util.UUID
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
    properties: Map[String, String] = Map.empty
) extends LeafRunnableCommand {

  override val output: Seq[Attribute] = Seq(
    AttributeReference("explain", StringType, nullable = false)(),
    AttributeReference("plan", StringType, nullable = false)()
  )

  override def run(spark: SparkSession): Seq[Row] = {
    LakehouseRoots.bind(spark, name, "Materialized view")
    if (properties.contains(MvColumnContract.UniqueKeyProperty)) MvColumnContract.declaredKey(properties)
    // As CREATE does, give a definition that writes no options those the session's defaults declare, so every verdict
    // below classifies a defaulted input exactly as a written one. `delta_inputs` reports a default CREATE would refuse.
    if (sourceOptions.isEmpty) {
      val declared = Try(DeltaInputs.implicitDeclarations(spark, name, queryText, refreshPolicy, None)).getOrElse(Nil)
      if (declared.nonEmpty) return copy(sourceOptions = declared).run(spark)
    }
    val operationId = s"preflight-${UUID.randomUUID()}"
    val viewName    = MvCommandHelper.metaName(name)
    val startedAt   = System.nanoTime()
    OpenIvmInsightEvents.operationStarted(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight
    )
    try {
      val result         = MvDryCompile.dryCompile(spark, name, queryText, clusterColumns, refreshPolicy, sourceOptions)
      val classification = result.classification
      val incremental    = classification.refreshType != RefreshTypeCode.FullRefresh
      val recompute =
        if (incremental) Nil
        else Incrementalization.fullRecompute(classification.reason, result.analyzed, result.sourceTables)
      // A unique key the view declares counts as CREATE counts it: CREATE and every refresh check it on the rows.
      val declaredKey =
        MvColumnContract.uniqueKey(spark, properties, result.analyzed.output.map(a => a.name -> a.dataType))
      val tieMemo = new UniqueKeys.Memo(declaredKey)
      val determinism = Incrementalization
        .determinism(spark, result.analyzed, MvDeterminism.varyingExpressions(result.frozen), tieMemo)
        .filterNot(f => f.clock && recompute.exists(_.clock))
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
      val unscopedWindows =
        if (
          definitionWindows.nonEmpty &&
          HiddenOrdinalKeys.carry(spark, result.physicalLoad(), proven).exists(c => unscoped(c.plan).isEmpty)
        ) Nil
        else definitionWindows
      val blockers     = Incrementalization.inputs(result.analyzed) ++ refused ++ recompute ++ unscopedWindows
      val warnings     = determinism.filterNot(refused.contains)
      val eligible     = blockers.isEmpty
      val tieCodes     = Set(TieOrder.WindowCode, TieOrder.AggregateCode, TieOrder.LimitCode)
      val tieDependent = determinism.exists(f => tieCodes(f.code))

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

      // Register the empty schema-only stand-in so downstream dry compiles resolve.
      DryRunMvRegistry.register(
        spark,
        name,
        result.outputSchema,
        Try(TieOrder.outputKeys(spark, result.analyzed, memo = tieMemo)).getOrElse(Seq.empty) ++
          Seq(declaredKey).filter(_.nonEmpty)
      )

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
          s""""source_tables":${ExplainCreateMaterializedViewCommand.jsonStrArray(result.sourceTables)},""" +
          s""""delta_inputs":${DeltaInputs.explain(
              spark,
              name,
              queryText,
              refreshPolicy,
              sourceOptions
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

      OpenIvmInsightEvents.operationFinished(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Preflight,
        outcome = "preflight_completed",
        durationMs = (System.nanoTime() - startedAt) / 1000000L,
        failed = false
      )
      Seq(Row(json, Incrementalization.explainText(blockers, warnings)))
    } catch {
      case error: Throwable =>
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
