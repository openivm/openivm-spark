package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  ChangeFeedMode,
  ChangePropagationFactory,
  DeltaSourcePolicy,
  FeatureGate,
  NestedDistinctMembership,
  NestedGroupChanges,
  PublicOutputNames,
  RefreshPolicy,
  RefreshTypeCode
}

import scala.util.Try

/** The typed eligibility verdict used by EXPLAIN and hidden-core admission, without publishing a dry-run stand-in. */
private[commands] object MvDefinitionEligibility {
  final case class Verdict(
      blockers: Seq[Finding],
      warnings: Seq[Finding],
      tieDependent: Boolean,
      declaredKey: Seq[String],
      tieMemo: UniqueKeys.Memo
  )

  def assess(
      spark: SparkSession,
      name: TableIdentifier,
      queryText: String,
      refreshPolicy: RefreshPolicy,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration],
      properties: Map[String, String],
      result: MvDryCompile.DryCompileResult
  ): Verdict = {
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
    // A declared key is checked on CREATE and every refresh, rather than assumed from the output schema.
    val declaredKey = MvColumnContract.uniqueKey(
      spark,
      properties,
      result.analyzed.output.map(a => a.name -> a.dataType),
      result.publicOutputs
    )
    val tieMemo  = new UniqueKeys.Memo(declaredKey)
    val windowed = classification.refreshType == RefreshTypeCode.ClockWindowRecompute
    val determinism = Incrementalization
      .determinism(spark, result.analyzed, MvDeterminism.varyingExpressions(result.frozen), tieMemo)
      .filterNot(f => f.clock && (recompute.exists(_.clock) || windowed))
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
    // CREATE carries hidden sort keys when the definition omits keys needed by a maintained ordinal.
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
    // Trace the physical load when it stores bookkeeping columns, not merely the public projection.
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
          WindowPartitionKeys.ordinalPrefix(spark, carried.fold(result.analyzed)(_.plan), tieMemo).getOrElse(Nil),
          groupedPlan = GroupedWindowStatePlan
            .create(
              spark,
              MvCommandHelper.metaName(name),
              queryText,
              result.sourceTables,
              result.sourceSchemas,
              OpenIvmCompilers.forSession(spark)
            )
            .nonEmpty
        )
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
    val listed = Incrementalization.inputs(result.analyzed) ++ refused ++ recompute ++ unscopedWindows ++
      untracedWindows ++ untracedGroups
    val maintained    = refreshPolicy == RefreshPolicy.Incremental || refreshPolicy == RefreshPolicy.IncrementalStrict
    val rejectedInput = classification.reason == MvDryCompile.NoSignedInputPlanReason
    val blockers =
      if (rejectedInput || (listed.nonEmpty && maintained && !windowed))
        ClockWindow.withFinding(listed, result.clockWindow.flatMap(ClockWindow.refusal))
      else listed
    val warnings     = determinism.filterNot(refused.contains)
    val tieCodes     = Set(TieOrder.WindowCode, TieOrder.AggregateCode, TieOrder.LimitCode)
    val tieDependent = determinism.exists(f => tieCodes(f.code))
    Verdict(blockers, warnings, tieDependent, declaredKey, tieMemo)
  }
}
