package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common._
import org.openivm.spark.compiler.{
  CompileRequest,
  CompiledRefresh,
  LptsSparkDialect,
  OpenIvmCompileException,
  OpenIvmCompiler,
  SparkExpressionPrepass,
  SparkTimeTravelSql
}

private[commands] object RefreshPolicyTransition {
  import MvCommandHelper._

  val LayoutVersionKey = "_ivm_policy_layout_version"

  def layoutBoundaries(
      spark: SparkSession,
      sources: Seq[CdfChangeBatch],
      inventory: => Seq[MvMetadata]
  ): Map[String, CdfChangeBatch] = {
    if (sources.isEmpty) return Map.empty
    val changed = inventory.flatMap(m => m.properties.get(LayoutVersionKey).map(version => m -> version.toLong))
    if (changed.isEmpty) return Map.empty
    sources
      .filter { b =>
        b.hasBaseline && changed.exists { case (upstream, version) =>
          b.startVersionExclusive < version && version <= b.endVersionInclusive &&
          (!upstream.usesBackingDataTable || MvProjectionSource.isProjection(spark, b.baseTable)) &&
          mvBackingIdentity(spark, upstream).exists(id => deltaPhysicalIdentity(spark, b.baseTable).contains(id))
        }
      }
      .map(b => b.baseTable -> b)
      .toMap
  }

  def signedRows(oldRows: DataFrame, newRows: DataFrame): DataFrame = {
    require(
      org.apache.spark.sql.types.DataType.equalsIgnoreNullability(oldRows.schema, newRows.schema),
      "Public materialized-view schema changed across a policy transition"
    )
    require(
      !newRows.columns.exists(c =>
        c.equalsIgnoreCase("openivm_multiplicity") || c.equalsIgnoreCase("openivm_timestamp")
      ),
      "Public source columns conflict with reserved signed-delta metadata"
    )
    val exact   = supportsExactDiffCascade(newRows.schema)
    val removed = if (exact) oldRows.exceptAll(newRows) else oldRows
    val added   = if (exact) newRows.exceptAll(oldRows) else newRows
    import org.apache.spark.sql.functions.lit
    removed.withColumn("openivm_multiplicity", lit(-1)).unionByName(added.withColumn("openivm_multiplicity", lit(1)))
  }

  def registerLayoutDelta(spark: SparkSession, b: CdfChangeBatch): Unit = {
    def snapshot(version: Long) = MvProjectionSource.read(spark, b.baseTable, Map("versionAsOf" -> version.toString))
    signedRows(snapshot(b.startVersionExclusive), snapshot(b.endVersionInclusive))
      .withColumn("openivm_timestamp", org.apache.spark.sql.functions.current_timestamp())
      .createOrReplaceTempView(StagingDeltaView.deltaViewName(b.baseTable))
  }

  def consumers(spark: SparkSession, meta: MvMetadata, views: Seq[MvMetadata]): Set[String] = {
    val key      = metaName(meta.name)
    val identity = mvBackingIdentity(spark, meta).getOrElse(mvDependencyMapFailClosed(key, "missing backing table"))
    views
      .filterNot(m => metaName(m.name) == key || m.refreshPolicy == RefreshPolicy.Full)
      .flatMap { other =>
        readMvDependencyMap(other.properties) match {
          case Left(reason) => mvDependencyMapFailClosed(metaName(other.name), reason)
          case Right(deps) if deps.exists(_.key == key) =>
            val matching = other.sourceTables.filter(s => deltaPhysicalIdentity(spark, s).contains(identity))
            if (matching.isEmpty)
              mvDependencyMapFailClosed(key, s"consumer ${metaName(other.name)} no longer resolves to this MV")
            matching
          case _ => Nil
        }
      }
      .toSet
  }

  final case class Baseline(rows: DataFrame, capture: CdfCreateSnapshots.Captured, properties: Map[String, String])

  def baseline(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      pins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      sql: String
  ): Baseline = {
    val propagation = ChangePropagationFactory.forSession(spark)
    val plan        = spark.sql(sql).queryExecution.analyzed
    val capture     = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, pins, plan)
    val watermarks = if (propagation.requiresDmlInterception) {
      val pinned          = SparkTimeTravelSql.resolvedVersionPins(pins)
      val tracked         = meta.sourceTables.filterNot(s => pins.exists(_.emitsResolved == s))
      val upstreamSources = computeUpstreamMvByQual(spark, tracked).keySet
      capture.sources.filter(s => tracked.contains(s.name) && !upstreamSources.contains(s.name)).foreach { source =>
        require(
          StagingCatalog.ledger(spark, source.name).contains(SourceLedgerEntry(source.tableId, source.version)),
          s"Source ${source.name} changed while capturing its policy baseline; retry ALTER"
        )
      }
      propagation.currentWatermarks(spark, tracked) ++ pinned.map { case (src, v) =>
        src -> ChangeWatermark.DeltaVersion(v)
      }
    } else capture.versions.map { case (src, version) => src -> ChangeWatermark.DeltaVersion(version) }
    Baseline(
      capture.initialRows(spark, plan),
      capture,
      MvMetadata.changeWatermarkProperties(watermarks) ++
        (if (propagation.mode == ChangeFeedMode.Cdf) capture.properties else Map.empty[String, String])
    )
  }

  def publicSnapshot(
      spark: SparkSession,
      meta: MvMetadata,
      schema: StructType,
      names: PublicOutputNames,
      version: Long
  ): DataFrame = {
    val path   = meta.location.replace("`", "``")
    val filter = meta.properties.get("_ivm_having_pred").map(p => s" WHERE ($p)").getOrElse("")
    val suffix = meta.backingViewSuffix.getOrElse("")
    val raw    = spark.sql(s"SELECT * FROM delta.`$path` VERSION AS OF $version$filter $suffix")
    MvProjectionSource.project(raw, schema, names = names)
  }

  private def reject(meta: MvMetadata, policy: RefreshPolicy, detail: String): Nothing =
    throw new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          s"Cannot set REFRESH POLICY ${policy.sql} on ${sqlIdent(meta.name)}: $detail"
      )
    )

  def prepare(spark: SparkSession, meta: MvMetadata, policy: RefreshPolicy): MvMetadata = {
    val requested        = MvMetadata.refreshPolicyProperties(policy)
    val needsIncremental = policy == RefreshPolicy.Incremental || policy == RefreshPolicy.IncrementalStrict
    if (policy == RefreshPolicy.Full) {
      val obsolete = Set(
        MvMetadata.CompiledInitialLoadSqlKey,
        SparkExpressionPrepass.RestoredInitialLoadProperty,
        MvMetadata.RefreshDecisionKey,
        MvMetadata.LastCostModelHintKey,
        CdfCreateSnapshots.Property,
        "_ivm_grouped_window_input_v1",
        "_ivm_group_keys",
        "_ivm_count_col",
        "_ivm_having_pred"
      )
      val retained = meta.properties.filterNot { case (key, _) =>
        obsolete.contains(key) || key.startsWith("_ivm_compile_cache")
      }
      meta.copy(
        refreshType = RefreshTypeCode.FullRefresh,
        refreshTypeName = RefreshTypeCode.FullRefreshName,
        properties = retained ++ requested ++ MvMetadata.cascadeViewDeltaProperties(true) ++
          MvMetadata.refreshClassificationProperties(RefreshTypeCode.FullRefreshName, "policy_full")
      )
    } else if (meta.refreshPolicy != RefreshPolicy.Full) {
      if (needsIncremental && meta.refreshType == RefreshTypeCode.FullRefresh)
        reject(
          meta,
          policy,
          meta.properties.getOrElse(MvMetadata.RefreshReasonKey, "definition is not incrementally maintainable")
        )
      meta.copy(properties = meta.properties ++ requested)
    } else {
      val plan                                            = spark.sql(meta.querySql).queryExecution.analyzed
      val (sources, schemas, compileSchemas, shortToQual) = collectSourceSchemas(plan)
      require(sources.toSet == meta.sourceTables.toSet, "Source bindings changed since CREATE")
      ChangePropagationFactory.forSession(spark).validateSources(spark, sources)
      val binding = requirePinBinding(
        spark,
        SparkTimeTravelSql.PinIdentityOperation.Refresh,
        meta.name,
        meta.querySql,
        sources,
        shortToQual,
        meta.properties
      )
      val facts = WorkloadFactsRegistry
        .forRefresh()
        .discover(
          spark,
          sources,
          resolvedSourceSchemas = schemas -- binding.resolvedPins.map(_.operationalSource.alias)
        )
      val compiler = OpenIvmCompilers.forSession(spark)
      val request = CompileRequest(
        viewName = meta.name.table,
        viewSql = meta.querySql,
        sources = compileSchemas,
        sourceQualifiedNames = binding.friendlyByShort,
        sourceSnapshotPinnedPaths = pinnedPathByShort(binding),
        facts = WorkloadFacts(
          fkRelations = facts.fkRelations,
          uniqueKeys = facts.uniqueKeys,
          declareRelyFk = FeatureGate.declareRelyFkEnabled(spark)
        )
      )
      val bridge = SparkExpressionPrepass.prepare(
        meta.querySql,
        spark.sessionState.conf.caseSensitiveAnalysis,
        Some(compiler.compileCacheTier(request).split(":").last),
        Some(plan)
      )
      var overrideClass = Option.empty[EffectiveClassification]
      val compiled =
        try compiler.compile(request.copy(viewSql = bridge.sql))
        catch {
          case _: OpenIvmCompileException =>
            overrideClass = Some(authoritativeFullRefreshClassification("COMPILE_FAILED", "compile_failed"))
            CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", "")
        }
      val topK =
        validateTopKViewSpec(spark, extractTopKViewSpec(spark, meta.querySql), compiled, plan.output.map(_.name))
      val having =
        if (compiled.refreshType == RefreshTypeCode.AggregateHaving) extractHavingPredicateSql(plan) else None
      val classification = classifyEffectiveRefreshType(
        compiled,
        meta.name.table,
        topK,
        computeSimpleProjectionHasDataApply(
          spark,
          compiled,
          meta.name,
          meta.location,
          schemas,
          binding.friendlyByShort,
          pinnedClauseByShort(binding),
          pinnedPathByShort(binding)
        ),
        computeUpstreamSnapshotTriggerDetail(computeUpstreamMvByQual(spark, sources)),
        having,
        computeAggregateHavingDataColumns(spark, compiled, meta.querySql),
        overrideClass
      )
      if (needsIncremental && classification.refreshType == RefreshTypeCode.FullRefresh)
        reject(meta, policy, classification.reason)
      val incremental = classification.refreshType != RefreshTypeCode.FullRefresh
      if (incremental && MvDeterminism.varyingExpressions(plan).nonEmpty && !FeatureGate.allowNonDeterministic(spark))
        reject(meta, policy, "definition contains random or time-dependent expressions")
      if (
        incremental && (topK.suffixSql.nonEmpty || having.nonEmpty) &&
        (!meta.usesBackingDataTable || MvProjectionSource.isProjection(spark, sqlIdent(meta.name)))
      )
        reject(meta, policy, "this incremental strategy requires changing the public view's filter or limit")
      val initial = if (incremental && compiled.initialLoadSql.nonEmpty) {
        val restored = bridge.markers.restore(LptsSparkDialect.translate(compiled.initialLoadSql))
        bridge.markers.requireAllSeen()
        Map(
          MvMetadata.CompiledInitialLoadSqlKey -> compiled.initialLoadSql,
          SparkExpressionPrepass.RestoredInitialLoadProperty -> OpenIvmCompiler.reattachBareInitialLoadSources(
            restored,
            request
          )
        )
      } else Map.empty[String, String]
      val properties = meta.properties ++ requested ++ initial ++
        MvMetadata.cascadeViewDeltaProperties(classification.emitsCascadeViewDelta) ++
        MvMetadata.refreshClassificationProperties(classification.compileRefreshTypeName, classification.reason) ++
        Map("_ivm_group_keys" -> extractGroupKeys(plan).mkString(",")) ++
        extractCountStarAlias(plan).map("_ivm_count_col" -> _) ++ having.map("_ivm_having_pred" -> _)
      meta.copy(
        refreshType = classification.refreshType,
        refreshTypeName = classification.refreshTypeName,
        properties = properties
      )
    }
  }
}
