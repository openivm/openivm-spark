package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedGenerator, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common._
import org.openivm.spark.compiler.{
  CompiledRefresh,
  CompileRequest,
  LptsSparkDialect,
  OpenIvmCompileException,
  SparkExpressionPrepass,
  SparkTimeTravelSql
}

import scala.jdk.CollectionConverters._
import scala.util.Try

/**
 * Session-scoped "cold DAG" registry for dry-run materialized views.
 *
 * `EXPLAIN CREATE MATERIALIZED VIEW` and `SHOW REFRESH SQL FOR ...` compile a
 * view WITHOUT creating it. In a dbt DAG the models fire in dependency order
 * over one session, so a downstream MV's dry compile references upstream MVs
 * that were only explained (never materialized). To let the downstream query
 * resolve, each dry compile registers its user-facing output as an EMPTY,
 * schema-only managed table.
 *
 * A temp view will NOT work here: [[MvCommandHelper.collectSourceSchemas]] only
 * recognises catalog `LogicalRelation`s / `DataSourceV2Relation`s (temp views
 * are inlined during analysis and never surface as a named source), so openivm
 * would not see the upstream MV as a source table. An empty managed table does
 * surface, carries the right schema, and is naturally ephemeral (it lives only
 * in the session's throwaway catalog/warehouse — no data is written).
 */
object DryRunMvRegistry {
  private val StubProperty = "openivm.dryRun.stub"

  /** Unique keys EXPLAIN derived for each stub, by the token its table properties carry. */
  private val derivedKeys = new java.util.concurrent.ConcurrentHashMap[String, Seq[Seq[String]]]()

  /** Register `name`'s empty, schema-only output so downstream dry compiles in
    * the same session can resolve it as a source. Best-effort: a failure to
    * register just means a later dry compile over this MV reports the usual
    * "table or view not found" error. `keys` are the unique keys of its output.
    * A table that is not such a stand-in is left as it is, and downstream dry compiles read it instead.
    */
  def register(
      spark: SparkSession,
      name: TableIdentifier,
      schema: StructType,
      keys: => Seq[Seq[String]] = Seq.empty
  ): Unit = {
    if (schema.isEmpty || !FeatureGate.explainStandIns(spark)) return
    val ident = MvCommandHelper.sqlIdent(name)
    val token = java.util.UUID.randomUUID().toString
    try {
      if (existingProperties(spark, ident).exists(!_.contains(StubProperty))) return
      name.database.foreach(db => spark.sql(s"CREATE DATABASE IF NOT EXISTS `${db.replace("`", "``")}`"))
      spark.sql(s"DROP TABLE IF EXISTS $ident")
      derivedKeys.put(token, keys)
      // A Delta table, like the view it stands in for, so any Delta catalog can scan it.
      spark.sql(
        s"CREATE TABLE $ident (${schema.toDDL}) USING DELTA " +
          s"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', '$StubProperty' = '$token')"
      )
    } catch {
      case _: Throwable => ()
    }
  }

  /** The properties of the table or view named `ident`, empty when they can't be read, or None when none exists. */
  private def existingProperties(spark: SparkSession, ident: String): Option[Map[String, String]] =
    if (!spark.catalog.tableExists(ident)) None
    else
      Some(
        Try(spark.table(ident).queryExecution.analyzed.collectFirst {
          case relation: LogicalRelation if relation.catalogTable.nonEmpty =>
            properties(spark, relation.catalogTable.get, always = true)
          case relation: DataSourceV2Relation => relation.table.properties().asScala.toMap
        }).toOption.flatten.getOrElse(Map.empty)
      )

  /** Drops the stand-in EXPLAIN registered as `name`, if one is there, so CREATE can take the name. */
  private[commands] def dropStandIn(spark: SparkSession, name: TableIdentifier): Unit = {
    val ident = MvCommandHelper.sqlIdent(name)
    if (existingProperties(spark, ident).exists(_.contains(StubProperty))) spark.sql(s"DROP TABLE IF EXISTS $ident")
  }

  /** A table's properties. Delta keeps TBLPROPERTIES in its log, not in the session catalog's entry, so a stand-in's
    * are read through the catalog's table, which reads that log. Stand-ins exist only when they're turned on, so
    * unless `always`, a table is read this way only then.
    */
  private[commands] def properties(
      spark: SparkSession,
      table: org.apache.spark.sql.catalyst.catalog.CatalogTable,
      always: Boolean = false
  ): Map[String, String] =
    if (table.properties.contains(StubProperty) || !(always || FeatureGate.explainStandIns(spark))) table.properties
    else
      table.properties ++ Try {
        val catalog = spark.sessionState.catalogManager.catalog(table.identifier.catalog.getOrElse("spark_catalog"))
        catalog
          .asInstanceOf[org.apache.spark.sql.connector.catalog.TableCatalog]
          .loadTable(Identifier.of(table.identifier.database.toArray, table.identifier.table))
          .properties()
          .asScala
          .toMap
      }.getOrElse(Map.empty[String, String])

  /** The unique keys EXPLAIN derived for the stub with these table properties. */
  private[commands] def keys(properties: Map[String, String]): Option[Seq[Seq[String]]] =
    properties.get(StubProperty).flatMap(token => Option(derivedKeys.get(token)))

  /** Whether `table` is a schema-only stand-in that EXPLAIN registered. */
  private[commands] def isStub(table: Option[org.apache.spark.sql.catalyst.catalog.CatalogTable]): Boolean =
    table.exists(_.properties.contains(StubProperty))
}

/**
 * Side-effect-free "compile only" path shared by `EXPLAIN CREATE MATERIALIZED
 * VIEW` (#4) and `SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW` (#25).
 *
 * It resolves the source schemas, runs the openivm compile, applies the SAME
 * [[MvCommandHelper.classifyEffectiveRefreshType]] verdict the live CREATE
 * path uses (so EXPLAIN can never disagree with a real CREATE), and rewrites
 * the compiled program to the Spark-executable statements a REFRESH would run.
 *
 * Nothing is materialised: no MV Delta table, no staging, no query-log rows,
 * no execution. The only permitted side effect is [[DryRunMvRegistry]] cold-DAG
 * stub registration, which callers opt into explicitly.
 */
object MvDryCompile {

  /** The dry-compile result surfaced to the two introspection commands. `frozen` is `analyzed` with any clock
    * the classification binds already fixed, as CREATE checks it for random or time-dependent expressions, and
    * `clocked` says whether the view refreshes through that clock binding. `clockWindow` is the
    * CLOCK_WINDOW_RECOMPUTE analysis of a definition that reads the clock and no exact recognizer claims.
    */
  final case class DryCompileResult(
      name: TableIdentifier,
      classification: MvCommandHelper.EffectiveClassification,
      compiled: CompiledRefresh,
      sourceTables: Seq[String],
      rewrittenStatements: Seq[String],
      outputSchema: StructType,
      analyzed: LogicalPlan,
      frozen: LogicalPlan,
      clocked: Boolean = false,
      clockWindow: Option[Either[ClockWindow.Refusal, ClockWindow.Admission]] = None
  )

  /** The reason recorded when relation-local Delta inputs admit no signed incremental plan. */
  val NoSignedInputPlanReason = "no_signed_delta_input_plan"

  def dryCompile(
      spark: SparkSession,
      name: TableIdentifier,
      userQueryText: String,
      clusterColumns: Seq[String] = Seq.empty,
      policy: RefreshPolicy = RefreshPolicy.Auto,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration] = Seq.empty,
      properties: Map[String, String] = Map.empty
  ): DryCompileResult = {
    // Clustering is a physical-layout hint only; it changes neither the refresh
    // classification nor the rewritten SQL, so it is intentionally unused here.
    val _ = clusterColumns
    // Classify exactly what CREATE compiles; the registry keeps the public schema.
    val queryText     = PublicOutputNames.plan(spark, userQueryText).fold(userQueryText)(_.physicalSql)
    lazy val original = Try(classify(spark, name, userQueryText, queryText, policy, sourceOptions, properties))
    semiJoinRewrite(spark, name, userQueryText, queryText, policy, sourceOptions, properties)(original)
      .fold(original.get)(_._2)
  }

  /** The definition CREATE maintains instead of `queryText` when that compiles only to a full recompute: its semi-
    * and anti-joins written as joins to their subqueries' distinct keys, when that definition is incremental.
    */
  private[commands] def semiJoinDefinition(
      spark: SparkSession,
      name: TableIdentifier,
      queryText: String,
      policy: RefreshPolicy,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration],
      properties: Map[String, String]
  ): Option[String] =
    semiJoinRewrite(spark, name, queryText, queryText, policy, sourceOptions, properties)(
      Try(classify(spark, name, queryText, queryText, policy, sourceOptions, properties))
    ).map(_._1)

  // A definition the engine already maintains keeps its own plan; only a full recompute is rewritten.
  private def semiJoinRewrite(
      spark: SparkSession,
      name: TableIdentifier,
      userQueryText: String,
      queryText: String,
      policy: RefreshPolicy,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration],
      properties: Map[String, String]
  )(original: => Try[DryCompileResult]): Option[(String, DryCompileResult)] =
    if (policy == RefreshPolicy.Full || sourceOptions.nonEmpty) None
    else
      SemiJoins.rewrite(spark, queryText).filterNot(_ => original.toOption.exists(incremental)).flatMap { rewritten =>
        Try(classify(spark, name, userQueryText, rewritten, policy, sourceOptions, properties)).toOption
          .filter(incremental)
          .map(rewritten -> _)
      }

  private def incremental(result: DryCompileResult): Boolean =
    result.classification.refreshType != RefreshTypeCode.FullRefresh

  private def classify(
      spark: SparkSession,
      name: TableIdentifier,
      userQueryText: String,
      queryText: String,
      policy: RefreshPolicy,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration],
      properties: Map[String, String]
  ): DryCompileResult = {
    import MvCommandHelper._

    val (qualNames, qualSchemas, compileSchemas, shortToQual) =
      collectSourceSchemas(StatementSnapshots.analyzed(spark, queryText))

    // Same centralized VALIDATED binding the CREATE/REFRESH paths use, so the dry
    // classification resolves, validates, and compiles against the SQL-visible
    // qualifiers a Fabric alias produces exactly as the real compile does -- a
    // duplicate short or an unverifiable pin hard-fails here too.
    val pinBinding = requirePinBinding(
      spark,
      SparkTimeTravelSql.PinIdentityOperation.Create,
      name,
      queryText,
      qualNames,
      shortToQual,
      Map.empty
    )
    val analyzed     = StatementSnapshots.analyzed(spark, queryText)
    val outputSchema = StatementSnapshots.analyzed(spark, userQueryText).schema
    if (qualNames.isEmpty && FullSourceSnapshot.isConstant(analyzed))
      return DryCompileResult(
        name,
        StaticClassification,
        StaticCompileResult,
        qualNames,
        Seq.empty,
        outputSchema,
        analyzed,
        analyzed
      )

    // CREATE classifies relation-local Delta inputs and admitted clocks with a signed program, not the compiler.
    val signed: Option[Option[ClockedCdf.Program]] =
      if (sourceOptions.isEmpty) None
      else {
        DeltaInputs.resolve(spark, analyzed, sourceOptions, qualNames)
        try Some(Some(DeltaInputs.program(spark, queryText, analyzed, qualNames, properties = properties)))
        catch { case _: DeltaInputs.NoInputPlan => Some(None) }
      }
    val program = signed.getOrElse(ClockedCdf.admit(spark, policy, queryText, analyzed, qualNames, properties))
    if (signed.isEmpty) requireDistinctCdfSourceNames(spark, qualNames, usesCompiler = program.isEmpty)
    signed match {
      case Some(None) =>
        return DryCompileResult(
          name,
          authoritativeFullRefreshClassification(RefreshTypeCode.FullRefreshName, NoSignedInputPlanReason),
          CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", ""),
          qualNames,
          Seq.empty,
          outputSchema,
          analyzed,
          analyzed
        )
      case _ =>
    }
    program match {
      case Some(p) =>
        return DryCompileResult(
          name,
          p.classification,
          p.compiled,
          qualNames,
          Seq.empty,
          outputSchema,
          analyzed,
          p.plan.frozen,
          clocked = true,
          clockWindow = p.plan match {
            case window: ClockWindow.Recompute => Some(scala.util.Right(window.admission))
            case _                             => None
          }
        )
      case None =>
    }
    // Intercept mode has no clocked CDF program. As CREATE does, INCREMENTAL and INCREMENTAL STRICT recompute a view
    // whose clock reads only bounded inputs at the instant of each refresh.
    val intercepted =
      if (
        signed.isEmpty && ChangePropagationFactory.forSession(spark).requiresDmlInterception &&
        (policy == RefreshPolicy.Incremental || policy == RefreshPolicy.IncrementalStrict) &&
        pinBinding.resolvedPins.isEmpty && ClockWindow.clocked(analyzed) && FeatureGate.clockWindowEnabled(spark)
      ) ClockWindow.admit(spark, analyzed, qualNames, properties = properties).toOption
      else None
    intercepted match {
      case Some(admission) =>
        return DryCompileResult(
          name,
          ClockWindow.classification,
          CompiledRefresh(RefreshTypeCode.ClockWindowRecompute, RefreshTypeCode.ClockWindowRecomputeName, "", ""),
          qualNames,
          Seq.empty,
          outputSchema,
          analyzed,
          analyzed,
          clockWindow = Some(scala.util.Right(admission))
        )
      case None =>
    }

    // Best-effort workload facts. Cold-DAG stub tables are plain parquet (not
    // Delta), so stats/constraint discovery may throw — fall back to defaults.
    val workloadFacts: WorkloadFacts =
      try {
        val constraintFacts = WorkloadFactsRegistry.forRefresh().discover(spark, qualNames)
        val statsFacts      = SparkDeltaStatsService.forRefresh().workloadFactsFor(spark, qualNames)
        statsFacts.copy(
          fkRelations = constraintFacts.fkRelations,
          uniqueKeys = constraintFacts.uniqueKeys
        )
      } catch {
        case _: Throwable => WorkloadFacts()
      }

    lazy val compiler = OpenIvmCompilers.forSession(spark)
    lazy val expressionBridge = SparkExpressionPrepass.prepare(
      queryText,
      spark.sessionState.conf.caseSensitiveAnalysis,
      analyzedPlan = Some(analyzed)
    )
    lazy val compileRequest = CompileRequest(
      viewName = name.table,
      viewSql = expressionBridge.nativeSql,
      sources = compileSchemas,
      sourceQualifiedNames = pinBinding.friendlyByShort,
      sourceSnapshotPinnedPaths = pinnedPathByShort(pinBinding),
      facts = workloadFacts
    )
    val sourceFreeGenerator      = qualNames.isEmpty && hasSparkGenerator(analyzed)
    val unsupportedMarkerOperand = !sourceFreeGenerator && !expressionBridge.supportsNativeCompile
    // A definition the native compiler rejects is classified as CREATE classifies it, not reported as an error.
    val nativeCompile =
      if (sourceFreeGenerator || unsupportedMarkerOperand) None
      else
        try Some(compiler.compile(compileRequest))
        catch { case _: OpenIvmCompileException => None }
    val compileFailed = !sourceFreeGenerator && !unsupportedMarkerOperand && nativeCompile.isEmpty
    val compiled =
      nativeCompile.getOrElse(CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", ""))

    val location = mvLocation(spark, name)

    val simpleProjectionHasDataApply =
      computeSimpleProjectionHasDataApply(
        spark,
        compiled,
        name,
        location,
        qualSchemas,
        pinBinding.friendlyByShort,
        sourceSnapshotPins = pinnedClauseByShort(pinBinding),
        sourceSnapshotPinnedPaths = pinnedPathByShort(pinBinding)
      )
    lazy val sparkInitialLoadSql = restoreSparkInitialLoad(
      compiled,
      expressionBridge,
      compileRequest,
      ExactDecimalAverage.definitionColumns(analyzed)
    )
    val aggregateHavingDataColumns =
      computeAggregateHavingDataColumns(spark, compiled, queryText, sparkInitialLoadSql)
    val topKViewSpec = validateTopKViewSpec(
      spark,
      extractTopKViewSpec(spark, queryText),
      sparkInitialLoadSql,
      analyzed.output.map(_.name)
    )
    val publicationHaving =
      publicationHavingPredicate(spark, compiled.refreshType, expressionBridge, analyzed, sparkInitialLoadSql)
    val rawHavingPred                 = publicationHaving.toOption.flatten
    val upstreamMvByQual              = computeUpstreamMvByQual(spark, qualNames)
    val upstreamSnapshotTriggerDetail = computeUpstreamSnapshotTriggerDetail(upstreamMvByQual)

    val classification =
      if (sourceFreeGenerator)
        authoritativeFullRefreshClassification(RefreshTypeCode.FullRefreshName, "no_real_delta")
      else if (unsupportedMarkerOperand || compileFailed)
        authoritativeFullRefreshClassification("COMPILE_FAILED", "compile_failed")
      else
        classifyEffectiveRefreshType(
          compiled = compiled,
          viewShortName = name.table,
          topKViewSpec = topKViewSpec,
          simpleProjectionHasDataApply = simpleProjectionHasDataApply,
          upstreamSnapshotTriggerDetail = upstreamSnapshotTriggerDetail,
          rawHavingPred = rawHavingPred,
          aggregateHavingDataColumns = aggregateHavingDataColumns,
          unboundGroupHaving = publicationHaving.swap.toOption,
          roundedHaving = expressionBridge.roundedHaving,
          unmaintained = MvCommandHelper.unmaintained(analyzed)
        )

    val (verdict, rewrittenStatements, _) = validatedProgram(
      spark,
      name,
      classification,
      refuse = None,
      program = candidate =>
        dryRewrite(
          spark,
          name,
          location,
          compiled,
          candidate,
          topKViewSpec,
          queryText,
          qualSchemas,
          pinBinding.friendlyByShort,
          pinBinding.resolvedPins,
          expressionBridge,
          pathBindUserFullQuery(name, queryText, pinBinding, qualNames, pinBinding.resolvedPins)
        )
    )
    // The verdict above is the default policy's. Under INCREMENTAL or INCREMENTAL STRICT, CREATE recomputes a bounded
    // clock-reading view at each refresh's instant, unless an exact clocked CDF recognizer claims it first.
    val clockWindow =
      if (
        !ClockWindow.clocked(analyzed) || qualNames.isEmpty || pinBinding.resolvedPins.nonEmpty ||
        !FeatureGate.clockWindowEnabled(spark)
      ) None
      else {
        val claimed = ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf &&
          scala.util
            .Try(ClockedCdf.prepare(spark, queryText, analyzed, qualNames, properties = properties))
            .toOption
            .flatten
            .exists(program => !program.plan.isInstanceOf[ClockWindow.Recompute])
        if (claimed) None
        else {
          // Intercept mode reads every input no window bounds whole; CDF and Delta-input views keep state of those
          // they only aggregate.
          val maintain = FeatureGate.clockWindowMaintainedReadsEnabled(spark) &&
            !(signed.isEmpty && ChangePropagationFactory.forSession(spark).requiresDmlInterception)
          Some(
            ClockWindow.admit(
              spark,
              analyzed,
              qualNames,
              refuseOversized = false,
              properties = properties,
              maintain = maintain
            )
          )
        }
      }
    DryCompileResult(
      name,
      verdict,
      compiled,
      qualNames,
      rewrittenStatements,
      outputSchema,
      analyzed,
      analyzed,
      clockWindow = clockWindow
    )
  }

  /** A refresh statement that Spark cannot run: it does not parse, or it calls a table function or generator that does
    * not exist.
    */
  private[commands] final case class RefreshStatementFailure(statement: Int, kind: String, reason: String) {
    def message: String = s"statement $statement$kind: $reason"

    /** The cause's first line, without the SQL text that Spark appends to a parse error. */
    def summary: String = s"statement $statement$kind: ${reason.split('\n').map(_.trim).find(_.nonEmpty).getOrElse("")}"
  }

  /** Check routine names without resolving refresh-time relations or executing any commands. */
  private[spark] def validateRefreshStatements(
      spark: SparkSession,
      name: TableIdentifier,
      statements: Seq[String]
  ): Unit =
    refreshStatementFailure(spark, statements).foreach { failure =>
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"INVALID_MATERIALIZED_VIEW_REFRESH_SQL: ${MvCommandHelper.sqlIdent(name)} ${failure.message}")
      )
    }

  /** The first statement that Spark cannot run, checked without resolving refresh-time relations or executing any. */
  private[commands] def refreshStatementFailure(
      spark: SparkSession,
      statements: Seq[String]
  ): Option[RefreshStatementFailure] = {
    val state          = spark.sessionState
    val catalogManager = state.catalogManager

    def tableFunctionExists(parts: Seq[String]): Boolean = {
      val isRegistered = parts.size == 1 && state.tableFunctionRegistry.functionExists(FunctionIdentifier(parts.head))
      if (isRegistered) true
      else {
        val (catalog, namespace) =
          if (parts.size == 1) (catalogManager.currentCatalog, catalogManager.currentNamespace)
          else if (catalogManager.isCatalogRegistered(parts.head))
            (catalogManager.catalog(parts.head), parts.tail.init.toArray)
          else (catalogManager.currentCatalog, parts.init.toArray)
        catalog match {
          case functions: FunctionCatalog => functions.functionExists(Identifier.of(namespace, parts.last))
          case _                          => false
        }
      }
    }

    statements.iterator.zipWithIndex
      .map { case (statement, index) =>
        var kind = ""
        try {
          val plan = state.sqlParser.parsePlan(statement)
          kind = s" (${plan.nodeName})"
          val visited = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
          def check(root: LogicalPlan): Unit = {
            if (visited.put(root, java.lang.Boolean.TRUE) == null) {
              val checked = state.analyzer.LookupFunctions(root)
              checked.foreach { node =>
                node match {
                  case function: UnresolvedTableValuedFunction if !tableFunctionExists(function.name) =>
                    throw new AnalysisException(
                      "_LEGACY_ERROR_TEMP_2273",
                      Map(
                        "message" ->
                          s"Unresolved table function ${function.name.mkString(".")}"
                      )
                    )
                  case _ =>
                }
                node.expressions.foreach(_.foreach {
                  case generator: UnresolvedGenerator
                      if !state.functionRegistry.functionExists(generator.name) &&
                        !state.catalog.isPersistentFunction(generator.name) =>
                    throw new AnalysisException(
                      "_LEGACY_ERROR_TEMP_2273",
                      Map(
                        "message" ->
                          s"Unresolved generator ${generator.name.unquotedString}"
                      )
                    )
                  case _ =>
                })
                node.subqueries.foreach(check)
                node.innerChildren.collect { case inner: LogicalPlan => inner }.foreach(check)
              }
            }
          }
          check(plan)
          None
        } catch {
          case e: AnalysisException => Some(RefreshStatementFailure(index + 1, kind, e.getMessage))
        }
      }
      .collectFirst { case Some(failure) => failure }
  }

  /** The reason recorded when a view is recomputed in full because Spark cannot run its incremental program. */
  val RefreshSqlInvalidReason = "refresh_sql_invalid"

  /** Validates the program that refreshes of a view classified as `classification` would run. Returns the verdict, its
    * program and, when validation changed the verdict, the cause. Spark cannot run every incremental program that the
    * compiler emits, and such a program is handled like one that does not compile: `refuse` rejects the view when the
    * policy requires incremental maintenance, and otherwise the view is recomputed in full. A full-recompute program
    * that Spark cannot run still fails.
    */
  private[commands] def validatedProgram(
      spark: SparkSession,
      name: TableIdentifier,
      classification: MvCommandHelper.EffectiveClassification,
      refuse: Option[String => Nothing],
      program: MvCommandHelper.EffectiveClassification => Seq[String]
  ): (MvCommandHelper.EffectiveClassification, Seq[String], Option[String]) = {
    val statements = program(classification)
    if (classification.refreshType == RefreshTypeCode.FullRefresh) {
      validateRefreshStatements(spark, name, statements)
      (classification, statements, None)
    } else
      refreshStatementFailure(spark, statements) match {
        case None => (classification, statements, None)
        case Some(failure) =>
          refuse.foreach(
            _(
              s"$RefreshSqlInvalidReason: Spark cannot run its ${classification.refreshTypeName} refresh program " +
                s"(${failure.summary}). Use REFRESH POLICY AUTO or FULL to recompute it in full"
            )
          )
          val full = MvCommandHelper.authoritativeFullRefreshClassification(
            classification.compileRefreshTypeName,
            RefreshSqlInvalidReason
          )
          val fullStatements = program(full)
          validateRefreshStatements(spark, name, fullStatements)
          (full, fullStatements, Some(failure.summary))
      }
  }

  /** Rejects a CREATE whose INCREMENTAL or INCREMENTAL STRICT policy the view cannot meet. */
  private[commands] def refuseIncremental(name: TableIdentifier, policy: RefreshPolicy)(detail: String): Nothing =
    throw new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          s"MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: ${MvCommandHelper.sqlIdent(name)} cannot use ${policy.sql}: $detail"
      )
    )

  /** Produce the Spark-executable statements a REFRESH would run, mirroring
    * [[CreateMaterializedViewCommand]] / [[RefreshMaterializedViewCommand]]:
    * FULL_REFRESH → the single INSERT OVERWRITE envelope; incremental types →
    * the [[SparkRefreshRewriter]] program. Pure string transforms only.
    */
  private[commands] def dryRewrite(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      compiled: CompiledRefresh,
      classification: MvCommandHelper.EffectiveClassification,
      topKViewSpec: MvCommandHelper.TopKViewSpec,
      queryText: String,
      qualSchemas: Map[String, StructType],
      shortToQual: Map[String, String],
      resolvedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      expressionBridge: => SparkExpressionPrepass.Prepared,
      fullQuery: => String
  ): Seq[String] = {
    import MvCommandHelper._
    if (classification.refreshType == RefreshTypeCode.FullRefresh) {
      SparkMergeAssembler
        .assemble(
          AssemblyInput(
            refreshType = RefreshTypeCode.FullRefresh,
            refreshTypeName = "FULL_REFRESH",
            deltaSql = fullQuery,
            mvName = metaName(name),
            mvLocation = location
          )
        )
        .statements
    } else if (compiled.sql.isEmpty) {
      Seq.empty
    } else {
      val viewDeltaPath = s"${location.stripSuffix("/")}/__openivm_view_delta"
      val having        = publishesHaving(classification.refreshType, expressionBridge.hasPublicationHaving)
      val writeTarget =
        if (having || topKViewSpec.suffixSql.nonEmpty)
          dataTableId(name)
        else name
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = compiled.sql,
          mvName = writeTarget,
          mvLocation = location,
          viewLogicalName = compiled.maintenanceViewName(name.table),
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          postProcess = sql => {
            val translated = LptsSparkDialect.translate(compiled.restoreMaintenanceViewName(sql, name.table))
            expressionBridge.markers.restore(translated)
          },
          sourceSchemas = qualSchemas.map { case (qual, schema) =>
            qual.split("\\.").last -> schema.fieldNames.toSeq
          },
          sourceQualifiedNames = shortToQual,
          // Diagnostics must mirror execution: REFRESH re-applies the user's
          // snapshot pins to openivm's live-source reads, so the dry program
          // has to show them too — keyed by the leaf the compiler rewrite uses,
          // via the verified binding when available.
          sourceSnapshotPins =
            if (resolvedPins.nonEmpty)
              resolvedPins.map(pin => pin.pin.shortName -> pin.pin.clause).toMap
            else if (SparkTimeTravelSql.hasSnapshotPin(queryText))
              SparkTimeTravelSql.pinsByShortSource(queryText, qualSchemas.keySet.toSeq ++ shortToQual.values.toSeq)
            else Map.empty,
          // Verified Delta path per pinned source so the dry incremental program
          // path-binds its pinned reads exactly as REFRESH executes them. Same
          // keys (pin.shortName) as sourceSnapshotPins above when the binding is
          // resolved; a pinned body always reaches here with resolvedPins set
          // (requirePinBinding validated it), so no key is left without a path.
          sourceSnapshotPinnedPaths =
            resolvedPins.map(pin => pin.pin.shortName -> pin.operationalSource.deltaLogDataPath).toMap,
          semiJoinPruneEnabled = FeatureGate.semiJoinPruneEnabled(spark),
          fkTermPruneEnabled = FeatureGate.fkTermPruneEnabled(spark),
          materializeUnpinnedOldSnapshot = true,
          caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
        )
        .statements
      expressionBridge.markers.requireAllSeen(excludePublicationHaving = having)
      rewritten ++ RefreshFailureInjection.invalidRefreshStatements(spark)
    }
  }
}
