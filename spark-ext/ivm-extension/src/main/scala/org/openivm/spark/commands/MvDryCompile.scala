package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{
  CTESubstitution,
  RelationTimeTravel,
  UnresolvedGenerator,
  UnresolvedRelation,
  UnresolvedTableValuedFunction
}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier}
import org.apache.spark.sql.delta.DeltaLog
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
import scala.util.control.NonFatal

/**
 * "Cold DAG" registry for dry-run materialized views.
 *
 * `EXPLAIN CREATE MATERIALIZED VIEW` and `SHOW REFRESH SQL FOR ...` compile a
 * view WITHOUT creating it. In a dbt DAG the models fire in dependency order
 * over one session, so a downstream MV's dry compile references upstream MVs
 * that were only explained (never materialized). With
 * `spark.openivm.explain.standIns` on, each dry compile registers its
 * user-facing output as an EMPTY, schema-only stand-in that later dry compiles
 * resolve the view's name to.
 *
 * A dry run never creates or drops anything in a user's catalog (#356). A
 * stand-in is an empty Delta table at a scratch path of this driver, outside
 * every database, and only a dry run's analysis reads it: [[ResolveDryRunStandIns]]
 * resolves a name the catalog does not have to it, under a catalog identity with
 * that name, so [[MvCommandHelper.collectSourceSchemas]] sees the upstream view as
 * a named Delta source. A temp view would not do: it is inlined during analysis
 * and never surfaces as a named source. A name the catalog has is read as it is.
 */
object DryRunMvRegistry {
  private val StubProperty = "openivm.dryRun.stub"

  /** Unique keys EXPLAIN derived for each stub, by the token its table properties carry. */
  private val derivedKeys = new java.util.concurrent.ConcurrentHashMap[String, Seq[Seq[String]]]()

  private final case class StandIn(identifier: TableIdentifier, path: String)

  /** Stand-ins by the lower-cased catalog, database and table name they answer to. */
  private val standIns = new java.util.concurrent.ConcurrentHashMap[String, StandIn]()

  // Why a stand-in could not be registered, by the same names.
  private val failures = new java.util.concurrent.ConcurrentHashMap[String, Throwable]()

  // How many dry runs this thread is inside: only their analysis resolves stand-ins.
  private val dryRuns = new ThreadLocal[Integer] { override def initialValue(): Integer = 0 }

  private lazy val scratch: java.io.File = {
    val dir = java.nio.file.Files.createTempDirectory("openivm-dry-run-").toFile
    sys.addShutdownHook(org.apache.commons.io.FileUtils.deleteQuietly(dir))
    dir
  }

  /** Runs `body` as a dry run, whose analysis reads the stand-ins registered so far. */
  def dryRun[A](body: => A): A = {
    dryRuns.set(dryRuns.get + 1)
    try body
    finally dryRuns.set(dryRuns.get - 1)
  }

  /** Whether this thread is in a dry run that has stand-ins to read. */
  private[commands] def active: Boolean = dryRuns.get > 0 && !(standIns.isEmpty && failures.isEmpty)

  private def key(spark: SparkSession, parts: Seq[String]): Option[(String, TableIdentifier)] = {
    val identifier = parts match {
      case Seq(table)                    => Some((spark.catalog.currentCatalog(), spark.catalog.currentDatabase, table))
      case Seq(database, table)          => Some((spark.catalog.currentCatalog(), database, table))
      case Seq(catalog, database, table) => Some((catalog, database, table))
      case _                             => None
    }
    identifier.map { case (catalog, database, table) =>
      Seq(catalog, database, table).map(_.toLowerCase(java.util.Locale.ROOT)).mkString("\u0000") ->
        TableIdentifier(table, Some(database), Some(catalog))
    }
  }

  // The registered name `parts` spells: its exact name, else the only one that names the same lakehouse schema.
  private def registered(
      spark: SparkSession,
      names: java.util.concurrent.ConcurrentHashMap[String, _],
      parts: Seq[String]
  ): Option[String] =
    key(spark, parts).flatMap { case (exact, identifier) =>
      if (names.containsKey(exact)) Some(exact)
      else {
        val table = identifier.table.toLowerCase(java.util.Locale.ROOT)
        val same = names.keySet.asScala.toSeq.filter { name =>
          val other = name.split('\u0000').toSeq
          other.last == table && LakehouseRoots.sameLakehouseSchema(
            spark,
            identifier.catalog.toSeq ++ identifier.database,
            other.init
          )
        }
        if (same.size == 1) same.headOption else None
      }
    }

  /** Register `name`'s empty, schema-only output so downstream dry compiles
    * resolve it as a source. A failure to register fails only a later dry
    * compile over this MV, which reports it. `keys` are the unique keys of its
    * output. A name the catalog has is left as it is, and downstream dry
    * compiles read that relation instead.
    */
  def register(
      spark: SparkSession,
      name: TableIdentifier,
      schema: StructType,
      keys: => Seq[Seq[String]] = Seq.empty
  ): Unit = {
    if (schema.isEmpty || !FeatureGate.explainStandIns(spark)) return
    val parts = name.catalog.toSeq ++ name.database.toSeq :+ name.table
    try
      if (!MvCatalog.relationExists(spark, MvCommandHelper.sqlIdent(name)))
        key(spark, parts).foreach { case (standIn, identifier) =>
          val token = java.util.UUID.randomUUID().toString
          val path  = new java.io.File(scratch, token).toURI.toString
          // A Delta table, like the view it stands in for, so any dry run reads it as it reads a view.
          spark.sql(
            s"CREATE TABLE delta.`${path.replace("`", "``")}` (${schema.toDDL}) USING DELTA " +
              s"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', '$StubProperty' = '$token')"
          )
          derivedKeys.put(token, keys)
          standIns.put(standIn, StandIn(identifier, path))
          failures.remove(standIn)
        }
    catch {
      case NonFatal(error) =>
        Try(key(spark, parts)).toOption.flatten.foreach { case (name, _) => failures.put(name, error) }
    }
  }

  /** The stand-in a dry run reads for the relation named `parts`, which the catalog does not have. */
  private[commands] def standIn(spark: SparkSession, parts: Seq[String]): Option[LogicalPlan] =
    if (!active) None
    else
      registered(spark, standIns, parts)
        .orElse {
          registered(spark, failures, parts).foreach { name =>
            throw new IllegalStateException(
              s"EXPLAIN could not register an empty stand-in for ${parts.mkString(".")}, which this definition reads",
              failures.get(name)
            )
          }
          None
        }
        .flatMap(name => Option(standIns.get(name)))
        .flatMap { standIn =>
          Try {
            val log      = DeltaLog.forTable(spark, new Path(standIn.path))
            val snapshot = log.update()
            val table = CatalogTable(
              identifier = standIn.identifier,
              tableType = CatalogTableType.EXTERNAL,
              storage = CatalogStorageFormat.empty.copy(locationUri = Some(new java.net.URI(standIn.path))),
              schema = snapshot.schema,
              provider = Some("delta"),
              properties = snapshot.metadata.configuration
            )
            LogicalRelation(log.createRelation(Nil, Some(snapshot), Some(table), false))
              .copy(catalogTable = Some(table))
          }.toOption
        }

  /** Forgets the stand-in registered for `name`, which CREATE is about to give a relation. */
  private[commands] def forget(spark: SparkSession, name: TableIdentifier): Unit = {
    val parts = name.catalog.toSeq ++ name.database.toSeq :+ name.table
    registered(spark, standIns, parts).foreach(standIns.remove)
    registered(spark, failures, parts).foreach(failures.remove)
  }

  /** The unique keys EXPLAIN derived for the stub with these table properties. */
  private[commands] def keys(properties: Map[String, String]): Option[Seq[Seq[String]]] =
    properties.get(StubProperty).flatMap(token => Option(derivedKeys.get(token)))

  /** Whether `table` is a schema-only stand-in that EXPLAIN registered. */
  private[commands] def isStub(table: Option[CatalogTable]): Boolean =
    table.exists(_.properties.contains(StubProperty))
}

/** Resolves, during a dry run only, a relation the catalog does not have to the stand-in a dry run registered for its
  * name. The catalog's relations resolve first, so one a name already has is read as it is.
  */
private[spark] final class ResolveDryRunStandIns(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!DryRunMvRegistry.active) plan
    else
      plan.resolveOperatorsDown {
        case relation: UnresolvedRelation if !relation.isStreaming =>
          DryRunMvRegistry
            .standIn(session, relation.multipartIdentifier)
            .fold[LogicalPlan](relation)(SubqueryAlias(relation.multipartIdentifier, _))
      }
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
    * `publicOutputs` maps each output that `analyzed` spells under another name, as CREATE records it, to that name.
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
      clockWindow: Option[Either[ClockWindow.Refusal, ClockWindow.Admission]] = None,
      sourceSchemas: Map[String, StructType] = Map.empty,
      physicalLoad: () => String = () => "",
      definitionLoad: () => String = () => "",
      publicOutputs: PublicOutputNames = PublicOutputNames.Empty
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
    val planned       = PublicOutputNames.plan(spark, userQueryText)
    val queryText     = planned.fold(userQueryText)(_.physicalSql)
    lazy val original = Try(classify(spark, name, userQueryText, queryText, policy, sourceOptions, properties))
    semiJoinRewrite(spark, name, userQueryText, queryText, policy, sourceOptions, properties)(original)
      .fold(original.get)(_._2)
      .copy(publicOutputs = planned.fold(PublicOutputNames.Empty)(_.names))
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
    // As CREATE does, reuse the schemas this analysis resolved, except a pinned relation's, which may be historical:
    // resolving each input again would list its log.
    val workloadFacts: WorkloadFacts =
      try {
        val constraintFacts = WorkloadFactsRegistry
          .forRefresh()
          .discover(
            spark,
            qualNames,
            resolvedSourceSchemas = qualSchemas -- pinBinding.resolvedPins.map(_.operationalSource.alias)
          )
        val statsFacts = SparkDeltaStatsService.forRefresh().workloadFactsFor(spark, qualNames)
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
          unmaintained = MvCommandHelper.unmaintained(
            analyzed,
            allowMultipleAntiJoins = ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf &&
              SemiJoins.provenMultipleAntiJoins(analyzed)
          )
        )

    // As CREATE does, refuse an output the backing table would store under another name.
    if (classification.refreshType != RefreshTypeCode.FullRefresh && compiled.initialLoadSql.nonEmpty)
      Try(loadOutput(spark, sparkInitialLoadSql, analyzed)).foreach { physical =>
        requireStoredOutputs(name, analyzed.output, physical, PublicOutputNames.Empty)
      }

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
    // The physical load CREATE would store: the compiled initial load, or the definition when there is none.
    val definitionLoad = () => pathBindUserFullQuery(name, queryText, pinBinding, qualNames, pinBinding.resolvedPins)
    val physicalLoad = () =>
      if (verdict.refreshType == RefreshTypeCode.FullRefresh || compiled.initialLoadSql.isEmpty) definitionLoad()
      else sparkInitialLoadSql
    DryCompileResult(
      name,
      verdict,
      compiled,
      qualNames,
      rewrittenStatements,
      outputSchema,
      analyzed,
      analyzed,
      clockWindow = clockWindow,
      sourceSchemas = qualSchemas,
      physicalLoad = physicalLoad,
      definitionLoad = definitionLoad
    )
  }

  /** The output of the initial load `sql`, analyzed over the relations `analyzed` already resolved, each read as an
    * empty relation of the same columns. Only the load's names and types matter here, so it lists no input's log again.
    * A load that reads another relation, a time-travel read or a relation with options is analyzed in full.
    */
  private def loadOutput(spark: SparkSession, sql: String, analyzed: LogicalPlan): Seq[Attribute] = {
    def key(parts: Seq[String]) = parts.map(_.toLowerCase(java.util.Locale.ROOT))
    val read = analyzed.collectWithSubqueries {
      case SubqueryAlias(
            id,
            relation @ (_: LogicalRelation | _: DataSourceV2Relation | _: HiveTableRelation | _: View)
          ) =>
        key(id.qualifier :+ id.name) -> (id -> relation.output)
    }
    def local(relation: UnresolvedRelation): Option[LogicalPlan] = {
      val matches = read.filter(_._1.endsWith(key(relation.multipartIdentifier)))
      if (!relation.options.isEmpty || relation.isStreaming || matches.map(_._1).distinct.size != 1) None
      else {
        val (id, output) = matches.head._2
        Some(SubqueryAlias(id, LocalRelation(output.map(_.newInstance()))))
      }
    }
    // With its CTE references resolved, every relation the load still names is a table.
    val plan   = CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql))
    val tables = plan.collectWithSubqueries { case relation: UnresolvedRelation => relation }
    val travel = plan.collectWithSubqueries { case travelled: RelationTimeTravel => travelled }.nonEmpty
    val bound =
      if (travel || tables.exists(local(_).isEmpty)) None
      else
        Try {
          val over = plan.transformUpWithSubqueries { case relation: UnresolvedRelation => local(relation).get }
          spark.sessionState.executePlan(over).analyzed.output
        }.toOption
    bound.getOrElse(StatementSnapshots.analyzed(spark, sql).output)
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
