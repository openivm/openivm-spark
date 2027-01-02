package org.openivm.spark.compiler

import java.io.{File, IOException}
import java.nio.file.{Files, Path, Paths}
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.{Comparator, Locale, UUID}
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, SubqueryExpression}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, UnresolvedWith}
import org.apache.spark.sql.types._
import org.openivm.spark.common.{
  DeltaShape,
  MemoryMainRefs,
  MvMetadata,
  PathInputs,
  PinnedSourcePathMissingException,
  WorkloadFacts
}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import scala.jdk.CollectionConverters._
import scala.util.Try

/** Output of `openivm_compile_with_facts(view_name, facts_json)`. */
final case class CompiledRefresh(
    refreshType: Int,        // RefreshType enum ordinal (0 = AGGREGATE_GROUP, 2 = SIMPLE_PROJECTION, …)
    refreshTypeName: String, // e.g. "AGGREGATE_GROUP"
    sql: String,             // full refresh SQL program in the target dialect
    initialLoadSql: String,  // Spark SQL for initial MV load including hidden columns; empty if unavailable
    nativeSql: Option[String] = None,
    planningViewAlias: Option[String] = None
) {
  def maintenanceViewName(viewName: String): String = planningViewAlias.getOrElse(viewName)

  def restoreMaintenanceViewName(sql: String, viewName: String): String =
    planningViewAlias.fold(sql)(alias =>
      OpenIvmCompiler.normalizeNativeViewObjects(sql, alias, viewName, preserveQuoting = true)
    )
}

/** Sources: Spark table name → resolved StructType.  Used by the bridge to
  * register matching empty DuckDB tables so OpenIVM can plan/classify.
  *
  * @param sourceQualifiedNames Optional map from short table name (matching
  *   keys of [[sources]]) to the fully-qualified Spark table name as it should
  *   appear in the rewritten initial-load SQL. Used to translate
  *   `memory.main.<short>` references emitted by openivm into the correct
  *   Spark identifier for an UNPINNED source, and (via `stripDbQualifiers`) to
  *   forward-strip qualifiers for the DuckDB compile copy. It is the
  *   user-friendly overlay ONLY — it is never used as the execution path of a
  *   pinned read. Empty by default — callers that don't need rewriting can
  *   leave it unset.
  * @param sourceSnapshotPinnedPaths Optional map from short table name to the
  *   VERIFIED physical `DeltaLog.dataPath` the source's snapshot pin was
  *   resolved to (the resolved binding's
  *   `ResolvedSnapshotPin.operationalSource.deltaLogDataPath`). Every source
  *   pinned in [[viewSql]] MUST have an entry here: [[OpenIvmCompiler.parseInitialLoadSql]]
  *   emits each pinned initial-load read as ``delta.`<verified path>` <clause>``
  *   so the CTAS at CREATE binds to the exact Delta table the identity was
  *   verified against (closing the alias-rebind TOCTOU). A pinned source with
  *   no verified path is a hard [[org.openivm.spark.common.PinnedSourcePathMissingException]]
  *   raised BEFORE initial-load SQL is emitted — never a logical-name fallback
  *   or FULL_REFRESH demotion. Empty by default (no pins).
  *
  *   Command-layer integration: at every compile site (CREATE, REFRESH, and the
  *   dry-compile probes) populate this from the command agent's shared binding
  *   helper `MvCommandHelper.pinnedPathBindingsByShort(pinBinding)`
  *   (`short -> (verifiedPath, clause)`) as
  *   `sourceSnapshotPinnedPaths = pinnedPathBindingsByShort(pinBinding).map { case (s, (p, _)) => s -> p }`.
  *   Only the PATH half is threaded here — the compiler re-derives the exact
  *   VERSION/TIMESTAMP clause from `viewSql` itself; both originate from the one
  *   shared `requirePinBinding`, so they agree. Keys are `pin.shortName`, so a
  *   self-joined/repeated pinned source collapses to one entry and is applied to
  *   every emitted occurrence.
  */
final case class CompileRequest(
    viewName: String,
    viewSql: String,
    sources: Map[String, StructType],
    sourceQualifiedNames: Map[String, String] = Map.empty,
    sourceSnapshotPinnedPaths: Map[String, String] = Map.empty,
    facts: WorkloadFacts = WorkloadFacts()
) {
  // Source and target deltas share a prefix, so keep the target distinct
  // until Spark's refresh rewriter has bound each delta to its own path. The
  // native compiler also names a file after a hex encoding of the view's
  // catalog, schema and name, which a file name of 255 bytes can't hold for a
  // name over 95 bytes, so such a view plans under an alias of fixed length.
  // The bridge writes the view's name bare, so a name DuckDB reads as a
  // keyword plans under an alias too.
  def planningViewAlias: Option[String] = {
    val lower = viewName.toLowerCase(Locale.ROOT)
    val names = sources.keySet.map(_.toLowerCase(Locale.ROOT))
    val long  = viewName.getBytes("UTF-8").length > OpenIvmCompiler.NativeViewNameBytes
    if (!names(lower) && !long && !OpenIvmCompiler.DuckdbUnquotableKeywords(lower)) None
    else {
      val definition                                       = viewSql.toLowerCase(Locale.ROOT)
      def fieldNames(struct: StructType): Iterator[String] = struct.fields.iterator.map(_.name.toLowerCase(Locale.ROOT))
      val fields                                           = sources.valuesIterator.flatMap(fieldNames).toVector
      val candidates =
        if (long) {
          val base = s"__openivm_planning_mv_${OpenIvmCompiler.nameDigest(viewName)}"
          Iterator.single(base) ++ Iterator.from(1).map(i => s"${base}_$i")
        } else Iterator.from(0).map(i => s"__openivm_planning_mv_$i")
      candidates.find { alias =>
        !names(alias) && !definition.contains(alias) && !fields.exists(_.contains(alias))
      }
    }
  }
}

/** Wraps DuckDB CLI errors surfaced by the OpenIVM compiler bridge.
  * The DuckDB error text is preserved verbatim in `getMessage`.
  */
final class OpenIvmCompileException(message: String, cause: Throwable) extends RuntimeException(message, cause)

/** A helper failure says nothing about the SQL's incremental eligibility. */
final class OpenIvmCompilerTransientException private[compiler] (detail: String, cause: Throwable = null)
    extends IllegalStateException(s"[OPENIVM_COMPILER_TRANSIENT] $detail", cause) {
  def condition: String  = "OPENIVM_COMPILER_TRANSIENT"
  def retryable: Boolean = true
}

private[compiler] final class OpenIvmCliCleanupException(message: String, cause: Throwable)
    extends IllegalStateException(message, cause)

/** DuckDB CLI bridge that loads the OpenIVM extension and translates a Spark
  * materialized-view definition into a refresh-SQL program via the
  * `openivm_compile_with_facts(view_name, facts_json)` table function.
  *
  * Each [[compile]] call spawns an independent `duckdb :memory: -jsonlines`
  * subprocess, so multiple threads can compile concurrently without any shared
  * mutable state.
  *
  * Create via [[OpenIvmCompiler.build]]; release via [[close]].
  */
class OpenIvmCompiler private (
    val extensionPath: String,
    val cliPath: String,
    val isolation: OpenIvmCompiler.Isolation,
    private val failureBundleDir: Option[String],
    private val nativeLibraryPath: Option[String]
) extends AutoCloseable {

  @volatile private var closed: Boolean = false

  val cacheGeneration: String = UUID.randomUUID().toString

  /** Cache the raw native program, never rewritten executable statements. The
    * generation prevents reuse after a compiler/bridge restart or upgrade.
    * Quantitative statistics are deliberately absent: the pinned native facts
    * parser ignores them; Spark consumes current statistics after lookup.
    */
  def compileCacheTier(req: CompileRequest): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    def add(value: String): Unit = {
      val bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
      digest.update(bytes)
    }
    Seq(req.viewName, req.viewSql, MvMetadata.compileCacheTier(req.facts)).foreach(add)
    add(req.sources.size.toString)
    req.sources.toSeq.sortBy(_._1).foreach { case (name, schema) => add(name); add(schema.json) }
    Seq(req.sourceQualifiedNames, req.sourceSnapshotPinnedPaths).foreach { bindings =>
      add(bindings.size.toString)
      bindings.toSeq.sortBy(_._1).foreach { case (name, value) => add(name); add(value) }
    }
    s"$cacheGeneration:${digest.digest().map("%02x".format(_)).mkString}"
  }

  /** Verify the native deployment once before allowing query-specific fallbacks.
    * The probe uses empty compiler tables; it never reads or writes Spark data.
    */
  def verifyRuntime(): Unit = {
    try {
      val result = compile(
        CompileRequest(
          viewName = "openivm_runtime_probe",
          viewSql = "SELECT id FROM openivm_runtime_source",
          sources = Map("openivm_runtime_source" -> StructType(Seq(StructField("id", IntegerType))))
        )
      )
      if (result.refreshTypeName == "FULL_REFRESH" || result.sql.trim.isEmpty)
        throw new IllegalStateException("Native compiler probe did not produce an incremental projection")
    } catch {
      case e: OpenIvmCompileException =>
        throw new IllegalStateException(
          s"OpenIVM native compiler is unavailable; refusing full-refresh fallback: ${e.getMessage}",
          e
        )
    }
  }

  /** Translates `req.viewSql` into a [[CompiledRefresh]] by registering empty
    * source tables, creating a temporary materialized view, invoking
    * `openivm_compile_with_facts`, and tearing down the ephemeral DuckDB
    * process.
    *
    * Each call spawns a fresh `duckdb :memory:` subprocess, so calls from
    * concurrent threads proceed in parallel without contention.
    *
    * @throws OpenIvmCompileException on a compilation error, including a referenced column whose type DuckDB cannot hold.
    * @throws OpenIvmCompilerTransientException when the CLI helper fails.
    * @throws IllegalStateException   if called after [[close]].
    */
  def compile(req: CompileRequest): CompiledRefresh = compile(req, None)

  def compile(req: CompileRequest, trace: Option[CompileTraceContext]): CompiledRefresh =
    compileWithTrace(req, new CompilerTrace(trace))

  private[compiler] def compileWithTrace(req: CompileRequest, trace: CompilerTrace): CompiledRefresh = {
    // Each retry starts with new control files and output paths after the previous helper has been reaped.
    def attempt(number: Int): CompiledRefresh =
      try compileOnce(req, trace)
      catch {
        case _: OpenIvmCompilerTransientException if number < 3 && !Thread.currentThread().isInterrupted =>
          try Thread.sleep(250L * number)
          catch {
            case interrupted: InterruptedException =>
              Thread.currentThread().interrupt()
              throw interrupted
          }
          attempt(number + 1)
      }
    trace.time("compile_total", 0) { attempt(1) }
  }

  private[compiler] def compileOnce(req: CompileRequest, trace: CompilerTrace): CompiledRefresh = {
    if (closed) throw new IllegalStateException("OpenIvmCompiler has been closed")

    // Spark/Delta snapshot pins (`… VERSION AS OF <v>`) are a storage concern
    // DuckDB cannot parse and the bridge's row-less compile tables cannot
    // model, so the pin is split out of the COMPILE COPY only. The pin is
    // re-applied to every openivm-emitted source read (initial load below,
    // refresh program in `SparkRefreshRewriter`), and `MvMetadata.querySql`
    // keeps the user's pinned SQL verbatim.
    //
    // A pin OpenIVM cannot honor per-source is refused HERE rather than left to
    // the downstream parser: an LPTS build that accepts Spark's `temporalClause`
    // would otherwise compile the body, register no pin, and silently maintain a
    // frozen relation from live rows. FULL_REFRESH re-executes the pinned body
    // verbatim, so the fallback stays correct.
    //
    // The refusal runs BEFORE any metric bookkeeping: no compile is started, so
    // the inflight gauge must not move (its decrement lives in the `finally`
    // below, which an early throw would skip).
    //
    // `requireTrackedSources` keeps this refusal identical to the one
    // `SparkTimeTravelSql.pinTelemetry` reports: a pinned body with no tracked
    // source cannot be maintained from anything, so it must not compile into an
    // incremental program that would claim a pin it cannot honor.
    SparkTimeTravelSql
      .unsupportedSnapshotPinReason(req.viewSql, trackedSourceNames(req), requireTrackedSources = true)
      .foreach { reason =>
        throw new OpenIvmCompileException(
          s"View '${req.viewName}' pins a source to a Delta snapshot in a shape OpenIVM cannot maintain " +
            s"incrementally: $reason. Falling back to FULL_REFRESH, which re-executes the pinned body verbatim.",
          null
        )
      }

    OpenIvmMetrics.increment("compiler.compile.count")
    OpenIvmMetrics.CompilerInflight.incrementAndGet()
    val compileStarted = System.nanoTime()

    // A column whose type DuckDB cannot hold, such as a VARIANT or a TIMESTAMP_NTZ, registers under a name no
    // definition can spell, with a placeholder type (#568). A definition that doesn't read it compiles as it would
    // without the column. One that reads it by name fails to bind, and one that reads it through `*` carries the name
    // into its program, which [[OpenIvmCompiler.requireUnregistrableUnread]] refuses, so neither compiles.
    // A source named with a word DuckDB reads as a keyword, such as `do`, registers quoted.
    val unregistrable = OpenIvmCompiler.unregistrableColumns(req)
    val tableDdls: Seq[(String, String)] = req.sources.toSeq.map { case (name, schema) =>
      val cols = schema.fields
        .map { f =>
          unregistrable.find(c => c.source == name && c.column == f.name) match {
            case Some(column) => s"${quoteDuckdbIdent(column.marker)} BLOB"
            case None         => s"${quoteDuckdbIdent(f.name)} ${sparkToDuckdbType(f.dataType)}"
          }
        }
        .mkString(", ")
      name -> s"CREATE TABLE ${OpenIvmCompiler.duckdbName(name)} ($cols)"
    }
    val planningViewAlias = req.planningViewAlias
    val planningViewName  = planningViewAlias.getOrElse(req.viewName)
    val depinnedViewSql   = SparkTimeTravelSql.stripSnapshotPins(req.viewSql)
    val normalizedViewSql =
      normalizeSparkSqlForDuckdb(
        stripDbQualifiers(
          stripSparkBacktickIdentifiers(depinnedViewSql),
          req.sourceQualifiedNames,
          req.sources.keySet,
          req.sources.map { case (name, schema) => name -> schema.fieldNames.toSeq }
        )
      )

    val initcapMarker = Iterator
      .continually(s"__openivm_spark_initcap_${UUID.randomUUID().toString.replace("-", "")}__")
      .find(marker => !req.viewSql.contains(marker) && !normalizedViewSql.contains(marker))
      .get
    val tmpDir = Files.createTempDirectory("openivm_compiler_")
    // Captured for diagnostics (failure-bundle persistence below) — updated
    // right after `runCli` returns, so a failure bundle written from either
    // catch branch reflects the actual CLI output for this attempt even
    // though `stdout`/`stderr` themselves are scoped to the `try` block.
    var lastStdout    = ""
    var lastStderr    = ""
    var retainControl = false
    try {
      val script = buildScript(req, planningViewName, tableDdls, tmpDir, normalizedViewSql, initcapMarker)
      val (stdout, stderr) = OpenIvmMetrics.time("compiler.duckdb_subprocess") {
        trace.time("attempt_cli", 1) { runCli(script, tmpDir, trace, 1) }
      }
      lastStdout = stdout
      lastStderr = stderr
      var resultStdout                                               = stdout
      var resultDir                                                  = tmpDir
      var markers: Option[SparkFunctionShimSql.ScalarDialectMarkers] = None
      val partial =
        try {
          parseCompileResult(stdout, req.viewName, stderr)
        } catch {
          case first: OpenIvmCompileException if {
                val error = stderr.toLowerCase(Locale.ROOT)
                error.contains("unix_timestamp") || error.contains("timestampdiff") || error.contains("lower(boolean)")
              } =>
            trace.time("scalar_retry", 2) {
              val candidate = new SparkFunctionShimSql.ScalarDialectMarkers
              val rewritten = candidate.rewrite(normalizedViewSql)
              if (!candidate.nonEmpty || candidate.hasUnsafeArguments) throw first
              resultDir = Files.createTempDirectory(tmpDir, "scalar_retry_")
              val retry =
                buildScript(
                  req,
                  planningViewName,
                  tableDdls,
                  resultDir,
                  rewritten,
                  initcapMarker,
                  preserveScalarMarkers = true
                )
              val (retryStdout, retryStderr) = OpenIvmMetrics.time("compiler.duckdb_subprocess") {
                trace.time("attempt_cli", 2) { runCli(retry, resultDir, trace, 2) }
              }
              resultStdout = retryStdout
              lastStdout = retryStdout
              lastStderr = retryStderr
              markers = Some(candidate)
              parseCompileResult(retryStdout, req.viewName, retryStderr)
            }
        }
      val nativeViewName = resultStdout.linesIterator
        .find(_.contains("\"openivm_bridge_view_key\""))
        .map { line =>
          val key = "\"openivm_bridge_view_key\""
          decodeJsonString(line, nextStringStart(line, line.indexOf(key) + key.length))._1
        }
        .getOrElse(planningViewName)
      val restore: String => String = sql => {
        val unqualified = LptsSparkDialect.stripNativeBuiltinQualification(sql)
        val restored    = SparkFunctionShimSql.restoreInitcap(unqualified, initcapMarker)
        if (restored.contains(initcapMarker))
          throw new OpenIvmCompileException("Native compiler did not preserve a Spark INITCAP call", null)

        markers.fold(restored)(_.restore(restored))
      }
      val initLoad = parseInitialLoadSql(resultDir, req, nativeViewName, restore)
      if (initLoad.nonEmpty && partial.refreshTypeName != "FULL_REFRESH") markers.foreach(_.requireAllSeen())
      markers.foreach(_.clearSeen())
      val decodedSql = SparkFunctionShimSql.decodeNativeSparkLiterals(partial.sql)
      val resultSql  = restore(OpenIvmCompiler.normalizeNativeViewObjects(decodedSql, nativeViewName, planningViewName))
      if (partial.refreshTypeName != "FULL_REFRESH") markers.foreach(_.requireAllSeen())
      val compiled = partial.copy(
        sql = resultSql,
        nativeSql = Some(partial.sql),
        initialLoadSql = initLoad,
        planningViewAlias = planningViewAlias
      )
      OpenIvmCompiler.requireUnregistrableUnread(req.viewName, unregistrable, compiled)
      compiled
    } catch {
      case e: OpenIvmCliCleanupException =>
        retainControl = true
        throw e
      case e: OpenIvmCompileException =>
        persistFailureBundleIfConfigured(req, normalizedViewSql, lastStdout, lastStderr)
        throw OpenIvmCompiler.namingUnregistrable(req.viewName, unregistrable, e)
      case e: IllegalStateException => throw e
      case e: Exception =>
        persistFailureBundleIfConfigured(req, normalizedViewSql, lastStdout, lastStderr)
        throw OpenIvmCompiler.namingUnregistrable(
          req.viewName,
          unregistrable,
          new OpenIvmCompileException(s"DuckDB CLI error during compile of '${req.viewName}': ${e.getMessage}", e)
        )
    } finally {
      OpenIvmMetrics.updateTimer("compiler.compile", System.nanoTime() - compileStarted)
      OpenIvmMetrics.CompilerInflight.decrementAndGet()
      if (!retainControl) trace.time("control_cleanup", 0) { deleteDirRecursively(tmpDir) }
    }
  }

  /** Marks the compiler as closed.  Subsequent calls to [[compile]] throw
    * [[IllegalStateException]].  Idempotent.
    */
  def close(): Unit = { closed = true }

  private[compiler] def quoteDuckdbIdent(name: String): String = OpenIvmCompiler.quoteDuckdbIdent(name)

  private[compiler] def sparkToDuckdbType(t: DataType): String = OpenIvmCompiler.sparkToDuckdbType(t)

  private def buildScript(
      req: CompileRequest,
      planningViewName: String,
      tableDdls: Seq[(String, String)],
      tmpDir: Path,
      normalizedViewSql: String,
      initcapMarker: String,
      preserveScalarMarkers: Boolean = false
  ): String = {
    val sb = new StringBuilder
    sb ++= s"LOAD '${escapeSql(extensionPath)}';\n"
    val disabledOptimizers =
      (if (preserveScalarMarkers) Seq("expression_rewriter", "common_subexpressions") else Seq.empty) ++
        (if (OpenIvmCompiler.hasNestedMarkedLeftJoin(req.viewSql)) Seq("build_side_probe_side") else Seq.empty)
    if (disabledOptimizers.nonEmpty)
      sb ++= s"SET disabled_optimizers='${disabledOptimizers.mkString(",")}';\n"
    sb ++= "SET GLOBAL openivm_spark_expression_markers=true;\n"
    sb ++= "SET SESSION openivm_spark_schema_only=true;\n"
    // Nested CTEs expand during binding; keep a finite limit while allowing deeper Spark definitions.
    sb ++= "SET max_expression_depth=2048;\n"
    // Bind omitted NULL ordering with Spark's defaults before serializing refresh SQL.
    sb ++= "SET default_null_order='NULLS_FIRST_ON_ASC_LAST_ON_DESC';\n"
    // Force grouped MIN/MAX to always emit the affected-groups DELETE+recompute SQL
    // (refresh_compiler.cpp:372-387). Without this, openivm reads its empty
    // compile-time delta tables and picks the insert-only MERGE fast path
    // (refresh_delta_fast_paths.cpp:80-126), which silently produces wrong
    // values once a delete or update of the current min/max arrives at refresh
    // time. EXCEPTION: when the caller's WorkloadFacts proves the batch is
    // append-only (`assumeInsertOnly`), the MIN/MAX fast path is safe and the
    // facts re-enable it — so we must NOT force it off here, or the bridge SET
    // would override the proven-safe fast path (read after compile in
    // refresh_delta_fast_paths.cpp).
    if (!req.facts.assumeInsertOnly) {
      sb ++= "SET openivm_minmax_incremental=false;\n"
    }
    sb ++= s"SET openivm_files_path='${escapeSql(tmpDir.toAbsolutePath.toString)}';\n"
    sb ++= s"DROP VIEW IF EXISTS $planningViewName;\n"
    for ((tableName, _) <- tableDdls) sb ++= s"DROP TABLE IF EXISTS ${OpenIvmCompiler.duckdbName(tableName)};\n"
    for ((_, ddl)       <- tableDdls) sb ++= s"$ddl;\n"
    // ── Spark-only function shims ──
    //
    // compile_only=true in the CompileFacts payload means DuckDB only parses +
    // binds the MV body; it does not execute the functions. openivm's LPTS
    // serializer INLINES the macro body into the emitted refresh SQL, so
    // collision-prone and arity-mismatched Spark built-ins use a pre-pass
    // (`renameSparkFunctionShimCalls`) to rename the user call to
    // `__sparkfn_*` before DuckDB sees it, and a post-pass
    // (`LptsSparkDialect.rewriteSparkFunctionInlinings`) to recover Spark's
    // original spelling before refresh-time execution.
    //
    // Each macro is type-correct (returns a value of the type Spark would
    // return); DuckDB only needs the binder to succeed during compile.
    sb ++= OpenIvmCompiler.sparkFunctionShimsPrologue
    sb ++= s"CREATE OR REPLACE MACRO __sparkfn_initcap(s) AS concat('$initcapMarker', s);\n"
    sb ++= s"CREATE OR REPLACE MATERIALIZED VIEW $planningViewName AS $normalizedViewSql;\n"
    sb ++= "SELECT view_name AS openivm_bridge_view_key FROM openivm_views " +
      s"WHERE view_sql_name='${escapeSql(planningViewName)}' AND view_catalog=current_database() AND view_schema=current_schema();\n"
    // Spark owns the public Delta view; the private DuckDB instance only binds maintenance state.
    sb ++= "UPDATE openivm_views SET published_query=NULL " +
      s"WHERE view_sql_name='${escapeSql(planningViewName)}' AND view_catalog=current_database() AND view_schema=current_schema();\n"
    // openivm_compile_with_facts is the per-call compile entry point. It
    // takes the view name plus a JSON CompileFacts payload and returns one
    // row per top-level refresh statement without mutating openivm aux
    // state. The CompileFacts surface is documented in
    // `openivm/src/include/compile_facts.hpp`.
    //
    // - target_dialect="spark":         emit Spark/Delta SQL.
    // - compile_only=true:              preserve inclusion-exclusion terms for empty
    //                                   compile-time deltas + skip aux-state mutation.
    // - force_view_delta_cascade=true:  always emit openivm_delta_<view> cascade rows
    //                                   for AGGREGATE_GROUP / AGGREGATE_HAVING /
    //                                   WINDOW_PARTITION / GROUP_RECOMPUTE so depth-2
    //                                   MV-over-MV chains never fall back to FULL_REFRESH.
    sb ++= s"SELECT * FROM openivm_compile_with_facts('${escapeSql(planningViewName)}', '${escapeSql(compilerSourceFacts(req).toJson)}');\n"
    sb.toString
  }

  /** Rewrites occurrences of a tracked qualified source name (`<db>.<table>`)
    * to its short form (`<table>`) in the supplied SQL.
    *
    * Spark stores `originalQueryText` verbatim as the user wrote it; when a
    * dbt-style workload references tables as `<db>.<table>` the resulting
    * SQL flows into the DuckDB compiler subprocess, which only has the short
    * tables registered (`CREATE TABLE <table> (...)`). Without this rewrite,
    * `openivm_compile_with_facts` fails with `Catalog Error: Table with
    * name "<db>.<table>" does not exist because schema "<db>" does not
    * exist.`
    *
    * Match complete, case-insensitive identifier chains in relation positions,
    * preferring the exact qualified name over a registered short-name match.
    * A relation that a CTE of its table's name would shadow, as `d.facts`
    * beside `WITH facts AS (...)`, is written `memory.main.facts` instead:
    * DuckDB, like Spark, reads a bare name as a CTE of that name first, while
    * Spark reads the qualified relation as the table, and no CTE takes that
    * name.
    * A column whose leading parts qualify it with an input of its own query
    * block, as `d.facts.sid` or `spark_catalog.d.facts.sid`, keeps only the
    * input's registered name, `facts.sid`, when FROM spells that input without
    * an alias and the source has the column. Any other qualifier stays as
    * written, for the native compiler to bind as Spark does or to fail on: an
    * input of another set-operation arm, a subquery or a CTE body never binds
    * it, a struct column of that name may, and one that two inputs sharing a
    * table name could claim fails the compile rather than bind the wrong input.
    * The `memory.main.<short>` references that openivm emits in the compiled
    * output are unaffected — they go through the inverse rewrite in
    * `parseInitialLoadSql` and `SparkRefreshRewriter`.
    * A registered name that DuckDB reads as a keyword is written quoted, as the
    * bridge registers it, so `d.do` and `d.do.k` become `"do"` and `"do".k`.
    *
    * @param sql              caller-supplied view SELECT body
    * @param shortToQualified `req.sourceQualifiedNames` (short → qualified)
    * @param registeredColumns each registered source's columns; without them
    *                         no column qualifier is reduced
    * @return                 SQL with tracked qualified relations replaced by
    *                         their registered short names.
    */
  private[compiler] def stripDbQualifiers(
      sql: String,
      shortToQualified: Map[String, String],
      registeredShortNames: Set[String] = Set.empty,
      registeredColumns: Map[String, Seq[String]] = Map.empty
  ): String = {
    val exact = shortToQualified.iterator
      .map { case (short, qualified) => SparkTimeTravelSql.identifierSegments(qualified) -> short }
      .filter(_._1.size > 1)
      .toMap
    val byShort = registeredShortNames.iterator.map(short => short.toLowerCase(Locale.ROOT) -> short).toMap
    if (exact.isEmpty && byShort.isEmpty) return sql
    // A Delta table read by path is registered under its PathInputs name, which the relation spells as its path.
    val located = registeredShortNames.toVector.flatMap(short => PathInputs.shortLocation(short).map(short -> _))
    def byPath(text: String): Option[String] =
      SparkTimeTravelSql.caseSensitiveSegments(text) match {
        case Seq(format, written) if located.nonEmpty && format.equalsIgnoreCase("delta") =>
          located.collect { case (short, location) if PathInputs.sameLocation(written, location) => short } match {
            case Seq(short) => Some(short)
            case _          => None
          }
        case _ => None
      }

    val segment = """(?:"(?:[^"]|"")+"|[A-Za-z0-9_]+)"""
    val chain   = s"$segment(?:\\s*\\.\\s*$segment)+"
    val tokens =
      ("""--[^\r\n]*|(?s:/\*.*?\*/)|'(?:\\[\s\S]|''|[^'\\])*+'|""" + chain + "|" + segment + """|\S""").r
        .findAllMatchIn(sql)
        .buffered
    val endFrom = Set(
      "WHERE",
      "GROUP",
      "HAVING",
      "WINDOW",
      "QUALIFY",
      "ORDER",
      "SORT",
      "CLUSTER",
      "DISTRIBUTE",
      "LIMIT",
      "OFFSET",
      "UNION",
      "INTERSECT",
      "EXCEPT",
      "MINUS"
    )
    // Words that can follow an input in FROM, other than its alias.
    val followers = endFrom ++ Set(
      "JOIN",
      "INNER",
      "LEFT",
      "RIGHT",
      "FULL",
      "CROSS",
      "NATURAL",
      "SEMI",
      "ANTI",
      "OUTER",
      "ON",
      "USING",
      "LATERAL",
      "TABLESAMPLE",
      "PIVOT",
      "UNPIVOT",
      "WITH",
      "FOR",
      "VERSION",
      "TIMESTAMP"
    )
    val setOperations = Set("UNION", "INTERSECT", "EXCEPT", "MINUS")
    // A parenthesis opens a scope. One whose own SELECT or FROM starts a query is a query block, and each set operation
    // in it starts the next block. Any other parenthesis, as a call's, belongs to the block around it.
    final class Scope(var expectRelation: Boolean) {
      var inFrom: Boolean = expectRelation
      var seenSelect      = false
      var previous        = ""
      var query           = false
      var arm             = 0
      var inWith          = false
    }
    def isComment(text: String): Boolean = text.startsWith("--") || text.startsWith("/*")
    def peek(): String = {
      while (tokens.hasNext && isComment(tokens.head.matched)) tokens.next()
      if (tokens.hasNext) tokens.head.matched else ""
    }

    // Each input as a relation position spells it, with the name the native compiler registers it under, whether an
    // alias follows it and the scopes around it, and each column chain, with whether it qualifies a star and the scopes
    // around it. Each scope comes with its set-operation arm at that point.
    final case class Input(spelling: Seq[String], short: Option[String], aliased: Boolean, at: List[(Scope, Int)])
    val inputs    = scala.collection.mutable.ArrayBuffer.empty[Input]
    val columns   = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, Boolean, List[(Scope, Int)])]
    val edits     = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, String)]
    val relations = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, String)]
    val ctes      = scala.collection.mutable.Set.empty[String]
    var scopes    = List(new Scope(false))
    def position(): List[(Scope, Int)] = scopes.map(open => open -> open.arm)
    while (tokens.hasNext) {
      val token = tokens.next()
      val text  = token.matched
      val scope = scopes.head
      if (!isComment(text)) {
        val upper = text.toUpperCase(Locale.ROOT)
        // A CTE's name, which a one-part relation then reads instead of a source of that name.
        if (
          scope.inWith && text.matches(segment) && Set("WITH", "RECURSIVE", ",")(scope.previous) &&
          Set("AS", "(")(peek().toUpperCase(Locale.ROOT))
        ) ctes += SparkTimeTravelSql.identifierSegments(text).head
        upper match {
          case "(" =>
            scopes = new Scope(scope.expectRelation) :: scopes
            scope.expectRelation = false
          case ")" if scopes.tail.nonEmpty =>
            scopes = scopes.tail
          case "WITH" if scope.previous.isEmpty =>
            scope.inWith = true
            scope.expectRelation = false
          case "SELECT" =>
            scope.seenSelect = true
            scope.inFrom = false
            scope.expectRelation = false
            scope.query = true
            scope.inWith = false
          case "FROM"
              if !scope.inFrom && scope.previous != "DISTINCT" && (scope.seenSelect || scope.previous.isEmpty) =>
            scope.inFrom = true
            scope.expectRelation = true
            scope.query = true
            scope.inWith = false
          case "JOIN" | "," if scope.inFrom =>
            scope.expectRelation = true
          case keyword if endFrom.contains(keyword) =>
            scope.inFrom = false
            scope.expectRelation = false
            if (setOperations(keyword)) scope.arm += 1
          case "LATERAL" if scope.expectRelation =>
          case _ if scope.expectRelation =>
            scope.expectRelation = false
            if ((text.matches(chain) || text.matches(segment)) && peek() != "(") {
              val parts = SparkTimeTravelSql.identifierSegments(text)
              val short =
                if (parts.size > 1) exact.get(parts).orElse(byShort.get(parts.last)).orElse(byPath(text))
                else byShort.get(parts.head)
              if (parts.size > 1) short.foreach(name => relations += ((token.start, token.end, name)))
              val alias = peek()
              inputs += Input(
                parts,
                short,
                alias.equalsIgnoreCase("AS") || alias.matches(segment) && !followers(alias.toUpperCase(Locale.ROOT)),
                position()
              )
            }
          case _ if text.matches(chain) && peek() != "(" =>
            val dot = sql.indexWhere(!_.isWhitespace, token.end)
            val star = dot >= 0 && sql.charAt(dot) == '.' && {
              val at = sql.indexWhere(!_.isWhitespace, dot + 1)
              at >= 0 && sql.charAt(at) == '*'
            }
            columns += ((token.start, token.end, star, position()))
          case _ =>
        }
        scope.previous = upper
      }
    }

    // Spark binds a column qualifier to an input it spells in FROM, to the last two parts of a three-part spelling,
    // and, with the session catalog before it, to a two-part one. An input spelled with one part is its tracked name,
    // unless it reads a CTE of that name.
    def binds(qualifier: Seq[String], spelling: Seq[String]): Boolean =
      qualifier == spelling || qualifier.size == 2 && spelling.size == 3 && qualifier == spelling.takeRight(2) ||
        qualifier.size == 3 && spelling.size == 2 && qualifier.head == "spark_catalog" && qualifier.tail == spelling
    def tracked(short: String): Option[Seq[String]] =
      shortToQualified.collectFirst {
        case (name, full) if name.equalsIgnoreCase(short) => SparkTimeTravelSql.identifierSegments(full)
      }
    // Spark, like DuckDB, matches a CTE's name regardless of case.
    def cte(name: String): Boolean = ctes.exists(_.equalsIgnoreCase(name))
    def registration(input: Input): Option[String] =
      if (input.spelling.size == 1 && cte(input.spelling.head)) None else input.short
    def nameOf(input: Input): Seq[String] =
      if (input.spelling.size > 1) input.spelling else registration(input).flatMap(tracked).getOrElse(input.spelling)
    // The innermost query block around a position, with its set-operation arm.
    def block(at: List[(Scope, Int)]): Option[(Scope, Int)] = at.find(_._1.query)
    val columnsOf = registeredColumns.map { case (short, names) =>
      short.toLowerCase(Locale.ROOT) -> names.map(_.toLowerCase(Locale.ROOT)).toSet
    }
    // Spark resolves a column in its own query block, where a table's column binds before a struct field. Of that
    // block's inputs, the longest qualifier that names one decides. It keeps its text unless the inputs it names are
    // registered under one name that every input of that name answers to, FROM spells one of them without an alias,
    // and the source has the column. An input of another set-operation arm, a subquery or a CTE body never binds it.
    columns.foreach { case (start, end, star, at) =>
      val parts   = segment.r.findAllMatchIn(sql.substring(start, end)).toVector
      val names   = parts.map(part => SparkTimeTravelSql.identifierSegments(part.matched).head)
      val lengths = if (star) Seq(names.size) else names.size - 1 to 2 by -1
      val own     = block(at)
      val visible = inputs.filter(input => own.nonEmpty && block(input.at) == own)
      lengths.iterator
        .filter(_ >= 2)
        .map(length => length -> visible.filter(input => binds(names.take(length), nameOf(input))))
        .find(_._2.nonEmpty)
        .foreach { case (length, bound) =>
          val qualifier = names.take(length)
          bound.map(input => registration(input).map(_.toLowerCase(Locale.ROOT))).distinct.toList match {
            case List(Some(short))
                if bound.exists(!_.aliased) && (star || columnsOf.get(short).exists(_.contains(names(length)))) &&
                  inputs.forall(input =>
                    !registration(input).exists(_.equalsIgnoreCase(short)) || binds(qualifier, nameOf(input))
                  ) =>
              val name = OpenIvmCompiler.duckdbName(bound.flatMap(registration).head)
              edits += ((start, start + parts(length - 1).end, name))
            case _ =>
          }
        }
    }
    // A bare name would read a CTE of that name, which the qualified relation doesn't in Spark (#521).
    relations.foreach { case (start, end, name) =>
      val bare = OpenIvmCompiler.duckdbName(name)
      edits += ((start, end, if (cte(name)) s"memory.main.$bare" else bare))
    }
    val out    = new StringBuilder(sql.length)
    var copied = 0
    edits.sortBy(_._1).foreach { case (start, end, name) =>
      out ++= sql.substring(copied, start)
      out ++= name
      copied = end
    }
    out ++= sql.substring(copied)
    out.toString
  }

  /** Rewrites Spark backtick-quoted identifiers into a form DuckDB's parser
    * accepts, so the compile-bridge copy of the MV body binds cleanly.
    *
    * dbt-style Spark SQL qualifies sources as `` `db`.table `` (the whole
    * dbt-server corpus does this). DuckDB uses double-quote identifier quoting
    * and rejects backticks outright with `Parser Error: syntax error at or near
    * "`"`, which silently demotes every affected view to
    * COMPILE_FAILED -> FULL_REFRESH — defeating incremental maintenance. The
    * backtick quoting must be normalized before [[stripDbQualifiers]] can
    * reduce the relation to the short table registered in DuckDB.
    *
    * A simple bare identifier (`[A-Za-z_][A-Za-z0-9_]*`) is emitted unquoted so
    * `db.table` needs no quotes, unless DuckDB reads it as a keyword where a definition
    * can name something, as `order`, `group` or a column alias `year`
    * ([[OpenIvmCompiler.keepsQuotes]]); anything else
    * is emitted double-quoted (with internal double-quotes escaped). Backticks inside single-quoted string literals are
    * left untouched. `` `` `` (a doubled backtick) is the Spark escape for a
    * literal backtick within an identifier.
    */
  private[compiler] def stripSparkBacktickIdentifiers(sql: String): String = {
    val out = new StringBuilder(sql.length)
    val n   = sql.length
    var i   = 0
    while (i < n) {
      sql.charAt(i) match {
        case '-' if i + 1 < n && sql.charAt(i + 1) == '-' =>
          // Copy a -- line comment verbatim so apostrophes/backticks inside it
          // never desync the string-literal / identifier scanner.
          while (i < n && sql.charAt(i) != '\n') {
            out += sql.charAt(i)
            i += 1
          }
        case '/' if i + 1 < n && sql.charAt(i + 1) == '*' =>
          // Copy a /* */ block comment verbatim.
          out += '/'
          out += '*'
          i += 2
          var closed = false
          while (i < n && !closed) {
            if (sql.charAt(i) == '*' && i + 1 < n && sql.charAt(i + 1) == '/') {
              out += '*'
              out += '/'
              i += 2
              closed = true
            } else {
              out += sql.charAt(i)
              i += 1
            }
          }
        case '\'' =>
          // Copy a Spark-dialect single-quoted string literal verbatim,
          // honoring BOTH '' escapes and Spark's backslash escapes (e.g.
          // `\'`) so an escaped quote inside the literal is never mistaken
          // for its closing quote.
          val litEnd = SparkFunctionShimSql.consumeSparkSingleQuoted(sql, i)
          out ++= sql.substring(i, litEnd)
          i = litEnd
        case '"' =>
          val end = SparkFunctionShimSql.consumeDoubleQuoted(sql, i)
          out ++= sql.substring(i, end)
          i = end
        case '`' =>
          val ident = new StringBuilder
          i += 1
          var closed = false
          while (i < n && !closed) {
            val ch = sql.charAt(i)
            if (ch == '`' && i + 1 < n && sql.charAt(i + 1) == '`') {
              ident += '`'
              i += 2
            } else if (ch == '`') {
              closed = true
              i += 1
            } else {
              ident += ch
              i += 1
            }
          }
          out ++= OpenIvmCompiler.duckdbName(ident.toString)
        case other =>
          out += other
          i += 1
      }
    }
    out.toString
  }

  /** Spark-specific pre-normalizations applied before the MV body is handed to
    * DuckDB's parser/binder.
    *
    * Currently translated:
    *   - Spark single-quoted string literal escaping (both `''` and
    *     backslash escapes like `\'`, `\\`, `\n`, ...) → DuckDB's
    *     doubled-quote-only convention, so literals DuckDB would otherwise
    *     reject (`\'`) or silently misvalue (`\\`) parse correctly. Must run
    *     FIRST, before any other pass scans for quoted regions, since every
    *     later pass assumes DuckDB-dialect literal syntax.
    *   - Spark 1-arg / 2-arg `to_date` / `to_timestamp` and 2-arg
    *     `date_format`, 7-arg `make_interval`, and 2-arg `get_json_object` →
    *     collision-free `__sparkfn_*` names so DuckDB binds our shim macro
    *     instead of its own incompatible built-in overloads / arities (or,
    *     for Spark-only functions, a missing DuckDB function).
    *   - Spark literal-boolean `last_value(expr, true|false)` /
    *     `first_value(expr, true|false)` → DuckDB's native window spelling
    *     (`last_value(expr IGNORE NULLS)` or `last_value(expr)`, and the
    *     `first_value` equivalents) so null-handling semantics survive
    *     planning.
    *   - 0-arg `current_date()` / `current_timestamp()` → collision-free
    *     `__sparkfn_*` names bound to macros that produce a deterministic,
    *     compile-time-stable value (DuckDB's own `current_date`/
    *     `current_timestamp` are non-deterministic builtins that
    *     `openivm_compile_with_facts` rejects during planning).
    *   - `LEFT SEMI JOIN` → `SEMI JOIN` (DuckDB does not accept the LEFT prefix)
    *   - `LEFT ANTI JOIN` → `ANTI JOIN`
    *
    * The original Spark SQL is still stored in `MvMetadata.querySql` and used
    * for FULL_REFRESH `INSERT OVERWRITE`; this normalization only affects the
    * compile-bridge copy sent to DuckDB.
    */
  private[compiler] def normalizeSparkSqlForDuckdb(sql: String): String = {
    val leftSemi          = """(?i)\bLEFT\s+SEMI\s+JOIN\b""".r
    val leftAnti          = """(?i)\bLEFT\s+ANTI\s+JOIN\b""".r
    val literalsRewritten = SparkFunctionShimSql.translateSparkStringLiteralEscapes(sql)
    val tokensRewritten   = SparkFunctionShimSql.rewriteDuckdbIncompatibleTokens(literalsRewritten)
    val distinctRewritten = SparkFunctionShimSql.rewriteMultiArgumentDistinctCount(tokensRewritten)
    val countIfRewritten  = SparkFunctionShimSql.rewriteCountIf(distinctRewritten)
    val renamedFns =
      SparkFunctionShimSql.rewriteStructAggregateInputs(
        SparkFunctionShimSql.rewriteStructMaxBy(
          OpenIvmCompiler.renameSparkFunctionShimCalls(SparkFunctionShimSql.rewriteCollectSet(countIfRewritten))
        )
      )
    leftAnti.replaceAllIn(
      leftSemi.replaceAllIn(renamedFns, "SEMI JOIN"),
      "ANTI JOIN"
    )
  }

  private def compilerSourceName(req: CompileRequest, table: String): Option[String] = {
    val parts = SparkTimeTravelSql.caseSensitiveSegments(table)
    val matches = req.sources.keysIterator.filter { short =>
      SparkTimeTravelSql.caseSensitiveSegments(short) == parts ||
      req.sourceQualifiedNames.get(short).exists(SparkTimeTravelSql.caseSensitiveSegments(_) == parts)
    }.toVector
    if (matches.size == 1) Some(matches.head) else None
  }

  /** The body is bound against synthetic main.<short> tables. Structural facts
    * must use those same identities; a Spark schema is not a DuckDB schema.
    * Ignore unbound/ambiguous facts rather than matching another schema by suffix.
    * Preserve case because the caller's physical catalog can be case-sensitive.
    */
  private[compiler] def compilerSourceFacts(req: CompileRequest): WorkloadFacts = {
    val shapes = req.facts.deltaShape.toSeq
      .flatMap { case (table, shape) =>
        compilerSourceName(req, table).map(_ -> shape)
      }
      .groupBy(_._1)
      .map { case (table, entries) =>
        val distinct = entries.map(_._2).distinct
        table -> (if (distinct.size == 1) distinct.head else DeltaShape.General)
      }
    req.facts.copy(
      deltaShape = shapes,
      fkRelations = req.facts.fkRelations.flatMap { fk =>
        for {
          child  <- compilerSourceName(req, fk.childTable)
          parent <- compilerSourceName(req, fk.parentTable)
        } yield fk.copy(childTable = child, parentTable = parent)
      }.distinct,
      uniqueKeys = req.facts.uniqueKeys.flatMap { key =>
        compilerSourceName(req, key.table).map(table => key.copy(table = table))
      }.distinct
    )
  }

  /** Escapes single-quote characters for embedding a value inside SQL single quotes. */
  private def escapeSql(s: String): String = s.replace("'", "''")

  /** Runs the native CLI behind a bounded, Java-only I/O helper. The native
    * process inherits read-only input and pipes, never writable capture files.
    * A stuck pipe reader is confined to the helper JVM, not the Spark driver.
    */
  private[compiler] def runCli(script: String, tmpDir: Path): (String, String) =
    runCli(script, tmpDir, new CompilerTrace(None), 1)

  private def runCli(script: String, tmpDir: Path, trace: CompilerTrace, attempt: Int): (String, String) = {
    val stdinPath  = tmpDir.resolve("cli.sql")
    val stdoutPath = tmpDir.resolve("cli.stdout")
    val stderrPath = tmpDir.resolve("cli.stderr")
    val errorPath  = tmpDir.resolve("cli-worker.error")
    val lifecycle  = new OpenIvmCliLifecycle(tmpDir)
    lifecycle.initialize()
    Files.write(stdinPath, script.getBytes("UTF-8"))
    val javaBin = Paths.get(System.getProperty("java.home"), "bin")
    val javaPath =
      if (Files.isRegularFile(javaBin.resolve("java.exe"))) javaBin.resolve("java.exe") else javaBin.resolve("java")
    val workerClass     = classOf[OpenIvmCliWorker]
    val workerClasspath = Paths.get(workerClass.getProtectionDomain.getCodeSource.getLocation.toURI).toString
    val pb = new ProcessBuilder(
      javaPath.toString,
      "-Xmx64m",
      "-cp",
      workerClasspath,
      workerClass.getName,
      cliPath,
      stdinPath.toString,
      stdoutPath.toString,
      stderrPath.toString,
      errorPath.toString,
      nativeLibraryPath.getOrElse("")
    )
      .redirectInput(stdinPath.toFile)
      .redirectOutput(ProcessBuilder.Redirect.DISCARD)
      .redirectError(ProcessBuilder.Redirect.DISCARD)
    if (trace.enabled) {
      pb.command().add("trace-v1")
      pb.redirectOutput(ProcessBuilder.Redirect.PIPE)
    }
    val process = trace.time("helper_start", attempt) {
      try pb.start()
      catch {
        case e: IOException => throw new OpenIvmCompilerTransientException("DuckDB CLI helper failed to start", e)
      }
    }
    var interrupted      = false
    var workerReportRead = false
    try {
      lifecycle.acknowledgeHelper(process.toHandle())
      trace.time("helper_wait", attempt) {
        if (!process.waitFor(OpenIvmCliWorker.PROCESS_TIMEOUT_SECONDS, TimeUnit.SECONDS))
          throw new OpenIvmCompilerTransientException("DuckDB CLI timed out after 120 seconds")
      }
      if (trace.enabled) {
        workerReportRead = true
        try trace.readWorkerOutput(process.getInputStream, attempt)
        catch { case scala.util.control.NonFatal(_) => trace.workerMissing() }
      }
      process.exitValue() match {
        case 0 =>
        case OpenIvmCliWorker.PROCESS_TIMEOUT =>
          throw new OpenIvmCompilerTransientException("DuckDB CLI timed out after 120 seconds")
        case OpenIvmCliWorker.OUTPUT_TIMEOUT =>
          throw new OpenIvmCompilerTransientException("DuckDB CLI output streams remained open after process exit")
        case status =>
          val detail = if (Files.exists(errorPath)) s": ${readCliOutput(errorPath)}" else ""
          throw new OpenIvmCompilerTransientException(s"DuckDB CLI I/O helper failed (exit $status)$detail")
      }
      trace.time("driver_output_read", attempt) { (readCliOutput(stdoutPath), readCliOutput(stderrPath)) }
    } catch {
      case e: IOException => throw new OpenIvmCompilerTransientException("DuckDB CLI helper I/O failed", e)
      case e: InterruptedException =>
        interrupted = true
        throw e
    } finally {
      if (!workerReportRead) trace.workerMissing()
      try {
        trace.time("driver_cleanup", attempt) {
          terminateCliProcess(
            process,
            lifecycle,
            System.nanoTime() + TimeUnit.SECONDS.toNanos(OpenIvmCliWorker.CLEANUP_TIMEOUT_SECONDS)
          )
        }
      } catch {
        case e: InterruptedException =>
          interrupted = true
          throw e
      } finally {
        if (interrupted) Thread.currentThread().interrupt()
      }
    }
  }

  private[compiler] def terminateCliProcess(
      process: Process,
      lifecycle: OpenIvmCliLifecycle,
      deadline: Long
  ): Unit = {
    def incomplete(reason: String, cause: Throwable = null): OpenIvmCliCleanupException =
      new OpenIvmCliCleanupException(
        s"DuckDB CLI cleanup incomplete: $reason; helper PID ${process.pid()}, control retained at ${lifecycle.directory()}",
        cause
      )
    def remaining: Long = math.max(0L, deadline - System.nanoTime())

    try {
      // Cancellation and the worker's launch commitment use the same gate.
      // An empty descendant snapshot alone is never permission to kill it.
      lifecycle.requestCancellation(deadline)
      var nativeStopped = !lifecycle.launchCommitted() || lifecycle.nativeExited()
      while (!nativeStopped) {
        val identity = lifecycle.nativeIdentity()
        if (identity.isPresent && identity.get().start.isPresent) {
          val recorded = identity.get()
          val current  = ProcessHandle.of(recorded.pid)
          if (!current.isPresent) nativeStopped = true
          else {
            val handle = current.get()
            val birth  = handle.info().startInstant()
            if (birth.isPresent) {
              if (birth.get() == recorded.start.get()) {
                val descendants = handle.descendants()
                try descendants.iterator().asScala.toVector.reverse.foreach(_.destroyForcibly())
                finally descendants.close()
                handle.destroyForcibly()
                handle.onExit().get(remaining, TimeUnit.NANOSECONDS)
              }
              // A different birth time means the recorded process has exited.
              // Never signal a process that merely reused its numeric PID.
              nativeStopped = true
            } else if (!handle.isAlive) nativeStopped = true
          }
        }
        nativeStopped = nativeStopped || lifecycle.nativeExited()
        if (!nativeStopped) {
          if (!process.isAlive)
            throw incomplete("helper exited without acknowledging native-root termination")
          if (remaining == 0L)
            throw incomplete("native launch/termination acknowledgement was not received")
          TimeUnit.NANOSECONDS.sleep(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(10)))
        }
      }
      // Only a revoked launch permission or a resolved native identity/exit
      // acknowledgement makes forced helper termination safe.
      if (process.isAlive) {
        process.destroyForcibly()
        if (!process.waitFor(remaining, TimeUnit.NANOSECONDS))
          throw incomplete("helper did not terminate")
      }
    } catch {
      case e: OpenIvmCliCleanupException => throw e
      case e: IOException                => throw incomplete("startup coordination failed", e)
      case e: TimeoutException           => throw incomplete("native-root termination was not confirmed", e)
      case e: ExecutionException         => throw incomplete("native-root termination observation failed", e)
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw incomplete("interrupted while reconciling native-root ownership", e)
    }
  }

  private def readCliOutput(path: Path): String = {
    // The helper has exited and owned every writable capture descriptor.
    // The driver reads completed files, never a native process pipe.
    val length = Math.toIntExact(Files.size(path))
    val stream = Files.newInputStream(path)
    try new String(stream.readNBytes(length), "UTF-8").linesIterator.mkString("\n")
    finally stream.close()
  }

  private def parseCompileResult(stdout: String, viewName: String, stderr: String): CompiledRefresh = {
    if (stderr.contains("unrecognized configuration parameter \"openivm_spark_schema_only\""))
      throw new OpenIvmCompileException(s"Native compiler lacks schema-only CREATE support:\n$stderr", null)

    // openivm_compile_with_facts is a table function that returns ONE ROW
    // PER TOP-LEVEL STATEMENT in the refresh program. Each row has the
    // same `refresh_type` / `refresh_type_name`; the `sql` payload is one
    // statement (already terminated with `;`). Concatenate all rows in
    // `stmt_order` to recover the full refresh SQL program that the
    // refresh-time loop expects.
    val rows = stdout.linesIterator.collect {
      case line if line.contains("\"refresh_type\"") => parseRefreshLine(line)
    }.toVector
    if (rows.isEmpty) {
      val stage = OpenIvmCompiler.classifyCompileFailureStage(stdout)
      val hint  = if (stderr.nonEmpty) s"\nCLI stderr:\n$stderr" else ""
      throw new OpenIvmCompileException(
        s"openivm_compile_with_facts('$viewName', ...) produced no result (failed during ${stage.label})$hint",
        null
      )
    }
    val head = rows.head
    val sql  = rows.iterator.map(_.sql).mkString("\n")
    head.copy(sql = sql)
  }

  /** Reads `<tmpDir>/openivm_compiled_queries_<viewName>.sql` and extracts the
    * `create table openivm_data_<viewName> as <query>;` body, which represents
    * the initial-load query (including any hidden `openivm_count_star` column).
    *
    * Returns the empty string if the file is missing or no matching CTAS is
    * found.  The extracted SQL has `memory.main.<short>` references rewritten to
    * either the verified Delta path of a pinned source (``delta.`<path>` <clause>``)
    * or the qualified Spark table name of an unpinned source (via
    * `req.sourceQualifiedNames`), and is run through [[LptsSparkDialect.translate]]
    * to handle DuckDB-isms (e.g. `count_star()`, `::TIMESTAMP` casts).
    */
  private[compiler] def parseInitialLoadSql(
      tmpDir: Path,
      req: CompileRequest,
      nativeViewName: String = "",
      restore: String => String = identity
  ): String = {
    import java.util.regex.Pattern
    val nativeName = if (nativeViewName.isEmpty) req.viewName else nativeViewName
    val file       = tmpDir.resolve(s"openivm_compiled_queries_$nativeName.sql")
    if (!Files.exists(file)) return ""
    val content = OpenIvmCompiler.normalizeNativeViewObjects(
      new String(Files.readAllBytes(file), "UTF-8"),
      nativeName,
      req.viewName
    )

    val pat = Pattern.compile(
      s"(?is)create\\s+table\\s+openivm_data_${Pattern.quote(req.viewName)}\\s+as\\s+(?=WITH\\b|SELECT\\b)",
      Pattern.DOTALL
    )
    val m = pat.matcher(content)
    if (!m.find()) return ""

    val body       = content.substring(m.end())
    var terminated = false
    val statement = SparkFunctionShimSql.rewriteOutsideProtected(body, protectBackticks = true) { i =>
      if (body.charAt(i) == ';') {
        terminated = true
        Some(body.length -> "")
      } else None
    }
    if (!terminated) return ""
    // The compiler's CTAS binds the schema without loading synthetic rows. Spark runs the SELECT itself.
    val query = "(?i)\\s+WITH\\s+NO\\s+DATA\\z".r.replaceFirstIn(statement.trim, "")
    // The marker restorer strips system.main; retain its built-in identity long enough to rewrite qualified add.
    val extracted = restore(SparkFunctionShimSql.rewriteQualifiedSystemIntervals(query))

    val translated = LptsSparkDialect.translate(extracted)
    if ("""(?i)\browid\b""".r.findFirstIn(translated).isDefined) {
      def mentionsRowId(plan: LogicalPlan, aliases: Boolean): Boolean = plan.exists { node =>
        node.expressions.exists(_.exists {
          case attr: UnresolvedAttribute => attr.nameParts.last.equalsIgnoreCase("rowid")
          case alias: Alias               => aliases && alias.name.equalsIgnoreCase("rowid")
          case _                          => false
        }) || node.innerChildren.exists {
          case subquery: LogicalPlan => mentionsRowId(subquery, aliases)
          case _                     => false
        }
      }
      val authored = req.sources.valuesIterator.exists(_.fieldNames.exists(_.equalsIgnoreCase("rowid"))) ||
        Try(CatalystSqlParser.parsePlan(req.viewSql)).toOption.exists(mentionsRowId(_, aliases = true))
      if (!authored && Try(CatalystSqlParser.parsePlan(translated)).toOption.forall(mentionsRowId(_, aliases = false)))
        return ""
    }

    LptsSparkDialect.translate(OpenIvmCompiler.reattachInitialLoadSourceReads(extracted, req))
  }

  /** Fully-qualified name of every source the request tracks, the key space a
    * snapshot pin has to resolve against.
    */
  private def trackedSourceNames(req: CompileRequest): Seq[String] =
    (req.sources.keySet ++ req.sourceQualifiedNames.keySet).toSeq
      .map(short => req.sourceQualifiedNames.getOrElse(short, short))

  /** Parses a single `-jsonlines` row of the form
    * `{"refresh_type":N,"refresh_type_name":"...","sql":"..."}`.
    */
  private def parseRefreshLine(line: String): CompiledRefresh = {
    val rtMatch = """"refresh_type"\s*:\s*(\d+)""".r
      .findFirstMatchIn(line)
      .getOrElse(
        throw new OpenIvmCompileException(s"Cannot extract refresh_type from JSON line: $line", null)
      )
    val refreshType = rtMatch.group(1).toInt

    val rtnKeyIdx            = line.indexOf("\"refresh_type_name\"")
    val rtnValIdx            = nextStringStart(line, rtnKeyIdx + "\"refresh_type_name\"".length)
    val (refreshTypeName, _) = decodeJsonString(line, rtnValIdx)

    val sqlKeyIdx = line.lastIndexOf("\"sql\"")
    val sqlValIdx = nextStringStart(line, sqlKeyIdx + "\"sql\"".length)
    val (sql, _)  = decodeJsonString(line, sqlValIdx)

    CompiledRefresh(refreshType, refreshTypeName, sql, initialLoadSql = "")
  }

  /** Returns the index of the `"` that starts a JSON string value at or after `from`. */
  private def nextStringStart(s: String, from: Int): Int = {
    var i = from
    while (i < s.length && s(i) != '"') i += 1
    i
  }

  /** Decodes a JSON-encoded string starting at `s(start)` (which must be `"`).
    * Returns `(decoded, indexAfterClosingQuote)`.
    */
  private def decodeJsonString(s: String, start: Int): (String, Int) = {
    val sb = new StringBuilder
    var i  = start + 1
    while (i < s.length && s(i) != '"') {
      if (s(i) == '\\') {
        i += 1
        s(i) match {
          case '"'  => sb += '"'
          case '\\' => sb += '\\'
          case '/'  => sb += '/'
          case 'n'  => sb += '\n'
          case 'r'  => sb += '\r'
          case 't'  => sb += '\t'
          case 'b'  => sb += '\b'
          case 'f'  => sb += '\f'
          case 'u' =>
            sb += Integer.parseInt(s.substring(i + 1, i + 5), 16).toChar
            i += 4
          case c => sb += c
        }
      } else {
        sb += s(i)
      }
      i += 1
    }
    (sb.toString, i + 1)
  }

  /** Persists a diagnostic bundle for a failed compile when a failure-bundle
    * directory is configured (via the `failureBundleDir` constructor
    * parameter, which [[OpenIvmCompiler.build]] defaults to the
    * `OPENIVM_COMPILE_FAILURE_BUNDLE_DIR` environment variable), so a
    * failure can be triaged without reproducing it interactively. Off by
    * default (unset → no-op), so normal operation is unaffected.
    *
    * Writes, under a unique subdirectory of the configured root
    * (`<viewName>-<nanoTime>/`):
    *   - `original.sql`   — `req.viewSql` as supplied by the caller
    *   - `normalized.sql` — the compile-bridge copy actually sent to DuckDB
    *   - `facts.json`     — the exact `WorkloadFacts` JSON payload used
    *   - `stdout.log` / `stderr.log` — the DuckDB CLI subprocess output
    *   - `stage.txt`      — [[OpenIvmCompiler.classifyCompileFailureStage]]'s
    *     label, so a CREATE/bind failure is distinguished from an
    *     `openivm_compile_with_facts` failure without re-parsing stdout
    *
    * Called from the `catch` branches in [[compile]], strictly before the
    * `finally` block's `deleteDirRecursively(tmpDir)` runs, so the bundle
    * reflects this attempt's state.  None of the persisted content includes
    * credentials or environment secrets — it is exactly the SQL/JSON/CLI
    * output already visible in the thrown exception and DuckDB CLI streams.
    */
  private def persistFailureBundleIfConfigured(
      req: CompileRequest,
      normalizedViewSql: String,
      stdout: String,
      stderr: String
  ): Unit =
    failureBundleDir.foreach { rootDir =>
      try {
        val safeName  = OpenIvmCompiler.fileName(req.viewName.replaceAll("[^A-Za-z0-9_.-]", "_"), req.viewName)
        val bundleDir = Paths.get(rootDir, s"$safeName-${System.nanoTime()}")
        Files.createDirectories(bundleDir)
        val stage = OpenIvmCompiler.classifyCompileFailureStage(stdout)
        Files.write(bundleDir.resolve("original.sql"), req.viewSql.getBytes("UTF-8"))
        Files.write(bundleDir.resolve("normalized.sql"), normalizedViewSql.getBytes("UTF-8"))
        Files.write(bundleDir.resolve("facts.json"), req.facts.toJson.getBytes("UTF-8"))
        Files.write(bundleDir.resolve("stdout.log"), stdout.getBytes("UTF-8"))
        Files.write(bundleDir.resolve("stderr.log"), stderr.getBytes("UTF-8"))
        Files.write(bundleDir.resolve("stage.txt"), stage.label.getBytes("UTF-8"))
      } catch {
        // Narrow on purpose: a bundle-write failure must be logged, not
        // swallowed into the original compile exception being diagnosed, and
        // must not mask it either — so only the I/O failure mode particular
        // to this best-effort persistence step is caught here.
        case e: java.io.IOException =>
          System.err.println(s"openivm compiler: failed to persist compile-failure bundle: ${e.getMessage}")
      }
    }

  private def deleteDirRecursively(dir: Path): Unit = {
    val stream = Files.walk(dir)
    try stream.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
    finally stream.close()
  }
}

object OpenIvmCompiler {

  /** The longest view name, in UTF-8 bytes, whose native file name fits 255 bytes: the native compiler writes
    * `openivm_compiled_queries___openivm_mv_<hex catalog>_<hex schema>_<hex name>_.sql`, 65 bytes plus two per byte of
    * the name.
    */
  private[compiler] val NativeViewNameBytes = 95

  /** A fixed-length digest of a view's name: the first 8 bytes of its SHA-256, in hex. */
  private[compiler] def nameDigest(name: String): String =
    MessageDigest.getInstance("SHA-256").digest(name.getBytes("UTF-8")).take(8).map(b => f"${b & 0xff}%02x").mkString

  /** `safe`, a file-name spelling of `name`, kept to 80 bytes: a longer one as its first 63 bytes and the digest. */
  private[compiler] def fileName(safe: String, name: String): String =
    if (safe.getBytes("UTF-8").length <= 80) safe else s"${safe.take(63)}_${nameDigest(name)}"

  /** Quotes an identifier for DuckDB DDL using double quotes, escaping any
    * embedded double quote by doubling it.  Source columns may be named with
    * DuckDB reserved words (e.g. `collation`), which fail to parse unquoted in
    * a `CREATE TABLE` column list.
    */
  private[compiler] def quoteDuckdbIdent(name: String): String =
    "\"" + name.replace("\"", "\"\"") + "\""

  /** Keywords DuckDB's parser never takes as a bare column name: the `reserved` and `type_function` keywords of the
    * pinned DuckDB, as `SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category IN ('reserved',
    * 'type_function')` lists them. A Spark identifier back-quoted as one of them stays quoted in the compile text.
    */
  private[compiler] val DuckdbUnquotableKeywords: Set[String] = Seq(
    "all analyse analyze and anti any array as asc asof asymmetric at authorization binary both by case cast check",
    "collate collation column columns concurrently constraint create cross default deferrable desc describe distinct",
    "do else end except false fetch for foreign freeze from full generated glob group having ilike in initially",
    "inner intersect into is isnull join lambda lateral leading left like limit map natural not notnull null offset",
    "on only or order outer overlaps pivot pivot_longer pivot_wider placing positional primary qualify references",
    "returning right select semi show similar some struct summarize symmetric table tablesample then to trailing true",
    "try_cast tuple union unique unpack unpivot using variadic verbose when where window with"
  ).flatMap(_.split(' ')).toSet

  /** `recursive`, which DuckDB reads as `WITH RECURSIVE` where it names a CTE. */
  private[compiler] val DuckdbCteKeywords: Set[String] = Set("recursive")

  /** Keywords the pinned DuckDB reads as part of the expression before them where they name a column without AS, as
    * an interval unit (`SELECT n year`) or a clause (`filter`, `over`, `within`). Anywhere else they are names.
    */
  private[compiler] val DuckdbLabelKeywords: Set[String] = Seq(
    "centuries century day days decade decades escape exclude export_state filter hour hours ignore microsecond",
    "microseconds millennia millennium millisecond milliseconds minute minutes month months over precision quarter",
    "quarters rename replace respect second seconds varying week weeks within without year years"
  ).flatMap(_.split(' ')).toSet

  /** Whether a Spark identifier stays quoted in the compile text: DuckDB reads it as a keyword in one of the places a
    * definition can name something.
    */
  private[compiler] def keepsQuotes(name: String): Boolean = {
    val word = name.toLowerCase(Locale.ROOT)
    DuckdbUnquotableKeywords(word) || DuckdbCteKeywords(word) || DuckdbLabelKeywords(word)
  }

  /** `name` as the compile text spells it: bare when it is a simple identifier DuckDB reads as a name, else
    * double-quoted.
    */
  private[compiler] def duckdbName(name: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*") && !keepsQuotes(name)) name else quoteDuckdbIdent(name)

  /** Maps a Spark [[DataType]] to its DuckDB SQL type string.
    *
    * Covers all primitive types, DECIMAL(p,s), arrays, structs, maps, and
    * BINARY.  Nested types are handled recursively.
    *
    * @throws NotImplementedError for [[UserDefinedType]] or any unrecognised type.
    */
  private[compiler] def sparkToDuckdbType(t: DataType): String = t match {
    case _: UserDefinedType[_] =>
      throw new NotImplementedError(
        s"Unsupported Spark DataType for DuckDB DDL registration: ${t.typeName}. " +
          "Only primitive types, DECIMAL, ARRAY, STRUCT, and MAP are supported."
      )
    case ByteType      => "TINYINT"
    case ShortType     => "SMALLINT"
    case IntegerType   => "INTEGER"
    case LongType      => "BIGINT"
    case FloatType     => "FLOAT"
    case DoubleType    => "DOUBLE"
    case BooleanType   => "BOOLEAN"
    case StringType    => "VARCHAR"
    case DateType      => "DATE"
    case TimestampType => "TIMESTAMP"
    case BinaryType    => "BLOB"
    case d: DecimalType =>
      s"DECIMAL(${d.precision}, ${d.scale})"
    case a: ArrayType =>
      s"${sparkToDuckdbType(a.elementType)}[]"
    case s: StructType =>
      val fields = s.fields.map(f => s"${quoteDuckdbIdent(f.name)} ${sparkToDuckdbType(f.dataType)}").mkString(", ")
      s"STRUCT($fields)"
    case m: MapType =>
      s"MAP(${sparkToDuckdbType(m.keyType)}, ${sparkToDuckdbType(m.valueType)})"
    case other =>
      throw new NotImplementedError(
        s"Unsupported Spark DataType for DuckDB DDL registration: ${other.typeName}"
      )
  }

  /** Whether the compiler can register a source column of type `t` with its type. */
  private[spark] def registrable(t: DataType): Boolean =
    try {
      sparkToDuckdbType(t)
      true
    } catch { case _: NotImplementedError => false }

  /** A source column whose type DuckDB cannot hold, registered for compile under `marker`. */
  private[compiler] final case class UnregistrableColumn(
      source: String,
      column: String,
      typeName: String,
      marker: String
  )

  /** The columns of `req`'s sources the compiler cannot register with their type, each with a name for it to
    * register instead that neither `req`'s definition nor any other column holds.
    */
  private[compiler] def unregistrableColumns(req: CompileRequest): Seq[UnregistrableColumn] = {
    val columns = req.sources.toSeq.sortBy(_._1).flatMap { case (source, schema) =>
      schema.fields.toSeq.filterNot(f => registrable(f.dataType)).map(source -> _)
    }
    if (columns.isEmpty) Nil
    else {
      val names = req.sources.valuesIterator.flatMap(_.fieldNames).toSet
      val prefix = Iterator
        .continually(s"__openivm_unregistrable_${UUID.randomUUID().toString.replace("-", "")}_")
        .find(p => !req.viewSql.contains(p) && !names.exists(_.contains(p)))
        .get
      columns.zipWithIndex.map { case ((source, field), i) =>
        UnregistrableColumn(source, field.name, field.dataType.typeName, s"$prefix${i}__")
      }
    }
  }

  private def readsUnregistrable(viewName: String, columns: Seq[UnregistrableColumn]): String =
    s"View '$viewName' reads ${columns.map(c => s"${c.source}.${c.column} (${c.typeName})").mkString(", ")}, " +
      "whose type the OpenIVM compiler cannot register, so it compiles only to a full recompute"

  /** Refuses a program that carries a column [[unregistrableColumns]] registered under a name, as one that reads it
    * through `*` does, so that name never reaches a published schema or a Spark plan.
    */
  private[compiler] def requireUnregistrableUnread(
      viewName: String,
      columns: Seq[UnregistrableColumn],
      compiled: CompiledRefresh
  ): Unit = {
    val programs = Seq(compiled.sql, compiled.initialLoadSql) ++ compiled.nativeSql
    val read     = columns.filter(c => programs.exists(_.contains(c.marker)))
    if (read.nonEmpty) throw new OpenIvmCompileException(readsUnregistrable(viewName, read), null)
  }

  /** `failure`, naming the columns [[unregistrableColumns]] registered under a name that its message quotes, by that
    * name or by their own, as DuckDB's binder does for a column a definition reads, and spelling each column as the
    * definition does.
    */
  private[compiler] def namingUnregistrable(
      viewName: String,
      columns: Seq[UnregistrableColumn],
      failure: OpenIvmCompileException
  ): OpenIvmCompileException = {
    val text    = Option(failure.getMessage).getOrElse("")
    val message = text.toLowerCase(Locale.ROOT)
    val named = columns.filter(c =>
      message.contains(c.marker) || message.contains("\"" + c.column.toLowerCase(Locale.ROOT) + "\"")
    )
    if (named.isEmpty) failure
    else {
      val shown = columns.foldLeft(text)((t, c) => t.replace(c.marker, s"${c.source}.${c.column}"))
      new OpenIvmCompileException(s"${readsUnregistrable(viewName, named)}: $shown", failure)
    }
  }

  private val MaintenanceObjectPrefixes = Set(
    "openivm_affected_",
    "openivm_current_",
    "openivm_data_",
    "openivm_delta_",
    "openivm_key_src_",
    "openivm_meta_",
    "openivm_new_",
    "openivm_old_",
    "openivm_old_affected_",
    "openivm_old_compact_",
    "openivm_old_snapshot_",
    "openivm_recompute_",
    "openivm_repair_rows_",
    "openivm_run_affected_",
    "openivm_run_bounds_",
    "openivm_run_fallback_",
    "openivm_run_fast_",
    "openivm_run_result_",
    "openivm_run_state_",
    "openivm_run_suffix_",
    "openivm_sp_net_",
    "openivm_src_"
  )

  /** A marked join key can cause DuckDB to project the preserved subtree into one delta leaf.
    * Swapping it to the right then compiles that subtree once for its delta and again to reconstruct
    * its old state for the lookup's delta. Keep the preserved side first in the compiler's join order.
    * Spark still chooses build and probe sides when it executes the generated SQL.
    */
  private[compiler] def hasNestedMarkedLeftJoin(sql: String): Boolean = {
    val marker                                   = "__openivm_spark_expression"
    def containsJoin(plan: LogicalPlan): Boolean = plan.exists(_.isInstanceOf[Join])
    def matches(plan: LogicalPlan): Boolean = plan.exists {
      case join: Join =>
        join.joinType == LeftOuter && join.condition.exists(_.exists {
          case function: UnresolvedFunction => function.nameParts == Seq(marker)
          case _                            => false
        }) && containsJoin(join.left)
      case node =>
        node.innerChildren.exists {
          case inner: LogicalPlan => matches(inner)
          case _                  => false
        }
    }
    sql.contains(marker) && Try(CatalystSqlParser.parsePlan(sql)).toOption.exists(matches)
  }

  /** Spark names maintenance objects after its logical view, while native
    * OpenIVM uses a catalog-qualified encoded key in its private catalog.
    */
  private[compiler] def normalizeNativeViewObjects(
      sql: String,
      nativeKey: String,
      viewName: String,
      preserveQuoting: Boolean = false
  ): String = {
    // Native Spark CTAS stages can carry a per-refresh numeric suffix. Use
    // the same local name for their definitions, references and drops.
    val stage =
      if (nativeKey.isEmpty) None
      else
        Some(
          ("(?i)(openivm_(?:current|affected|recompute|old|new)_)" +
            java.util.regex.Pattern.quote(nativeKey) + "_[0-9]+").r
        )
    val objects = java.util.regex.Pattern
      .compile(
        """(?i)(?<![A-Za-z0-9_.`"])(?:(?:`memory`|"memory"|memory)\.(?:`main`|"main"|main)\.)?(?:`(openivm_[A-Za-z0-9_]+)`|"(openivm_[A-Za-z0-9_]+)"|(openivm_[A-Za-z0-9_]+))(?![A-Za-z0-9_`"])|(`(?:``|[^`])*`)"""
      )
      .matcher(sql)
      .useTransparentBounds(true)
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectDoubleQuotes = false) { index =>
      objects.region(index, sql.length)
      if (objects.lookingAt()) {
        val replacement = Option(objects.group(4)).getOrElse {
          val group = if (objects.group(1) != null) 1 else if (objects.group(2) != null) 2 else 3
          val name  = objects.group(group)
          val renamed = stage
            .flatMap(_.pattern.matcher(name) match {
              case m if m.matches() => Some(m.group(1) + viewName)
              case _                => None
            })
            .getOrElse {
              val prefix = name.stripSuffix(nativeKey)
              if (
                nativeKey.nonEmpty && nativeKey != viewName && prefix != name &&
                MaintenanceObjectPrefixes(prefix.toLowerCase(Locale.ROOT))
              )
                prefix + viewName
              else name
            }
          if (preserveQuoting)
            sql.substring(index, objects.start(group)) + renamed + sql.substring(objects.end(group), objects.end())
          else renamed
        }
        Some(objects.end() -> replacement)
      } else None
    }
  }

  /** Distinguishes which stage of the compile script a DuckDB CLI failure
    * occurred in, for [[classifyCompileFailureStage]].
    */
  sealed trait CompileFailureStage { def label: String }
  object CompileFailureStage       {

    /** The `CREATE OR REPLACE MATERIALIZED VIEW ... AS <sql>` statement
      * itself failed to parse/bind (e.g. a syntax error in the normalized
      * SQL, or an unresolvable column/table reference).
      */
    case object CreateOrBind extends CompileFailureStage { val label = "CREATE MATERIALIZED VIEW (bind)" }

    /** The view bound successfully but `openivm_compile_with_facts` itself
      * failed (e.g. an unsupported refresh shape, or a malformed facts
      * payload).
      */
    case object CompileWithFacts extends CompileFailureStage { val label = "openivm_compile_with_facts" }
  }

  /** Classifies a failed compile attempt's stage from the DuckDB CLI's
    * `-jsonlines` stdout alone.
    *
    * `buildScript` always emits `CREATE OR REPLACE MATERIALIZED VIEW ...`
    * before `SELECT * FROM openivm_compile_with_facts(...)`.
    * When `CREATE` fails, the DuckDB CLI reports the error on stderr and
    * (in `-jsonlines` mode) simply continues to the next statement without
    * emitting any output line for the failed one — so stdout never contains
    * the view-creation confirmation row. When `CREATE` succeeds but
    * `openivm_compile_with_facts` itself fails, that confirmation row IS
    * present even though no `refresh_type` rows follow. This
    * gives a reliable, non-heuristic signal from stdout content alone,
    * without parsing or pattern-matching stderr text.
    */
  private[compiler] def classifyCompileFailureStage(stdout: String): CompileFailureStage =
    if (stdout.contains("\"MATERIALIZED VIEW CREATION\"")) CompileFailureStage.CompileWithFacts
    else CompileFailureStage.CreateOrBind

  /** Isolation strategy for the underlying DuckDB runtime. */
  sealed trait Isolation

  /** CLI subprocess: each compile spawns a fresh `duckdb :memory:` process.
    * Default and only supported mode for this implementation.
    */
  case object InProcess extends Isolation

  /** Out-of-process pool: reserved for future work; currently unimplemented. */
  case object ChildProcess extends Isolation

  /** Constructs an [[OpenIvmCompiler]] backed by a CLI subprocess pool.
    *
    * @param extensionPath  Absolute path to the compiled OpenIVM DuckDB extension
    *                       binary (`.duckdb_extension`).  Defaults to the
    *                       `OPENIVM_EXTENSION_PATH` environment variable or
    *                       `/opt/openivm/openivm.duckdb_extension`.
    * @param cliPath        Absolute path to the DuckDB CLI binary that is ABI-
    *                       compatible with `extensionPath`.  Defaults to the
    *                       `OPENIVM_CLI_PATH` environment variable, or the
    *                       `duckdb` executable co-located with `extensionPath`.
    * @param isolation      `InProcess` (default) or `ChildProcess` (not yet implemented).
    * @param failureBundleDir Directory to persist a per-failure diagnostic
    *                       bundle under (see `persistFailureBundleIfConfigured`).
    *                       Defaults to the `OPENIVM_COMPILE_FAILURE_BUNDLE_DIR`
    *                       environment variable; `None`/unset disables the
    *                       feature entirely (the default, zero-overhead path).
    * @param nativeLibraryPath Directories prepended to `LD_LIBRARY_PATH` of the
    *                       DuckDB CLI subprocess only, for hosts whose default
    *                       C++ runtime is older than the one the CLI was linked
    *                       against. Defaults to `OPENIVM_CLI_LD_LIBRARY_PATH`;
    *                       `None`/unset leaves the subprocess environment
    *                       untouched.
    * @throws IllegalArgumentException if `extensionPath` or `cliPath` does not exist on disk.
    * @throws NotImplementedError      if `isolation == ChildProcess`.
    */
  def build(
      extensionPath: String = sys.env.getOrElse(
        "OPENIVM_EXTENSION_PATH",
        "/opt/openivm/openivm.duckdb_extension"
      ),
      cliPath: String = sys.env.getOrElse("OPENIVM_CLI_PATH", defaultCliPath()),
      isolation: Isolation = InProcess,
      failureBundleDir: Option[String] = sys.env.get("OPENIVM_COMPILE_FAILURE_BUNDLE_DIR").filter(_.nonEmpty),
      nativeLibraryPath: Option[String] = sys.env.get("OPENIVM_CLI_LD_LIBRARY_PATH").filter(_.trim.nonEmpty)
  ): OpenIvmCompiler = isolation match {
    case ChildProcess =>
      throw new NotImplementedError(
        "ChildProcess isolation is reserved for future work and is not yet implemented"
      )
    case InProcess =>
      if (!new File(extensionPath).exists())
        throw new IllegalArgumentException(
          s"OpenIVM extension binary not found at: $extensionPath"
        )
      if (!new File(cliPath).exists())
        throw new IllegalArgumentException(
          s"OpenIVM DuckDB CLI not found at: $cliPath"
        )
      new OpenIvmCompiler(extensionPath, cliPath, isolation, failureBundleDir, nativeLibraryPath)
  }

  private def defaultCliPath(): String = {
    val extPath = sys.env.getOrElse("OPENIVM_EXTENSION_PATH", "/opt/openivm/openivm.duckdb_extension")
    Option(new File(extPath).getParentFile)
      .map(dir => new File(dir, "duckdb").getAbsolutePath)
      .getOrElse("/opt/openivm/duckdb")
  }

  private[compiler] def renameSparkFunctionShimCalls(sql: String): String =
    SparkFunctionShimSql.renameSparkFunctionShimCalls(sql)

  /** Re-attach source reads to the initial-load CTAS body openivm emitted,
    * turning each `memory.main.<short>` reference into the Spark relation the
    * initial-load CTAS must actually read:
    *
    *   - a snapshot-PINNED source becomes a VERIFIED physical Delta read
    *     ``delta.`<escaped path>` <clause>``, aliased by its short name when the
    *     CTAS gives it no alias (#421), where the path is the resolved
    *     binding's `DeltaLog.dataPath` supplied via
    *     [[CompileRequest.sourceSnapshotPinnedPaths]] and the clause is the
    *     exact `VERSION AS OF` / `TIMESTAMP AS OF` the user wrote — so the CTAS
    *     binds to the exact Delta table the pin's identity was verified against,
    *     never a logical/friendly name that could rebind (the alias-rebind
    *     TOCTOU this closes);
    *   - an UNPINNED source becomes its fully-qualified Spark name from
    *     [[CompileRequest.sourceQualifiedNames]] (the user-friendly overlay,
    *     used only for unpinned reads and never mixed into a pinned read's
    *     execution path);
    *   - any other `memory.main.<name>` (openivm-internal `openivm_delta_<n>`,
    *     `openivm_data_<v>`, …) is left as its bare short name.
    *
    * A source pinned in `req.viewSql` with NO entry in `sourceSnapshotPinnedPaths`
    * is a hard [[org.openivm.spark.common.PinnedSourcePathMissingException]]
    * (fail-closed; never a logical-name fallback). Occurrences, clause kind and
    * value, and backtick escaping are all preserved, and the rewrite is a
    * single identifier-bounded [[MemoryMainRefs]] pass shared with the refresh
    * rewriter (so overlapping short names like `customer`/`customer_address`
    * cannot cross-contaminate). Pure and deterministic — unit-testable without a
    * DuckDB subprocess.
    */
  private[compiler] def reattachInitialLoadSourceReads(extractedSql: String, req: CompileRequest): String = {
    // The authoritative set of pins is the user body's own snapshot pins.
    val pinBySource: Map[String, String] =
      SparkTimeTravelSql.split(req.viewSql).pins.map(pin => pin.shortName -> pin.clause).toMap
    val qualifiedByShort: Map[String, String] =
      req.sourceQualifiedNames.map { case (short, qualified) => short.toLowerCase(Locale.ROOT) -> qualified }
    val pathByShort: Map[String, String] =
      req.sourceSnapshotPinnedPaths.map { case (short, path) => short.toLowerCase(Locale.ROOT) -> path }
    // One identifier-bounded pass, NOT a `sql.replace("memory.main.<short>", …)`
    // loop over a name set: with sources `customer` and `customer_address` the
    // loop either injects the shorter name's pin into the middle of the longer
    // identifier or rewrites its prefix first, so the longer name's own read is
    // never re-attached and its CTAS silently loads live rows. See
    // `MemoryMainRefs`, which the refresh rewriter shares.
    MemoryMainRefs.rewriteAt(extractedSql) { (short, end) =>
      val key = short.toLowerCase(Locale.ROOT)
      pinBySource.get(key) match {
        case Some(clause) =>
          pathByShort.get(key) match {
            case Some(path) =>
              val escaped = path.replace("`", "``")
              MemoryMainRefs.keepSourceName(extractedSql, end, short, s"delta.`$escaped` $clause")
            case None =>
              throw new PinnedSourcePathMissingException(
                s"initial-load emission for view '${req.viewName}' has no verified Delta path for " +
                  s"snapshot-pinned source '$short'; refusing to emit a logical-name pinned read"
              )
          }
        case None =>
          qualifiedByShort.getOrElse(key, short)
      }
    }
  }

  /** Native fallback CTAS bodies can retain bare source names instead of
    * memory.main references. Bind only parsed relation nodes, never aliases,
    * expressions, literals or CTE references. A pinned source read at its
    * verified path keeps its name as its alias when it has none (#421).
    */
  private[spark] def reattachBareInitialLoadSources(sql: String, req: CompileRequest): String = {
    val qualified = req.sourceQualifiedNames.map { case (short, full) => short.toLowerCase(Locale.ROOT) -> full }
    val pins =
      SparkTimeTravelSql.split(req.viewSql).pins.map(pin => pin.shortName.toLowerCase(Locale.ROOT) -> pin.clause).toMap
    val paths = req.sourceSnapshotPinnedPaths.map { case (short, path) => short.toLowerCase(Locale.ROOT) -> path }
    if (qualified.isEmpty && pins.isEmpty) return sql

    val edits = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, String)]
    def sourceName(short: String): Option[String] = pins.get(short) match {
      case Some(clause) =>
        val path = paths.getOrElse(
          short,
          throw new PinnedSourcePathMissingException(
            s"initial-load emission for view '${req.viewName}' has no verified Delta path for snapshot-pinned source '$short'"
          )
        )
        Some(s"delta.`${path.replace("`", "``")}` $clause")
      case None => qualified.get(short)
    }
    def visit(plan: LogicalPlan, visibleCtes: Set[String]): Unit = plan match {
      case withCtes: UnresolvedWith =>
        var scope = visibleCtes
        withCtes.cteRelations.foreach { cte =>
          val name = cte._1
          val body = cte._2
          visit(body, scope)
          scope += name.toLowerCase(Locale.ROOT)
        }
        visit(withCtes.child, scope)
      case relation: UnresolvedRelation if relation.multipartIdentifier.size == 1 =>
        val name = relation.multipartIdentifier.head
        val key  = name.toLowerCase(Locale.ROOT)
        if (visibleCtes.contains(key) && (qualified.contains(key) || pins.contains(key))) {
          throw new IllegalStateException(
            s"initial-load source '$name' in view '${req.viewName}' is ambiguous with a CTE; refusing to bind it"
          )
        }
        if (!visibleCtes.contains(key)) sourceName(key).foreach { bound =>
          val start = relation.origin.startIndex.getOrElse(
            throw new IllegalStateException(s"initial-load source '$name' has no source span")
          )
          val stop = relation.origin.stopIndex.getOrElse(
            throw new IllegalStateException(s"initial-load source '$name' has no source span")
          ) + 1
          val original = sql.substring(start, stop)
          if (
            !(original.equalsIgnoreCase(name) || original.equalsIgnoreCase(s"`$name`") ||
              original.equalsIgnoreCase("\"" + name + "\""))
          ) {
            throw new IllegalStateException(s"initial-load source '$name' has an unexpected source span: $original")
          }
          edits += ((
            start,
            stop,
            if (pins.contains(key)) MemoryMainRefs.keepSourceName(sql, stop, name, bound) else bound
          ))
        }
      case other =>
        other.children.foreach(visit(_, visibleCtes))
        other.expressions.foreach(_.foreach {
          case subquery: SubqueryExpression => visit(subquery.plan, visibleCtes)
          case _                            => ()
        })
    }
    visit(CatalystSqlParser.parsePlan(sql), Set.empty)
    edits.sortBy(-_._1).iterator.foldLeft(sql) { case (text, (start, end, bound)) =>
      text.substring(0, start) + bound + text.substring(end)
    }
  }

  /** Prologue of `CREATE OR REPLACE MACRO` statements that register
    * type-correct stubs for Spark-only functions which DuckDB's binder would
    * otherwise reject. The set is driven by the dbt-server corpus (TPC-DI
    * bronze/silver/gold models) — extend as new gaps surface.
    *
    * Contract: each macro must return a value of the type the equivalent
    * Spark function returns. openivm's LPTS serializer INLINES the macro body
    * into the emitted refresh SQL, NOT the original macro name, so the body
    * must preserve enough structure for `LptsSparkDialect.translate` to
    * recover Spark's original spelling at refresh time.
    *
    * Collision-prone, arity-incompatible, or Spark-only built-ins (1-arg /
    * 2-arg `to_date`, 1-arg / 2-arg `to_timestamp`, 2-arg `date_format`,
    * 7-arg `make_interval`, 2-arg `get_json_object`, 0-arg `current_date`,
    * 0-arg `current_timestamp`) are renamed to `__sparkfn_*` by
    * [[renameSparkFunctionShimCalls]] before the SQL reaches DuckDB. The
    * 1-arg date/time spellings use dedicated `*_1arg` macro names because
    * DuckDB macros do not overload by arity. The macros below define the
    * corresponding DuckDB-side bodies that openivm will inline.
    * `LptsSparkDialect.rewriteSparkFunctionInlinings` reverses the inlinings
    * back to Spark's original functions in the emitted refresh SQL.
    *
    * Literal-boolean `last_value(expr, true|false)` / `first_value(expr,
    * true|false)` calls are normalized to DuckDB's native window syntax
    * before compile. `__sparkfn_last_value` / `__sparkfn_first_value` remain
    * as compatibility fallbacks for non-literal second arguments; they still
    * use DuckDB's `last(expr)` / `first(expr)` stand-ins and therefore cannot
    * preserve dynamic ignore-null flags.
    */
  private[compiler] val sparkFunctionShimsPrologue: String = {
    val macros = Seq(
      // regexp_like(string, pattern) → BOOLEAN
      // Spark-only function; DuckDB has `regexp_matches` (same semantics).
      // No name collision — direct macro registration works. The inlined
      // `regexp_matches` call is back-translated to `regexp_like` in
      // `LptsSparkDialect.rewriteSparkFunctionInlinings`.
      "CREATE OR REPLACE MACRO regexp_like(s, p) AS regexp_matches(s, p);",
      // 1-arg / 2-arg Spark spellings that collide with DuckDB built-ins are
      // pre-renamed to `__sparkfn_*` before compile. openivm inlines the body,
      // and LptsSparkDialect rewrites the inlined `CASE` / `strptime` /
      // `strftime` forms back to Spark's original function spelling at refresh
      // time. DuckDB macros do not overload by arity, so the 1-arg shims use
      // dedicated `*_1arg` names. Those 1-arg bodies use only `IS NULL` /
      // `IS NOT NULL` predicates so DuckDB binds them for any argument type
      // while still referencing the original expression for post-pass recovery.
      "CREATE OR REPLACE MACRO __sparkfn_to_date_1arg(s) AS CAST(CASE WHEN s IS NOT NULL THEN NULL WHEN s IS NULL THEN NULL END AS DATE);",
      "CREATE OR REPLACE MACRO __sparkfn_to_date(s, fmt) AS CAST(strptime(s, fmt) AS DATE);",
      "CREATE OR REPLACE MACRO __sparkfn_to_timestamp_1arg(s) AS CAST(CASE WHEN s IS NOT NULL THEN NULL WHEN s IS NULL THEN NULL END AS TIMESTAMP);",
      "CREATE OR REPLACE MACRO __sparkfn_to_timestamp(s, fmt) AS strptime(s, fmt);",
      "CREATE OR REPLACE MACRO __sparkfn_try_to_timestamp(s, fmt) AS try_strptime(s, fmt);",
      "CREATE OR REPLACE MACRO __sparkfn_date_format(d, fmt) AS strftime(d, fmt);",
      "CREATE OR REPLACE MACRO __sparkfn_date_add(d, days) AS CAST(d AS DATE) + CAST(days AS INTEGER);",
      "CREATE OR REPLACE MACRO __sparkfn_date_sub(d, days) AS CAST(d AS DATE) - CAST(days AS INTEGER);",
      // The INTEGER cast distinguishes the initial-load shim from native date-difference expressions.
      "CREATE OR REPLACE MACRO __sparkfn_datediff(e, s) AS CAST(date_diff('day', CAST(s AS DATE), CAST(e AS DATE)) AS INTEGER);",
      "CREATE OR REPLACE MACRO __sparkfn_percentile(v, p) AS CAST(quantile_cont(v, CAST(p AS DOUBLE)) AS DOUBLE);",
      // Unlike approx_quantile, reservoir_quantile keeps the probability as DOUBLE.
      // The compiler-only sample size identifies this shim; Spark uses its own default accuracy.
      s"CREATE OR REPLACE MACRO __sparkfn_percentile_approx(v, p) AS reservoir_quantile(v, CAST(p AS DOUBLE), ${SparkFunctionShimSql.PercentileApproxCompilerSampleSize});",
      // The nonnumeric marker branch is always NULL, but keeps all seven
      // arguments visible to LPTS for exact scanner-based recovery. The
      // interval fallback keeps the DuckDB macro type- and value-correct.
      s"CREATE OR REPLACE MACRO __sparkfn_make_interval(years, months, weeks, days, hours, mins, secs) AS COALESCE(to_seconds(TRY_CAST(concat('${SparkFunctionShimSql.MakeIntervalMarker}', years, '${SparkFunctionShimSql.MarkerArgSeparator}', months, '${SparkFunctionShimSql.MarkerArgSeparator}', weeks, '${SparkFunctionShimSql.MarkerArgSeparator}', days, '${SparkFunctionShimSql.MarkerArgSeparator}', hours, '${SparkFunctionShimSql.MarkerArgSeparator}', mins, '${SparkFunctionShimSql.MarkerArgSeparator}', secs) AS DOUBLE)), to_years(CAST(years AS BIGINT)) + to_months(CAST(months AS BIGINT)) + to_days(CAST(weeks AS BIGINT) * 7) + to_days(CAST(days AS BIGINT)) + to_hours(CAST(hours AS BIGINT)) + to_minutes(CAST(mins AS BIGINT)) + to_seconds(CAST(secs AS DOUBLE)));",
      // The pinned DuckDB binary has no JSON extension. Encode both arguments
      // in a collision-free VARCHAR marker, then restore Spark's exact call.
      s"CREATE OR REPLACE MACRO __sparkfn_get_json_object(json_text, path) AS concat('${SparkFunctionShimSql.GetJsonObjectMarker}', json_text, '${SparkFunctionShimSql.MarkerArgSeparator}', path);",
      // Fallback for non-literal Spark `last_value(expr, ignoreNulls)` calls.
      // Literal boolean flags are handled in the pre-pass with DuckDB's native
      // `IGNORE NULLS` modifier; dynamic flags keep the legacy compile-time
      // stand-in and cannot preserve ignore-null semantics.
      "CREATE OR REPLACE MACRO __sparkfn_last_value(expr, ignore_nulls) AS last(expr);",
      // Fallback for non-literal Spark `first_value(expr, ignoreNulls)` calls,
      // mirroring `__sparkfn_last_value` above.
      "CREATE OR REPLACE MACRO __sparkfn_first_value(expr, ignore_nulls) AS first(expr);",
      // Spark's `current_date()` / `current_timestamp()` are non-deterministic
      // and would otherwise be rejected by `openivm_compile_with_facts`
      // planning (or worse, bound to DuckDB's own volatile builtins and
      // evaluated at a different time than Spark would). `get_current_timestamp()`
      // is used as the inlined body's distinguishing marker (rather than
      // `now()`) specifically because Spark has no function of that name, so
      // the LptsSparkDialect post-pass can recognize the inlined shape without
      // risk of misfiring on genuine user SQL. DuckDB has no direct
      // TIMESTAMPTZ -> DATE cast, hence the intermediate TIMESTAMP cast.
      "CREATE OR REPLACE MACRO __sparkfn_current_timestamp() AS CAST(get_current_timestamp() AS TIMESTAMP);",
      "CREATE OR REPLACE MACRO __sparkfn_current_date() AS CAST(CAST(get_current_timestamp() AS TIMESTAMP) AS DATE);"
    )
    macros.mkString("", "\n", "\n")
  }
}
