package org.openivm.spark.common

import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.security.MessageDigest

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  Resolver,
  UnresolvedAlias,
  UnresolvedAttribute,
  UnresolvedFunction,
  UnresolvedRelation
}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  CaseWhen,
  Cast,
  Divide,
  EqualTo,
  Expression,
  GreaterThan,
  Literal,
  Multiply,
  RowOrdering,
  Subtract
}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParserInterface}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.types.{
  ArrayType,
  DataType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  StructType
}

import scala.util.Try
import scala.util.matching.Regex

/** Output of [[SparkRefreshRewriter.rewrite]]: the ordered list of Spark-SQL
  * statements that, when executed, perform one incremental refresh.
  */
final case class RewrittenRefresh(
    statements: Seq[String],
    lineage: Option[RewriteLineage.Snapshot] = None,
    hasRunningWindowProgram: Boolean = false,
    aggregateInputPath: Option[String] = None
)

/** Opt-in structural provenance for one rewriter invocation.
  *
  * This API records compiler-source-to-rewriter-output correspondence only. It
  * does not observe dispatch, execution attempts, physical actions, or elapsed
  * time. Until those are supplied by the dispatcher, every data-action rewrite
  * remains `Unknown` and no output is eligible for timing credit. Scratch
  * object creation/drop outputs are explicitly `ExecutorHelper`. This layer
  * never claims `NativeDirect` or `VerifiedSparkLowering` equivalence.
  *
  * The compiler may normalize names and restore dialect markers before this
  * rewriter sees SQL. Capture distinguishes native input from normalized-only
  * cache entries; neither form conveys execution or equivalence credit.
  */
object RewriteLineage {
  sealed trait Classification
  case object NativeDirect          extends Classification
  case object VerifiedSparkLowering extends Classification
  case object ExecutorHelper        extends Classification
  case object Unknown               extends Classification

  final case class SourceStatement(
      ordinal: Int,
      sourceStatementDigest: String,
      statementKind: String,
      rewriteRuleName: String,
      rewriteRuleVersion: String,
      classification: Classification,
      outputIndices: Seq[Int]
  )

  final case class RewriteRule(name: String, version: String, classification: Classification)

  final case class OutputStatement(
      outputIndex: Int,
      sourceOrdinal: Int,
      sourceStatementDigest: String,
      rewriteRuleName: String,
      rewriteRuleVersion: String,
      classification: Classification,
      additionalRewriteRules: Seq[RewriteRule],
      timingCreditAllowed: Boolean = false
  )

  final case class Snapshot(
      compilerProgramDigest: String,
      compilerProgramDigestKind: String,
      normalizedProgramDigest: String,
      sourceStatements: Seq[SourceStatement],
      outputs: Seq[OutputStatement]
  )

  private[common] val publishedSnapshotReuseRule = RewriteRule("reuse-published-snapshot-in-cascade", "1", Unknown)

  private[common] val callerPostProcessRule = RewriteRule("caller-post-process", "unidentified", Unknown)

  private[common] val unorderableConsolidationRule =
    RewriteRule("unorderable-source-consolidation", "1", Unknown)

  /** Default pre/post rewrite passes, the opaque caller hook and the passes after it, applied to each output. */
  val outputPipelineRules: Vector[RewriteRule] = Vector(
    RewriteRule("expand-source-select-star-except", "1", Unknown),
    RewriteRule("expand-output-select-star-except", "1", Unknown),
    RewriteRule("fix-merge-alias-refs", "1", Unknown),
    RewriteRule("deduplicate-null-safe-merge-source", "1", Unknown),
    RewriteRule("rewrite-recompute-exists-as-affected-keys-join", "1", Unknown),
    publishedSnapshotReuseRule,
    callerPostProcessRule,
    RewriteRule("translate-star-exclusions", "1", Unknown),
    unorderableConsolidationRule
  )

  final class Capture private[RewriteLineage] (
      private val normalizedBytes: Array[Byte],
      private val nativeBytes: Option[Array[Byte]]
  ) {
    private def decode(bytes: Array[Byte]): String = {
      val decoder = StandardCharsets.UTF_8
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
      decoder.decode(ByteBuffer.wrap(bytes)).toString
    }
    private[common] def evidenceFor(compiledSql: String): (String, String, String, Seq[String]) = {
      require(decode(normalizedBytes) == compiledSql, "lineage bytes must match compiledSql")
      val normalizedStatements = SparkRefreshRewriter.splitStatements(compiledSql).filter(_.trim.nonEmpty)
      val nativeStatements = nativeBytes
        .map(decode)
        .map(sql => SparkRefreshRewriter.splitStatements(sql, allowMarkedSparkLiterals = true))
        .map(_.filter(_.trim.nonEmpty))
        .filter(_.size == normalizedStatements.size)
      val native  = nativeStatements.isDefined
      val digest  = if (native) sha256(nativeBytes.get) else sha256(normalizedBytes)
      val kind    = if (native) "native_program_utf8" else "normalized_compiler_output_utf8"
      val sources = nativeStatements.getOrElse(normalizedStatements)
      (digest, kind, sha256(normalizedBytes), sources)
    }
  }

  def captureNativeProgramBytes(bytes: Array[Byte]): Capture =
    new Capture(bytes.clone(), Some(bytes.clone()))

  def captureCompilerOutput(normalizedSql: String, nativeSql: Option[String]): Capture =
    new Capture(
      normalizedSql.getBytes(StandardCharsets.UTF_8),
      nativeSql.map(_.getBytes(StandardCharsets.UTF_8))
    )

  /** SHA-256 of a string encoded as UTF-8, returned as lowercase hexadecimal. */
  def sha256Utf8(value: String): String =
    sha256(value.getBytes(StandardCharsets.UTF_8))

  private def sha256(bytes: Array[Byte]): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(bytes)
    val hex    = "0123456789abcdef"
    val result = new StringBuilder(digest.length * 2)
    digest.foreach { b =>
      val unsigned = b & 0xff
      result += hex.charAt(unsigned >>> 4)
      result += hex.charAt(unsigned & 0x0f)
    }
    result.toString
  }
}

/** Thrown when a snapshot-pinned source read is about to be emitted but the
  * caller supplied no VERIFIED physical Delta path to bind it to.
  *
  * Every frozen read of a pinned source MUST bind to the exact Delta table its
  * physical identity (DeltaLog dataPath + metadata.id) was verified against;
  * emitting a logical/friendly name that could rebind between verification and
  * read is the alias-rebind TOCTOU this wiring closes. Missing/ambiguous path
  * is therefore a HARD, non-retryable abort raised BEFORE any SQL is emitted:
  * the caller must NOT fall back to a logical name, drop the pin, or demote to
  * COMPILE_FAILED / FULL_REFRESH.
  *
  * Extends [[IllegalStateException]] so `OpenIvmCompiler.compile` re-raises it
  * verbatim (its `case e: IllegalStateException => throw e` branch) instead of
  * wrapping it in an `OpenIvmCompileException`, which is the FULL_REFRESH
  * demotion signal.
  */
final class PinnedSourcePathMissingException(message: String) extends IllegalStateException(message)

/** Rewrites the openivm-emitted multi-statement refresh SQL into a sequence of
  * Spark-executable statements.
  *
  * The openivm bridge produces, for an AGGREGATE_GROUP (type 0) view, a 7-statement
  * program (in order):
  *   {{{
  *     A. UPDATE openivm_views SET refresh_in_progress = true ...
  *     B. WITH ... INSERT INTO openivm_delta_<view> ...
  *     C. WITH refresh_cte AS (... FROM openivm_delta_<view> WHERE openivm_timestamp > ...) MERGE INTO openivm_data_<view> ...
  *     D. DELETE FROM openivm_delta_<view>;
  *     E. DELETE FROM openivm_delta_<source> WHERE openivm_timestamp < ...;
  *     F. UPDATE openivm_delta_tables SET ...;
  *     G. UPDATE openivm_views SET refresh_in_progress = false ...
  *   }}}
  *
  * For a SIMPLE_AGGREGATE (type 1) view, openivm emits UPDATE-based statements
  * instead of MERGE for the data-modification step.  The program is:
  *   {{{
  *     A. UPDATE openivm_views SET refresh_in_progress = true ...
  *     B. WITH ... INSERT INTO openivm_delta_<view> ...          (kept, rewritten as CTAS)
  *     C. WITH openivm_delta AS (SELECT SUM(mult*col) AS d_col FROM openivm_delta_<view> WHERE ...)
  *            UPDATE openivm_data_<view> SET col = COALESCE(col,0) + COALESCE((SELECT d_col FROM openivm_delta),0)
  *        (kept, CTE inlined — Spark SQL does not support WITH before UPDATE)
  *     D. UPDATE openivm_data_<view> SET col = <recompute_expr>   (kept — recompute visible columns from hidden ones, e.g. AVG from SUM/COUNT)
  *     E. UPDATE openivm_data_<view> SET col=NULL WHERE NOT EXISTS (SELECT 1 FROM <source> LIMIT 1)
  *        (kept — null-reset when source becomes empty)
  *     F–H. DELETE/UPDATE cleanup  (dropped)
  *   }}}
  *
  * Spark replays only the data-bearing statements (B plus C/D/E). The bookkeeping
  * statements (A, F–H) are owned by the Spark-side staging catalog and are
  * dropped here. Statement B is rewritten from `INSERT INTO openivm_delta_<v>`
  * into a `CREATE OR REPLACE TABLE delta.\`<viewDeltaPath>\` USING DELTA AS …`
  * CTAS so we can persist the per-refresh view delta to a fresh Delta path
  * without depending on a pre-existing target table. Statement C then reads
  * back from that path and updates the user-visible MV.
  */
object SparkRefreshRewriter {
  private[spark] val NativeSparkLiteralMarker = "/*openivm:spark-literal*/"

  private[spark] def stringTargetKeyLiteral(bytes: Array[Byte]): Option[String] = {
    try {
      java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(bytes))
      Some(s"CAST(${org.apache.spark.sql.catalyst.expressions.Literal(bytes).sql} AS STRING)")
    } catch {
      case _: java.nio.charset.CharacterCodingException => None
    }
  }

  final case class SelectiveBroadcastTable(shortName: String, qualifiedName: String, sizeBytes: Long)

  private final case class SqlRelationRef(relation: String, alias: String)
  private final case class Scd2RangeJoin(
      probeAlias: String,
      probeExpr: String,
      dimAlias: String,
      effectiveExpr: String,
      endExpr: String
  )

  /** Per-rewrite map of short source-table name → fully-qualified Spark name.
    *
    * Populated at the top of [[rewrite]] from the caller's
    * `sourceQualifiedNames` argument and consulted by
    * [[rewriteMemoryMainPrefix]] so live-source references like
    * `memory.main.<short>` are rewritten to `` `<db>`.`<table>` `` instead
    * of the unqualified `` `<short>` ``. Internal openivm names (e.g.
    * `openivm_delta_<short>`, `openivm_data_<view>`) are not in the map
    * and keep the default bare-backtick rewrite.
    *
    * Stored in a ThreadLocal so concurrent refreshes on different threads
    * don't trample each other's per-MV qualification context.
    */
  private val activeQualifiedNames: ThreadLocal[Map[String, String]] =
    new ThreadLocal[Map[String, String]] {
      override def initialValue(): Map[String, String] = Map.empty
    }

  // Current CDF inputs are not frozen. Their signed old-state terms still use the pre-refresh version.
  private val activeCurrentRelations = new ThreadLocal[Map[String, String]] {
    override def initialValue(): Map[String, String] = Map.empty
  }

  /** Per-rewrite map of short source-table name → the Spark `temporalClause`
    * the user pinned that source to in the MV body (e.g. `VERSION AS OF 366`).
    *
    * openivm always emits a LIVE read of a source table; it has no notion of a
    * Delta snapshot (the compile bridge registers row-less tables). A source
    * the user pinned is a FROZEN relation, so every live-source read the
    * compiled program performs — the `B` side of `ΔA ⋈ B` for a mixed
    * pinned/live join, say — must be re-pinned to the user's version or the
    * refresh would mix a pinned snapshot with live rows.
    *
    * Empty for every view without a snapshot pin, which is the overwhelming
    * majority: an empty map makes [[rewriteMemoryMainPrefix]] behave exactly
    * as before.
    */
  private val activeSnapshotPins: ThreadLocal[Map[String, String]] =
    new ThreadLocal[Map[String, String]] {
      override def initialValue(): Map[String, String] = Map.empty
    }

  /** Per-rewrite map of short source-table name → the VERIFIED physical Delta
    * `DeltaLog.dataPath` its snapshot pin was resolved and bound to (the same
    * identity persisted by `SparkTimeTravelSql.pinnedSourceIdentityProperties`:
    * `ResolvedSnapshotPin.operationalSource.deltaLogDataPath`).
    *
    * A source registered in [[activeSnapshotPins]] MUST also have an entry here.
    * Every frozen read openivm emits for that source is rewritten to
    * ``delta.`<verified path>` <clause>`` rather than a logical/friendly name,
    * so the read binds to the exact Delta table the identity was verified
    * against — no logical name that could rebind between verify and read. A
    * pinned source with no entry here is a hard [[PinnedSourcePathMissingException]]
    * (fail-closed; never a silent logical-name fallback).
    *
    * Empty for every view without a snapshot pin, which keeps
    * [[rewriteMemoryMainPrefix]] behaving exactly as before for the unpinned
    * majority. Keyed the same way as [[activeSnapshotPins]] and matched
    * case-insensitively.
    */
  private val activePinnedPaths: ThreadLocal[Map[String, String]] =
    new ThreadLocal[Map[String, String]] {
      override def initialValue(): Map[String, String] = Map.empty
    }

  private[spark] val SimpleProjectionDeleteMergeMarker: String =
    "/*OPENIVM_SIMPLE_PROJECTION_DELETE_MERGE*/"

  private def markSimpleProjectionDeleteMerge(sql: String): String =
    s"$SimpleProjectionDeleteMergeMarker\n$sql"

  private[spark] def isSimpleProjectionDeleteMerge(sql: String): Boolean =
    sql.contains(SimpleProjectionDeleteMergeMarker)

  /** Lower-case names of groupable columns whose values contain floating-point numbers. */
  private[spark] def floatingColumns(schema: StructType): Set[String] = {
    def floating(dataType: DataType): Boolean = dataType match {
      case DoubleType | FloatType => true
      case ArrayType(element, _)  => floating(element)
      case struct: StructType     => struct.fields.exists(f => floating(f.dataType))
      case _                      => false
    }
    schema.fields
      .filter(f => floating(f.dataType) && RowOrdering.isOrderable(f.dataType))
      .map(_.name.toLowerCase(java.util.Locale.ROOT))
      .toSet
  }

  /** Lower-case names of DECIMAL and floating-point columns, with the type each stores. */
  private[spark] def storedNumericTypes(schema: StructType): Map[String, DataType] =
    schema.fields.collect {
      case f if f.dataType.isInstanceOf[DecimalType] || f.dataType == DoubleType || f.dataType == FloatType =>
        f.name.toLowerCase(java.util.Locale.ROOT) -> f.dataType
    }.toMap

  /** Backticked bag-apply columns whose values contain floating-point numbers. */
  private def signedZeroColumns(columns: Seq[String], floatingColumns: Set[String]): Set[String] =
    columns.filter { c =>
      floatingColumns.contains(
        c.stripPrefix("`").stripSuffix("`").replace("``", "`").toLowerCase(java.util.Locale.ROOT)
      )
    }.toSet

  /** NULL-safe equality of bag rows. Spark compares `-0.0` and `0.0` as equal, so a
    * floating-point column must also match as text to keep each sign's copies apart.
    */
  private def bagRowEquality(lhs: String, rhs: String, columns: Seq[String], signedZero: Set[String]): String =
    columns
      .map { c =>
        val same = s"$lhs.$c IS NOT DISTINCT FROM $rhs.$c"
        if (signedZero(c)) s"$same AND CAST($lhs.$c AS STRING) IS NOT DISTINCT FROM CAST($rhs.$c AS STRING)"
        else same
      }
      .mkString(" AND ")

  /** Fuse our bag-correct DELETE/INSERT pair into one Delta commit. The insert
    * source already restores partially retracted duplicates from the pinned
    * pre-refresh snapshot; insert rows must never match the delete branch.
    */
  private[spark] def fuseSimpleProjectionApply(
      deleteSql: String,
      insertSql: String,
      mvName: TableIdentifier,
      columns: Seq[String],
      targetPredicate: Option[String],
      resolver: Resolver,
      floatingColumns: Set[String] = Set.empty
  ): Option[String] = {
    if (!isSimpleProjectionDeleteMerge(deleteSql) || columns.exists(resolver(_, "__openivm_apply_delete")))
      return None
    val target     = backtickMvName(mvName)
    val sql        = stripExecutionMarker(deleteSql)
    val header     = s"MERGE INTO $target AS v\nUSING ("
    val insertHead = s"INSERT INTO $target\nSELECT "
    val listEnd    = insertSql.indexOf('\n', insertHead.length)
    if (!sql.startsWith(header) || !insertSql.startsWith(insertHead) || listEnd < 0) return None
    // Keep the program's own spelling of each column. Spark's resolver, not the text,
    // decides whether it names the target column at the same position.
    val cols = splitTopLevelCsv(insertSql.substring(insertHead.length, listEnd))
    if (cols.size != columns.size || cols.zip(columns).exists { case (c, t) => !resolver(stripBackticks(c), t) })
      return None
    val open  = header.length - 1
    val close = findMatchingCloseParen(sql, open)
    if (close < 0) return None
    val expectedOn                  = bagRowEquality("v", "d", cols, signedZeroColumns(cols, floatingColumns))
    def words(text: String): String = text.trim.split("\\s+").mkString(" ")
    if (words(sql.substring(close + 1)) != words(s"AS d ON $expectedOn WHEN MATCHED THEN DELETE")) return None
    val query     = insertSql.substring(s"INSERT INTO $target\n".length)
    val countJoin = "ON n2.__openivm_net < 0 AND "
    if (!query.contains(countJoin)) return None
    val prunedQuery =
      targetPredicate.fold(query)(p => query.replace(countJoin, s"ON ($p) AND n2.__openivm_net < 0 AND "))
    val matchPredicate = targetPredicate.fold(expectedOn)(p => s"$expectedOn AND ($p)")
    val deleteSource   = sql.substring(open + 1, close)
    Some(
      s"""|MERGE INTO $target AS v
          |USING (
          |  SELECT ${cols.mkString(", ")}, true AS __openivm_apply_delete
          |  FROM ($deleteSource) __openivm_delete_rows
          |  UNION ALL
          |  SELECT ${cols.mkString(", ")}, false AS __openivm_apply_delete
          |  FROM ($prunedQuery) __openivm_insert_rows
          |) AS d
          |ON d.__openivm_apply_delete AND $matchPredicate
          |WHEN MATCHED THEN DELETE
          |WHEN NOT MATCHED AND NOT d.__openivm_apply_delete THEN
          |  INSERT (${cols.mkString(", ")}) VALUES (${cols.map(c => s"d.$c").mkString(", ")})""".stripMargin
    )
  }

  /** One MERGE for a delete-only MERGE and the insert after it, the USING source it reads, and, when a delete marker
    * could satisfy the ON clause against a target row of NULLs while matching no stored row, a query that returns a row
    * when the delete's source holds such a marker.
    */
  private[spark] final case class KeyedReplacement(sql: String, source: String, nullMarkers: Option[String])

  private final case class MergeParts(
      target: String,
      targetAlias: String,
      source: String,
      sourceAlias: String,
      condition: String,
      clauses: String
  )

  /** `MERGE INTO <target> [AS] <alias> USING <source> [AS] <alias> ON <condition> <clauses>`. The source is
    * returned as a relation usable after FROM.
    */
  private def mergeParts(sql: String): Option[MergeParts] = {
    val head        = "(?is)^MERGE\\s+INTO\\s+".r.findPrefixMatchOf(sql).getOrElse(return None)
    val targetEnd   = scanSqlTableRef(sql, head.end)
    val targetAlias = "(?is)^\\s+(?:AS\\s+)?([A-Za-z_][A-Za-z0-9_]*)\\s+USING\\s+".r
    val using       = targetAlias.findPrefixMatchOf(sql.substring(targetEnd)).getOrElse(return None)
    val sourceStart = targetEnd + using.end
    val sourceEnd =
      if (sql.startsWith("(", sourceStart)) findMatchingCloseParen(sql, sourceStart) + 1
      else scanSqlTableRef(sql, sourceStart)
    if (sourceEnd <= sourceStart) return None
    val sourceAlias = "(?is)^\\s+(?:AS\\s+)?([A-Za-z_][A-Za-z0-9_]*)\\s+ON\\s+".r
    val on          = sourceAlias.findPrefixMatchOf(sql.substring(sourceEnd)).getOrElse(return None)
    val conditionAt = sourceEnd + on.end
    val when        = findTopLevelSqlKeyword(sql, conditionAt, sql.length, "WHEN").getOrElse(return None)
    val aliases     = Seq(using.group(1), on.group(1))
    if (aliases.exists(a => Seq("AS", "USING", "ON").exists(_.equalsIgnoreCase(a))) || aliases.distinct.size != 2)
      return None
    val source = sql.substring(sourceStart, sourceEnd)
    Some(
      MergeParts(
        sql.substring(head.end, targetEnd),
        aliases.head,
        if (source.startsWith("(")) source else s"(SELECT * FROM $source)",
        aliases(1),
        sql.substring(conditionAt, when).trim,
        sql.substring(when).trim.stripSuffix(";").trim
      )
    )
  }

  /** Fuse a delete-only MERGE and the insert that follows it on the same table into one MERGE.
    *
    * The insert reads source snapshots, staged changes or a pinned version of the
    * target, never the target the delete changes. One MERGE over the pre-apply
    * table therefore deletes and inserts exactly the rows the two statements would,
    * in one commit, so no reader sees the table between them. Delete markers carry
    * the columns the delete's ON clause reads, under fresh names; insert rows never
    * match. Spark resolves every column reference, so spelling and case never
    * decide a match. Returns None for any other pair, or when the insert reads the
    * target without a pinned version.
    *
    * Each target row must match one delete marker at most. With the change data
    * feed on, Delta accepts several matches for an unconditional delete and then
    * drops duplicate deletes by row indexes that an inserted row can share with a
    * copied one, losing one of them. Markers are distinct, so an ON clause that
    * equates each marker key with a target column matches a row once. Any other
    * clause, such as a FULL OUTER JOIN's two keys, takes its markers from the rows
    * the delete removes: the distinct values of the target columns it reads, at
    * `pinnedTarget`, the table's version before the MERGE. The delete clause is
    * conditional, so Delta refuses, before writing, a MERGE that still matches a
    * row twice, and the caller then runs the delete and the insert as two statements.
    */
  private[spark] def fuseKeyedReplacement(
      deleteSql: String,
      insertSql: String,
      targets: Seq[String],
      targetColumns: Seq[String],
      resolver: Resolver,
      pinnedTarget: Option[String] = None
  ): Option[KeyedReplacement] = {
    val delete = mergeParts(stripExecutionMarker(deleteSql)).getOrElse(return None)
    if (!targets.contains(delete.target) || !delete.clauses.matches("(?is)WHEN\\s+MATCHED\\s+THEN\\s+DELETE"))
      return None
    val marker       = "__openivm_apply_delete"
    val insertRows   = "__openivm_insert_rows"
    val deleteRows   = "__openivm_delete_rows"
    def key(i: Int)  = s"__openivm_delete_key_$i"
    def slot(i: Int) = s"__openivm_insert_$i"
    val reference    = java.util.regex.Pattern.quote(delete.sourceAlias)
    val references = (
      s"(?i)(?<![\\w$$.`])$reference\\s*\\.\\s*($SqlColumnIdentifier)|$SqlDelimitedIdentifier|'(?:''|[^'])*+'"
    ).r
    val keys = references
      .findAllMatchIn(delete.condition)
      .flatMap(m => Option(m.group(1)))
      .foldLeft(Vector.empty[String]) { (found, column) =>
        if (found.exists(k => resolver(stripBackticks(k), stripBackticks(column)))) found else found :+ column
      }
    if (keys.isEmpty) return None
    def keyOf(column: String) = key(keys.indexWhere(k => resolver(stripBackticks(k), stripBackticks(column))))
    val condition = references.replaceAllIn(
      delete.condition,
      m =>
        java.util.regex.Matcher.quoteReplacement(
          Option(m.group(1)).fold(m.matched)(column => s"${delete.sourceAlias}.${keyOf(column)}")
        )
    )

    // Columns read from the insert rows, their FROM relation and its query text,
    // the INSERT columns and VALUES, and the source names a generated name must not shadow.
    val insert = stripExecutionMarker(insertSql).stripSuffix(";").trim
    val (selected, insertFrom, insertQuery, insertColumns, values, sourceNames) = mergeParts(insert) match {
      case Some(parts) =>
        val clause = "(?is)^WHEN\\s+NOT\\s+MATCHED\\s+THEN\\s+INSERT\\s*\\(".r
        if (
          !targets.contains(parts.target) || !parts.condition.matches("(?is)FALSE|\\(\\s*FALSE\\s*\\)") ||
          clause.findPrefixMatchOf(parts.clauses).isEmpty
        ) return None
        val columnsOpen  = parts.clauses.indexOf('(')
        val columnsClose = findMatchingCloseParen(parts.clauses, columnsOpen)
        if (columnsClose < 0) return None
        val valuesHead =
          "(?is)^\\s*VALUES\\s*\\(".r
            .findPrefixMatchOf(parts.clauses.substring(columnsClose + 1))
            .getOrElse(return None)
        val valuesOpen  = columnsClose + valuesHead.end
        val valuesClose = findMatchingCloseParen(parts.clauses, valuesOpen)
        if (valuesClose != parts.clauses.length - 1) return None
        val value =
          s"(?is)^${java.util.regex.Pattern.quote(parts.sourceAlias)}\\s*\\.\\s*($SqlColumnIdentifier)$$".r
        val read = splitTopLevelCsv(parts.clauses.substring(valuesOpen + 1, valuesClose)).map { v =>
          value.findFirstMatchIn(v).map(_.group(1)).getOrElse(return None)
        }
        val distinct = read.foldLeft(Vector.empty[String]) { (found, column) =>
          if (found.exists(c => resolver(stripBackticks(c), stripBackticks(column)))) found else found :+ column
        }
        (
          distinct.map(c => s"$insertRows.$c"),
          s"${parts.source} $insertRows",
          parts.source,
          splitTopLevelCsv(parts.clauses.substring(columnsOpen + 1, columnsClose)),
          read.map(c => s"${delete.sourceAlias}.$c"),
          distinct.map(stripBackticks)
        )
      case None =>
        val head      = "(?is)^INSERT\\s+INTO\\s+".r.findPrefixMatchOf(insert).getOrElse(return None)
        val targetEnd = scanSqlTableRef(insert, head.end)
        if (!targets.contains(insert.substring(head.end, targetEnd))) return None
        var queryAt = skipWhitespace(insert, targetEnd)
        val query   = "(?is)^(?:SELECT|WITH|\\()".r
        val listed =
          if (insert.startsWith("(", queryAt) && query.findPrefixMatchOf(insert.substring(queryAt + 1).trim).isEmpty) {
            val close = findMatchingCloseParen(insert, queryAt)
            if (close < 0) return None
            val columns = splitTopLevelCsv(insert.substring(queryAt + 1, close))
            queryAt = skipWhitespace(insert, close + 1)
            Some(columns)
          } else None
        val text = insert.substring(queryAt)
        if (query.findPrefixMatchOf(text).isEmpty) return None
        // An INSERT without a column list writes the target's columns by position.
        val columns = listed.getOrElse(targetColumns.map(quoteColumnName))
        if (columns.isEmpty) return None
        val slots = columns.indices.map(slot)
        (
          slots.map(s => s"$insertRows.$s"),
          s"($text) $insertRows(${slots.mkString(", ")})",
          text,
          columns,
          slots.map(s => s"${delete.sourceAlias}.$s"),
          Seq.empty[String]
        )
    }
    // A read of the target's current state would see the delete in one plan and not in the other.
    if (readsLiveTarget(insertQuery, targets)) return None
    val d = delete.sourceAlias
    val v = delete.targetAlias
    val targetReferences = (
      s"(?i)((?<![\\w$$.`])${java.util.regex.Pattern.quote(v)}\\s*\\.\\s*($SqlColumnIdentifier))|" +
        s"$SqlDelimitedIdentifier|'(?:''|[^'])*+'"
    ).r
    val nullTarget = targetReferences.replaceAllIn(
      delete.condition,
      m => java.util.regex.Matcher.quoteReplacement(if (m.group(1) == null) m.matched else "NULL")
    )
    if (nullTarget == delete.condition) return None
    val stored = targetReferences
      .findAllMatchIn(delete.condition)
      .flatMap(m => Option(m.group(2)))
      .foldLeft(Vector.empty[String]) { (found, column) =>
        if (found.exists(c => resolver(stripBackticks(c), stripBackticks(column)))) found else found :+ column
      }
    val equality = {
      val (s, t) = (java.util.regex.Pattern.quote(d), java.util.regex.Pattern.quote(v))
      val column = s"$t\\s*\\.\\s*$SqlColumnIdentifier"
      (s"(?is)^\\(*\\s*(?:$s\\s*\\.\\s*($SqlColumnIdentifier)\\s*(?:<=>|=)\\s*$column|" +
        s"$column\\s*(?:<=>|=)\\s*$s\\s*\\.\\s*($SqlColumnIdentifier))\\s*\\)*$$").r
    }
    val conjuncts = topLevelTerms(delete.condition, "AND")
    val pinned = conjuncts.flatMap(c => equality.findFirstMatchIn(c).map(m => Option(m.group(1)).getOrElse(m.group(2))))
    val keyed = pinned.size == conjuncts.size &&
      keys.forall(k => pinned.exists(p => resolver(stripBackticks(p), stripBackticks(k))))
    val fromRows   = pinnedTarget.filterNot(_ => keyed)
    val markerKeys = fromRows.fold(keys.size)(_ => stored.size)
    val generated  = Seq(marker) ++ (0 until markerKeys).map(key)
    if (sourceNames.exists(c => generated.exists(resolver(c, _)))) return None
    val (markers, on, nullMarkers) = fromRows match {
      case Some(table) =>
        // Each marker holds a stored row's columns, so it matches that row. A disjunction, such as a FULL OUTER
        // JOIN's two keys, is found one disjunct at a time: each is an equi-join, the disjunction a nested loop.
        val pinnedRows = s"(SELECT ${stored.mkString(", ")} FROM $table) $v"
        val rows = topLevelTerms(delete.condition, "OR") match {
          case Seq(_) => s"$pinnedRows LEFT SEMI JOIN ${delete.source} $d ON ${delete.condition}"
          case disjuncts =>
            disjuncts
              .map(c => s"EXISTS (SELECT 1 FROM ${delete.source} $d WHERE $c)")
              .mkString(s"$pinnedRows\nWHERE ", "\nOR ", "")
        }
        (
          s"SELECT DISTINCT ${(selected.map(_ => "NULL") ++ stored.map(c => s"$v.$c")).mkString(", ")}, true\nFROM $rows",
          stored.indices.map(i => s"$v.${stored(i)} <=> $d.${key(i)}").mkString(" AND "),
          None
        )
      case None =>
        val sourced =
          s"SELECT DISTINCT ${(selected.map(_ => "NULL") ++ keys.map(k => s"$deleteRows.$k")).mkString(", ")}, true\n" +
            s"FROM ${delete.source} $deleteRows"
        def sourceColumns(text: String, column: String => String) = references.replaceAllIn(
          text,
          m => java.util.regex.Matcher.quoteReplacement(Option(m.group(1)).fold(m.matched)(column))
        )
        if (keyed) {
          // Each conjunct equates a marker column with a stored one, so a marker that holds against a row of NULLs
          // reads only NULLs and matches exactly the stored rows whose compared columns are NULL. It is sent only
          // when one exists: an unmatched marker deletes nothing.
          val nullRow    = sourceColumns(nullTarget, c => s"$deleteRows.$c")
          val nullStored = sourceColumns(delete.condition, _ => "NULL")
          (
            s"$sourced\nWHERE NOT COALESCE(($nullRow), FALSE) OR " +
              s"EXISTS (SELECT 1 FROM ${delete.target} $v WHERE $nullStored)",
            condition,
            None
          )
        } else (sourced, condition, Some(s"SELECT 1 FROM ${delete.source} $d WHERE $nullTarget LIMIT 1"))
    }
    // Program text is joined, never margin-stripped: a body line may begin with `||`.
    val source = Seq(
      s"SELECT ${(selected ++ (0 until markerKeys).map(i => s"NULL AS ${key(i)}")).mkString(", ")}, false AS $marker",
      s"FROM $insertFrom",
      "UNION ALL",
      markers
    ).mkString("\n")
    val sql = Seq(
      s"MERGE INTO ${delete.target} AS $v",
      "USING (",
      source,
      s") AS $d",
      s"ON $d.$marker AND ($on)",
      s"WHEN MATCHED AND $d.$marker THEN DELETE",
      s"WHEN NOT MATCHED AND NOT $d.$marker THEN",
      s"  INSERT (${insertColumns.mkString(", ")}) VALUES (${values.mkString(", ")})"
    ).mkString("\n")
    Some(KeyedReplacement(sql, source, nullMarkers))
  }

  private def topLevelTerms(condition: String, keyword: String): Seq[String] = {
    val parts = Vector.newBuilder[String]
    var from  = 0
    var at    = findTopLevelSqlKeyword(condition, from, condition.length, keyword)
    while (at.isDefined) {
      parts += condition.substring(from, at.get).trim
      from = at.get + keyword.length
      at = findTopLevelSqlKeyword(condition, from, condition.length, keyword)
    }
    (parts += condition.substring(from).trim).result()
  }

  /** Delta refused a MERGE because a target row matched more than one source row, which it checks before writing. */
  private[spark] def refusedMultipleMatch(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(32)
      .exists(e => Option(e.getMessage).exists(_.contains("DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE")))

  /** Whether `query` reads one of `targets` other than at a pinned version. */
  private def readsLiveTarget(query: String, targets: Seq[String]): Boolean =
    targets.exists { target =>
      val pinned = "(?!\\s+(?:VERSION|TIMESTAMP)\\s+AS\\s+OF\\b)"
      s"(?is)(?<![\\w$$.`])${java.util.regex.Pattern.quote(target)}(?![\\w$$`])$pinned".r
        .findFirstIn(query)
        .nonEmpty
    }

  /** One MERGE for an unconditional DELETE of a table and the INSERT after it, and the USING source it reads. */
  private[spark] final case class WholeReplacement(sql: String, source: String)

  /** Fuse `DELETE FROM <target>` and the INSERT that follows it into one MERGE.
    *
    * A scalar aggregate's recompute deletes its stored row, then inserts the row recomputed from its sources
    * (#338). The MERGE matches no row: it deletes every stored row and inserts every row of the INSERT's query
    * in one commit, so no reader sees the table empty. The INSERT writes the target's columns by position, or
    * the columns it lists. Returns None for any other pair, or when the INSERT reads the target without a pinned
    * version: one MERGE reads its source before the target changes.
    */
  private[spark] def fuseWholeReplacement(
      deleteSql: String,
      insertSql: String,
      targets: Seq[String],
      targetColumns: Seq[String]
  ): Option[WholeReplacement] = {
    val delete     = stripExecutionMarker(deleteSql).stripSuffix(";").trim
    val deleteHead = "(?is)^DELETE\\s+FROM\\s+".r.findPrefixMatchOf(delete).getOrElse(return None)
    val deleteEnd  = scanSqlTableRef(delete, deleteHead.end)
    if (deleteEnd != delete.length || !targets.contains(delete.substring(deleteHead.end, deleteEnd))) return None
    val insert     = stripExecutionMarker(insertSql).stripSuffix(";").trim
    val insertHead = "(?is)^INSERT\\s+INTO\\s+".r.findPrefixMatchOf(insert).getOrElse(return None)
    val targetEnd  = scanSqlTableRef(insert, insertHead.end)
    val target     = insert.substring(insertHead.end, targetEnd)
    if (!targets.contains(target)) return None
    var queryAt = skipWhitespace(insert, targetEnd)
    val query   = "(?is)^(?:SELECT|WITH|\\()".r
    val listed =
      if (insert.startsWith("(", queryAt) && query.findPrefixMatchOf(insert.substring(queryAt + 1).trim).isEmpty) {
        val close = findMatchingCloseParen(insert, queryAt)
        if (close < 0) return None
        val columns = splitTopLevelCsv(insert.substring(queryAt + 1, close))
        queryAt = skipWhitespace(insert, close + 1)
        Some(columns)
      } else None
    val text = insert.substring(queryAt)
    if (query.findPrefixMatchOf(text).isEmpty || readsLiveTarget(text, targets)) return None
    val columns = listed.getOrElse(targetColumns.map(quoteColumnName))
    if (columns.isEmpty) return None
    val slots  = columns.indices.map(i => s"__openivm_insert_$i")
    val source = s"SELECT * FROM ($text) __openivm_insert_rows(${slots.mkString(", ")})"
    Some(WholeReplacement(replaceRows(target, source, columns, slots), source))
  }

  /** One MERGE for consecutive writes of every row of a table. Each level holds the rows one write leaves and
    * reads the level before it: the last is the MERGE source.
    *
    * @param projections the SET list of each UPDATE, as a projection of the table's columns
    * @param statements  how many program statements the MERGE replaces
    * @param repairs     the rows each floating-point repair recomputes
    */
  private[spark] final case class UpdateReplacement(
      sql: String,
      projections: Seq[String],
      levels: Seq[String],
      statements: Int,
      repairs: Seq[String]
  )

  /** Fuse the consecutive writes of every row of a table that start `program` into one MERGE.
    *
    * A scalar aggregate with AVG adds its changes to running sums, then derives the average from them in a
    * second UPDATE (#338). Over FLOAT or DOUBLE it also recomputes its row from the sources between the two
    * ([[FloatingRepair]]). A reader between the commits sees new sums and counts beside the old average, or sums
    * the repair has yet to correct. Each write reads the rows the one before it left, so the MERGE source applies
    * them in order, as nested levels over the stored rows: an UPDATE without a WHERE clause applies its SET list,
    * and a repair, which matches on true, sets its columns from the recomputed row when there is one. An UPDATE
    * after a repair no longer sets the columns the repair recomputed. Like [[fuseWholeReplacement]], the MERGE then
    * replaces every stored row in one commit.
    *
    * A write casts what it stores to its column's type before the next one reads it. A level casts each DECIMAL
    * column its write sets the same way, and fails when the value overflows the column, as the write fails. The
    * caller must prove that no projection reads the table except through its columns, that each repair does not
    * read the table and returns at most one row, and that each level keeps the table's column types. Returns None
    * unless `program` starts with an UPDATE and at least one more such write.
    */
  private[spark] def fuseUpdates(
      parser: ParserInterface,
      program: Seq[String],
      targets: Seq[String],
      targetColumns: Seq[(String, DataType)],
      resolver: Resolver
  ): Option[UpdateReplacement] = {
    if (targetColumns.isEmpty) return None
    val assignment = s"(?s)^\\s*($SqlColumnIdentifier)\\s*=(?!=)(.+)$$".r
    val names      = targetColumns.map(_._1)
    val update     = "(?is)^UPDATE\\s".r
    def assigned(statement: String): Option[(String, Map[String, String])] = {
      val sql       = stripExecutionMarker(statement).stripSuffix(";").trim
      val head      = "(?is)^UPDATE\\s+".r.findPrefixMatchOf(sql).getOrElse(return None)
      val targetEnd = scanSqlTableRef(sql, head.end)
      val target    = sql.substring(head.end, targetEnd)
      val set       = "(?is)^\\s+SET\\s+".r.findPrefixMatchOf(sql.substring(targetEnd)).getOrElse(return None)
      val list      = sql.substring(targetEnd + set.end)
      if (!targets.contains(target) || findTopLevelSqlKeyword(list, 0, list.length, "WHERE").isDefined) return None
      val columns = splitTopLevelCsv(list).map {
        case assignment(column, expression) if !readsLiveTarget(expression, targets) =>
          names.find(c => resolver(c, stripBackticks(column))).getOrElse(return None) -> expression.trim
        case _ => return None
      }
      if (columns.map(_._1).distinct.size != columns.size) None else Some(target -> columns.toMap)
    }
    val identifiers = targets.flatMap(t => Try(parser.parseMultipartIdentifier(t)).toOption)
    def isTarget(parts: Seq[String]): Boolean =
      identifiers.exists(id => id.size == parts.size && id.zip(parts).forall { case (a, b) => resolver(a, b) })

    // Each write is an UPDATE's target and SET list, or a scalar repair.
    val writes = Vector.newBuilder[Either[(String, Map[String, String]), FloatingRepair.Block]]
    var at     = 0
    var more   = true
    while (more && at < program.size) {
      if (update.findPrefixOf(stripExecutionMarker(program(at))).isDefined) {
        writes += Left(assigned(program(at)).getOrElse(return None))
        at += 1
      } else
        FloatingRepair.block(parser, program.slice(at, at + 3), isTarget).filter(_.matches.isEmpty) match {
          case Some(repair) =>
            writes += Right(repair)
            at += 3
          case None => more = false
        }
    }
    val consumed = writes.result()
    // A repair recomputes the columns it sets from the sources. An UPDATE after it would derive them again from the
    // repaired sums, and for a standard deviation that formula differs from Spark's in the last digits (#341), so
    // the row keeps the recomputed values.
    val steps = consumed
      .foldLeft((Vector.empty[Either[(String, Map[String, String]), FloatingRepair.Block]], Set.empty[String])) {
        case ((kept, repaired), Left((target, set))) =>
          val derived = set -- repaired
          (if (derived.isEmpty) kept else kept :+ Left(target -> derived), repaired)
        case ((kept, repaired), Right(repair)) =>
          (
            kept :+ Right(repair),
            repaired ++ repair.sets.flatMap { case (column, _) => names.find(resolver(_, column)) }
          )
      }
      ._1
    val target = steps.headOption match {
      case Some(Left((target, _))) if consumed.size > 1 && steps.size > 1 => target
      case _                                                              => return None
    }
    val columns = names.map(quoteColumnName)
    val decimal = targetColumns.collect { case (name, t: DecimalType) => name -> t }.toMap
    def projection(set: Map[String, String]): String =
      names
        .zip(columns)
        .map { case (name, column) => set.get(name).fold(column)(expression => s"($expression) AS $column") }
        .mkString(", ")
    def cast(level: String, set: Set[String], i: Int): String =
      if (!set.exists(decimal.contains)) level
      else {
        val values = names.zip(columns).map { case (name, column) =>
          decimal.get(name).filter(_ => set.contains(name)).fold(column) { t =>
            s"CASE WHEN $column IS NULL THEN CAST(NULL AS ${t.sql}) ELSE COALESCE(CAST($column AS ${t.sql}), " +
              s"raise_error('${DecimalSumOverflow.Marker}: a refreshed DECIMAL value overflows its column')) END AS $column"
          }
        }
        s"SELECT ${values.mkString(", ")} FROM ($level) __openivm_cast_$i"
      }
    val levels = steps.zipWithIndex.foldLeft(Vector.empty[String]) { case (built, (step, i)) =>
      val level = step match {
        case Left((_, set)) =>
          val from = built.lastOption.fold(target)(previous => s"($previous) __openivm_update_$i")
          cast(s"SELECT ${projection(set)} FROM $from", set.keySet, i)
        case Right(repair) =>
          val sets = repair.sets.map { case (column, value) =>
            names.find(resolver(_, column)).getOrElse(return None) -> value
          }
          if (sets.map(_._1).distinct.size != sets.size) return None
          val repaired = sets.toMap
          val values = names.zip(columns).map { case (name, column) =>
            repaired.get(name).fold(s"__openivm_prior.$column") { value =>
              s"CASE WHEN __openivm_repair.__openivm_repaired THEN __openivm_repair.${quoteColumnName(value)} " +
                s"ELSE __openivm_prior.$column END AS $column"
            }
          }
          val prior = built.lastOption.fold(s"$target __openivm_prior")(previous => s"($previous) __openivm_prior")
          cast(
            s"SELECT ${values.mkString(", ")} FROM $prior LEFT JOIN (SELECT __openivm_fresh.*, TRUE AS " +
              s"__openivm_repaired FROM (${repair.rows}) __openivm_fresh) __openivm_repair ON true",
            repaired.keySet,
            i
          )
      }
      built :+ level
    }
    Some(
      UpdateReplacement(
        replaceRows(target, levels.last, columns, columns),
        steps.collect { case Left((_, set)) => projection(set) },
        levels,
        at,
        steps.collect { case Right(repair) => repair.rows }
      )
    )
  }

  /** A MERGE that matches no row: it deletes every stored row of `target` and inserts every row of `source`. */
  private def replaceRows(target: String, source: String, columns: Seq[String], values: Seq[String]): String =
    // Program text is joined, never margin-stripped: a body line may begin with `||`.
    Seq(
      s"MERGE INTO $target AS __openivm_target",
      s"USING ($source) AS __openivm_rows",
      "ON false",
      s"WHEN NOT MATCHED THEN INSERT (${columns.mkString(", ")})",
      s"  VALUES (${values.map(v => s"__openivm_rows.$v").mkString(", ")})",
      "WHEN NOT MATCHED BY SOURCE THEN DELETE"
    ).mkString("\n")

  /** The columns, in order, that the bag INSERT of a SIMPLE_PROJECTION apply writes into `mvName` by position. */
  private[spark] def simpleProjectionInsertColumns(insertSql: String, mvName: TableIdentifier): Option[Seq[String]] = {
    val prefix = s"INSERT INTO ${backtickMvName(mvName)}\nSELECT "
    val end    = insertSql.indexOf('\n', prefix.length)
    if (!insertSql.startsWith(prefix) || end < 0) None
    else {
      val columns = splitTopLevelCsv(insertSql.substring(prefix.length, end)).map(_.trim)
      if (columns.isEmpty || !columns.forall(c => c.length > 2 && c.startsWith("`") && c.endsWith("`"))) None
      else Some(columns.map(c => c.substring(1, c.length - 1).replace("``", "`")))
    }
  }

  private[spark] val RunningWindowFallbackMarker = "/*OPENIVM_RUNNING_WINDOW_FALLBACK*/"
  private[spark] val RunningWindowSuffixMarker   = "/*OPENIVM_RUNNING_WINDOW_SUFFIX*/"

  private[spark] def stripExecutionMarker(sql: String): String =
    sql
      .replace(SimpleProjectionDeleteMergeMarker, "")
      .replace(RunningWindowFallbackMarker, "")
      .replace(RunningWindowSuffixMarker, "")
      .trim

  /** OpenIVM recomputes a floating-point SUM or AVG group from its source only after the
    * group becomes NaN or infinite. Adding signed changes in another order also changes
    * finite sums, so the repair must cover every group the refresh changed. Returns the
    * repair-rows view with that scope, or None for any other statement.
    */
  private[spark] def repairChangedFloatingGroups(sql: String): Option[String] = {
    if (!sql.startsWith("CREATE OR REPLACE TEMP VIEW openivm_repair_rows_")) return None
    val cte = "WITH openivm_repair_scope AS "
    val at  = sql.indexOf(cte)
    if (at < 0 || !sql.startsWith("(", at + cte.length)) return None
    val open  = at + cte.length
    val close = findMatchingCloseParen(sql, open)
    val where = sql.indexOf(" openivm_bad WHERE ", open)
    if (close < 0 || where < 0 || where > close) return None
    val start  = where + " openivm_bad WHERE ".length
    val exists = sql.indexOf(" AND EXISTS (SELECT 1 FROM ", start)
    if (exists < 0 || exists > close) return None
    val ident = "(?:`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)"
    val nonFinite = sql
      .substring(start, exists)
      .replaceAll(s"isnan\\(openivm_bad\\.$ident\\)", "")
      .replaceAll(s"abs\\(openivm_bad\\.$ident\\)\\s*=\\s*CAST\\('Infinity' AS DOUBLE\\)", "")
    if (sql.substring(start, exists).trim.isEmpty || nonFinite.replaceAll("\\bOR\\b|[()\\s]", "").nonEmpty) None
    else {
      val widened = sql.substring(0, start) + "true" + sql.substring(exists)
      val head    = "(?s)^(CREATE OR REPLACE TEMP VIEW openivm_repair_rows_\\w+ AS )(.+)$".r
      Some(widened match {
        case head(view, rows) => view + nativeStatistics(rows)
        case _                => widened
      })
    }
  }

  private val CaseWhenStart       = "(?i)\\bCASE\\s+WHEN\\b".r
  private val CaseElseNullDouble  = "(?i)\\bELSE\\s+CAST\\s*\\(\\s*NULL\\s+AS\\s+DOUBLE\\s*\\)\\s+END\\b".r
  private val ColumnListedCte     = "(?<![\\w`.$])([A-Za-z_][A-Za-z0-9_]*)\\s*\\(([^()]*)\\)\\s+AS\\s*\\(".r
  private val NativeStatisticName = "openivm_native_"

  private def aggregateArguments(e: Expression, name: String): Option[Seq[Expression]] = e match {
    case f: UnresolvedFunction
        if f.nameParts.map(_.toLowerCase(java.util.Locale.ROOT)) == Seq(name) && !f.isDistinct && f.filter.isEmpty =>
      Some(f.arguments)
    case _ => None
  }

  /** OpenIVM's textbook standard deviation or variance: whether it divides by `n - 1`, whether it takes the square
    * root, and the count, sum of squares and sum it reads.
    */
  private def textbookStatistic(e: Expression): Option[(Boolean, Boolean, Expression, Expression, Expression)] = {
    def double(e: Expression): Option[Expression] = e match {
      case c: Cast if c.dataType == DoubleType => Some(c.child)
      case _                                   => None
    }
    def integer(e: Expression): Option[Int] = e match {
      case Literal(v: Int, IntegerType)      => Some(v)
      case c: Cast if c.dataType == LongType => integer(c.child)
      case _                                 => None
    }
    def zero(e: Expression): Boolean = double(e).exists {
      case Literal(v, _) => v != null && Try(v.toString.toDouble).toOption.contains(0.0)
      case _             => false
    }
    def nullDouble(e: Expression): Boolean = double(e).exists {
      case Literal(null, _) => true
      case _                => false
    }
    e match {
      case CaseWhen(Seq((GreaterThan(count, threshold), value)), Some(otherwise)) if nullDouble(otherwise) =>
        val sample = integer(threshold) match {
          case Some(1) => true
          case Some(0) => false
          case _       => return None
        }
        val (root, variance) = aggregateArguments(value, "sqrt") match {
          case Some(Seq(argument)) => (true, argument)
          case _                   => (false, value)
        }
        val (spread, divisor) = aggregateArguments(variance, "greatest") match {
          case Some(Seq(d: Divide, floor)) if zero(floor) => (d.left, double(d.right).getOrElse(return None))
          case _                                          => return None
        }
        val divides = divisor match {
          case below: Subtract => sample && below.left == count && integer(below.right).contains(1)
          case other           => !sample && other == count
        }
        spread match {
          case s: Subtract if divides =>
            s.right match {
              case mean: Divide if double(mean.right).contains(count) =>
                mean.left match {
                  case m: Multiply if m.left == m.right => Some((sample, root, count, s.left, m.left))
                  case _                                => None
                }
              case _ => None
            }
          case _ => None
        }
      case _ => None
    }
  }

  /** The argument X of `count(X)`, `sum((X * X))` and `sum(X)`. */
  private def statisticArgument(count: Expression, squares: Expression, sum: Expression): Option[Expression] =
    (aggregateArguments(count, "count"), aggregateArguments(squares, "sum"), aggregateArguments(sum, "sum")) match {
      case (Some(Seq(x)), Some(Seq(m: Multiply)), Some(Seq(y))) if x == y && m.left == x && m.right == x => Some(x)
      case _                                                                                             => None
    }

  /** The text `e` was parsed from in `source`, widened to the backquotes the parser strips from an identifier, if it
    * parses back to `e` with `parser`.
    */
  private[spark] def parsedText(
      source: String,
      e: Expression,
      parser: ParserInterface = CatalystSqlParser
  ): Option[String] =
    (for {
      start <- e.origin.startIndex
      stop  <- e.origin.stopIndex
      if start >= 0 && start <= stop && stop < source.length
    } yield source.substring(
      if (start > 0 && source.charAt(start - 1) == '`') start - 1 else start,
      if (stop + 1 < source.length && source.charAt(stop + 1) == '`') stop + 2 else stop + 1
    )).filter(text => Try(parser.parseExpression(text)).toOption.contains(e))

  /** OpenIVM derives a standard deviation or a variance from a group's count, sum and sum of squares by the
    * textbook formula. Spark's STDDEV and VARIANCE accumulate the group's rows one at a time, and the two differ in
    * the last digits (#341). In a query that aggregates the rows of a group, each such column takes Spark's own
    * aggregate instead, over the argument whose count and sums the formula reads: `stddev_samp`, `stddev_pop`,
    * `var_samp` or `var_pop`. The formula reads those aggregates directly, or as columns of a common table expression
    * with a column list, which gains a column for the aggregate. Returns `sql` unchanged unless every formula reads
    * the count, sum of squares and sum of one argument and the rewrite parses.
    */
  private[spark] def nativeStatistics(sql: String): String = {
    if (!"(?i)\\bgreatest\\s*\\(".r.findFirstIn(sql).isDefined || sql.contains(NativeStatisticName)) return sql
    def lower(name: String): String = name.toLowerCase(java.util.Locale.ROOT)
    final case class GroupedCte(columnsEnd: Int, itemsEnd: Int, items: Map[String, String])
    lazy val aggregates = ColumnListedCte
      .findAllMatchIn(sql)
      .flatMap { cte =>
        val open  = cte.end - 1
        val close = findMatchingCloseParen(sql, open)
        val names = splitTopLevelCsv(cte.group(2)).map(c => lower(stripBackticks(c)))
        for {
          select <- "(?is)^\\s*SELECT\\s+".r.findPrefixMatchOf(sql.substring(open + 1, close.max(open + 1)))
          from   <- findTopLevelSqlKeyword(sql, open + 1 + select.end, close, "FROM")
          list  = sql.substring(open + 1 + select.end, from)
          items = splitTopLevelCsv(list)
          if close > open && items.size == names.size && !"(?i)^DISTINCT\\b".r.findPrefixOf(list.trim).isDefined
        } yield GroupedCte(
          cte.end(2),
          open + 1 + select.end + list.replaceAll("\\s+$", "").length,
          names.zip(items).toMap
        )
      }
      .toVector
    val end = CaseElseNullDouble.pattern.matcher(sql)
    val formulas = CaseWhenStart
      .findAllMatchIn(sql)
      .flatMap { start =>
        end.region(start.start, sql.length)
        if (!end.find()) None
        else {
          val text = sql.substring(start.start, end.end)
          Try(CatalystSqlParser.parseExpression(text)).toOption
            .flatMap(textbookStatistic)
            .map(statistic => (start.start, end.end, text, statistic))
        }
      }
      .toVector
    if (formulas.isEmpty) return sql
    // Each formula becomes its native aggregate in place, or a new column of the aggregate whose columns it reads.
    val natives = formulas.map { case (from, until, text, (sample, root, count, squares, sum)) =>
      val function = (sample, root) match {
        case (true, true)   => "stddev_samp"
        case (false, true)  => "stddev_pop"
        case (true, false)  => "var_samp"
        case (false, false) => "var_pop"
      }
      statisticArgument(count, squares, sum) match {
        case Some(x) =>
          (from, until, None, s"$function(${parsedText(text, x).getOrElse(return sql)})")
        case None =>
          val columns = Seq(count, squares, sum).map {
            case UnresolvedAttribute(Seq(column)) => lower(column)
            case _                                => return sql
          }
          val owner = aggregates.filter(a => columns.forall(a.items.contains)) match {
            case Seq(only) => only
            case _         => return sql
          }
          val items = columns.map(c => owner.items(c) -> Try(CatalystSqlParser.parseExpression(owner.items(c))))
          if (items.exists(_._2.isFailure)) return sql
          val x = statisticArgument(items(0)._2.get, items(1)._2.get, items(2)._2.get).getOrElse(return sql)
          (from, until, Some(owner), s"$function(${parsedText(items.head._1, x).getOrElse(return sql)})")
      }
    }
    val named = natives
      .collect { case (_, _, Some(owner), aggregate) => owner -> aggregate }
      .distinct
      .zipWithIndex
      .map { case (key, i) => key -> s"$NativeStatisticName$i" }
      .toMap
    val added = named.groupBy(_._1._1).toSeq.flatMap { case (owner, columns) =>
      val ordered = columns.toSeq.sortBy(_._2)
      Seq(
        owner.columnsEnd -> ordered.map(c => s", ${c._2}").mkString,
        owner.itemsEnd   -> ordered.map(c => s", ${c._1._2}").mkString
      )
    }
    val replaced = natives.map {
      case (from, until, Some(owner), aggregate) => (from, until, named(owner -> aggregate))
      case (from, until, None, aggregate)        => (from, until, aggregate)
    }
    if (
      added.exists { case (at, _) => replaced.exists { case (from, until, _) => at > from && at < until } } ||
      replaced.sortBy(_._1).sliding(2).exists {
        case Seq((_, until, _), (from, _, _)) => from < until
        case _                                => false
      }
    ) return sql
    val edits = (added.map { case (at, text) => (at, at, text) } ++ replaced).sortBy { case (from, _, _) => -from }
    val rewritten = edits.foldLeft(sql) { case (text, (from, until, value)) =>
      text.substring(0, from) + value + text.substring(until)
    }
    if (Try(CatalystSqlParser.parsePlan(rewritten)).isSuccess) rewritten else sql
  }

  private[spark] def injectSelectiveBroadcastHints(
      sql: String,
      tables: Seq[SelectiveBroadcastTable]
  ): String = {
    if (tables.isEmpty || !"(?is)\\bJOIN\\b".r.findFirstIn(sql).isDefined) sql
    else {
      val names = tables.flatMap(t => Seq(t.shortName, t.qualifiedName)).map(normalizeSqlIdentifier).toSet
      val edits = selectKeywordOffsets(sql).flatMap { selectIdx =>
        val blockEnd = selectBlockEnd(sql, selectIdx)
        val block    = sql.substring(selectIdx, blockEnd)
        val aliases  = broadcastAliasesInBlock(block, names)
        if (aliases.isEmpty) None
        else Some(selectIdx + "SELECT".length -> s" /*+ BROADCAST(${aliases.mkString(", ")}) */")
      }
      replaceSqlRanges(sql, edits.map { case (offset, text) => (offset, offset, text) })
    }
  }

  private[spark] def injectScd2RangeAcceleration(sql: String): String = {
    if (
      sql.contains("__openivm_scd2_range_accel__") ||
      !"(?is)\\bJOIN\\b".r.findFirstIn(sql).isDefined ||
      !"(?is)\\bBETWEEN\\b".r.findFirstIn(sql).isDefined
    ) {
      sql
    } else {
      val joins = scd2RangeJoins(sql)
      if (joins.isEmpty) sql
      else {
        val hinted = injectBroadcastHintsForAliases(sql, joins.map(_.dimAlias).toSet)
        injectScd2OverlapPredicates(hinted, joins)
      }
    }
  }

  /** Detect the openivm-emitted **recompute INSERT MERGE** shape:
    *
    * {{{
    *   MERGE INTO <target> [AS] <alias>
    *   USING ( ... <recompute body> ... ) AS <alias>
    *   ON FALSE
    *   WHEN NOT MATCHED [AND ...] THEN INSERT ...
    * }}}
    *
    * This shape is used by every refresh path that needs to recompute and
    * re-insert *all* affected rows for the current delta — including
    * `SIMPLE_PROJECTION`, `AGGREGATE_GROUP`, `WINDOW_PARTITION`,
    * `GROUP_RECOMPUTE`, and DuckLake variants. The USING source typically
    * wraps openivm's full view body (or a subset of it) inside a deeply
    * nested CTE chain, and Catalyst's plan-time `JoinSelection` can pick a
    * BroadcastHashJoin for one of those inner joins based on
    * file-size-derived stats that under-estimate the actual row count
    * (notably SCD2 range joins amplify the intermediate by
    * `versions × dates`).
    *
    * Callers use this predicate to gate a per-statement
    * `spark.sql.autoBroadcastJoinThreshold = -1` override so that Catalyst
    * falls back to `ShuffledHashJoinExec` / `SortMergeJoinExec`, neither of
    * which can trip Spark's hard 8 GiB `BroadcastExchangeExec` cap.
    *
    * Paren-aware: skips parens, backticks, and single-quoted strings inside
    * the target identifier and the USING source body so a `(` inside a
    * `delta.`<path>`` qualifier or inside a string literal can't fool the
    * matcher.
    *
    * Returns false for:
    *   - non-MERGE statements (CTAS, INSERT, UPDATE, DELETE, …);
    *   - MERGEs whose USING source isn't parenthesised;
    *   - MERGEs whose ON clause is anything other than literal `FALSE`
    *     (e.g. a real equi-merge predicate);
    *   - MERGEs whose first matched clause is `WHEN MATCHED` (delete /
    *     update merges).
    */
  private[spark] def isRecomputeInsertMerge(sql: String): Boolean = {
    val stripped     = stripExecutionMarker(sql)
    val mergeHeader  = "(?is)\\bMERGE\\s+INTO\\s+".r.findFirstMatchIn(stripped).getOrElse(return false)
    val usingOpenIdx = findMergeUsingOpenParen(stripped, mergeHeader.end).getOrElse(return false)
    val closeIdx     = findMatchingCloseParen(stripped, usingOpenIdx)
    if (closeIdx < 0) return false
    val tail = stripped.substring(closeIdx + 1)
    val tailRe =
      "(?is)^\\s*(?:AS\\s+)?\\w+\\s+ON\\s+(?:FALSE|\\(\\s*FALSE\\s*\\))\\s+WHEN\\s+NOT\\s+MATCHED\\b".r
    tailRe.findFirstMatchIn(tail).isDefined
  }

  /** True iff `sql` is any `MERGE INTO …` statement (after stripping our
    * execution marker). Used by `MaterializedViewCommands` to wrap *every*
    * openivm-emitted MERGE in a per-statement plan-time broadcast disable
    * scope.
    *
    * Why broader than `isRecomputeInsertMerge`: openivm-emitted MERGEs
    * include not just the `ON FALSE WHEN NOT MATCHED INSERT` recompute shape
    * but also `WHEN MATCHED THEN DELETE` (SIMPLE_PROJECTION delete-merge)
    * and `WHEN MATCHED THEN UPDATE … WHEN NOT MATCHED THEN INSERT` (aggregate
    * upsert). Any of those can hit Spark's 8 GiB `BroadcastExchangeExec`
    * cap when Delta's MERGE rewrite plus DPP-style subquery broadcasts
    * combine on a SCD2-shaped MV body — even when the USING source itself
    * is tiny (e.g. `SELECT DISTINCT key FROM <view_deltas>`), because
    * Delta's "find affected target files" subquery may materialise the
    * outer view body for `IS NOT DISTINCT FROM` matching.
    *
    * Used only as a gating predicate; never mutates `sql`.
    */
  private[spark] def isMergeStatement(sql: String): Boolean = {
    val stripped = stripExecutionMarker(sql)
    findTopLevelSqlKeyword(stripped, 0, stripped.length, "MERGE").exists { mergeIdx =>
      "(?is)^MERGE\\s+INTO\\b".r.findFirstIn(stripped.substring(mergeIdx)).isDefined
    }
  }

  /** Match `CREATE OR REPLACE TABLE delta.`<viewDeltaPath>` USING DELTA AS`
    * (whitespace-tolerant, case-insensitive on keywords) and return the SELECT
    * body that follows the `AS` keyword. Used by the SimpleProjection fuse
    * optimization in `MaterializedViewCommands.refresh` to swap the on-disk
    * scratch Delta write for an in-memory cached temp view.
    *
    * Returns `None` if `stmt` is not a view-delta CTAS for `viewDeltaPath`
    * (e.g. a MERGE, INSERT, or some other CTAS pointing at a different path).
    */
  private[spark] def extractViewDeltaCtasBody(stmt: String, viewDeltaPath: String): Option[String] = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    val literalPath = java.util.regex.Pattern.quote(escapedPath)
    val ctasRe =
      ("(?is)^\\s*CREATE\\s+OR\\s+REPLACE\\s+TABLE\\s+delta\\.`" + literalPath +
        "`\\s+USING\\s+DELTA\\s+AS\\s+(.+)$").r
    ctasRe.findFirstMatchIn(stripExecutionMarker(stmt)).map(_.group(1).trim)
  }

  private val ScratchDeltaCtas =
    """(?is)^\s*(CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+delta\.`((?:``|[^`])*)`\s+USING\s+DELTA)\s+(AS\s+.+)$""".r

  private[spark] def scratchDeltaCtasWithColumnMapping(
      statement: String,
      ownsScratchPath: String => Boolean,
      mode: => Option[String]
  ): Option[String] =
    stripExecutionMarker(statement) match {
      case ScratchDeltaCtas(create, path, body) if ownsScratchPath(path.replace("``", "`")) =>
        mode.map(mapping => s"$create TBLPROPERTIES ('delta.columnMapping.mode' = '$mapping') $body")
      case _ => None
    }

  private[spark] final case class RecomputeSnapshot(name: String, body: String)

  private[spark] final case class LeftJoinLineage(
      relation: String,
      column: Option[String],
      keyStart: Int,
      keyEnd: Int,
      hashInputs: Seq[String]
  )

  private[spark] final case class LeftJoinRepairSource(
      body: String,
      lineage: Option[LeftJoinLineage],
      affectedRelation: String,
      insertFrom: String => String
  ) {
    def scopedBy(baseKey: String, targetKey: String): Option[String] = {
      val relation = java.util.regex.Pattern.quote(affectedRelation)
      val currentScope = (s"(?is)WHERE\\s+EXISTS\\s*\\(\\s*SELECT\\s+1\\s+FROM\\s+($relation)\\s+_d\\s+" +
        "WHERE\\s+_d\\.openivm_left_key\\s*<=>\\s*openivm_lj\\.(openivm_left_key)\\s*\\)\\s*$").r
      val references = (if (affectedRelation == "openivm_affected") s"(?i)\\b$relation\\b" else relation).r
      currentScope.findFirstMatchIn(body).filter(_ => references.findAllIn(body).size == lineage.size + 1).flatMap {
        m =>
          val suffix = "openivm_affected" + body.substring(m.end(1), m.start(2)) + targetKey + body.substring(m.end(2))
          lineage match {
            case Some(key) if key.keyEnd < m.start =>
              Some(
                body.substring(0, key.keyStart) + "openivm_lj_src." + baseKey + body
                  .substring(key.keyEnd, m.start(1)) + suffix
              )
            case None => Some(body.substring(0, m.start(1)) + suffix)
            case _    => None
          }
      }
    }
  }

  /** Fold the counted DISTINCT companion into the initial stage without changing its signed bag.
    * Apply the count update and zero cleanup in one target transaction.
    */
  private[spark] def countedDistinctWrites(
      statements: Seq[String],
      targetName: TableIdentifier,
      viewDeltaPath: String
  ): Option[(String, String)] = {
    val (create, companion, merge, delete) = statements.map(stripExecutionMarker) match {
      case Seq(create, companion, merge, delete) => (create, companion, merge, delete)
      case _                                     => return None
    }
    val body   = extractViewDeltaCtasBody(create, viewDeltaPath).getOrElse(return None)
    val target = backtickMvName(targetName)
    val stage  = s"delta.`${viewDeltaPath.replace("`", "``")}`"
    val count  = "openivm_distinct_count"
    val mult   = "openivm_multiplicity"
    val ident  = "[a-zA-Z_][a-zA-Z_0-9]*"

    def normalized(sql: String): String = sql.trim.stripSuffix(";").replaceAll("\\s+", " ")
    val insertHeader                    = s"INSERT INTO $stage ("
    val append                          = normalized(companion)
    if (!append.startsWith(insertHeader)) return None
    val listEnd = append.indexOf(')', insertHeader.length)
    if (listEnd < 0) return None
    val keys = append.substring(insertHeader.length, listEnd).split(", ").toVector.dropRight(2)
    if (
      keys.isEmpty || keys.distinct != keys ||
      keys.exists(k => !k.matches(ident) || k.toLowerCase(java.util.Locale.ROOT).startsWith("openivm_"))
    )
      return None

    val keyList    = keys.mkString(", ")
    val sourceKeys = keys.map(k => s"d.$k").mkString(", ")
    val columns    = (keys :+ count).mkString(", ")
    val membership = keys.map(k => s"d.$k <=> m.$k").mkString(" AND ")
    val matchKeys  = keys.map(k => s"v.$k <=> d.$k").mkString(" AND ")
    val oldAppend =
      s"$insertHeader$columns, $mult) SELECT $sourceKeys, NULL, -1 ${companionSource(stage, target, membership)}"
    val projected = keys.map(k => s"$ident AS $k").mkString(", ")
    val output    = s"(?is).*\\) SELECT $projected, $count AS $count, $ident AS $mult FROM t[0-9]+_projection"
    val oldDelete = s"DELETE FROM $target WHERE COALESCE($count, 0) = 0"
    if (
      append.replaceAll("\\s*<=>\\s*", " <=> ") != oldAppend ||
      !normalized(body).matches(output) || !normalized(delete).equalsIgnoreCase(oldDelete)
    ) return None

    val newCount  = s"COALESCE(v.$count + d.$count, v.$count, d.$count)"
    val update    = s"WHEN MATCHED THEN UPDATE SET $count = $newCount"
    val valueList = s"INSERT ($columns) VALUES ($sourceKeys, d.$count)"
    val mergePrefix = s"""WITH refresh_cte AS (
                        |SELECT $keyList, SUM($mult * $count) AS $count
                        |FROM $stage GROUP BY $keyList)
                        |MERGE INTO $target v USING refresh_cte d ON $matchKeys""".stripMargin
    val expected = s"$mergePrefix $update WHEN NOT MATCHED THEN $valueList"
    if (!normalized(merge).replaceAll("\\s*<=>\\s*", " <=> ").equalsIgnoreCase(normalized(expected))) return None

    val fold = s"""CREATE OR REPLACE TABLE $stage USING DELTA AS
                  |WITH openivm_counted AS ($body),
                  |openivm_existing AS (SELECT DISTINCT $keyList, TRUE AS openivm_already_present FROM $target)
                  |SELECT $sourceKeys, CASE WHEN openivm_counted_copy = 0 THEN d.$count END AS $count,
                  |  CASE WHEN openivm_counted_copy = 0 THEN d.$mult ELSE -1 END AS $mult
                  |FROM openivm_counted d LEFT JOIN openivm_existing m ON d.$mult > 0 AND $membership
                  |LATERAL VIEW EXPLODE(IF(m.openivm_already_present, array(0, 1), array(0))) copies AS openivm_counted_copy""".stripMargin
    // A zero delta changes no count; stale zeros are still removed by NOT MATCHED BY SOURCE. Exclude these
    // deltas and mark real source rows so neither side can match a NULL-padded row when Delta re-tests ON.
    val apply = s"""WITH refresh_cte AS (
                   |SELECT $keyList, SUM($mult * $count) AS $count, TRUE AS openivm_source_row
                   |FROM $stage GROUP BY $keyList HAVING COALESCE(SUM($mult * $count), 0) != 0)
                   |MERGE INTO $target v USING refresh_cte d ON d.openivm_source_row AND $matchKeys
                   |WHEN MATCHED AND COALESCE($newCount, 0) = 0 THEN DELETE
                   |$update
                   |WHEN NOT MATCHED AND COALESCE(d.$count, 0) != 0 THEN $valueList
                   |WHEN NOT MATCHED BY SOURCE AND COALESCE(v.$count, 0) = 0 THEN DELETE""".stripMargin
    Some(fold -> apply)
  }

  private[spark] final case class AtomicGroupApply(
      sql: String,
      recompute: String,
      keys: Seq[String],
      // The distinct affected keys the MERGE reads.
      affected: String
  )

  /** Match the native recompute program's keyed delete of the view delta's distinct keys and its upsert from
    * `openivm_recompute_<v>`, scoped by the same keys. The MERGE that replaces both deletes the groups the recompute
    * lacks, updates the ones it keeps in place and inserts its new ones. The caller proves the recomputed rows unique
    * on the keys and that they do not read the target.
    */
  private[spark] def atomicGroupApply(
      recompute: String,
      delete: String,
      upsert: String,
      targetName: TableIdentifier,
      deltaPath: String
  ): Option[AtomicGroupApply] = {
    def normalized(sql: String): String = stripExecutionMarker(sql).trim.replaceAll("\\s+", " ")
    val target                          = backtickMvName(targetName)
    val targetPattern                   = java.util.regex.Pattern.quote(target)
    val delta                           = s"delta.`${deltaPath.replace("`", "``")}`"
    val deltaPattern                    = java.util.regex.Pattern.quote(delta)
    val id                              = "[A-Za-z_][A-Za-z0-9_]*"
    val deletePattern = (
      s"(?i)^MERGE INTO $targetPattern AS v USING \\( select distinct ($id(?:, $id)*) from $deltaPattern \\) " +
        "AS d ON (.+) WHEN MATCHED THEN DELETE$"
    ).r
    val (keys, deleteOn) = normalized(delete) match {
      case deletePattern(keys, on) => keys.split(", ").toSeq -> on
      case _                       => return None
    }
    val upsertPattern = (
      s"(?i)^MERGE INTO $targetPattern v USING (openivm_recompute_$id) d ON (.+?) " +
        s"WHEN MATCHED THEN UPDATE SET (.+?) WHEN NOT MATCHED THEN INSERT \\(($id(?:, $id)*)\\) VALUES \\((.+)\\)$$"
    ).r
    val (name, upsertOn, updates, columns, values) = normalized(upsert) match {
      case upsertPattern(name, on, updates, cols, values) => (name, on, updates, cols.split(", ").toSeq, values)
      case _                                              => return None
    }
    val upsertMatch = keys.map(k => s"v.$k <=> d.$k").mkString(" AND ")
    val deleteMatch = keys.map(k => s"d.$k <=> v.$k").mkString(" AND ")
    if (
      deleteOn != deleteMatch || upsertOn != upsertMatch || keys.distinct != keys ||
      columns.distinct != columns || !keys.forall(columns.contains) ||
      updates != columns.filterNot(keys.contains).map(c => s"$c = d.$c").mkString(", ") ||
      values != columns.map(c => s"d.$c").mkString(", ")
    ) return None
    val keyNames = keys.mkString(", ")
    val affected = s"select distinct $keyNames from $delta"
    // Native refresh stages arrive as backticked temp views; older compilers emit a bare name.
    val prefixes      = Seq(name, s"`$name`").map(n => s"CREATE OR REPLACE TEMPORARY VIEW $n AS ")
    val scope         = keys.map(k => s"openivm_aff.$k <=> openivm_recompute.$k").mkString(" AND ")
    val expectedScope = s"WHERE EXISTS ( SELECT 1 FROM ( $affected ) AS openivm_aff WHERE $scope )"
    val snapshot      = normalized(recompute)
    if (!prefixes.exists(snapshot.startsWith) || !snapshot.endsWith(expectedScope)) return None

    val marker = "__openivm_aggregate_present"
    if (columns.exists(_.equalsIgnoreCase(marker))) return None
    val sourceColumns = columns.map(c => if (keys.contains(c)) s"a.$c" else s"n.$c").mkString(", ")
    val scopeJoin     = keys.map(k => s"a.$k <=> n.$k").mkString(" AND ")
    // A group the recompute lacks is deleted by a row with no marker. When its keys are all NULL and the target holds
    // no such group, it matches nothing, yet holds against the NULL-padded row Delta re-tests, and then reaches no
    // clause. It is sent only when the target holds a group whose keys are all NULL.
    val nullGroup = keys.map(k => s"a.$k IS NULL").mkString(" AND ")
    val stored    = keys.map(k => s"v.$k IS NULL").mkString(" AND ")
    val sql = s"""MERGE INTO $target v USING (
                 |  SELECT $sourceColumns, n.$marker
                 |  FROM ($affected) a
                 |  LEFT JOIN (SELECT r.*, TRUE AS $marker FROM `$name` r) n ON $scopeJoin
                 |  WHERE n.$marker IS NOT NULL OR NOT ($nullGroup) OR EXISTS (SELECT 1 FROM $target v WHERE $stored)
                 |) d ON $upsertMatch
                 |WHEN MATCHED AND d.$marker IS NULL THEN DELETE
                 |WHEN MATCHED THEN UPDATE SET $updates
                 |WHEN NOT MATCHED AND d.$marker IS NOT NULL THEN INSERT (${columns.mkString(", ")}) VALUES ($values)
                 |""".stripMargin
    Some(AtomicGroupApply(sql, name, keys, affected))
  }

  /** Recognize the native three-statement left-join replacement program. */
  private[spark] def leftJoinRepairSource(
      statements: Seq[String],
      viewDeltaPath: String
  ): Option[LeftJoinRepairSource] = {
    val (ctas, delete, insert) = statements.map(stripExecutionMarker) match {
      case Seq(ctas, delete, insert) => (ctas, delete, insert)
      case _                         => return None
    }
    if (extractViewDeltaCtasBody(ctas, viewDeltaPath).isEmpty) return None
    val delta = s"delta.`${viewDeltaPath.replace("`", "``")}`"
    val path  = java.util.regex.Pattern.quote(delta)
    val affected = (
      "(?is)^\\s*WITH\\s+openivm_affected\\s+AS\\s*\\(\\s*" +
        s"SELECT\\s+DISTINCT\\s+openivm_left_key\\s+FROM\\s+$path\\s*\\)\\s*"
    ).r
    val deleteTail = "\\s*AS d\\s+ON\\s+d\\.openivm_left_key\\s*<=>\\s*" +
      "v\\.openivm_left_key\\s+WHEN MATCHED THEN DELETE\\s*$"
    val direct = s"(?is)^\\s*MERGE\\s+INTO\\s+.+?\\bUSING\\s+$path$deleteTail".r.pattern.matcher(delete).matches()
    if (!direct) {
      val deleteUsing = findMergeUsingOpenParen(delete, 0).getOrElse(return None)
      val deleteClose = findMatchingCloseParen(delete, deleteUsing)
      if (deleteClose < 0) return None
      val deleteBody  = delete.substring(deleteUsing + 1, deleteClose)
      val deleteShape = "(?is)^SELECT\\s+\\*\\s+FROM\\s+openivm_affected\\s*$".r
      val knownDelete = affected
        .findPrefixMatchOf(deleteBody)
        .exists(m => deleteShape.pattern.matcher(deleteBody.substring(m.end)).matches())
      if (!knownDelete || !delete.substring(deleteClose + 1).matches("(?is)^" + deleteTail)) return None
    }
    val insertUsing = findMergeUsingOpenParen(insert, 0).getOrElse(return None)
    val insertClose = findMatchingCloseParen(insert, insertUsing)
    if (insertClose < 0) return None
    val insertTail = "(?is)^\\s*AS d\\s+ON\\s+false\\s+WHEN NOT MATCHED THEN INSERT\\s*\\(".r
    if (insertTail.findPrefixMatchOf(insert.substring(insertClose + 1)).isEmpty) return None
    val source = insert.substring(insertUsing + 1, insertClose)
    val body   = if (direct) source else source.substring(affected.findPrefixMatchOf(source).getOrElse(return None).end)
    val affectedRelation = if (direct) delta else "openivm_affected"
    val identifier       = "(?:`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)"
    val qualified        = s"$identifier(?:\\.$identifier)*"
    // A chain of outer joins may use a hash of the preserved row for its scope.
    // Replace the entire probe expression only for the compiler's exact shape.
    val field = s"openivm_lj_src\\.$identifier"
    val hash  = s"hash\\(\\s*$field(?:\\s*,\\s*$field)*\\s*\\)"
    val lineage = (
      s"(?is)\\bFROM\\s+($qualified)\\s+openivm_lj_src\\s+INNER JOIN\\s+openivm_affected\\s+openivm_lj_aff\\s+ON\\s+" +
        s"(openivm_lj_src\\.($identifier)|$hash)\\s*<=>\\s*openivm_lj_aff\\.openivm_left_key\\b"
    ).r
    def repair(key: Option[LeftJoinLineage]) = Some(
      LeftJoinRepairSource(
        body,
        key,
        affectedRelation,
        relation => insert.substring(0, insertUsing) + relation + insert.substring(insertClose + 1)
      )
    )
    lineage.findAllMatchIn(body).toSeq match {
      case Seq(m) if !direct =>
        val column = Option(m.group(3))
        val inputs =
          if (column.isDefined) Seq.empty
          else
            s"(?i)openivm_lj_src\\.($identifier)".r.findAllMatchIn(m.group(2)).map(_.group(1)).toList
        repair(Some(LeftJoinLineage(m.group(1), column, m.start(2), m.end(2), inputs)))
      case Seq() => repair(None)
      case _     => None
    }
  }

  private val NativeRefreshStageName   = "openivm_(?:affected|current|recompute)___openivm_mv_[0-9a-f_]+"
  private val NativeRefreshStageRef    = s"(?:`?memory`?\\.`?main`?\\.)?`?($NativeRefreshStageName)`?"
  private val NativeRefreshStageCreate = s"(?is)^\\s*CREATE\\s+TABLE\\s+$NativeRefreshStageRef\\s+AS\\s+(.+)$$".r
  private val NativeRefreshStageDrop = s"(?is)^\\s*DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?$NativeRefreshStageRef\\s*$$".r
  private val NativeRefreshStageView =
    s"(?is)^\\s*CREATE\\s+OR\\s+REPLACE\\s+TEMPORARY\\s+VIEW\\s+`?($NativeRefreshStageName)`?\\s+AS\\s+(.+)$$".r

  private val NativeRefreshStageUse = NativeRefreshStageRef.r

  /** Points a native stage reference at the Spark temp view of the same name. */
  private def unqualifyNativeRefreshStages(sql: String): String =
    NativeRefreshStageUse.replaceAllIn(sql, m => java.util.regex.Matcher.quoteReplacement(s"`${m.group(1)}`"))

  private[spark] def nativeRefreshSnapshots(statements: Seq[String]): Map[Int, RecomputeSnapshot] =
    statements.zipWithIndex.collect { case (NativeRefreshStageView(name, body), index) =>
      index -> RecomputeSnapshot(name, body)
    }.toMap

  private def reusedRecomputeSnapshot(
      statements: Seq[String],
      name: String
  ): Option[(Int, RecomputeSnapshot)] = {
    import java.util.regex.Pattern.quote

    val relation = s"(?:${quote(name)}\\b|${quote(s"`${name.replace("`", "``")}`")})"
    val create   = s"(?is)^\\s*CREATE\\s+OR\\s+REPLACE\\s+TEMPORARY\\s+VIEW\\s+$relation\\s+AS\\s+(.+)$$".r
    val read     = s"(?i)\\b(?:FROM|JOIN|USING)\\s+$relation(?![\\w.])".r
    statements.zipWithIndex.collect { case (create(body), index) => index -> RecomputeSnapshot(name, body) } match {
      case Seq(snapshot @ (index, _)) if statements.drop(index + 1).count(read.findFirstIn(_).isDefined) >= 2 =>
        Some(snapshot)
      case _ => None
    }
  }

  private[spark] def reusedCurrentRecomputeSnapshot(
      statements: Seq[String],
      view: String
  ): Map[Int, RecomputeSnapshot] =
    reusedRecomputeSnapshot(statements, s"openivm_current_$view").toMap

  /** A current snapshot followed by the affected-key diff that reads it. */
  private[spark] def currentDiffStages(
      statements: Seq[String],
      view: String,
      nativeStages: Map[Int, RecomputeSnapshot]
  ): Option[(Int, RecomputeSnapshot, String)] = {
    val current = nativeStages.filter { case (_, stage) => stage.name.startsWith("openivm_current_") } ++
      reusedCurrentRecomputeSnapshot(statements, view)
    current.toSeq match {
      case Seq((index, snapshot)) =>
        val legacy = s"openivm_affected_$view"
        val affected = nativeStages
          .get(index + 1)
          .filter(_.name.startsWith("openivm_affected_"))
          .map(_.name)
          .orElse(
            statements
              .lift(index + 1)
              .filter(_.startsWith(s"CREATE OR REPLACE TEMPORARY VIEW $legacy AS"))
              .map(_ => legacy)
          )
        affected
          .filter { _ =>
            val sql = statements(index + 1)
            sql.contains(snapshot.name) && sql.toUpperCase(java.util.Locale.ROOT).contains("EXCEPT ALL")
          }
          .map(name => (index, snapshot, name))
      case _ => None
    }
  }

  /** Recognize the terminal program that diffs two complete grouped snapshots. */
  private[spark] def terminalCurrentDiff(
      statements: Seq[String],
      target: TableIdentifier,
      view: String,
      path: String,
      version: Long
  ): Option[(RecomputeSnapshot, Seq[String], String)] = {
    import java.util.regex.Pattern.quote
    def ref(name: String): String = s"(?:${quote(name)}|${quote(s"`${name.replace("`", "``")}`")})"
    def normalize(sql: String): String = stripExecutionMarker(sql).trim
      .replaceAll("\\s+", " ")
      .replaceAll("\\s*<=>\\s*", " <=> ")
    val raw = statements.map(stripExecutionMarker)
    val (currentIndex, snapshot, affected) =
      currentDiffStages(raw, view, nativeRefreshSnapshots(raw)).getOrElse(return None)
    if (currentIndex != 0) return None
    val current    = snapshot.name
    val clean      = raw.map(normalize)
    val previous   = quote(deltaSnapshotRef(path, Some(version)))
    val targetName = quote(backtickMvName(target))
    val delete = (s"(?i)^MERGE INTO $targetName AS v USING ${ref(affected)} AS d ON " +
      "(.+) WHEN MATCHED THEN DELETE$").r
    val identifier = """(?:`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)"""
    val compare    = s"(?i)^d\\.($identifier) <=> v\\.($identifier)$$".r
    // The native diff can carry extra predicates to distinguish -0.0 from
    // +0.0. The fused MERGE compares the float bits directly.
    val signedZero  = s"CASE WHEN \\($identifier\\) = 0 THEN concat\\($identifier, ''\\) LIKE '-%' ELSE FALSE END"
    val payload     = s"(?<payload>\\*(?:, $signedZero)*)"
    val samePayload = "\\k<payload>"
    val scope = (s"(?i)^CREATE OR REPLACE TEMPORARY VIEW ${ref(affected)} AS SELECT DISTINCT (.+) FROM " +
      s"\\( \\(SELECT $payload FROM ${ref(current)} EXCEPT ALL SELECT $samePayload FROM $previous\\) UNION ALL " +
      s"\\(SELECT $samePayload FROM $previous EXCEPT ALL SELECT $samePayload FROM ${ref(current)}\\) \\) openivm_changed$$").r
    val dropAffected                  = s"(?i)^DROP VIEW IF EXISTS ${ref(affected)}$$".r
    val dropCurrent                   = s"(?i)^DROP VIEW IF EXISTS ${ref(current)}$$".r
    def unquote(name: String): String = name.stripPrefix("`").stripSuffix("`").replace("``", "`")
    clean match {
      case Seq(_, scope(csv, _), delete(on), insert, dropAffected(), dropCurrent()) =>
        val terms  = on.split("(?i) AND ").toVector
        val keys   = terms.collect { case compare(a, b) if unquote(a) == unquote(b) => unquote(b) }
        val filter = keys.map(k => s"openivm_aff\\.${ref(k)} <=> \\k<row>\\.${ref(k)}").mkString(" AND ")
        val insertShape = (s"(?i)^INSERT INTO $targetName SELECT \\* FROM \\(SELECT \\* FROM ${ref(current)}\\) " +
          s"(?:AS )?(?<row>openivm_recompute|openivm_tgt) WHERE EXISTS " +
          s"\\( SELECT 1 FROM ${ref(affected)} AS openivm_aff WHERE $filter \\)$$").r
        if (
          keys.isEmpty || keys.size != terms.size || keys.distinct != keys ||
          csv.split(",").map(k => unquote(k.trim)).toSeq != keys ||
          !insertShape.pattern.matcher(insert).matches()
        ) None
        else Some((snapshot, keys, affected))
      case _ => None
    }
  }

  private[spark] def reusedGroupRecomputeSnapshots(
      statements: Seq[String],
      view: String,
      reuseCdfStages: Boolean = false
  ): Map[Int, RecomputeSnapshot] = {
    val union                                    = "(?i)\\bUNION\\b".r
    def fanIn(stage: RecomputeSnapshot): Boolean = union.findAllIn(stage.body).take(2).size == 2
    val affected                                 = reusedRecomputeSnapshot(statements, s"openivm_affected_$view")
    val updated                                  = reusedRecomputeSnapshot(statements, s"openivm_new_$view")
    // The compiler can rename native CTAS stages to logical MV names.
    // Materialize the current and affected snapshots when both CDF writes reuse them.
    val currentDiff =
      if (reuseCdfStages)
        for {
          (currentIndex, current, keyStage) <- currentDiffStages(statements, view, Map.empty)
          keys <- affected.filter { case (index, snapshot) => index == currentIndex + 1 && snapshot.name == keyStage }
        } yield Map(currentIndex -> current, keys)
      else None
    // With only the target's CDF, DELETE and INSERT can still share a fan-in
    // affected view even when no signed cascade reads the updated snapshot.
    val cdfReplacement = reuseCdfStages && (statements.map(stripExecutionMarker) match {
      case Seq(_, delete, insert, drop) =>
        delete.trim.toUpperCase(java.util.Locale.ROOT).startsWith("MERGE INTO ") &&
        delete.trim.toUpperCase(java.util.Locale.ROOT).endsWith("WHEN MATCHED THEN DELETE") &&
        insert.trim.toUpperCase(java.util.Locale.ROOT).startsWith("INSERT INTO ") &&
        drop.trim.toUpperCase(java.util.Locale.ROOT).startsWith("DROP VIEW IF EXISTS ")
      case _ => false
    })
    currentDiff.getOrElse {
      if (cdfReplacement)
        affected.filter { case (index, snapshot) => index == 0 && fanIn(snapshot) }.toMap
      else
        (for {
          a <- affected
          n <- updated
          if a._1 < n._1 && Seq(a._2, n._2).exists(fanIn)
        } yield Map(a, n)).getOrElse(Map.empty)
    }
  }

  private[spark] final case class SignedGroupApply(writeIndex: Int, stage: String, merge: String)

  /** Reuse the signed cascade as the source for both target writes. */
  private[spark] def signedGroupRecomputeApply(
      statements: Seq[String],
      targetName: TableIdentifier,
      view: String,
      targetPath: String,
      oldVersion: Long,
      stagePath: String,
      targetColumns: => Seq[String]
  ): Option[SignedGroupApply] = {
    import java.util.regex.Pattern.quote

    def identifier(name: String): String = s"`${name.replace("`", "``")}`"
    def ref(name: String): String        = s"(?:${quote(name)}|${quote(identifier(name))})"
    def normalized(sql: String): String = stripExecutionMarker(sql).trim
      .replaceAll("\\s+", " ")
      .replaceAll("\\s*<=>\\s*", " <=> ")

    val target   = backtickMvName(targetName)
    val affected = s"openivm_affected_$view"
    val old      = s"openivm_old_$view"
    val updated  = s"openivm_new_$view"
    val stage    = s"delta.${identifier(stagePath)}"
    val delete = (s"(?i)^MERGE INTO ${quote(target)} AS v USING ${ref(affected)} AS d ON " +
      "(.+) WHEN MATCHED THEN DELETE$").r
    val insert     = s"(?i)^INSERT INTO ${quote(target)} SELECT \\* FROM ${ref(updated)}$$".r
    val column     = """(?:`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_]*)"""
    val comparison = s"(?i)^d\\.($column) <=> v\\.($column)$$".r
    val signed = (s"(?i)^SELECT \\*, CAST\\(-1 AS (?:INT|INTEGER)\\) AS openivm_multiplicity, " +
      s"current_timestamp\\(\\) AS openivm_timestamp FROM ${ref(old)} UNION ALL " +
      s"SELECT \\*, CAST\\(1 AS (?:INT|INTEGER)\\) AS openivm_multiplicity, " +
      s"current_timestamp\\(\\) AS openivm_timestamp FROM ${ref(updated)}$$").r
    val updatedRows = s"(?i)^CREATE OR REPLACE TEMPORARY VIEW ${ref(updated)} AS .+$$".r
    val program     = statements.map(normalized)

    program
      .sliding(3)
      .zipWithIndex
      .collectFirst { case (Seq(delete(on), insert(), cascade), index) =>
        (on, cascade, index)
      }
      .flatMap { case (on, cascade, index) =>
        val terms = on.split("(?i) AND ").toVector
        val keys  = terms.collect { case comparison(a, v) => a -> v }
        val scope = keys.map { case (a, v) => s"openivm_aff.$a <=> openivm_target.$v" }.mkString(" AND ")
        val oldRows = (s"(?i)^CREATE OR REPLACE TEMPORARY VIEW ${ref(old)} AS SELECT \\* " +
          s"FROM ${quote(deltaSnapshotRef(targetPath, Some(oldVersion)))} (?:AS )?openivm_target " +
          s"WHERE EXISTS \\(\\s*SELECT 1 FROM ${ref(affected)} (?:AS )?openivm_aff WHERE ${quote(scope)}\\s*\\)$$").r
        val exactStage =
          extractViewDeltaCtasBody(cascade, stagePath).exists(body => signed.pattern.matcher(body).matches())
        val beforeWrite = program.take(index)
        if (
          keys.isEmpty || keys.size != terms.size || !exactStage ||
          !beforeWrite.exists(sql => oldRows.pattern.matcher(sql).matches()) ||
          !beforeWrite.exists(sql => updatedRows.pattern.matcher(sql).matches())
        ) None
        else {
          // Negative rows are the old delete's matches. Collapse only those keys
          // to prevent ambiguous MERGE matches and keep every positive row.
          val columns  = targetColumns.map(identifier)
          val names    = columns.mkString(", ")
          val deleted  = keys.zipWithIndex.map { case ((_, k), i) => s"'k$i', $k" }.mkString(", ")
          val matches  = keys.zipWithIndex.map { case ((_, k), i) => s"d.deleted.k$i <=> t.$k" }.mkString(" AND ")
          val inserted = columns.map(c => s"d.added.$c").mkString(", ")
          val merge = s"""MERGE INTO $target t USING (
                       |  SELECT DISTINCT named_struct($deleted) AS deleted, NULL AS added
                       |  FROM $stage WHERE openivm_multiplicity = -1
                       |  UNION ALL SELECT NULL, struct($names) FROM $stage WHERE openivm_multiplicity = 1
                       |) d ON d.added IS NULL AND $matches
                       |WHEN MATCHED THEN DELETE
                       |WHEN NOT MATCHED AND d.added IS NOT NULL THEN INSERT ($names) VALUES ($inserted)""".stripMargin
          Some(SignedGroupApply(index, statements(index + 2), merge))
        }
      }
  }

  /** Read the compiler's physical projection without its outer affected-key filter. */
  private[spark] def distinctGroupSnapshot(statements: Seq[String], view: String): Option[String] = {
    import java.util.regex.Pattern.quote
    def ref(name: String): String = s"(?:${quote(name)}|${quote(s"`${name.replace("`", "``")}`")})"
    val tail = (s"(?is)^\\s*(?:AS\\s+)?openivm_target\\s+WHERE\\s+EXISTS\\s*\\(\\s*SELECT\\s+1" +
      s"\\s+FROM\\s+${ref(s"openivm_affected_$view")}\\s+(?:AS\\s+)?openivm_aff\\s+WHERE\\s+.+\\)\\s*$$").r
    val prefix = ("(?is)^CREATE\\s+OR\\s+REPLACE\\s+TEMPORARY\\s+VIEW\\s+" +
      s"${ref(s"openivm_new_$view")}\\s+AS\\s+SELECT\\s+\\*\\s+FROM\\s*\\(").r
    statements.iterator
      .flatMap { sql =>
        val statement = stripExecutionMarker(sql).trim
        prefix.findPrefixMatchOf(statement).flatMap { prefixMatch =>
          val open  = prefixMatch.end - 1
          val close = findMatchingCloseParen(statement, open)
          if (close >= 0 && tail.pattern.matcher(statement.substring(close + 1)).matches())
            Some(statement.substring(open + 1, close))
          else None
        }
      }
      .take(2)
      .toList match {
      case List(body) => Some(body)
      case _          => None
    }
  }

  /** Fuse the two terminal target writes of the compiler's UNION key-repair program. */
  private[spark] def fuseTerminalUnionApply(
      statements: Seq[String],
      targetName: TableIdentifier,
      view: String,
      targetLocation: String,
      targetColumns: => Seq[String]
  ): Option[String] = {
    import java.util.regex.Pattern.quote

    def normalized(sql: String): String = sql.trim.replaceAll("\\s+", " ")
    val (affected, delete, insert, drop) = statements.map(stripExecutionMarker) match {
      case Seq(affected, delete, insert, drop) => (affected, delete, insert, drop)
      case _                                   => return None
    }
    val affectedName = s"openivm_affected_$view"
    val affectedRef  = s"`${affectedName.replace("`", "``")}`"
    val relation     = s"(?:${quote(affectedName)}|${quote(affectedRef)})"
    val create       = s"(?is)^CREATE OR REPLACE TEMPORARY VIEW $relation AS\\s+".r
    val body         = create.findPrefixMatchOf(affected).map(m => affected.substring(m.end)).getOrElse(return None)
    val legacy       = body.toLowerCase(java.util.Locale.ROOT).endsWith(" openivm_union_delta_keys")
    // The pinned compiler now names its UNION in a CTE and projects distinct keys after all arms.
    // A DISTINCT inside just one arm does not prove that the delete keys are distinct.
    val projected = !legacy && body.regionMatches(true, 0, "WITH", 0, 4) &&
      parseLeadingCtes(body).exists(_.name.endsWith("_union"))
    val top = findTopLevelSqlKeyword(body, 0, body.length, "SELECT").getOrElse(return None)
    if (
      (!legacy && !projected) || """(?i)^SELECT\s+DISTINCT\b""".r.findPrefixOf(body.substring(top)).isEmpty ||
      !s"(?i)^DROP VIEW IF EXISTS $relation$$".r.pattern.matcher(normalized(drop)).matches()
    ) return None

    val identifier = """(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)"""
    val target     = backtickMvName(targetName)
    val (tgt, src) = if (projected) ("openivm_tgt", "openivm_aff") else ("v", "d")
    val remove =
      s"(?i)^MERGE INTO ${quote(target)} AS $tgt USING $relation AS $src ON (.+) WHEN MATCHED THEN DELETE$$".r
    val comparison =
      s"(?i)^(?:\\( )?$src\\.($identifier)\\s*(?:<=>|IS NOT DISTINCT FROM)\\s*$tgt\\.($identifier)(?: \\))?$$".r
    val keys = normalized(delete) match {
      case remove(on) =>
        splitTopLevelAnd(on).toVector.map {
          case comparison(source, key) => normalizeColumnRef(source) -> normalizeColumnRef(key)
          case _                       => return None
        }
      case _ => return None
    }
    if (keys.isEmpty) return None

    val location       = s"delta.`${targetLocation.replace("`", "``")}`"
    val prefix         = s"(?i)^MERGE INTO ${quote(location)} AS v\\s+USING\\s*\\(".r
    val originalAppend = insert.trim
    val append         = rewriteInsertSelectStarFromSubquery(originalAppend, location, location).trim
    val open           = prefix.findPrefixMatchOf(append).map(_.end - 1).getOrElse(return None)
    val close          = findMatchingCloseParen(append, open)
    if (close < 0) return None
    val insertTail = ("(?i)^AS d ON false WHEN NOT MATCHED THEN INSERT " +
      s"\\(($identifier(?:, $identifier)*)\\) VALUES \\((.+)\\)$$").r
    val columns = normalized(append.substring(close + 1)) match {
      case insertTail(columnList, values) =>
        val names = columnList.split(", ").toVector.map(normalizeColumnRef)
        if (values != names.map(c => s"d.$c").mkString(", ")) return None
        names
      case _ => return None
    }
    if (append != originalAppend && columns != targetColumns.map(c => s"`${c.replace("`", "``")}`")) return None
    val deleteFlag = "`__openivm_replace_delete`"
    val keyFlags =
      if (keys.size == 1) Vector("`__openivm_replace_key`")
      else keys.indices.map(i => s"`__openivm_replace_key_$i`").toVector
    if (columns.exists(c => (keyFlags :+ deleteFlag).exists(c.equalsIgnoreCase))) return None
    val replacement = append.substring(open + 1, close)
    val names       = columns.mkString(", ")
    val nulls       = columns.map(c => s"NULL AS $c").mkString(", ")
    val emptyKeys   = keyFlags.map(c => s"NULL AS $c").mkString(", ")
    val deletedKeys = keys.zip(keyFlags).map { case ((source, _), flag) => s"a.$source AS $flag" }.mkString(", ")
    val present     = keys.map { case (source, key) => s"a.$source <=> t.$key" }.mkString(" AND ")
    val matched     = keys.zip(keyFlags).map { case ((_, key), flag) => s"v.$key <=> d.$flag" }.mkString(" AND ")
    // Delta can reject an unmatched source row when no INSERT clause applies.
    // Only keys with a row to delete need a marker.
    Some(s"""|MERGE INTO $location AS v
             |USING (
             |  SELECT $names, $emptyKeys, false AS $deleteFlag FROM ($replacement) openivm_replacement
             |  UNION ALL
             |  SELECT DISTINCT $nulls, $deletedKeys, true AS $deleteFlag
             |  FROM $affectedRef a LEFT SEMI JOIN $location t ON $present
             |) AS d
             |ON d.$deleteFlag AND $matched
             |WHEN MATCHED THEN DELETE
             |WHEN NOT MATCHED AND NOT d.$deleteFlag THEN
             |  INSERT ($names) VALUES (${columns.map(c => s"d.$c").mkString(", ")})""".stripMargin)
  }

  /** Inline a view-delta CTAS body into its single aggregate MERGE consumer.
    *
    * Eligible insert-only aggregates do not need a durable cascade
    * delta. Replacing the one scratch-path scan with the CTAS query turns the
    * two-statement write/read program into one Spark pipeline. Return `None`
    * unless the shape is exact so callers can execute the original program.
    */
  private[spark] def inlineViewDeltaCtasIntoMerge(
      ctas: String,
      merge: String,
      viewDeltaPath: String
  ): Option[String] = {
    val strippedMerge = stripExecutionMarker(merge)
    val isMerge       = isMergeStatement(strippedMerge)
    val escapedPath   = viewDeltaPath.replace("`", "``")
    val literalRef    = "delta.`" + escapedPath + "`"
    val refPattern    = java.util.regex.Pattern.compile(java.util.regex.Pattern.quote(literalRef))
    val refMatcher    = refPattern.matcher(strippedMerge)
    var refCount      = 0
    while (refMatcher.find()) refCount += 1

    if (!isMerge || refCount != 1) None
    else
      extractViewDeltaCtasBody(ctas, viewDeltaPath).map { body =>
        val subquery = body.stripSuffix(";").trim
        val replacement = java.util.regex.Matcher.quoteReplacement(
          s"($subquery) AS __openivm_direct_delta"
        )
        refPattern.matcher(strippedMerge).replaceFirst(replacement)
      }
  }

  private[spark] def restrictAggregateMergeTarget(merge: String, predicate: String): String =
    findTopLevelSqlKeyword(merge, 0, merge.length, "WHEN").fold(merge) { when =>
      merge.substring(0, when) + s" AND ($predicate) " + merge.substring(when)
    }

  /** Replace every occurrence of `` delta.`<viewDeltaPath>` `` in `sql` with
    * `` `<tempViewName>` ``. Anchored on the exact escaped path (the path is
    * UUID-suffixed so this is functionally safe) but uses a literal-quoted
    * regex so SQL operators in the path can't escape the substitution. Used
    * by the SimpleProjection fuse path to rewrite stmt[1] (INSERT) and
    * stmt[2] (MERGE) to read from a cached temp view instead of the on-disk
    * scratch Delta table.
    */
  private[spark] def substituteViewDeltaPath(
      sql: String,
      viewDeltaPath: String,
      tempViewName: String
  ): String = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    val literalRef  = "delta.`" + escapedPath + "`"
    val re          = java.util.regex.Pattern.compile(java.util.regex.Pattern.quote(literalRef))
    val replacement = java.util.regex.Matcher.quoteReplacement(s"`$tempViewName`")
    re.matcher(sql).replaceAll(replacement)
  }

  /** Rewrite the openivm-emitted multi-statement refresh SQL into Spark-
    * executable statements.
    *
    * @param compiledSql      Full multi-statement refresh program as emitted
    *                         by openivm (after dialect translation has
    *                         already happened upstream — though [[postProcess]]
    *                         offers a final hook).
    * @param mvName           Fully-qualified MV identifier (e.g. `db.v`).
    * @param mvLocation       The MV's Delta path. Used for pragma-gated
    *                         recompute cascade support, where `openivm_old_<view>`
    *                         must read the pre-refresh snapshot via Delta time
    *                         travel while the live table is being mutated.
    * @param viewLogicalName  The bare view name openivm uses internally (the
    *                         `<view>` in `openivm_data_<view>` and
    *                         `openivm_delta_<view>`); typically `mvName.table`.
    * @param sourceTempViews  Map from short source-table name to the temp-view
    *                         name openivm references. Currently unused by the
    *                         rewriter (reserved for source-name remapping
    *                         beyond `memory.main.<short>`).
    * @param viewDeltaPath    Per-refresh scratch path where the view-delta
    *                         CTAS is materialised. Statement C reads back
    *                         from `delta.\`<viewDeltaPath>\``.
    * @param postProcess      Final dialect translation applied to each
    *                         surviving statement (e.g. [[org.openivm.spark.compiler.LptsSparkDialect.translate]]).
    * @param sourceQualifiedNames Map from short source-table name to its
    *                         qualified Spark name or captured snapshot view,
    *                         used to expand `memory.main.<short>` references.
    * @param sourceSnapshotPins Map from short source-table name to the Spark
    *                         `temporalClause` the MV body pinned it to
    *                         (`VERSION AS OF 366`). Re-applied to every
    *                         live-source read openivm emits so a pinned source
    *                         stays frozen at the user's version.
    * @param sourceSnapshotPinnedPaths Map from short source-table name to the
    *                         VERIFIED physical `DeltaLog.dataPath` the pin's
    *                         identity was resolved to (from the resolved binding
    *                         `ResolvedSnapshotPin.operationalSource.deltaLogDataPath`).
    *                         Every key present in `sourceSnapshotPins` MUST also
    *                         appear here: each frozen read is emitted as
    *                         ``delta.`<verified path>` <clause>`` so it binds to
    *                         the exact Delta table the identity was verified
    *                         against (closing the alias-rebind TOCTOU). A pinned
    *                         source with no verified path is a hard
    *                         [[PinnedSourcePathMissingException]] — never a
    *                         logical-name fallback or FULL_REFRESH demotion.
    *
    *                         Command-layer integration: at every rewrite site
    *                         (REFRESH and the dry-rewrite/has-data probes) derive
    *                         BOTH maps from the command agent's shared binding
    *                         helper `MvCommandHelper.pinnedPathBindingsByShort(pinBinding)`
    *                         (`short -> (verifiedPath, clause)`) so path and
    *                         clause come from ONE authoritative binding:
    *                         `sourceSnapshotPins = m.map { case (s, (_, c)) => s -> c }`
    *                         and `sourceSnapshotPinnedPaths = m.map { case (s, (p, _)) => s -> p }`.
    *                         Keys are `pin.shortName`; matched case-insensitively.
    *                         A self-joined/repeated pinned source collapses to one
    *                         entry and is applied to every emitted occurrence;
    *                         VERSION and TIMESTAMP clauses are preserved verbatim.
    * @param sourceSnapshotAdvanceOldVersions Pre-advance snapshot versions for
    *                         pinned sources whose live reads are intentionally
    *                         moved to a caller-supplied target pin.
    * @param sourceCurrentRelations Collected CDF join inputs keyed by qualified source.
    *                         These override current reads only, not the signed before image.
    * @param reusePublishedSnapshotForCascade Allow the signed cascade to read the target
    *                         after the target has been fully replaced.
    * @param mvVersionBeforeRefresh Delta version visible before this refresh starts.
    *                         Required when pragma-gated recompute cascade emits an
    *                         `openivm_old_<view>` snapshot that must stay pinned to
    *                         the pre-refresh MV contents.
    * @param caseSensitive    Spark session name resolution for CTE names and aliases.
    */
  def rewrite(
      compiledSql: String,
      mvName: TableIdentifier,
      mvLocation: String,
      viewLogicalName: String,
      sourceTempViews: Map[String, String],
      viewDeltaPath: String,
      postProcess: String => String = identity,
      sourceSchemas: Map[String, Seq[String]] = Map.empty,
      sourceQualifiedNames: Map[String, String] = Map.empty,
      sourceSnapshotPins: Map[String, String] = Map.empty,
      sourceSnapshotPinnedPaths: Map[String, String] = Map.empty,
      sourceSnapshotVersions: Map[String, Long] = Map.empty,
      sourceSnapshotAdvanceOldVersions: Map[String, Long] = Map.empty,
      deltaShape: Map[String, DeltaShape] = Map.empty,
      semiJoinPruneEnabled: Boolean = false,
      fkTermPruneEnabled: Boolean = false,
      fkRelations: Seq[ForeignKeyRelation] = Seq.empty,
      mvVersionBeforeRefresh: Option[Long] = None,
      sourceSnapshotRelations: Map[String, String] = Map.empty,
      lineageCapture: Option[RewriteLineage.Capture] = None,
      lineagePostProcessRules: Option[Seq[RewriteLineage.RewriteRule]] = None,
      reusePublishedSnapshotForCascade: Boolean = true,
      materializeUnpinnedOldSnapshot: Boolean = false,
      caseSensitive: Boolean = false,
      sourceCurrentRelations: Map[String, String] = Map.empty,
      floatingColumns: Set[String] = Set.empty,
      storedTypes: Map[String, DataType] = Map.empty,
      unorderableSourceColumns: Map[String, Set[String]] = Map.empty
  ): RewrittenRefresh = {
    val _                      = sourceTempViews // reserved for future passes
    val materializeOldSnapshot = materializeUnpinnedOldSnapshot && mvVersionBeforeRefresh.isEmpty

    // Make qualified-name remapping visible to every private rewriter below,
    // so `memory.main.<short>` becomes the correct `<db>.<table>` reference
    // in all six call sites instead of a current-schema-bound `<short>`.
    val prior        = activeQualifiedNames.get()
    val priorCurrent = activeCurrentRelations.get()
    val priorPins    = activeSnapshotPins.get()
    val priorPaths   = activePinnedPaths.get()
    activeQualifiedNames.set(sourceQualifiedNames)
    activeCurrentRelations.set(sourceCurrentRelations.map { case (source, relation) =>
      shortTableName(source).toLowerCase(java.util.Locale.ROOT) -> relation
    })
    activeSnapshotPins.set(sourceSnapshotPins)
    activePinnedPaths.set(sourceSnapshotPinnedPaths)
    try {
      // Preserve column exclusion before individual rewrites strip DuckDB's
      // EXCLUDE syntax. Native source-reconstruction UNIONs require both arms
      // to contain source columns, without the delta's bookkeeping columns.
      val sourceSqlStatements = splitStatements(compiledSql)
      val stmts = sourceSqlStatements
        .map(_.trim)
        .filter(_.nonEmpty)
        .map(s => expandSelectStarExcept(s, sourceSchemas))
      val cascade =
        affectedGroupCascade(stmts, viewLogicalName, viewDeltaPath, mvName, mvLocation, mvVersionBeforeRefresh)
      val aggregateInputPath = cascade.map(_.inputPath)
      val inputPath          = aggregateInputPath.getOrElse(viewDeltaPath)
      val lineageEvidence = lineageCapture match {
        case Some(capture) => Some(capture.evidenceFor(compiledSql))
        case None          => None
      }
      val lineageInputs = lineageCapture match {
        case Some(_) =>
          Some(
            sourceSqlStatements
              .filter(_.trim.nonEmpty)
              .zip(lineageEvidence.get._4)
              .zipWithIndex
              .map { case ((normalized, raw), ordinal) =>
                val statement = expandSelectStarExcept(normalized.trim, sourceSchemas)
                val kind      = classify(statement, viewLogicalName)
                val rule =
                  if (cascade.exists(_.statements.contains(statement)))
                    LineageRule("affected-group-cascade", "1", RewriteLineage.Unknown)
                  else lineageRule(kind)
                SourceInput(statement, ordinal, RewriteLineage.sha256Utf8(raw), kind.toString, rule)
              }
          )
        case None => None
      }
      val runningSuffix = stmts.exists(
        _.toUpperCase.startsWith(
          s"CREATE OR REPLACE TEMP TABLE OPENIVM_RUN_RESULT_${viewLogicalName.toUpperCase} AS"
        )
      )

      var viewDeltaMaterialized   = false
      var hasRunningWindowProgram = false
      def rewriteDefault(stmt: String): Seq[String] = {
        val kind = classify(stmt, viewLogicalName)
        val emitted = kind match {
          case StatementKind.InProgressFlag | StatementKind.Cleanup => Nil
          case StatementKind.ViewDeltaInsert =>
            val rewritten =
              if (!viewDeltaMaterialized) {
                viewDeltaMaterialized = true
                rewriteViewDeltaInsert(
                  stmt,
                  viewLogicalName,
                  inputPath,
                  deltaShape,
                  semiJoinPruneEnabled,
                  fkTermPruneEnabled,
                  fkRelations,
                  sourceSnapshotVersions ++ sourceSnapshotAdvanceOldVersions,
                  sourceSnapshotAdvanceOldVersions.keySet,
                  sourceSnapshotRelations,
                  caseSensitive
                )
              } else {
                rewriteAdditionalViewDeltaInsert(stmt, viewLogicalName, inputPath)
              }
            Seq(rewriteSnapshotCascadeReads(rewritten, viewLogicalName, mvName))
          case StatementKind.ViewDeltaCompanion =>
            Seq(rewriteViewDeltaCompanion(stmt, viewLogicalName, mvName, inputPath))
          case StatementKind.MvMerge =>
            rewriteMvMerge(stmt, viewLogicalName, mvName, inputPath)
          case StatementKind.SimpleProjectionDataInsert =>
            rewriteSimpleProjectionDataInsert(
              stmt,
              viewLogicalName,
              mvName,
              mvLocation,
              inputPath,
              mvVersionBeforeRefresh,
              floatingColumns,
              storedTypes
            )
          case StatementKind.ScalarUpdate =>
            Seq(rewriteScalarUpdate(stmt, viewLogicalName, mvName, inputPath))
          case StatementKind.ScalarDeleteMv =>
            rewriteScalarDeleteMv(stmt, viewLogicalName, mvName, inputPath)
          case StatementKind.ScalarFullRecomputeInsert =>
            Seq(rewriteScalarFullRecomputeInsert(stmt, viewLogicalName, mvName, mvLocation, inputPath))
          case StatementKind.PartitionScopedDelete =>
            rewritePartitionScopedDelete(stmt, viewLogicalName, mvName)
          case StatementKind.PartitionScopedInsert =>
            Seq(rewritePartitionScopedInsert(stmt, viewLogicalName, mvName))
          case StatementKind.RunningWindowTempCreate =>
            hasRunningWindowProgram = true
            rewriteRunningWindowTempCreate(stmt, viewLogicalName, mvName, mvLocation, mvVersionBeforeRefresh)
          case StatementKind.RunningWindowFastInsert =>
            Seq(rewriteRunningWindowSqlRefs(stmt, viewLogicalName, backtickMvName(mvName)))
          case StatementKind.RunningWindowCascadeInsert =>
            Seq(rewriteRunningWindowCascadeInsert(stmt, viewLogicalName, mvName, viewDeltaPath))
          case StatementKind.RunningWindowTempDrop =>
            Seq(rewriteRunningWindowTempDrop(stmt, viewLogicalName))
          case StatementKind.GroupRecomputeAffectedCreate =>
            Seq(rewriteGroupRecomputeAffectedCreate(stmt, viewLogicalName, mvLocation, mvVersionBeforeRefresh))
          case StatementKind.GroupRecomputeAffectedInsert =>
            Seq(rewriteGroupRecomputeAffectedInsert(stmt, viewLogicalName, mvLocation))
          case StatementKind.GroupRecomputeAffectedDrop =>
            Seq(s"DROP VIEW IF EXISTS `openivm_affected_$viewLogicalName`")
          case StatementKind.NativeRefreshStageCreate =>
            val NativeRefreshStageCreate(stage, body) = stmt: @unchecked
            val view                                  = s"CREATE OR REPLACE TEMPORARY VIEW `$stage` AS $body"
            Seq(
              replaceMvDataRef(
                rewriteGroupRecomputeRowsCreate(view, viewLogicalName, inputPath),
                viewLogicalName,
                deltaSnapshotRef(mvLocation, mvVersionBeforeRefresh)
              )
            )
          case StatementKind.NativeRefreshStageDrop =>
            val NativeRefreshStageDrop(stage) = stmt: @unchecked
            Seq(s"DROP VIEW IF EXISTS `$stage`")
          case StatementKind.NativeRefreshStageInsert =>
            Seq(
              rewriteMemoryMainPrefix(
                unqualifyNativeRefreshStages(rewriteSnapshotDataInsert(stmt, viewLogicalName, mvName))
              )
            )
          case StatementKind.GroupRecomputeRowsCreate =>
            Seq(rewriteGroupRecomputeRowsCreate(stmt, viewLogicalName, inputPath))
          case StatementKind.GroupRecomputeRowsInsert =>
            Seq(rewriteGroupRecomputeRowsInsert(stmt, viewLogicalName, mvName))
          case StatementKind.GroupRecomputeRowsDrop =>
            Seq(rewriteGroupRecomputeRowsDrop(viewLogicalName))
          case StatementKind.CurrentSnapshotCreate | StatementKind.NewSnapshotCreate =>
            Seq(rewriteSourceSnapshotCreate(stmt))
          case StatementKind.OldSnapshotCreate =>
            Seq(
              rewriteOldSnapshotCreate(
                stmt,
                viewLogicalName,
                mvLocation,
                mvVersionBeforeRefresh,
                materializeOldSnapshot
              )
            )
          case StatementKind.SnapshotDataInsert =>
            Seq(rewriteSnapshotDataInsert(stmt, viewLogicalName, mvName))
          case StatementKind.CurrentSnapshotDrop =>
            Seq(rewriteCurrentSnapshotDrop(viewLogicalName))
          case StatementKind.SnapshotDrop =>
            Seq(rewriteSnapshotDrop(stmt, viewLogicalName, materializeOldSnapshot))
          case StatementKind.Unknown => Nil
        }
        // Only the materialized suffix protocol has independently skippable
        // branches. Keep schema-only old/new views and all cleanup unconditional.
        val marker =
          if (!runningSuffix) ""
          else
            kind match {
              case StatementKind.RunningWindowFastInsert | StatementKind.RunningWindowCascadeInsert =>
                RunningWindowSuffixMarker
              case StatementKind.RunningWindowTempCreate
                  if stmt.toUpperCase.startsWith(
                    s"CREATE OR REPLACE TEMP TABLE OPENIVM_RUN_RESULT_${viewLogicalName.toUpperCase} AS"
                  ) ||
                    stmt.toUpperCase.startsWith(
                      s"CREATE OR REPLACE TEMP TABLE OPENIVM_RUN_SUFFIX_${viewLogicalName.toUpperCase} AS"
                    ) =>
                RunningWindowSuffixMarker
              case StatementKind.ViewDeltaInsert | StatementKind.SnapshotDataInsert |
                  StatementKind.NativeRefreshStageInsert | StatementKind.PartitionScopedDelete |
                  StatementKind.PartitionScopedInsert | StatementKind.ScalarDeleteMv |
                  StatementKind.ScalarFullRecomputeInsert | StatementKind.SimpleProjectionDataInsert =>
                RunningWindowFallbackMarker
              case _ => ""
            }
        emitted.map(s => if (marker.isEmpty) s else s"$marker\n$s")
      }

      def rewriteOne(stmt: String): Seq[String] =
        cascade.flatMap(_.statements.get(stmt)).getOrElse(rewriteDefault(stmt))

      val pendingLineage = lineageCapture match {
        case Some(_) => Some(scala.collection.mutable.ArrayBuffer.empty[PendingOutput])
        case None    => None
      }
      val rewritten: Seq[String] = lineageInputs match {
        case None => stmts.flatMap(rewriteOne)
        case Some(inputs) =>
          inputs.flatMap { input =>
            val emitted = rewriteOne(input.statement)
            emitted.foreach(_ => pendingLineage.get += PendingOutput(input.ordinal, input.digest, input.rule))
            emitted
          }
      }

      // Spark 3.5 does not support the DuckDB `SELECT * EXCEPT (col, ...)` column
      // exclusion syntax — `EXCEPT` is parsed as the set operator.  Expand any
      // surviving `SELECT * EXCEPT (col1, col2) FROM openivm_delta_<short>` form
      // (emitted by openivm for multi-source join-aware GROUP_RECOMPUTE and
      // similar refresh programs) into an explicit column list using the source
      // schemas supplied by the caller.
      val withExceptExpanded = rewritten.map(s => expandSelectStarExcept(s, sourceSchemas))
      val withAliasFixup     = withExceptExpanded.map(s => fixMergeAliasRefs(s, mvName))
      val withDedupedSource  = withAliasFixup.map(s => deduplicateNullSafeMergeSource(s, mvName))
      val withSemiJoinRewrite =
        withDedupedSource.map(s => splitFullOuterKeyProbe(rewriteRecomputeWhereExistsAsAffectedKeysJoin(s)))
      // These final passes preserve output order and cardinality.
      val withPublishedSnapshotReuse =
        if (reusePublishedSnapshotForCascade)
          reuseFullyReplacedTargetInCascade(withSemiJoinRewrite, mvName, viewLogicalName)
        else withSemiJoinRewrite
      // Spark parses the statements only after the caller's dialect pass, so star exclusions expand last.
      val finalStatements = withPublishedSnapshotReuse
        .map(postProcess)
        .map(StarExclusionSql.translate(_, sourceSchemas, sourceQualifiedNames, caseSensitive))
        .map(withoutUnorderableConsolidation(_, unorderableSourceColumns, caseSensitive))
      lineageCapture match {
        case None =>
          RewrittenRefresh(
            finalStatements,
            hasRunningWindowProgram = hasRunningWindowProgram,
            aggregateInputPath = aggregateInputPath
          )
        case Some(_) =>
          val (passes, hooked) = RewriteLineage.outputPipelineRules.splitAt(
            RewriteLineage.outputPipelineRules.indexOf(RewriteLineage.callerPostProcessRule)
          )
          val pipelineRules = (passes.filter { rule =>
            reusePublishedSnapshotForCascade || rule != RewriteLineage.publishedSnapshotReuseRule
          } ++ lineagePostProcessRules.getOrElse(hooked.take(1)) ++ hooked.drop(1)).filter { rule =>
            unorderableSourceColumns.nonEmpty || rule != RewriteLineage.unorderableConsolidationRule
          }
          val outputs = pendingLineage.get.zipWithIndex.map { case (pending, outputIndex) =>
            RewriteLineage.OutputStatement(
              outputIndex,
              pending.sourceOrdinal,
              pending.sourceDigest,
              pending.rule.name,
              pending.rule.version,
              pending.rule.classification,
              pipelineRules
            )
          }.toVector
          val outputIndicesBySource = outputs.groupBy(_.sourceOrdinal).map { case (ordinal, sourceOutputs) =>
            ordinal -> sourceOutputs.map(_.outputIndex).toVector
          }
          val sources = lineageInputs.get.map { input =>
            RewriteLineage.SourceStatement(
              input.ordinal,
              input.digest,
              input.kind,
              input.rule.name,
              input.rule.version,
              input.rule.classification,
              outputIndicesBySource.getOrElse(input.ordinal, Seq.empty)
            )
          }
          RewrittenRefresh(
            finalStatements,
            Some(
              RewriteLineage.Snapshot(
                lineageEvidence.get._1,
                lineageEvidence.get._2,
                lineageEvidence.get._3,
                sources,
                outputs
              )
            ),
            hasRunningWindowProgram,
            aggregateInputPath
          )
      }
    } finally {
      activeQualifiedNames.set(prior)
      activeCurrentRelations.set(priorCurrent)
      activeSnapshotPins.set(priorPins)
      activePinnedPaths.set(priorPaths)
    }
  }

  private final case class LineageRule(
      name: String,
      version: String,
      classification: RewriteLineage.Classification
  )
  private final case class SourceInput(
      statement: String,
      ordinal: Int,
      digest: String,
      kind: String,
      rule: LineageRule
  )
  private final case class PendingOutput(sourceOrdinal: Int, sourceDigest: String, rule: LineageRule)

  // Rule names and versions are stable lineage identifiers; a behavior change
  // that changes a rule's meaning must introduce a new version.
  private def lineageRule(kind: StatementKind): LineageRule = {
    val name = kind match {
      case StatementKind.InProgressFlag               => "suppress-in-progress-flag"
      case StatementKind.ViewDeltaInsert              => "view-delta-insert"
      case StatementKind.ViewDeltaCompanion           => "view-delta-companion-insert"
      case StatementKind.MvMerge                      => "mv-merge"
      case StatementKind.SimpleProjectionDataInsert   => "simple-projection-data-insert"
      case StatementKind.ScalarUpdate                 => "scalar-update"
      case StatementKind.ScalarDeleteMv               => "scalar-delete-mv"
      case StatementKind.ScalarFullRecomputeInsert    => "scalar-full-recompute-insert"
      case StatementKind.GroupRecomputeAffectedCreate => "group-recompute-affected-create"
      case StatementKind.GroupRecomputeAffectedInsert => "group-recompute-affected-insert"
      case StatementKind.GroupRecomputeAffectedDrop   => "group-recompute-affected-drop"
      case StatementKind.NativeRefreshStageCreate     => "native-refresh-stage-create"
      case StatementKind.NativeRefreshStageDrop       => "native-refresh-stage-drop"
      case StatementKind.NativeRefreshStageInsert     => "native-refresh-stage-insert"
      case StatementKind.GroupRecomputeRowsCreate     => "group-recompute-rows-create"
      case StatementKind.GroupRecomputeRowsInsert     => "group-recompute-rows-insert"
      case StatementKind.GroupRecomputeRowsDrop       => "group-recompute-rows-drop"
      case StatementKind.CurrentSnapshotCreate        => "current-snapshot-create"
      case StatementKind.CurrentSnapshotDrop          => "current-snapshot-drop"
      case StatementKind.OldSnapshotCreate            => "old-snapshot-create"
      case StatementKind.NewSnapshotCreate            => "new-snapshot-create"
      case StatementKind.SnapshotDataInsert           => "snapshot-data-insert"
      case StatementKind.SnapshotDrop                 => "snapshot-drop"
      case StatementKind.PartitionScopedDelete        => "partition-scoped-delete"
      case StatementKind.PartitionScopedInsert        => "partition-scoped-insert"
      case StatementKind.RunningWindowTempCreate      => "running-window-temp-create"
      case StatementKind.RunningWindowFastInsert      => "running-window-fast-insert"
      case StatementKind.RunningWindowCascadeInsert   => "running-window-cascade-insert"
      case StatementKind.RunningWindowTempDrop        => "running-window-temp-drop"
      case StatementKind.Cleanup                      => "suppress-cleanup"
      case StatementKind.Unknown                      => "unknown-statement"
    }
    val classification = kind match {
      case StatementKind.GroupRecomputeAffectedCreate | StatementKind.GroupRecomputeAffectedDrop |
          StatementKind.GroupRecomputeRowsCreate | StatementKind.GroupRecomputeRowsDrop |
          StatementKind.NativeRefreshStageCreate | StatementKind.NativeRefreshStageDrop |
          StatementKind.CurrentSnapshotCreate | StatementKind.CurrentSnapshotDrop | StatementKind.OldSnapshotCreate |
          StatementKind.NewSnapshotCreate | StatementKind.SnapshotDrop | StatementKind.RunningWindowTempCreate |
          StatementKind.RunningWindowTempDrop =>
        RewriteLineage.ExecutorHelper
      case _ => RewriteLineage.Unknown
    }
    val version = if (kind == StatementKind.ViewDeltaCompanion) "2" else "1"
    LineageRule(name, version, classification)
  }

  /** Lower the native affected-key snapshot and its signed publication together.
    * The MERGE input has its own path so publishing the cascade cannot change
    * the affected keys. Both signed sides read those keys, and the negative side
    * reads the backing table at its pre-refresh Delta version.
    */
  private case class AffectedGroupCascade(inputPath: String, statements: Map[String, Seq[String]])

  private def affectedGroupCascade(
      stmts: Seq[String],
      view: String,
      outputPath: String,
      mvName: TableIdentifier,
      mvLocation: String,
      mvVersion: Option[Long]
  ): Option[AffectedGroupCascade] = {
    val viewName       = java.util.regex.Pattern.quote(view)
    val affectedCreate = s"(?is)CREATE\\s+(?:TEMP\\s+)?TABLE\\s+(openivm_old_affected_$viewName)\\s+AS\\s+(.+)".r
    val snapshotCreate = s"(?is)CREATE\\s+(?:TEMP\\s+)?TABLE\\s+(openivm_old_snapshot_$viewName)\\s+AS\\s+(.+)".r
    stmts.zipWithIndex.collectFirst { case (affectedStmt @ affectedCreate(affected, keys), affectedIdx) =>
      val delta   = s"openivm_delta_$viewName"
      val publish = columnListInsertPattern(delta)
      val reset   = s"(?is)DELETE\\s+FROM\\s+$delta\\s+WHERE\\s+1\\s*=\\s*1(?:\\s+AND\\s+.+)?".r
      val program = for {
        snapshotStmt <- stmts.drop(affectedIdx + 1).find(s => snapshotCreate.pattern.matcher(s).matches())
        snapshotCreate(snapshot, oldRows) <- Some(snapshotStmt)
        resetIdx            <- stmts.indices.drop(affectedIdx + 2).find(i => reset.pattern.matcher(stmts(i)).matches())
        negativeStmt        <- stmts.lift(resetIdx + 1)
        (columns, negative) <- matchColumnListInsert(negativeStmt, maskSqlComments(negativeStmt), publish)
        positiveStmt        <- stmts.lift(resetIdx + 2)
        (newColumns, positive) <- matchColumnListInsert(positiveStmt, maskSqlComments(positiveStmt), publish)
        if columns == newColumns && negative.contains(snapshot) && positive.contains(affected)
      } yield {
        val inputPath = s"$outputPath-input"
        val input     = s"delta.`${inputPath.replace("`", "``")}`"
        // Dry compilation has no live MV version. Execution supplies the version
        // captured before applying the refresh.
        val oldVersion = mvVersion.fold("")(v => s" VERSION AS OF $v")
        val oldMv      = s"delta.`${mvLocation.replace("`", "``")}`$oldVersion"
        val deltaRef   = s"(?i)\\b$delta\\b".r
        val dataRef    = s"(?i)\\bopenivm_data_$viewName\\b".r
        val rewrittenKeys =
          deltaRef.replaceAllIn(stripTimestampPredicate(keys), java.util.regex.Matcher.quoteReplacement(input))
        val rewrittenOld = dataRef.replaceAllIn(oldRows, java.util.regex.Matcher.quoteReplacement(oldMv))
        val rewrittenNew =
          dataRef.replaceAllIn(positive, java.util.regex.Matcher.quoteReplacement(backtickMvName(mvName)))
        val publication =
          s"""CREATE OR REPLACE TABLE delta.`${outputPath.replace("`", "``")}` USING DELTA AS
             |WITH $affected AS ($rewrittenKeys),
             |     $snapshot AS ($rewrittenOld),
             |     openivm_signed (${columns.mkString(", ")}) AS (
             |       $negative
             |       UNION ALL $rewrittenNew
             |     )
             |SELECT * FROM openivm_signed""".stripMargin
        val drops =
          s"(?i)DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?(?:${java.util.regex.Pattern.quote(affected)}|${java.util.regex.Pattern
              .quote(snapshot)})".r
        val skipped = Seq(affectedStmt, snapshotStmt, stmts(resetIdx), negativeStmt) ++
          stmts.filter(s => drops.pattern.matcher(s).matches())
        AffectedGroupCascade(inputPath, skipped.map(_ -> Seq.empty[String]).toMap + (positiveStmt -> Seq(publication)))
      }
      program.getOrElse(throw new IllegalStateException(s"Incomplete affected-group cascade for '$view'"))
    }
  }

  // ── Statement classification ─────────────────────────────────────────────

  private sealed trait StatementKind
  private object StatementKind {
    case object InProgressFlag  extends StatementKind
    case object ViewDeltaInsert extends StatementKind

    /** AGGREGATE_GROUP / AGGREGATE_HAVING **retract companion** that openivm
      * emits when `force_view_delta_cascade=true` (or when a downstream
      * MV is registered in native mode). Shape:
      *
      *   INSERT INTO openivm_delta_<view> (cols)
      *   SELECT d.<key>, 0, …, 0, -1
      *   FROM   openivm_delta_<view> d
      *   WHERE  d.openivm_multiplicity > 0
      *     AND  d.openivm_timestamp > '…'::TIMESTAMP
      *     AND  EXISTS (SELECT 1 FROM openivm_data_<view> m
      *                  WHERE d.<key> IS NOT DISTINCT FROM m.<key>);
      *
      * Rewrite: APPEND retract rows to the view-delta path (the upstream
      * already CTAS'd it). Replace `openivm_delta_<view>` with
      * `delta.\`<viewDeltaPath>\`` and `openivm_data_<view>` with the MV
      * Spark identifier. The view-delta stays additive per-group state even
      * with this companion, so consumers of an AGGREGATE_GROUP source receive
      * the exact row changes of its table instead (see `publicAggregateCascade`
      * in `MaterializedViewCommands`). */
    case object ViewDeltaCompanion extends StatementKind

    case object MvMerge extends StatementKind

    /** SIMPLE_PROJECTION Statement C: `INSERT INTO openivm_data_<view> SELECT … FROM openivm_delta_<view>, generate_series(…)` */
    case object SimpleProjectionDataInsert extends StatementKind

    /** SIMPLE_AGGREGATE Statements C/D/E: any `UPDATE openivm_data_<view> SET …` form,
      * including the CTE-prefixed incremental-sum update, the hidden-column recompute,
      * and the null-reset for an empty source. */
    case object ScalarUpdate extends StatementKind

    /** SIMPLE_AGGREGATE full-recompute for non-additive aggregates (MIN/MAX):
      * `DELETE FROM openivm_data_<view>` — clears the MV before re-insert. */
    case object ScalarDeleteMv extends StatementKind

    /** SIMPLE_AGGREGATE full-recompute for non-additive aggregates (MIN/MAX):
      * `INSERT INTO openivm_data_<view> WITH scan_0 … SELECT … FROM memory.main.<src>`
      * — re-inserts by querying the live source table (not the delta); identified by
      * the presence of `memory.main.` which distinguishes it from SIMPLE_PROJECTION. */
    case object ScalarFullRecomputeInsert extends StatementKind

    /** GROUP_RECOMPUTE (type 6) Statement B: materialise the set of affected group keys
      * as a TEMP VIEW.  openivm emits this as
      *   `CREATE OR REPLACE TEMP TABLE openivm_affected_<view> AS
      *      SELECT DISTINCT <keys> FROM (<delta-substituted view query>);`
      * which is rewritten to `CREATE OR REPLACE TEMPORARY VIEW openivm_affected_<view>`
      * with DuckDB-isms (`SELECT * EXCLUDE`, `memory.main.<src>`, timestamp predicate)
      * normalised for Spark. */
    case object GroupRecomputeAffectedCreate extends StatementKind

    /** GROUP_RECOMPUTE (type 6) Statement E: drop the affected-keys scratch object.
      * `DROP TABLE IF EXISTS openivm_affected_<view>` → `DROP VIEW IF EXISTS …`. */
    case object GroupRecomputeAffectedInsert extends StatementKind
    case object GroupRecomputeAffectedDrop   extends StatementKind

    /** DuckDB's indexed GROUP_RECOMPUTE path materialises surviving affected
      * rows, conditionally deletes stale rows, and applies `INSERT OR REPLACE`.
      * Spark has no corresponding DuckDB unique-index restriction, so it
      * rewrites the program to delete every affected group and insert this
      * materialised recompute result.
      */
    case object GroupRecomputeRowsCreate extends StatementKind
    case object GroupRecomputeRowsInsert extends StatementKind
    case object GroupRecomputeRowsDrop   extends StatementKind
    case object NativeRefreshStageCreate extends StatementKind
    case object NativeRefreshStageDrop   extends StatementKind

    /** `INSERT INTO openivm_data_<view>` that reads a named native refresh stage,
      * e.g. GROUP_RECOMPUTE re-inserting the current rows of its affected groups.
      */
    case object NativeRefreshStageInsert extends StatementKind

    /** Current-diff recompute snapshot of the full post-refresh query result.
      *
      * OpenIVM emits `openivm_current_<view>` before `openivm_affected_<view>`
      * for current-diff GROUP_RECOMPUTE plans such as HAVING CTEs.
      */
    case object CurrentSnapshotCreate extends StatementKind
    case object CurrentSnapshotDrop   extends StatementKind

    /** Recompute-cascade snapshot of the PRE-refresh MV rows.
      *
      * When openivm `4471f4e929fd3b21ac55ea0c47249d4716853c98` is enabled
      * and CompileFacts has `force_view_delta_cascade=true` (which
      * openivm-spark always sets), both WINDOW_PARTITION and
      * GROUP_RECOMPUTE emit
      * `CREATE OR REPLACE TEMP TABLE openivm_old_<view> AS SELECT … FROM openivm_data_<view> …`.
      * Spark must keep this pinned to the pre-refresh MV contents, so we rewrite
      * it to a TEMPORARY VIEW over `delta.<mvLocation> VERSION AS OF <pre-refresh-version>`.
      */
    case object OldSnapshotCreate extends StatementKind

    /** Recompute-cascade snapshot of the POST-refresh rows to be inserted into
      * the MV and the downstream view-delta.
      *
      * Rewritten to `CREATE OR REPLACE TEMPORARY VIEW openivm_new_<view> AS …`;
      * unlike `openivm_old_<view>`, this query reads only stable source staging / live
      * source tables during the refresh, so a temp view is sufficient.
      */
    case object NewSnapshotCreate extends StatementKind

    /** Recompute-cascade data-table INSERT fed by `openivm_new_<view>`.
      *
      * Shape (WINDOW_PARTITION / GROUP_RECOMPUTE with the new pragma enabled):
      * `INSERT INTO openivm_data_<view> SELECT * FROM openivm_new_<view>`.
      */
    case object SnapshotDataInsert extends StatementKind

    /** Drop the pragma-gated recompute snapshot scratch objects:
      * `DROP TABLE IF EXISTS openivm_old_<view>` / `openivm_new_<view>`.
      * They are rewritten to `DROP VIEW IF EXISTS` because Spark materialises
      * them as TEMPORARY VIEWs.
      */
    case object SnapshotDrop extends StatementKind

    /** WINDOW_PARTITION (type 5) DELETE: `DELETE FROM openivm_data_<view> WHERE
      * <part_col> IN (SELECT DISTINCT <src_col> FROM openivm_delta_<src> WHERE
      * openivm_timestamp > '<ts>'::TIMESTAMP)`, with one `IN (SELECT …)` clause
      * per partition column OR-joined together (see openivm
      * `refresh_compiler_aux.cpp:265-291`).  Delta Lake does NOT support
      * `IN (subquery)` in `DELETE`, so we rewrite each clause as a `MERGE INTO
      * <mv> AS v USING (<subquery>) AS d ON v.<col> <=> d.<col> WHEN MATCHED
      * THEN DELETE` and emit one MERGE per clause.  Running the per-clause
      * MERGEs in sequence is semantically equivalent to the original OR-joined
      * DELETE: any row matching ANY clause is deleted. */
    case object PartitionScopedDelete extends StatementKind

    /** WINDOW_PARTITION (type 5) INSERT: `INSERT INTO openivm_data_<view>
      * SELECT * FROM (<view_body referencing memory.main.<src>>) openivm_recompute
      * WHERE <part_col> IN (SELECT DISTINCT <src_col> FROM openivm_delta_<src>
      * WHERE openivm_timestamp > '<ts>'::TIMESTAMP)`.  Spark / Delta DO support
      * `IN (subquery)` in `INSERT … SELECT … WHERE`, so we keep the original
      * shape: substitute `openivm_data_<view>` → MV name, rewrite
      * `memory.main.<x>` → `` `<x>` ``, and strip the inner timestamp filter
      * (the Spark staging delta temp view already restricts visible rows). */
    case object PartitionScopedInsert      extends StatementKind
    case object RunningWindowTempCreate    extends StatementKind
    case object RunningWindowFastInsert    extends StatementKind
    case object RunningWindowCascadeInsert extends StatementKind
    case object RunningWindowTempDrop      extends StatementKind
    case object Cleanup                    extends StatementKind
    case object Unknown                    extends StatementKind
  }

  private val stageCreatePrefix = """(?i)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+)?TABLE\b""".r
  private val stageCreate       = (stageCreatePrefix.regex + """\s+(\w+)\s+AS\b""").r
  private val stageDrop         = """(?i)^DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(\w+)$""".r

  private def classify(stmt: String, viewLogicalName: String): StatementKind = {
    val upper                               = stmt.toUpperCase.trim
    lazy val createdStage                   = stageCreate.findFirstMatchIn(upper).map(_.group(1))
    def createsStage(name: String): Boolean = createdStage.contains(name)
    lazy val droppedStage                   = stageDrop.findFirstMatchIn(upper).map(_.group(1))
    def dropsStage(name: String): Boolean   = droppedStage.contains(name)
    val affectedKeysName                    = s"OPENIVM_AFFECTED_${viewLogicalName.toUpperCase}"
    val recomputeRowsName                   = s"OPENIVM_RECOMPUTE_${viewLogicalName.toUpperCase}"
    val currentName                         = s"OPENIVM_CURRENT_${viewLogicalName.toUpperCase}"
    val oldSnapshotName                     = s"OPENIVM_OLD_${viewLogicalName.toUpperCase}"
    val newSnapshotName                     = s"OPENIVM_NEW_${viewLogicalName.toUpperCase}"
    val runTempPrefix                       = "OPENIVM_RUN_"
    val runTempViewSuffix                   = s"_${viewLogicalName.toUpperCase}"
    val runResultName                       = s"OPENIVM_RUN_RESULT_${viewLogicalName.toUpperCase}"
    val compactName                         = s"OPENIVM_OLD_COMPACT_${viewLogicalName.toUpperCase}"
    // openivm-side compact_delta_view cleanup statements:
    //   1. CREATE TEMP TABLE openivm_old_compact_<view> AS SELECT ... FROM openivm_delta_<view> GROUP BY ...
    //   2. DELETE FROM openivm_delta_<view> WHERE ...
    //   3. INSERT INTO openivm_delta_<view> SELECT ... FROM openivm_old_compact_<view>
    //   4. DROP TABLE openivm_old_compact_<view>
    // These collapse the duck-side delta table after the MERGE; the Spark side
    // already writes each refresh's view-delta to a fresh `viewDeltaPath`, so
    // none of them are relevant — drop unconditionally.
    if (upper.contains(compactName)) {
      return StatementKind.Cleanup
    }
    if (upper.startsWith("UPDATE OPENIVM_VIEWS")) {
      StatementKind.InProgressFlag
    } else if (
      upper.startsWith(s"CREATE OR REPLACE TEMP TABLE $runTempPrefix") && upper.contains(s"$runTempViewSuffix AS")
    ) {
      StatementKind.RunningWindowTempCreate
    } else if (NativeRefreshStageCreate.pattern.matcher(stmt).matches()) {
      StatementKind.NativeRefreshStageCreate
    } else if (NativeRefreshStageDrop.pattern.matcher(stmt).matches()) {
      StatementKind.NativeRefreshStageDrop
    } else if (createsStage(affectedKeysName)) {
      // GROUP_RECOMPUTE Statement B: TEMP TABLE materialising affected group keys.
      StatementKind.GroupRecomputeAffectedCreate
    } else if (createsStage(recomputeRowsName)) {
      StatementKind.GroupRecomputeRowsCreate
    } else if (createsStage(currentName)) {
      StatementKind.CurrentSnapshotCreate
    } else if (createsStage(oldSnapshotName)) {
      StatementKind.OldSnapshotCreate
    } else if (createsStage(newSnapshotName)) {
      StatementKind.NewSnapshotCreate
    } else if (upper.startsWith(s"DROP TABLE IF EXISTS $runTempPrefix") && upper.contains(runTempViewSuffix)) {
      StatementKind.RunningWindowTempDrop
    } else if (dropsStage(affectedKeysName)) {
      // GROUP_RECOMPUTE Statement E: cleanup of the affected-keys scratch object.
      StatementKind.GroupRecomputeAffectedDrop
    } else if (dropsStage(recomputeRowsName)) {
      StatementKind.GroupRecomputeRowsDrop
    } else if (dropsStage(currentName)) {
      StatementKind.CurrentSnapshotDrop
    } else if (dropsStage(oldSnapshotName) || dropsStage(newSnapshotName)) {
      StatementKind.SnapshotDrop
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DELTA_${viewLogicalName.toUpperCase}") &&
      (upper.contains("OPENIVM_RUN_FAST_") || upper.contains(s"FROM $runResultName"))
    ) {
      // WINDOW running-suffix fast-path cascade delta: an APPEND of the
      // suffix-appended rows (multiplicity +1) into openivm_delta_<view>, whose
      // SELECT reads either the cached run_result or the legacy fast/state views. The
      // fallback cascade (openivm_old/openivm_new signed-multiset) is emitted
      // FIRST and CTAS-creates the view-delta path (ViewDeltaInsert); this
      // statement appends to it.
      StatementKind.RunningWindowCascadeInsert
    } else if (upper.contains(s"INSERT INTO OPENIVM_DELTA_${viewLogicalName.toUpperCase}")) {
      // Distinguish the AGGREGATE_GROUP retract companion (refresh_sql.cpp:620,
      // emitted when `force_view_delta_cascade=true`) from the main
      // view-delta CTAS.  Both target `openivm_delta_<view>`.  The companion is
      // an APPEND of synthesized retract rows; its SELECT body references the
      // delta-view itself in the FROM clause (`FROM openivm_delta_<view> d
      // WHERE d.openivm_multiplicity > 0 AND EXISTS (… openivm_data_<view> …)`).
      // The main delta-query never reads back from openivm_delta_<view>.
      val deltaSelf = s"openivm_delta_${viewLogicalName}".toUpperCase
      val insertIdx = upper.indexOf(s"INSERT INTO OPENIVM_DELTA_${viewLogicalName.toUpperCase}")
      val tail      = if (insertIdx >= 0) upper.substring(insertIdx) else upper
      // First-occurrence is the INSERT keyword itself; check if the table is
      // referenced AGAIN after the column list — that indicates a self-join
      // companion shape rather than a delta-query CTAS.
      val nextOccurrence = tail.indexOf(deltaSelf, deltaSelf.length)
      if (nextOccurrence > 0) StatementKind.ViewDeltaCompanion
      else StatementKind.ViewDeltaInsert
    } else if (upper.contains(s"MERGE INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}")) {
      StatementKind.MvMerge
    } else if (
      upper.contains(s"INSERT OR REPLACE INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      upper.contains(recomputeRowsName)
    ) {
      StatementKind.GroupRecomputeRowsInsert
    } else if (
      upper.startsWith(s"DELETE FROM OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      containsInSubquery(upper)
    ) {
      // WINDOW_PARTITION (type 5) DELETE: `DELETE FROM openivm_data_<v> WHERE <part>
      // IN (SELECT DISTINCT <part> FROM openivm_delta_<src> WHERE …)`.  Delta does
      // not support `IN (subquery)` in DELETE; rewriter emits one MERGE per IN clause.
      // The `IN (SELECT` marker distinguishes this from the MIN/MAX bare DELETE
      // (handled by ScalarDeleteMv) and from GROUP_RECOMPUTE / AGGREGATE_GROUP+minmax
      // DELETEs (both use `WHERE EXISTS`, not `WHERE IN`).
      StatementKind.PartitionScopedDelete
    } else if (upper.contains(s"DELETE FROM OPENIVM_DATA_${viewLogicalName.toUpperCase}")) {
      StatementKind.ScalarDeleteMv
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      (upper.contains(s"FROM $newSnapshotName") || upper.contains(s"FROM $currentName)"))
    ) {
      StatementKind.SnapshotDataInsert
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      NativeRefreshStageUse.findFirstIn(stmt).isDefined
    ) {
      // The SIMPLE_PROJECTION fallback below drops statements without a delta-fed
      // column list, which would silently lose these rows.
      StatementKind.NativeRefreshStageInsert
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      (upper.contains(" OPENIVM_RUN_FAST_") || upper.contains(s"FROM $runResultName"))
    ) {
      StatementKind.RunningWindowFastInsert
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      upper.contains("AS OPENIVM_TGT") &&
      nativeReadPattern(affectedKeysName).findFirstIn(stmt).isDefined
    ) {
      // Affected-key replacement reads the recompute query, not the downstream delta.
      StatementKind.GroupRecomputeAffectedInsert
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      upper.contains("OPENIVM_RECOMPUTE") &&
      containsInSubquery(upper)
    ) {
      // WINDOW_PARTITION (type 5) INSERT: `INSERT INTO openivm_data_<v> SELECT * FROM
      // (<view body referencing memory.main.<src>>) openivm_recompute WHERE <part> IN
      // (SELECT DISTINCT <part> FROM openivm_delta_<src> WHERE …)`.  The `openivm_recompute`
      // alias is openivm's marker for `BuildDeleteInsertRefreshSQL` output
      // (refresh_helpers.cpp:178-184); together with an `IN (SELECT …)` clause it
      // identifies the WINDOW_PARTITION INSERT (vs the MIN/MAX full-recompute INSERT,
      // which has neither marker).
      StatementKind.PartitionScopedInsert
    } else if (
      upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}") &&
      MemoryMainRefs.containsReference(stmt)
    ) {
      // Full-recompute INSERT for non-additive aggregates (MIN/MAX) and GROUP_RECOMPUTE
      // statement D: reads from live source. The presence of `memory.main.` distinguishes
      // it from the SIMPLE_PROJECTION delta-fed INSERT.
      StatementKind.ScalarFullRecomputeInsert
    } else if (upper.contains(s"INSERT INTO OPENIVM_DATA_${viewLogicalName.toUpperCase}")) {
      StatementKind.SimpleProjectionDataInsert
    } else if (upper.contains(s"UPDATE OPENIVM_DATA_${viewLogicalName.toUpperCase}")) {
      StatementKind.ScalarUpdate
    } else if (upper.startsWith(s"DELETE FROM OPENIVM_DATA_${viewLogicalName.toUpperCase}")) {
      StatementKind.ScalarDeleteMv
    } else if (upper.startsWith("DELETE FROM") || upper.startsWith("UPDATE ")) {
      StatementKind.Cleanup
    } else {
      StatementKind.Unknown
    }
  }

  // ── Statement B rewrite (view-delta INSERT → CTAS) ───────────────────────

  private def rewriteViewDeltaInsert(
      stmt: String,
      viewLogicalName: String,
      viewDeltaPath: String,
      deltaShape: Map[String, DeltaShape],
      semiJoinPruneEnabled: Boolean,
      fkTermPruneEnabled: Boolean,
      fkRelations: Seq[ForeignKeyRelation],
      sourceSnapshotVersions: Map[String, Long],
      advancingPinnedSources: Set[String],
      sourceSnapshotRelations: Map[String, String],
      caseSensitive: Boolean
  ): String = {
    var s = stmt
    s = pruneUnchangedDeltaUnionTerms(s, deltaShape)
    s = pruneFkRedundantDeltaUnionTerms(s, deltaShape, semiJoinPruneEnabled && fkTermPruneEnabled, fkRelations)
    s = semiJoinPruneFullSourceCtes(s, deltaShape, semiJoinPruneEnabled)
    s = deduplicateCteColumnAliases(s, caseSensitive)
    s = NestedDistinctMembership.rewrite(s)
    s = NestedGroupChanges.rewrite(s)
    s = stripTimestampPredicate(s)
    s = rewriteRegularOldStateUnions(s, sourceSnapshotVersions, advancingPinnedSources, sourceSnapshotRelations)
    s = rewriteMemoryMainPrefix(s)
    s = rewriteInsertToCtas(s, viewLogicalName, viewDeltaPath, caseSensitive)
    s = rewriteInsertNoColumnListToCtas(s, viewLogicalName, viewDeltaPath)
    s
  }

  private[common] case class ParsedCte(
      name: String,
      columns: String,
      bodyStart: Int,
      bodyEnd: Int,
      body: String,
      start: Int
  )

  final case class RegularNtermKeyRequest(sourceShortName: String, outputColumn: String, castType: Option[String])

  private case class RegularNtermPruneSite(
      cteName: String,
      targetExpression: String,
      request: RegularNtermKeyRequest
  )

  /** Replace OpenIVM's regular N-term old-state reconstruction
    *
    *   current rows with weight +1 UNION ALL source delta with negated weight
    *
    * with a direct read of the source's pre-refresh Delta snapshot. The pass
    * deliberately recognizes only the canonical CTE graph emitted by
    * `CreateRegularOldNode`: a current scan followed by a literal-one
    * projection, paired with a single-source negated delta chain. Unknown or
    * projection-wrapped shapes are left untouched.
    */
  private[common] def rewriteRegularOldStateUnions(
      sql: String,
      sourceSnapshotVersions: Map[String, Long],
      advancingPinnedSources: Set[String] = Set.empty,
      sourceSnapshotRelations: Map[String, String] = Map.empty
  ): String = {
    if (sourceSnapshotVersions.isEmpty) return sql

    val ctes = parseLeadingCtes(sql)
    if (ctes.isEmpty) return sql
    val byName = ctes.map(c => c.name.toLowerCase -> c).toMap
    // A normally pinned source is frozen and keeps its pin via
    // rewriteMemoryMainPrefix. An explicit source-version advancement is the
    // exception: live reads use the target pin, while this old-state rewrite
    // must read the supplied pre-advance version — bound to the source's
    // VERIFIED physical Delta path (see oldStateSourceRelation), so an alias
    // rebind after the verified ADVANCE request cannot move this data-moving
    // read onto a different table's old version.
    val pinnedShortNames    = activeSnapshotPins.get().keySet.map(_.toLowerCase)
    val advancingShortNames = advancingPinnedSources.map(shortTableName).map(_.toLowerCase)
    val versionsByShort = sourceSnapshotVersions.collect {
      case (table, version)
          if !pinnedShortNames.contains(shortTableName(table).toLowerCase) ||
            advancingShortNames.contains(shortTableName(table).toLowerCase) =>
        shortTableName(table).toLowerCase -> version
    }
    if (versionsByShort.isEmpty) return sql
    val relationsByShort = sourceSnapshotRelations.map { case (source, relation) =>
      shortTableName(source).toLowerCase -> relation
    }

    def singleDependency(body: String): Option[String] = {
      val refs = "(?is)\\b(?:FROM|JOIN)\\s+`?([A-Za-z][A-Za-z0-9_]*)`?".r
        .findAllMatchIn(body)
        .map(_.group(1).toLowerCase)
        .filter(byName.contains)
        .toVector
        .distinct
      if (refs.size == 1) refs.headOption else None
    }

    def terminalScan(cteName: String, seen: Set[String] = Set.empty): Option[(String, String)] = {
      if (seen(cteName)) return None
      byName.get(cteName).flatMap { cte =>
        // The native compiler normalizes internal delta references to bare
        // names. The source/delta identity check below still guards the fold.
        val scan =
          "(?is)^\\s*SELECT\\s+(.+?)\\s+FROM\\s+(?:`?memory`?\\s*\\.\\s*`?main`?\\s*\\.\\s*)?`?(openivm_delta_[A-Za-z0-9_]+)`?\\s*$".r
        cte.body match {
          case scan(columns, table) => Some(table -> columns.trim)
          case _                    => singleDependency(cte.body).flatMap(terminalScan(_, seen + cteName))
        }
      }
    }

    def directSourceScan(cte: ParsedCte): Option[(String, String)] =
      singleDependency(cte.body).flatMap { dependency =>
        byName.get(dependency).flatMap { scanCte =>
          val scan =
            "(?is)^\\s*SELECT\\s+(.+?)\\s+FROM\\s+`?memory`?\\s*\\.\\s*`?main`?\\s*\\.\\s*`?([A-Za-z0-9_]+)`?\\s*$".r
          scanCte.body match {
            case scan(columns, table) => Some(table -> columns.trim)
            case _                    => None
          }
        }
      }

    val union =
      "(?is)^\\s*SELECT\\s+\\*\\s+FROM\\s+`?([A-Za-z][A-Za-z0-9_]*)`?\\s+UNION\\s+ALL\\s+SELECT\\s+\\*\\s+FROM\\s+`?([A-Za-z][A-Za-z0-9_]*)`?\\s*$".r
    val replacements = ctes.flatMap { cte =>
      cte.body match {
        case union(currentProjectionName, negatedDeltaName) =>
          val currentProjection = byName.get(currentProjectionName.toLowerCase)
          val negatedDelta      = byName.get(negatedDeltaName.toLowerCase)
          val literalOne = currentProjection.exists(c =>
            "(?is)^\\s*SELECT\\s+.+,\\s*(?:CAST\\s*\\(\\s*)?1(?:\\s+AS\\s+INTEGER\\s*\\))?\\s+FROM\\s+.+$".r
              .findFirstIn(c.body)
              .nonEmpty
          )
          val negatesMultiplicity = negatedDelta.exists(_.body.matches("(?is).*\\(\\s*-1\\s*\\*.+"))
          val currentScan         = currentProjection.flatMap(directSourceScan)
          val deltaScan           = terminalScan(negatedDeltaName.toLowerCase)

          (literalOne, negatesMultiplicity, currentScan, deltaScan) match {
            case (true, true, Some((source, columns)), Some((deltaSource, _)))
                if deltaSource.equalsIgnoreCase(s"openivm_delta_$source") =>
              versionsByShort.get(source.toLowerCase).map { version =>
                val relation =
                  if (pinnedShortNames.contains(source.toLowerCase))
                    s"${oldStateSourceRelation(source)} VERSION AS OF $version"
                  else
                    relationsByShort.getOrElse(
                      source.toLowerCase,
                      s"${oldStateSourceRelation(source)} VERSION AS OF $version"
                    )
                val body = s"SELECT $columns, CAST(1 AS INT) FROM $relation"
                (cte.bodyStart, cte.bodyEnd, body)
              }
            case _ => None
          }
        case _ => None
      }
    }

    replaceSqlRanges(sql, replacements)
  }

  /** The relation reference the old-state (pre-refresh / pre-advance) read of
    * `source` must use.
    *
    *   - A snapshot-PINNED source (only an ADVANCING one reaches this pass — a
    *     normally pinned source is frozen and excluded) is a DATA-MOVING read
    *     whose alias could rebind after the verified ADVANCE request, so it binds
    *     to the VERIFIED physical Delta path (``delta.`<path>``) exactly like its
    *     live read — the pre-advance VERSION is reattached by the caller. A
    *     pinned source with no verified path is a hard
    *     [[PinnedSourcePathMissingException]] (fail-closed).
    *   - An UNPINNED incrementally-maintained source keeps its logical
    *     backtick-qualified name (no pin/verified identity exists for it).
    */
  private def oldStateSourceRelation(source: String): String =
    pinnedPathFor(source, activePinnedPaths.get()) match {
      case Some(path) =>
        val escaped = path.replace("`", "``")
        s"delta.`$escaped`"
      case None =>
        if (snapshotPinFor(source, activeSnapshotPins.get()).isDefined)
          throw new PinnedSourcePathMissingException(
            s"snapshot-pinned source '$source' has no verified Delta path; refusing to emit a " +
              s"logical-name old-state read for the incremental refresh program"
          )
        else
          activeQualifiedNames
            .get()
            .collectFirst { case (short, name) if short.equalsIgnoreCase(source) => name }
            .getOrElse(source)
            .split("\\.")
            .map(part => s"`${part.replace("`", "``")}`")
            .mkString(".")
    }

  // Consolidating signed source rows is optional: downstream operators consume their weights.
  // Leave them separate when Spark cannot group the source value (including nested MAPs).
  private def withoutUnorderableConsolidation(
      sql: String,
      unsupported: Map[String, Set[String]],
      caseSensitive: Boolean
  ): String = {
    if (unsupported.isEmpty) return sql
    def norm(name: String): String = if (caseSensitive) name else name.toLowerCase(java.util.Locale.ROOT)
    def bare(expr: Expression): Expression = expr match {
      case a: Alias           => a.child
      case a: UnresolvedAlias => a.child
      case other              => other
    }
    def relation(plan: LogicalPlan): Option[String] = plan match {
      case r: UnresolvedRelation if r.multipartIdentifier.size == 1 => Some(norm(r.multipartIdentifier.head))
      case f: Filter                                                => relation(f.child)
      case _                                                        => None
    }
    type Origins = Map[String, (String, String)]
    val inputs  = unsupported.map { case (source, columns) => norm(source) -> columns.map(norm) }
    val origins = scala.collection.mutable.Map.empty[String, Origins]
    val replacements = parseLeadingCtes(sql).flatMap { cte =>
      val parsed = Try(CatalystSqlParser.parsePlan(cte.body)).toOption
      val shape = parsed.flatMap {
        case p: Project   => relation(p.child).map(_ -> p.projectList)
        case a: Aggregate => relation(a.child).map(_ -> a.aggregateExpressions)
        case _            => None
      }
      shape.flatMap { case (source, expressions) =>
        def origin(expr: Expression): Option[(String, String)] = bare(expr) match {
          case a: UnresolvedAttribute =>
            val column = norm(a.nameParts.head)
            val found = origins.get(source).flatMap(_.get(column)).orElse {
              deltaSourceShortName(source).filter(s => inputs.contains(norm(s))).map(s => norm(s) -> column)
            }
            found.filter { case (input, name) => a.nameParts.size == 1 || inputs(input)(name) }
          case other =>
            other.children.flatMap(origin).find { case (input, name) => inputs(input)(name) }
        }
        val columns = parsedCteColumns(cte).map(norm)
        if (columns.size != expressions.size || columns.distinct.size != columns.size) None
        else {
          origins(norm(cte.name)) = columns
            .zip(expressions)
            .flatMap { case (name, expr) =>
              origin(expr).map(name -> _)
            }
            .toMap
          parsed.collect { case a: Aggregate => a }.flatMap { aggregate =>
            val keys = expressions.filter(e => bare(e).isInstanceOf[UnresolvedAttribute])
            val sums = expressions.flatMap { expr =>
              bare(expr) match {
                case f: UnresolvedFunction
                    if f.nameParts.map(_.toLowerCase(java.util.Locale.ROOT)) == Seq("sum") &&
                      !f.isDistinct && f.filter.isEmpty && f.arguments.size == 1 &&
                      origin(f.arguments.head).exists(_._2 == "openivm_multiplicity") =>
                  Some(expr -> f.arguments.head)
                case _ => None
              }
            }
            val unsupportedKey = keys.flatMap(origin).exists { case (source, column) => inputs(source)(column) }
            if (
              !unsupportedKey || sums.size != 1 || keys.size + 1 != expressions.size ||
              aggregate.groupingExpressions.toSet != keys.map(bare).toSet
            ) None
            else
              for {
                from  <- findTopLevelSqlKeyword(cte.body, 0, cte.body.length, "FROM")
                group <- findTopLevelSqlKeyword(cte.body, from, cte.body.length, "GROUP")
              } yield {
                val (sum, weight) = sums.head
                val selected = expressions.map { expr =>
                  if (expr == sum) s"CAST(${weight.sql} AS BIGINT)" else bare(expr).sql
                }
                (cte.bodyStart, cte.bodyEnd, s"SELECT ${selected.mkString(", ")} ${cte.body.substring(from, group)}")
              }
          }
        }
      }
    }
    replaceSqlRanges(sql, replacements)
  }

  private[common] def parseLeadingCtes(sql: String): Seq[ParsedCte] = {
    val withStart = findTopLevelSqlKeyword(sql, 0, sql.length, "WITH").getOrElse(return Seq.empty)
    val parsed    = scala.collection.mutable.ArrayBuffer.empty[ParsedCte]
    var pos       = withStart + "WITH".length
    var more      = true
    while (more) {
      pos = skipWhitespace(sql, pos)
      val start   = pos
      val nameEnd = scanBareToken(sql, pos)
      if (nameEnd <= pos) return parsed.toVector
      val name = sql.substring(pos, nameEnd).replace("`", "")
      pos = skipWhitespace(sql, nameEnd)
      if (pos >= sql.length || sql.charAt(pos) != '(') return parsed.toVector
      val columnsEnd = findMatchingCloseParen(sql, pos)
      if (columnsEnd < 0) return parsed.toVector
      val columns = sql.substring(pos + 1, columnsEnd)
      pos = skipWhitespace(sql, columnsEnd + 1)
      if (!isKeywordAt(sql, pos, "AS")) return parsed.toVector
      pos = skipWhitespace(sql, pos + 2)
      if (pos >= sql.length || sql.charAt(pos) != '(') return parsed.toVector
      val bodyEnd = findMatchingCloseParen(sql, pos)
      if (bodyEnd < 0) return parsed.toVector
      parsed += ParsedCte(name, columns, pos + 1, bodyEnd, sql.substring(pos + 1, bodyEnd), start)
      pos = skipWhitespace(sql, bodyEnd + 1)
      if (pos < sql.length && sql.charAt(pos) == ',') pos += 1 else more = false
    }
    parsed.toVector
  }

  /** Reuse the parsed join sites after collecting their bounded delta keys. */
  private[spark] def planRegularNtermPruning(sql: String): RegularNtermPruning = {
    // A pinned source is read either with time travel or through the
    // snapshot view registered for it.
    val ctes =
      if ("(?is)\\bVERSION\\s+AS\\s+OF\\b|\\bopenivm_source_snapshot_".r.findFirstIn(sql).isDefined)
        parseLeadingCtes(sql)
      else Seq.empty
    new RegularNtermPruning(sql, ctes, regularNtermPruneSites(ctes))
  }

  def regularNtermKeyRequests(sql: String): Seq[RegularNtermKeyRequest] =
    planRegularNtermPruning(sql).requests

  def pruneRegularNtermWithLiteralKeys(
      sql: String,
      literalsByRequest: Map[RegularNtermKeyRequest, Seq[String]]
  ): String =
    if (literalsByRequest.isEmpty) sql else planRegularNtermPruning(sql).withLiteralKeys(literalsByRequest)

  private[spark] final class RegularNtermPruning private[SparkRefreshRewriter] (
      sql: String,
      ctes: Seq[ParsedCte],
      sites: Seq[RegularNtermPruneSite]
  ) {
    def requests: Seq[RegularNtermKeyRequest] = sites.map(_.request).distinct

    def withLiteralKeys(literalsByRequest: Map[RegularNtermKeyRequest, Seq[String]]): String = {
      if (literalsByRequest.isEmpty || sites.isEmpty) return sql
      val byCte = sites.groupBy(_.cteName.toLowerCase)
      val replacements = ctes.flatMap { cte =>
        val predicates = byCte
          .getOrElse(cte.name.toLowerCase, Seq.empty)
          .flatMap { site =>
            literalsByRequest.get(site.request).map { literals =>
              if (literals.isEmpty) "FALSE"
              else s"${site.targetExpression} IN (${literals.mkString(", ")})"
            }
          }
          .distinct
        if (predicates.isEmpty) None
        else Some((cte.bodyStart, cte.bodyEnd, predicates.foldLeft(cte.body)(addTopLevelWhereConjunct)))
      }
      replaceSqlRanges(sql, replacements)
    }
  }

  // Replacements and insertions are disjoint and appear in their original SQL order.
  private[common] def replaceSqlRanges(sql: String, replacements: Seq[(Int, Int, String)]): String = {
    if (replacements.isEmpty) return sql
    val out    = new java.lang.StringBuilder(sql.length)
    var offset = 0
    replacements.foreach { case (start, end, body) =>
      out.append(sql, offset, start).append(body)
      offset = end
    }
    out.append(sql, offset, sql.length).toString
  }

  private def regularNtermPruneSites(ctes: Seq[ParsedCte]): Seq[RegularNtermPruneSite] = {
    def lower(name: String): String = name.toLowerCase(java.util.Locale.ROOT)
    val byName                      = ctes.map(cte => lower(cte.name) -> cte).toMap
    if (byName.isEmpty || byName.size != ctes.size) return Seq.empty

    val stored = scala.collection.mutable.Map.empty[String, Boolean]
    def readsStoredRows(name: String, seen: Set[String] = Set.empty): Boolean = {
      val key = lower(name)
      !seen(key) && stored.getOrElseUpdate(
        key,
        collectScd2RelationRefs(byName(key).body).exists { ref =>
          if (byName.contains(lower(ref.shortName))) readsStoredRows(ref.shortName, seen + key)
          else ref.deltaSourceShortName.isEmpty
        }
      )
    }

    // t54_scalar_0 can be trade_id + 1 even when the input has a scalar_0
    // column. Trace only direct projections and grouping keys to the actual
    // feed column. A cast at the join site is applied when collecting keys.
    def relation(p: LogicalPlan): Option[String] = p match {
      case r: UnresolvedRelation => Some(lower(r.multipartIdentifier.last))
      case f: Filter             => relation(f.child)
      case a: SubqueryAlias      => relation(a.child)
      case _                     => None
    }
    type Origins = Map[String, (String, String)]
    val forwards = scala.collection.mutable.Map.empty[String, Origins]
    def columnOrigins(name: String, seen: Set[String] = Set.empty): Origins = {
      val id = lower(name)
      if (seen(id) || readsStoredRows(id)) return Map.empty
      forwards.getOrElseUpdate(
        id, {
          val cte     = byName(id)
          val outputs = parsedCteColumns(cte)
          val items = Try(CatalystSqlParser.parsePlan(cte.body)).toOption.flatMap {
            case p: Project   => relation(p.child).map(_ -> p.projectList)
            case a: Aggregate => relation(a.child).map(_ -> a.aggregateExpressions)
            case _            => None
          }
          items.toSeq.flatMap { case (parent, expressions) =>
            def origin(in: String): Option[(String, String)] =
              if (byName.contains(parent)) columnOrigins(parent, seen + id).get(in)
              else deltaSourceShortName(parent).map(_ -> in)
            if (outputs.size != expressions.size || outputs.distinct.size != outputs.size) Nil
            else
              outputs.zip(expressions).flatMap {
                case (out, a: UnresolvedAttribute) if a.nameParts.size == 1 => origin(a.nameParts.head).map(out -> _)
                case _                                                      => None
              }
          }.toMap
        }
      )
    }

    // Only inner joins of direct relations can safely constrain the entire CTE.
    def innerJoinConditions(plan: LogicalPlan): Option[Seq[Expression]] = plan match {
      case project: Project      => innerJoinConditions(project.child)
      case filter: Filter        => innerJoinConditions(filter.child)
      case alias: SubqueryAlias  => innerJoinConditions(alias.child)
      case _: UnresolvedRelation => Some(Seq.empty)
      case join: Join if join.joinType == Inner =>
        for {
          left      <- innerJoinConditions(join.left)
          right     <- innerJoinConditions(join.right)
          condition <- join.condition
        } yield left ++ right :+ condition
      case _ => None
    }

    def equalityConjuncts(expression: Expression): Seq[EqualTo] = expression match {
      case And(left, right)  => equalityConjuncts(left) ++ equalityConjuncts(right)
      case equality: EqualTo => Seq(equality)
      case _                 => Seq.empty
    }

    def columnRef(expression: Expression): Option[(Option[String], String, Option[String])] = expression match {
      case attr: UnresolvedAttribute =>
        attr.nameParts match {
          case Seq(name)        => Some((None, name, None))
          case Seq(alias, name) => Some((Some(alias), name, None))
          case _                => None
        }
      case cast: Cast if cast.child.isInstanceOf[UnresolvedAttribute] =>
        columnRef(cast.child).map { case (alias, name, _) => (alias, name, Some(cast.dataType.sql)) }
      case _ => None
    }

    ctes.flatMap { cte =>
      val refs = collectScd2RelationRefs(cte.body).filter(ref => byName.contains(lower(ref.shortName)))
      if (refs.size < 2 || !"(?is)\\bINNER\\s+JOIN\\b".r.findFirstIn(cte.body).isDefined) Seq.empty
      else {
        def relationFor(alias: Option[String], column: String): Option[Scd2RelationRef] = {
          val normalizedAlias = alias.getOrElse("")
          val candidates =
            if (normalizedAlias.nonEmpty)
              refs.filter(ref =>
                stripBackticks(ref.alias).equalsIgnoreCase(normalizedAlias) ||
                  ref.shortName.equalsIgnoreCase(normalizedAlias)
              )
            else
              refs.filter { ref =>
                byName
                  .get(lower(ref.shortName))
                  .exists(parsedCteColumns(_).exists(_.equalsIgnoreCase(column)))
              }
          candidates.distinct match {
            case Seq(single) => Some(single)
            case _           => None
          }
        }

        Try(CatalystSqlParser.parsePlan(cte.body)).toOption
          .flatMap(innerJoinConditions)
          .filter(_.size + 1 == refs.size)
          .iterator
          .flatten
          .flatMap(equalityConjuncts)
          .flatMap { equality =>
            for {
              (leftAlias, leftCol, leftCast)    <- columnRef(equality.left)
              (rightAlias, rightCol, rightCast) <- columnRef(equality.right)
              left                              <- relationFor(leftAlias, leftCol)
              right                             <- relationFor(rightAlias, rightCol)
              // The equality bounds the other side's column by the change
              // feed's keys whatever that side is: a stored relation, or a
              // join of stored relations whose own join then starts from
              // the few rows that can match.
              site <-
                if (readsStoredRows(left.shortName))
                  columnOrigins(right.shortName).get(rightCol).map { case (table, field) =>
                    RegularNtermPruneSite(cte.name, equality.left.sql, RegularNtermKeyRequest(table, field, rightCast))
                  }
                else if (readsStoredRows(right.shortName))
                  columnOrigins(left.shortName).get(leftCol).map { case (table, field) =>
                    RegularNtermPruneSite(cte.name, equality.right.sql, RegularNtermKeyRequest(table, field, leftCast))
                  }
                else None
            } yield site
          }
          .toVector
      }
    }.distinct
  }

  private[common] def parsedCteColumns(cte: ParsedCte): Seq[String] =
    splitTopLevelCsv(cte.columns).map(value => stripBackticks(value.trim))

  private[common] def splitTopLevelCsv(value: String): Seq[String] = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    var start = 0
    var i     = 0
    var depth = 0
    while (i < value.length) {
      value.charAt(i) match {
        case '\'' => i = skipSingleQuoted(value, i)
        case '"'  => i = skipDelimited(value, i, '"')
        case '`'  => i = skipDelimited(value, i, '`')
        case '(' =>
          depth += 1
          i += 1
        case ')' =>
          depth = math.max(0, depth - 1)
          i += 1
        case ',' if depth == 0 =>
          parts += value.substring(start, i).trim
          i += 1
          start = i
        case _ => i += 1
      }
    }
    parts += value.substring(start).trim
    parts.filter(_.nonEmpty).toVector
  }

  /** Drop inclusion-exclusion UNION ALL arms that select a source delta proven
    * empty for this refresh. If every arm would be dropped, keep the original
    * SQL so the optimization is default-safe.
    */
  private[common] def pruneUnchangedDeltaUnionTerms(sql: String, deltaShape: Map[String, DeltaShape]): String = {
    val unchanged = deltaShape.collect { case (table, DeltaShape.Unchanged) => shortTableName(table).toLowerCase }.toSet
    val changed   = deltaShape.collect { case (table, shape) if shape != DeltaShape.Unchanged => shortTableName(table) }
    val enabled =
      sys.props.get("openivm.refresh.emptyDeltaSkip").orElse(sys.env.get("OPENIVM_EMPTY_DELTA_SKIP")).contains("true")
    if (!enabled || unchanged.isEmpty || changed.isEmpty) sql
    else pruneUnionTermsInSql(sql, unchanged)
  }

  private def shortTableName(table: String): String =
    table.split("\\.").last.replace("`", "").replace("\"", "")

  private case class FkTermPruneRelation(
      childShortName: String,
      childColumns: Seq[String],
      parentShortName: String,
      parentColumns: Seq[String]
  )

  /** Drop higher-order inclusion-exclusion terms whose delta set contains both
    * sides of a declared child→parent FK when both sides are proven append-only
    * (or unchanged) for this refresh. The child-delta/full-parent arm is kept,
    * so inserted child rows still join to the post-refresh parent; this only
    * removes the FK-redundant correction arm and leaves the full-source Δparent
    * shape visible to [[semiJoinPruneFullSourceCtes]].
    */
  private[common] def pruneFkRedundantDeltaUnionTerms(
      sql: String,
      deltaShape: Map[String, DeltaShape],
      enabled: Boolean,
      fkRelations: Seq[ForeignKeyRelation]
  ): String = {
    if (!enabled || fkRelations.isEmpty) return sql

    val shapesByShort = deltaShape.map { case (table, shape) => shortTableName(table).toLowerCase -> shape }
    def appendOnlyOrUnchanged(short: String): Boolean =
      shapesByShort
        .get(short.toLowerCase)
        .exists(shape => shape == DeltaShape.InsertOnly || shape == DeltaShape.Unchanged)

    val eligible = fkRelations
      .filter(fk => fk.rely && fk.childColumns.nonEmpty && fk.parentColumns.nonEmpty)
      .map { fk =>
        FkTermPruneRelation(
          shortTableName(fk.childTable).toLowerCase,
          fk.childColumns.map(stripBackticks).map(_.toLowerCase),
          shortTableName(fk.parentTable).toLowerCase,
          fk.parentColumns.map(stripBackticks).map(_.toLowerCase)
        )
      }
      .filter(fk => appendOnlyOrUnchanged(fk.childShortName) && appendOnlyOrUnchanged(fk.parentShortName))

    if (eligible.isEmpty) sql
    else pruneUnionTermsInSql(sql, term => fkRedundantUnionTerm(term, eligible))
  }

  private[common] def semiJoinPruneFullSourceCtes(
      sql: String,
      deltaShape: Map[String, DeltaShape],
      enabled: Boolean
  ): String = {
    if (!enabled) return sql
    val changedShortNames =
      deltaShape.collect {
        case (table, shape) if shape != DeltaShape.Unchanged => shortTableName(table).toLowerCase
      }.toSet
    if (changedShortNames.isEmpty) return sql

    val predicates = semiJoinPrunePredicates(sql, changedShortNames)
    if (predicates.isEmpty) sql
    else rewriteFullSourceCteBodies(sql, predicates)
  }

  private case class Scd2RelationRef(
      ref: String,
      shortName: String,
      alias: String,
      deltaSourceShortName: Option[String]
  )

  private case class SemiJoinPrunePredicate(sourceShortName: String, fullSourceCol: String, deltaCol: String) {
    def sql(fullSourceAlias: String): String =
      s"$fullSourceAlias.$fullSourceCol IN (SELECT $deltaCol FROM memory.main.openivm_delta_$sourceShortName)"
  }

  private def semiJoinPrunePredicates(sql: String, changedShortNames: Set[String]): Seq[SemiJoinPrunePredicate] = {
    val relations = collectScd2RelationRefs(sql)
    val byAlias = relations
      .groupBy(r => stripBackticks(r.alias))

    equalityPredicates(sql)
      .flatMap { case (lhsAlias, lhsCol, rhsAlias, rhsCol) =>
        for {
          lhsRefs <- byAlias.get(lhsAlias).toSeq
          rhsRefs <- byAlias.get(rhsAlias).toSeq
          lhs     <- lhsRefs
          rhs     <- rhsRefs
          pred    <- semiJoinPrunePredicate(lhs, lhsCol, rhs, rhsCol, changedShortNames)
        } yield pred
      }
      .toVector
      .distinct
  }

  private def semiJoinPrunePredicate(
      lhs: Scd2RelationRef,
      lhsCol: String,
      rhs: Scd2RelationRef,
      rhsCol: String,
      changedShortNames: Set[String]
  ): Option[SemiJoinPrunePredicate] = {
    (lhs.shortName.equalsIgnoreCase("full_source"), rhs.deltaSourceShortName) match {
      case (true, Some(deltaShort)) if changedShortNames(deltaShort.toLowerCase) =>
        Some(SemiJoinPrunePredicate(deltaShort, lhsCol, rhsCol))
      case _ =>
        (rhs.shortName.equalsIgnoreCase("full_source"), lhs.deltaSourceShortName) match {
          case (true, Some(deltaShort)) if changedShortNames(deltaShort.toLowerCase) =>
            Some(SemiJoinPrunePredicate(deltaShort, rhsCol, lhsCol))
          case _ => None
        }
    }
  }

  private def collectScd2RelationRefs(sql: String): Seq[Scd2RelationRef] = {
    val refs = scala.collection.mutable.ArrayBuffer.empty[Scd2RelationRef]
    val stop = Set(
      "ON",
      "WHERE",
      "JOIN",
      "LEFT",
      "RIGHT",
      "FULL",
      "INNER",
      "OUTER",
      "CROSS",
      "GROUP",
      "ORDER",
      "HAVING",
      "LIMIT",
      "UNION",
      "WHEN",
      "USING",
      "AS"
    )

    scanSql(sql) { (idx, _, _) =>
      if (isKeywordAt(sql, idx, "FROM") || isKeywordAt(sql, idx, "JOIN")) {
        val keywordEnd = idx + (if (isKeywordAt(sql, idx, "FROM")) "FROM".length else "JOIN".length)
        val refStart   = skipWhitespace(sql, keywordEnd)
        if (refStart < sql.length && sql.charAt(refStart) != '(') {
          val refEnd = scanSqlTableRef(sql, refStart)
          if (refEnd > refStart) {
            val ref        = sql.substring(refStart, refEnd).replaceAll("\\s+", "")
            var aliasStart = skipWhitespace(sql, refEnd)
            if (isKeywordAt(sql, aliasStart, "AS")) aliasStart = skipWhitespace(sql, aliasStart + "AS".length)
            val aliasEnd   = scanBareToken(sql, aliasStart)
            val normalized = normalizeSqlIdentifier(ref)
            val short      = normalized.split("\\.").lastOption.getOrElse(normalized)
            val parsedAlias =
              if (aliasEnd > aliasStart) sql.substring(aliasStart, aliasEnd)
              else short
            val alias      = if (stop(parsedAlias.toUpperCase)) short else parsedAlias
            val deltaShort = deltaSourceShortName(short)
            refs += Scd2RelationRef(ref, short, alias, deltaShort)
          }
        }
      }
    }
    refs.toVector
  }

  private def deltaSourceShortName(shortName: String): Option[String] = {
    val prefix = "openivm_delta_"
    if (shortName.toLowerCase.startsWith(prefix)) Some(shortName.substring(prefix.length))
    else None
  }

  private def fkRedundantUnionTerm(term: String, fks: Seq[FkTermPruneRelation]): Boolean = {
    val refs            = collectScd2RelationRefs(term)
    val deltaShortNames = refs.flatMap(_.deltaSourceShortName.map(_.toLowerCase)).toSet
    fks.exists { fk =>
      deltaShortNames(fk.childShortName) &&
      deltaShortNames(fk.parentShortName) &&
      termHasFkJoinPredicate(term, refs, fk)
    }
  }

  private def termHasFkJoinPredicate(
      term: String,
      refs: Seq[Scd2RelationRef],
      fk: FkTermPruneRelation
  ): Boolean = {
    val aliasesByShort = refs
      .flatMap { ref =>
        val short = ref.deltaSourceShortName.getOrElse(ref.shortName).toLowerCase
        Some(short -> stripBackticks(ref.alias).toLowerCase)
      }
      .groupBy(_._1)
      .map { case (short, pairs) => short -> pairs.map(_._2).toSet }
    val childAliases  = aliasesByShort.getOrElse(fk.childShortName, Set.empty)
    val parentAliases = aliasesByShort.getOrElse(fk.parentShortName, Set.empty)
    if (childAliases.isEmpty || parentAliases.isEmpty) return false

    val equalities = equalityPredicates(term).map { case (a1, c1, a2, c2) =>
      (a1.toLowerCase, stripBackticks(c1).toLowerCase, a2.toLowerCase, stripBackticks(c2).toLowerCase)
    }
    fk.childColumns.zip(fk.parentColumns).forall { case (childCol, parentCol) =>
      equalities.exists { case (a1, c1, a2, c2) =>
        (childAliases(a1) && c1 == childCol && parentAliases(a2) && c2 == parentCol) ||
        (parentAliases(a1) && c1 == parentCol && childAliases(a2) && c2 == childCol)
      }
    }
  }

  private val SqlIdentToken = "(?:`[^`]++`|\\w++)"
  private val DottedEqualityRe =
    ("(?is)(?<![\\w`])(" + SqlIdentToken + ")\\s*+\\.\\s*+(" + SqlIdentToken + ")\\s*+=\\s*+(" +
      SqlIdentToken + ")\\s*+\\.\\s*+(" + SqlIdentToken + ")").r

  /** Dotted equalities in the SQL code of `sql` (see [[sqlCodeMask]]), each name as written in `sql`. */
  private[common] def equalityPredicates(sql: String): Seq[(String, String, String, String)] = {
    def written(m: scala.util.matching.Regex.Match, group: Int) = sql.substring(m.start(group), m.end(group))
    DottedEqualityRe
      .findAllMatchIn(sqlCodeMask(sql))
      .map(m => (stripBackticks(written(m, 1)), written(m, 2), stripBackticks(written(m, 3)), written(m, 4)))
      .toVector
  }

  private def topLevelSelectFromIdx(block: String, selectIdx: Int): Option[Int] =
    findTopLevelSqlKeyword(block, selectIdx + "SELECT".length, selectBlockEnd(block, selectIdx), "FROM")

  private def addTopLevelWhereConjunct(block: String, predicate: String): String = {
    val fromIdx  = topLevelSelectFromIdx(block, 0).getOrElse(return block)
    val whereIdx = findTopLevelSqlKeyword(block, fromIdx + "FROM".length, block.length, "WHERE")
    whereIdx match {
      case Some(idx) =>
        val end = nextWhereBoundary(block, idx + "WHERE".length)
        block.substring(0, end) + s" AND $predicate" + block.substring(end)
      case None =>
        val insertAt = nextWhereBoundary(block, fromIdx + "FROM".length)
        block.substring(0, insertAt) + s" WHERE $predicate" + block.substring(insertAt)
    }
  }

  private def nextWhereBoundary(block: String, from: Int): Int = {
    val keywords = Seq("GROUP", "HAVING", "ORDER", "LIMIT", "UNION")
    var end      = block.length
    scanSql(block, from) { (idx, _, depth) =>
      if (idx > from && depth == 0 && end == block.length && keywords.exists(k => isKeywordAt(block, idx, k))) end = idx
    }
    end
  }

  private def rewriteFullSourceCteBodies(sql: String, predicates: Seq[SemiJoinPrunePredicate]): String = {
    val out  = new StringBuilder(sql.length)
    var from = 0
    var i    = 0
    while (i < sql.length) {
      if (startsWithSqlKeyword(sql, i, "full_source")) {
        val bodyOpen = cteBodyOpen(sql, i + "full_source".length)
        bodyOpen match {
          case Some(openIdx) =>
            val closeIdx = findMatchingCloseParen(sql, openIdx)
            if (closeIdx > openIdx) {
              out.append(sql.substring(from, openIdx + 1))
              out.append(wrapFullSourceBody(sql.substring(openIdx + 1, closeIdx), predicates))
              from = closeIdx
              i = closeIdx + 1
            } else i += "full_source".length
          case None => i += "full_source".length
        }
      } else {
        sql.charAt(i) match {
          case '\'' => i = skipSingleQuoted(sql, i)
          case '"'  => i = skipDelimited(sql, i, '"')
          case '`'  => i = skipDelimited(sql, i, '`')
          case _    => i += 1
        }
      }
    }
    if (from == 0) sql
    else {
      out.append(sql.substring(from))
      out.toString
    }
  }

  private[spark] def cteBodyOpen(sql: String, from: Int): Option[Int] = {
    var i = skipWhitespace(sql, from)
    if (i < sql.length && sql.charAt(i) == '(') {
      val colsClose = findMatchingCloseParen(sql, i)
      if (colsClose < 0) return None
      i = skipWhitespace(sql, colsClose + 1)
    }
    if (!startsWithSqlKeyword(sql, i, "AS")) None
    else {
      i = skipWhitespace(sql, i + "AS".length)
      if (i < sql.length && sql.charAt(i) == '(') Some(i) else None
    }
  }

  private def wrapFullSourceBody(body: String, predicates: Seq[SemiJoinPrunePredicate]): String = {
    val alias = "__openivm_full_source_pre"
    val grouped = predicates
      .groupBy(_.sourceShortName.toLowerCase)
      .toSeq
      .sortBy(_._1)
      .map { case (_, ps) =>
        ps.sortBy(p => (p.fullSourceCol.toLowerCase, p.deltaCol.toLowerCase))
          .map(_.sql(alias))
          .mkString("(", " AND ", ")")
      }
    val where = grouped.mkString(" OR ")
    s"SELECT * FROM ($body) $alias WHERE $where"
  }

  private def pruneUnionTermsInSql(sql: String, unchangedShortNames: Set[String]): String = {
    pruneUnionTermsInSql(sql, term => referencesAnyUnchangedDelta(term, unchangedShortNames))
  }

  private def pruneUnionTermsInSql(sql: String, pruneTerm: String => Boolean): String = {
    val withNestedPruned = rewriteParenthesizedSql(sql)(inner => pruneUnionTermsInSql(inner, pruneTerm))
    val terms            = splitTopLevelUnionAll(withNestedPruned)
    if (terms.lengthCompare(2) < 0) withNestedPruned
    else {
      val kept = terms.filterNot(pruneTerm)
      if (kept.nonEmpty && kept.size < terms.size) kept.mkString(" UNION ALL ")
      else withNestedPruned
    }
  }

  private def referencesAnyUnchangedDelta(sql: String, unchangedShortNames: Set[String]): Boolean = {
    val code = sqlCodeMask(sql)
    unchangedShortNames.exists { short =>
      val ref = ("(?i)(?:\\b|`)openivm_delta_" + java.util.regex.Pattern.quote(short) + "(?:\\b|`)").r
      ref.findFirstIn(code).isDefined
    }
  }

  // Literals, quoted identifiers and comments are copied byte for byte; only the SQL around them is rewritten.
  private def rewriteParenthesizedSql(sql: String)(rewrite: String => String): String = {
    val out = new StringBuilder(sql.length)
    var i   = 0
    while (i < sql.length) {
      val opaqueEnd = opaqueSqlTokenEnd(sql, i)
      if (opaqueEnd > i) {
        out.append(sql.substring(i, opaqueEnd))
        i = opaqueEnd
      } else if (sql.charAt(i) == '(') {
        val close = findMatchingCloseParen(sql, i)
        if (close > i) {
          out.append('(')
          out.append(rewrite(sql.substring(i + 1, close)))
          out.append(')')
          i = close + 1
        } else {
          out.append('(')
          i += 1
        }
      } else {
        out.append(sql.charAt(i))
        i += 1
      }
    }
    out.toString
  }

  /** End of the string literal, quoted identifier or comment starting at `i`, or -1. Tokenizes like [[scanSql]]. */
  private def opaqueSqlTokenEnd(sql: String, i: Int): Int =
    sql.charAt(i) match {
      case quote @ ('\'' | '"' | '`')                            => skipDelimited(sql, i, quote)
      case '-' if i + 1 < sql.length && sql.charAt(i + 1) == '-' => consumeSqlLineComment(sql, i)
      case '/' if i + 1 < sql.length && sql.charAt(i + 1) == '*' => consumeSqlBlockComment(sql, i)
      case _                                                     => -1
    }

  /** `sql` at the same length with only its SQL code left to match. String-literal contents and comments become
    * spaces. A quoted identifier that is not a plain word keeps its quotes around underscores, so a pattern can match
    * it only whole. Read matched names back from `sql` at the same offsets.
    */
  private def sqlCodeMask(sql: String): String = {
    val code = sql.toCharArray
    var i    = 0
    while (i < sql.length) {
      val literal = i + NativeSparkLiteralMarker.length
      val marked = literal < sql.length && sql.charAt(literal) == '\'' &&
        sql.startsWith(NativeSparkLiteralMarker, i)
      val end =
        if (marked) skipDelimited(sql, literal, '\'', backslashEscapes = true)
        else opaqueSqlTokenEnd(sql, i)
      if (end < 0) i += 1
      else {
        val close = if (end - 1 > i && sql.charAt(end - 1) == sql.charAt(i)) end - 1 else end
        sql.charAt(i) match {
          case '\''                                         => java.util.Arrays.fill(code, i + 1, close, ' ')
          case '"' | '`' if !isPlainWord(sql, i + 1, close) => java.util.Arrays.fill(code, i + 1, close, '_')
          case '"' | '`'                                    =>
          case _                                            => java.util.Arrays.fill(code, i, end, ' ')
        }
        i = end
      }
    }
    new String(code)
  }

  private def isPlainWord(sql: String, from: Int, until: Int): Boolean =
    from < until && (from until until).forall { i =>
      val c = sql.charAt(i)
      c < 128 && (Character.isLetterOrDigit(c) || c == '_')
    }

  private def splitTopLevelUnionAll(sql: String): Seq[String] = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    var start = 0
    var i     = 0
    var depth = 0
    while (i < sql.length) {
      val opaqueEnd = opaqueSqlTokenEnd(sql, i)
      if (opaqueEnd > i) i = opaqueEnd
      else
        sql.charAt(i) match {
          case '(' =>
            depth += 1
            i += 1
          case ')' =>
            depth = math.max(0, depth - 1)
            i += 1
          case _ if depth == 0 && startsWithUnionAll(sql, i) =>
            parts += sql.substring(start, i).trim
            i = unionAllEnd(sql, i)
            start = i
          case _ => i += 1
        }
    }
    if (parts.nonEmpty) {
      parts += sql.substring(start).trim
      parts.toSeq.filter(_.nonEmpty)
    } else Seq(sql)
  }

  private def startsWithUnionAll(sql: String, idx: Int): Boolean = {
    val end = unionAllEnd(sql, idx)
    end > idx && isWordBoundary(sql, idx - 1) && isWordBoundary(sql, end)
  }

  private def unionAllEnd(sql: String, idx: Int): Int = {
    if (!regionMatchesIgnoreCase(sql, idx, "union")) idx
    else {
      var i = idx + "union".length
      i = skipUnionWhitespace(sql, i)
      if (!regionMatchesIgnoreCase(sql, i, "all")) idx
      else i + "all".length
    }
  }

  private def regionMatchesIgnoreCase(sql: String, idx: Int, needle: String): Boolean =
    idx >= 0 && idx + needle.length <= sql.length && sql.regionMatches(true, idx, needle, 0, needle.length)

  private def skipUnionWhitespace(sql: String, idx: Int): Int = {
    var i = idx
    while (i < sql.length && sql.charAt(i).isWhitespace) i += 1
    i
  }

  private def isWordBoundary(sql: String, idx: Int): Boolean =
    idx < 0 || idx >= sql.length || !sql.charAt(idx).isLetterOrDigit && sql.charAt(idx) != '_'

  private def skipSingleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '\'' && i + 1 < sql.length && sql.charAt(i + 1) == '\'') i += 2
      else if (sql.charAt(i) == '\'') return i + 1
      else i += 1
    }
    sql.length
  }

  private def skipDelimited(sql: String, start: Int, delimiter: Char, backslashEscapes: Boolean = false): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (backslashEscapes && sql.charAt(i) == '\\' && i + 1 < sql.length) i += 2
      else if (sql.charAt(i) != delimiter) i += 1
      else if (i + 1 < sql.length && sql.charAt(i + 1) == delimiter) i += 2
      else return i + 1
    }
    sql.length
  }

  private val TimestampScanAlias =
    """(?i)(?<![\w`])`?([a-z_]\w*+)`?\s*\(\s*`?(\w+_openivm_timestamp)`?(?:\s*,[^()]*+)?\)\s*AS\s*\(\s*SELECT\s+`?openivm_timestamp`?(?:\s*,[^()]*?)?\s+FROM\s+(?:(?:`?memory`?\.)?`?main`?\.)?`?openivm_delta_\w++`?(?![\w.`])""".r

  private val TimestampScanReference =
    """(?i)\s*`?([a-z_]\w*+)`?(?![\w.`])(?:\s+(?:AS\s+)?`?([a-z_]\w*+)`?(?![\w.`]))?""".r

  /** Strip `openivm_timestamp [op] <refresh horizon>` predicates that openivm
    * emits at the source-scan level.  The Spark-side staging catalog already
    * controls which staging Delta paths are visible, so the inner timestamp
    * filter is redundant (and references a value that's only tracked by
    * openivm's own bookkeeping table).
    *
    * Three forms arise in practice:
    *   1. Standalone: `WHERE openivm_timestamp OP '...'::TIMESTAMP`
    *      — remove the entire WHERE clause.
    *   2. Trailing AND (CTE with filter): `… WHERE <filter> AND openivm_timestamp OP '...'::TIMESTAMP`
    *      — openivm appends the timestamp guard after the CTE predicate; strip
    *        only the `AND openivm_timestamp …` tail so the CTE predicate stays.
    *   3. Leading AND: `WHERE openivm_timestamp OP '...'::TIMESTAMP AND <filter>`
    *      — strip only the `openivm_timestamp … AND ` prefix.
    */
  private[spark] def stripTimestampPredicate(sql: String): String = {
    def lower(value: String): String = value.toLowerCase(java.util.Locale.ROOT)
    // Native affected-key CTEs alias the timestamp projected from the staging delta.
    val timestampColumn = "(?:\\w+_)?openivm_timestamp"
    val column          = "(?<![\\w`])(?:`?\\w++`?\\s*\\.\\s*)?`?" + timestampColumn + "`?"
    val columnName =
      ("(?i)(?<![\\w`])(?:`?(\\w++)`?\\s*\\.\\s*)?`?(" + timestampColumn + ")`?(?![\\w`])").r
    val qcol = "(?:\\(\\s*+" + column + "\\s*+\\)|" + column + ")"
    val tsLiteral = "(?:'[^']*+'::\\s*+TIMESTAMP|TIMESTAMP\\s++'[^']*+'|" +
      "CAST\\s*+\\(\\s*+'[^']*+'\\s++AS\\s++TIMESTAMP\\s*+\\))"
    val metadataTable =
      "(?:(?:`?memory`?\\s*+\\.\\s*+`?main`?\\s*+\\.\\s*+)?`?openivm_delta_tables`?)"
    val metadataHorizon =
      "\\(\\s*+SELECT\\s++last_update\\s++FROM\\s++" + metadataTable + "\\s++WHERE\\s++" +
        "view_name\\s*+=\\s*+'[^']*+'\\s++AND\\s++table_name\\s*+=\\s*+'[^']*+'\\s*+\\)"
    val refreshHorizon = "(?:\\(\\s*+" + tsLiteral + "\\s*+\\)|" + tsLiteral + "|(?>" + metadataHorizon + "))"
    val cmp            = "\\s*+(?:>=|>|<=|<|=)\\s*+"
    // DuckDB 2.0 can parenthesize the column, TIMESTAMP literal, and whole
    // predicate independently: `((openivm_timestamp) >= (TIMESTAMP '...'))`.
    val colExpr     = "(?:\\(\\s*+" + qcol + "\\s*+\\)|" + qcol + ")"
    val horizonExpr = "(?:\\(\\s*+" + refreshHorizon + "\\s*+\\)|" + refreshHorizon + ")"
    val comparison  = colExpr + cmp + horizonExpr
    val tsPred      = "(?:\\(\\s*+" + comparison + "\\s*+\\)|" + comparison + ")"
    // Case 1: standalone `WHERE [(]openivm_timestamp OP '...'::TIMESTAMP[)]`
    val standalone = ("(?i)\\s+WHERE\\s+" + tsPred).r
    // Case 3a: leading `WHERE [(]openivm_timestamp OP '...'::TIMESTAMP[)] AND `
    val whereLeadingAnd = ("(?i)\\s+WHERE\\s+" + tsPred + "\\s+AND\\s+").r
    // Case 2: trailing `AND [(]openivm_timestamp OP '...'::TIMESTAMP[)]`
    val trailingAnd = ("(?i)\\s+AND\\s+" + tsPred).r
    // Case 3: leading `[(]openivm_timestamp OP '...'::TIMESTAMP[)] AND `
    val leadingAnd = ("(?i)" + tsPred + "\\s+AND\\s+").r

    def replaceCodeMatches(input: String, pattern: scala.util.matching.Regex, replacement: String): String = {
      if (pattern.findFirstIn(input).isEmpty) return input
      val protectedChars = Array.fill(input.length)(false)
      var i              = 0
      while (i < input.length) {
        val start = i
        val c     = input.charAt(i)
        if (c == '\'' || c == '"' || c == '`') {
          i += 1
          var closed = false
          while (i < input.length && !closed) {
            if (input.charAt(i) == c && i + 1 < input.length && input.charAt(i + 1) == c) i += 2
            else if (input.charAt(i) == c) {
              i += 1
              closed = true
            } else i += 1
          }
          java.util.Arrays.fill(protectedChars, start + 1, i, true)
        } else if (c == '-' && i + 1 < input.length && input.charAt(i + 1) == '-') {
          i += 2
          while (i < input.length && input.charAt(i) != '\n') i += 1
          java.util.Arrays.fill(protectedChars, start, i, true)
        } else if (c == '/' && i + 1 < input.length && input.charAt(i + 1) == '*') {
          i += 2
          var depth = 1
          while (i + 1 < input.length && depth > 0) {
            if (input.charAt(i) == '/' && input.charAt(i + 1) == '*') {
              depth += 1
              i += 2
            } else if (input.charAt(i) == '*' && input.charAt(i + 1) == '/') {
              depth -= 1
              i += 2
            } else i += 1
          }
          if (depth > 0) i = input.length
          java.util.Arrays.fill(protectedChars, start, i, true)
        } else i += 1
      }
      lazy val nativeScans = TimestampScanAlias
        .findAllMatchIn(input)
        .filterNot(m => protectedChars(m.start))
        .map(m => lower(m.group(1)) -> lower(m.group(2)))
        .toMap
      lazy val selectOffsets = selectKeywordOffsets(input)

      def usesNativeScan(at: Int, qualifier: Option[String], name: String): Boolean = {
        def referencesNative(reference: scala.util.matching.Regex.Match): Boolean = {
          val relation = lower(reference.group(1))
          val alias = Option(reference.group(2))
            .filterNot(token => sqlClauseKeywords.contains(token.toUpperCase(java.util.Locale.ROOT)))
            .fold(relation)(lower)
          qualifier.forall(_ == alias) && nativeScans.get(relation).contains(name)
        }

        nativeScans.valuesIterator.contains(name) && selectOffsets.reverseIterator
          .find(start => start < at && selectBlockEnd(input, start) > at)
          .exists { start =>
            val block = input.substring(start, selectBlockEnd(input, start))
            topLevelSelectFromIdx(block, 0).exists { from =>
              val relations = from + "FROM".length
              val end       = findTopLevelSqlKeyword(block, relations, block.length, "WHERE").getOrElse(block.length)
              val scope     = block.substring(relations, end)
              qualifier match {
                case None =>
                  TimestampScanReference.findPrefixMatchOf(scope).exists { reference =>
                    scope.substring(reference.end).trim.isEmpty && referencesNative(reference)
                  }
                case Some(_) =>
                  def nativeAt(relStart: Int): Boolean =
                    TimestampScanReference.findPrefixMatchOf(scope.substring(relStart)).exists(referencesNative)

                  var found = nativeAt(0)
                  scanSql(scope) { (idx, c, depth) =>
                    if (!found && depth == 0) {
                      if (c == ',') found = nativeAt(idx + 1)
                      else if (isKeywordAt(scope, idx, "JOIN")) found = nativeAt(idx + "JOIN".length)
                    }
                  }
                  found
              }
            }
          }
      }
      pattern.replaceAllIn(
        input,
        m =>
          java.util.regex.Matcher.quoteReplacement(
            if (
              protectedChars(m.start) ||
              !columnName.findFirstMatchIn(m.matched).exists { matching =>
                val name = lower(matching.group(2))
                name == "openivm_timestamp" ||
                usesNativeScan(m.start, Option(matching.group(1)).map(lower), name)
              }
            ) m.matched
            else replacement
          )
      )
    }

    val leading  = replaceCodeMatches(sql, whereLeadingAnd, " WHERE ")
    val single   = replaceCodeMatches(leading, standalone, "")
    val trailing = replaceCodeMatches(single, trailingAnd, "")
    replaceCodeMatches(trailing, leadingAnd, "")
  }

  /** Rewrite an additional data-bearing INSERT into the already-materialized
    * per-refresh view-delta table. OpenIVM can emit these after the primary
    * delta for LEFT JOIN match-state transitions; replacing the table here
    * would silently discard the primary delta rows.
    */
  private def rewriteAdditionalViewDeltaInsert(
      stmt: String,
      viewLogicalName: String,
      viewDeltaPath: String
  ): String = {
    var s = rewriteLeftJoinSecondaryLateral(
      stripTimestampPredicate(NestedGroupChanges.rewrite(NestedDistinctMembership.rewrite(stmt)))
    )
    val escapedPath = viewDeltaPath.replace("`", "``")
    val insertTargetRe = ("(?i)INSERT\\s+INTO\\s+`?openivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "`?").r
    s = insertTargetRe.replaceAllIn(
      s,
      java.util.regex.Matcher.quoteReplacement(s"INSERT INTO delta.`$escapedPath`")
    )
    rewriteMemoryMainPrefix(s)
  }

  /** Spark cannot resolve an outer key through the nested scalar subqueries in
    * OpenIVM's DuckDB-optimized LEFT JOIN correction shape. Flatten those
    * scalar aggregates into directly correlated LATERAL aggregates, preserving
    * the same one-row COUNT/COALESCE(SUM) semantics.
    */
  private def rewriteLeftJoinSecondaryLateral(sql: String): String = {
    val newCount = (
      "(?is)LATERAL\\s*\\(\\s*SELECT\\s*\\(\\s*SELECT\\s+COUNT\\(\\*\\)\\s+FROM\\s+(.+?)\\s+ib\\s+" +
        "WHERE\\s+(.+?)\\)\\s+AS\\s+__newc\\s*\\)\\s+__n"
    ).r
    val withNewCount = newCount.replaceAllIn(
      sql,
      m =>
        java.util.regex.Matcher.quoteReplacement(
          s"LATERAL (SELECT COUNT(*) AS __newc FROM ${m.group(1)} ib WHERE ${m.group(2)}) __n"
        )
    )

    val oldPresence = (
      "(?is)LATERAL\\s*\\(\\s*SELECT\\s*\\(\\s*SELECT\\s+COUNT\\(\\*\\)\\s+FROM\\s+(.+?)\\s+pb\\s+" +
        "WHERE\\s+(.+?)\\)\\s*-\\s*COALESCE\\s*\\(\\s*\\(\\s*SELECT\\s+SUM\\(__m\\)\\s+FROM\\s+" +
        "(.+?)\\s+__pd\\s+WHERE\\s+(.+?)\\)\\s*,\\s*0\\s*\\)\\s+AS\\s+__old_pres_count\\s*\\)\\s+__op"
    ).r
    if (oldPresence.findFirstIn(withNewCount).isEmpty) withNewCount
    else {
      oldPresence
        .replaceAllIn(
          withNewCount,
          m =>
            java.util.regex.Matcher.quoteReplacement(
              s"LATERAL (SELECT COUNT(*) AS __pres_count FROM ${m.group(1)} pb WHERE ${m.group(2)}) __pc,\n" +
                s"LATERAL (SELECT COALESCE(SUM(__m), 0) AS __pres_delta FROM ${m.group(3)} __pd " +
                s"WHERE ${m.group(4)}) __pdelta"
            )
        )
        .replace("__old_pres_count", "(__pres_count - __pres_delta)")
    }
  }

  /** Replace `memory.main.<identifier>` (bare or backticked) → either
    *   - ``delta.`<verified path>` <clause>`` if `<identifier>` is a
    *     snapshot-PINNED source (registered in [[activeSnapshotPins]]),
    *     aliased by `<identifier>` when the program gives it no alias; OR
    *   - the collected current relation for a joined CDF input; OR
    *   - a session-local snapshot view for a captured intercept input; OR
    *   - `` `<db>`.`<table>` `` if `<identifier>` is an UNPINNED tracked source
    *     whose fully-qualified name is registered in [[activeQualifiedNames]]; OR
    *   - `` `<identifier>` `` otherwise (the default openivm internal name
    *     e.g. `openivm_delta_<n>`, `openivm_data_<v>`).
    *
    * openivm emits a LIVE read for every source, so a frozen (pinned) source
    * must be re-pinned or the incremental program would read its current rows.
    * A pinned read is bound to the VERIFIED physical Delta path (from
    * [[activePinnedPaths]]), NOT the logical/friendly name: the read then binds
    * to the exact Delta table the pin's identity was verified against, closing
    * the alias-rebind TOCTOU. The temporal clause (`VERSION AS OF` /
    * `TIMESTAMP AS OF`) is preserved verbatim, so both pin kinds path-bind
    * identically. A pinned source with no verified path is a hard
    * [[PinnedSourcePathMissingException]] (fail-closed: never a logical-name
    * fallback, never a demotion). openivm only ever references a base source
    * from a FROM/JOIN position, where Spark's `temporalClause` and a
    * ``delta.`<path>`` reference are both grammatical.
    *
    * openivm usually emits the DuckDB catalog prefix `memory.main.` when the
    * SPARK target dialect is selected, but some translated statements arrive
    * as the equivalent backticked multipart identifier
    * `` `memory`.`main`.`<identifier>` ``. On the Spark side most of these
    * reference our internal temp views/tables (which we created with the
    * short name), but live-source references (`memory.main.<short>`) must
    * be expanded to `<db>.<table>` (unpinned) or ``delta.`<path>`` (pinned)
    * when the user's view body referenced a Hive-qualified table — otherwise
    * Spark resolves `<short>` against the session's current_schema (typically
    * `default`) and fails to find it.
    *
    * Matching is delegated to [[MemoryMainRefs]] so this and the compiler's
    * initial-load reattach share one identifier-bounded pass — see there for
    * why a per-name `String.replace` loop is unsafe.
    */
  private[common] def rewriteMemoryMainPrefix(sql: String): String = {
    val qualifiedMap = activeQualifiedNames.get()
    val currentMap   = activeCurrentRelations.get()
    val pinMap       = activeSnapshotPins.get()
    val pathMap      = activePinnedPaths.get()
    MemoryMainRefs.rewriteAt(sql) { (short, end) =>
      snapshotPinFor(short, pinMap) match {
        case Some(clause) =>
          // Frozen pinned read: bind to the verified physical Delta path, never
          // a logical name that could rebind between verify and read.
          pinnedPathFor(short, pathMap) match {
            case Some(path) =>
              val escaped = path.replace("`", "``")
              MemoryMainRefs.keepSourceName(sql, end, short, s"delta.`$escaped` $clause")
            case None =>
              throw new PinnedSourcePathMissingException(
                s"snapshot-pinned source '$short' has no verified Delta path; refusing to emit a " +
                  s"logical-name pinned read for the incremental refresh program"
              )
          }
        case None =>
          currentMap
            .get(short.toLowerCase(java.util.Locale.ROOT))
            .map(MemoryMainRefs.keepSourceName(sql, end, short, _))
            .getOrElse {
              qualifiedMap.get(short) match {
                case Some(qual) =>
                  val parts    = qual.split("\\.")
                  val relation = parts.map(p => s"`$p`").mkString(".")
                  if (parts.last.equalsIgnoreCase(short)) relation
                  else MemoryMainRefs.keepSourceName(sql, end, short, relation)
                case _ => s"`$short`"
              }
            }
      }
    }
  }

  /** Case-insensitive lookup of the snapshot pin registered for a short source
    * name, or `None` when the source is not pinned.
    */
  private def snapshotPinFor(short: String, pinMap: Map[String, String]): Option[String] =
    if (pinMap.isEmpty) None
    else pinMap.collectFirst { case (name, clause) if name.equalsIgnoreCase(short) => clause }

  /** Case-insensitive lookup of the VERIFIED physical Delta `DeltaLog.dataPath`
    * a pinned short source was bound to, or `None` when no verified path was
    * supplied for it (a fail-closed error at emit time).
    */
  private def pinnedPathFor(short: String, pathMap: Map[String, String]): Option[String] =
    if (pathMap.isEmpty) None
    else pathMap.collectFirst { case (name, path) if name.equalsIgnoreCase(short) => path }

  private val SqlDelimitedIdentifier = """(?:`(?:``|[^`])*+`|"(?:[^"]|"")*+")"""
  private val SqlColumnIdentifier    = s"(?:$SqlDelimitedIdentifier|[\\w$$]++)"
  private val SqlColumnList = """\s*+""" + SqlColumnIdentifier +
    ("""(?:\s*+,\s*+""" + SqlColumnIdentifier + """)*+\s*+""")
  private val SqlSetOperators = Seq("UNION", "INTERSECT", "EXCEPT", "MINUS")

  private def columnListInsertPattern(target: String): Regex =
    s"(?is)^\\s*INSERT\\s+INTO\\s+(?:`$target`|$target)\\s*+\\(($SqlColumnList)\\)\\s++(SELECT\\b.++)$$".r

  private def matchColumnListInsert(stmt: String, code: String, pattern: Regex): Option[(Seq[String], String)] =
    pattern.findFirstMatchIn(code).map { m =>
      splitTopLevelCsv(m.group(1)).map(translateNativeIdentifier) -> stmt.substring(m.start(2))
    }

  /** Transform openivm's `WITH ... INSERT INTO openivm_delta_<view> (cols) SELECT * FROM <lastCte>`
    * tail into a Spark CTAS that materialises the view delta to a per-refresh
    * Delta scratch path:
    *   {{{
    *     CREATE OR REPLACE TABLE delta.`<viewDeltaPath>` USING DELTA AS
    *       <CTEs>
    *       SELECT cteCol1 AS insertCol1, … FROM <lastCte>
    *   }}}
    * The aliases match openivm's INSERT column list so downstream readers see
    * the user-facing column names.
    */
  private[common] def rewriteInsertToCtas(
      stmt: String,
      viewLogicalName: String,
      viewDeltaPath: String,
      caseSensitive: Boolean = false
  ): String = {
    val target = "openivm_delta_" + java.util.regex.Pattern.quote(viewLogicalName)
    val code   = maskSqlComments(stmt)
    val insertRe =
      s"(?is)\\bINSERT\\s+INTO\\s+(?:`$target`|$target)\\s*+\\(($SqlColumnList)\\)\\s++SELECT\\s++\\*\\s++FROM\\s++($SqlColumnIdentifier)\\s*+$$".r

    insertRe.findFirstMatchIn(code) match {
      case None =>
        rewriteInsertToCtasFallback(stmt, code, target, viewDeltaPath)
      case Some(m) =>
        val insertCols  = splitTopLevelCsv(m.group(1)).map(translateNativeIdentifier)
        val lastCteName = translateNativeIdentifier(m.group(2))
        val ctePrefix   = stmt.substring(0, m.start).trim

        val name = unquoteSqlIdentifier(lastCteName)
        val cteCols = cteHeaders(ctePrefix)
          .find { header =>
            header.depth == 0 && (if (caseSensitive) header.name == name else header.name.equalsIgnoreCase(name))
          }
          .map(_.columns.map(_.token))
          .filter(_.size == insertCols.size)
        val select = cteCols match {
          case Some(columns) =>
            val selectCols = columns
              .map(translateNativeIdentifier)
              .zip(insertCols)
              .map { case (src, tgt) => s"$src AS $tgt" }
              .mkString(", ")
            s"SELECT $selectCols FROM $lastCteName"
          case None =>
            // INSERT assigns names by position even when the source has only inferred column names.
            s"SELECT * FROM $lastCteName AS openivm_stage (${insertCols.mkString(", ")})"
        }

        val escapedPath = viewDeltaPath.replace("`", "``")
        s"""CREATE OR REPLACE TABLE delta.`$escapedPath` USING DELTA AS
           |$ctePrefix
           |$select""".stripMargin
    }
  }

  /** Fallback CTAS rewrite for the empty-placeholder INSERT form emitted by
    * openivm when one source table has no staging delta rows. openivm emits:
    * {{{
    *   INSERT INTO openivm_delta_<view> (col1, col2, …)
    *     SELECT CAST(NULL AS T1), CAST(NULL AS T2), … WHERE false
    * }}}
    * (no leading CTE, no `FROM` clause).  This wraps the SELECT in an inline
    * CTE so Spark can derive the schema and produce an empty-but-typed Delta
    * table, which statement C then reads (finding zero rows) to perform a
    * no-op refresh.
    */
  private def rewriteInsertToCtasFallback(
      stmt: String,
      code: String,
      target: String,
      viewDeltaPath: String
  ): String = {
    matchColumnListInsert(stmt, code, columnListInsertPattern(target)) match {
      case None => stmt
      case Some((insertCols, selectBody)) =>
        val colList     = insertCols.mkString(", ")
        val escapedPath = viewDeltaPath.replace("`", "``")
        s"""CREATE OR REPLACE TABLE delta.`$escapedPath` USING DELTA AS
           |WITH __openivm_placeholder ($colList) AS (
           |  $selectBody
           |)
           |SELECT * FROM __openivm_placeholder""".stripMargin
    }
  }

  /** Fallback CTAS rewrite for pragma-gated recompute-cascade delta INSERTs
    * that omit the target column list and instead rely on positional insert
    * into the pre-created DuckDB `openivm_delta_<view>` table:
    *
    *   INSERT INTO openivm_delta_<view>
    *   SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_<view>
    *   UNION ALL
    *   SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_<view>
    *
    * Spark CTAS has no pre-declared target schema, so the trailing metadata
    * expressions must be aliased explicitly as `openivm_multiplicity` /
    * `openivm_timestamp` before materialising the SELECT.
    */
  private def rewriteInsertNoColumnListToCtas(
      stmt: String,
      viewLogicalName: String,
      viewDeltaPath: String
  ): String = {
    val bareInsertRe = ("(?is)^\\s*INSERT\\s+INTO\\s+(?:`?openivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) +
      "`?)\\s++(SELECT\\b.++)$").r

    bareInsertRe.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val selectBodyUpper = m.group(1).toUpperCase
        if (
          !selectBodyUpper.contains(s"OPENIVM_OLD_${viewLogicalName.toUpperCase}") &&
          !selectBodyUpper.contains(s"OPENIVM_NEW_${viewLogicalName.toUpperCase}")
        ) {
          stmt
        } else {
          val multAliased = """(?i)CAST\(\s*[+-]?\d+\s+AS\s+INTEGER\s*\)(?!\s+AS\s+openivm_multiplicity\b)""".r
            .replaceAllIn(m.group(1).trim, m0 => s"${m0.matched} AS openivm_multiplicity")
          val tsAliased = """(?i)\bCURRENT_TIMESTAMP(?:\(\))?(?!\s+AS\s+openivm_timestamp\b)""".r
            .replaceAllIn(multAliased, m0 => s"${m0.matched} AS openivm_timestamp")
          val escapedPath = viewDeltaPath.replace("`", "``")
          s"""CREATE OR REPLACE TABLE delta.`$escapedPath` USING DELTA AS
             |$tsAliased""".stripMargin
        }
    }
  }

  private def companionSource(stage: String, target: String, membership: String): String =
    s"FROM $stage d LEFT SEMI JOIN $target m ON $membership WHERE d.openivm_multiplicity > 0"

  /** Rewrite the AGGREGATE_GROUP / AGGREGATE_HAVING retract companion INSERT
    * (emitted by openivm when `force_view_delta_cascade=true`):
    *
    *   INSERT INTO openivm_delta_<view> (cols)
    *   SELECT d.<key>, 0, …, -1
    *   FROM   openivm_delta_<view> d
    *   WHERE  d.openivm_multiplicity > 0 AND d.openivm_timestamp > '…'::TIMESTAMP
    *     AND  EXISTS (SELECT 1 FROM openivm_data_<view> m WHERE …);
    *
    * into:
    *
    *   INSERT INTO delta.`<viewDeltaPath>` (cols)
    *   SELECT d.<key>, 0, …, -1
    *   FROM   delta.`<viewDeltaPath>` d LEFT SEMI JOIN <mvName> m ON …
    *   WHERE  d.openivm_multiplicity > 0;
    *
    * Notes:
    *  - The `openivm_timestamp` predicate is stripped (the per-refresh
    *    view-delta path contains only this refresh's rows, no historical
    *    timestamp filter needed).
    *  - Uses `INSERT INTO delta.\`<path>\`` (append) NOT `CREATE OR REPLACE`,
    *    so the retract rows are added to the existing CTAS output rather
    *    than replacing it.
    */
  private def rewriteViewDeltaCompanion(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      viewDeltaPath: String
  ): String = {
    var s     = stmt
    val stage = s"delta.`${viewDeltaPath.replace("`", "``")}`"

    // Replace the INSERT target: `INSERT INTO openivm_delta_<view>` → `INSERT INTO delta.\`<path>\``
    val insertTargetRe = ("(?i)INSERT\\s+INTO\\s+`?openivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "`?").r
    s = insertTargetRe.replaceAllIn(
      s,
      java.util.regex.Matcher.quoteReplacement(s"INSERT INTO $stage")
    )

    // Replace the FROM/EXISTS source delta-view references: `openivm_delta_<view>` → `delta.\`<path>\``
    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    s = deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(stage))

    // Replace data-table reference inside the EXISTS subquery: `openivm_data_<view>` → MV table name
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    val mvSqlName = backtickMvName(mvName)
    s = dataViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(mvSqlName))

    // Strip the openivm_timestamp predicate (the view-delta path is per-refresh
    // scratch; no historical timestamp horizon to filter against).
    s = stripTimestampPredicate(s)

    // Inside EXISTS, Spark can bind d.key as a field of an inner column named d.
    // A semi join binds both aliases locally and never multiplies a retract.
    val from = findTopLevelSqlKeyword(s, 0, s.length, "FROM").getOrElse(return s)
    val key  = s"d\\.$SqlColumnIdentifier\\s*(?:<=>|IS\\s+NOT\\s+DISTINCT\\s+FROM)\\s*m\\.$SqlColumnIdentifier"
    val probe = ("(?is)FROM\\s+" + java.util.regex.Pattern.quote(stage) +
      "\\s+d\\s+WHERE\\s+d\\.openivm_multiplicity\\s*>\\s*0\\s+AND\\s+EXISTS\\s*\\(\\s*SELECT\\s+1\\s+FROM\\s+" +
      java.util.regex.Pattern.quote(mvSqlName) + s"\\s+m\\s+WHERE\\s+($key(?:\\s+AND\\s+$key)*+)\\s*\\)\\s*").r
    s.substring(from) match {
      case probe(membership) => s.substring(0, from) + companionSource(stage, mvSqlName, membership)
      case _                 => s
    }
  }

  // ── Statement C rewrite (MERGE INTO openivm_data_<view>) ─────────────────

  private def rewriteMvMerge(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      viewDeltaPath: String
  ): Seq[String] = {
    var s = stmt
    s = stripTimestampPredicate(s)

    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    val escapedPath = viewDeltaPath.replace("`", "``")
    s = deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(s"delta.`$escapedPath`"))

    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    val mvSqlName = backtickMvName(mvName)

    // First, replace all openivm_data_<view> references with the MV name.
    s = dataViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(mvSqlName))

    // After the replacement, if this is a MERGE with an alias, Spark/Delta
    // requires column references in the ON / WHEN clauses to use the alias
    // — not the fully-qualified table name.  Detect the alias from the
    // already-rewritten `MERGE INTO <mv> [AS] <alias> USING` and replace
    // any `<mv>.` column-ref prefixes in the body with `<alias>.`.
    // Note: the compiler may emit newlines between the alias and USING,
    // so whitespace matching must handle \n, not just spaces.
    val mergeIntoPrefix = s"MERGE INTO $mvSqlName"
    val usingRe         = "(?i)\\sUSING\\s".r
    val usingMatch      = usingRe.findFirstMatchIn(s)
    if (s.contains(mergeIntoPrefix) && usingMatch.isDefined) {
      val usingIdx = usingMatch.get.start
      val afterMv  = s.substring(mergeIntoPrefix.length, usingIdx).trim
      val alias = afterMv
        .replaceFirst("(?i)^AS\\s+", "")
        .replaceAll("\"", "")
        .trim
      if (alias.nonEmpty && alias.matches("\\w+")) {
        val mvDotPrefix = mvSqlName + "."
        val body        = s.substring(usingIdx)
        val fixedBody   = body.replace(mvDotPrefix, alias + ".")
        s = s.substring(0, usingIdx) + fixedBody
      }
    }

    val repairCte = "WITH openivm_repair_scope AS ("
    if (!s.contains(repairCte)) return Seq(s)

    val open = findMergeUsingOpenParen(s, 0).getOrElse(return Seq(s))
    if (!s.startsWith(repairCte, skipWhitespace(s, open + 1))) return Seq(s)
    val close = findMatchingCloseParen(s, open)
    if (close < 0) return Seq(s)

    // Analyze the repair source separately. Delta cannot read the MERGE target
    // inside a nested EXISTS in the same MERGE, even when the scope is empty.
    val rows = rewriteMemoryMainPrefix(s.substring(open + 1, close).trim)
    val view = s"openivm_repair_rows_${RewriteLineage.sha256Utf8(mvSqlName).take(16)}"
    Seq(
      s"CREATE OR REPLACE TEMP VIEW $view AS $rows",
      s"${s.substring(0, open)}$view${s.substring(close + 1)}",
      s"DROP VIEW IF EXISTS $view"
    )
  }

  // ── Statement C (SIMPLE_PROJECTION): bag-correct view-delta apply ─────────

  /** Rewrites the SIMPLE_PROJECTION view-delta apply (statement C of the SP
    * refresh program) into a Spark-executable **bag-correct** 3-statement
    * sequence.
    *
    * Input (single statement, DuckDB-target):
    * {{{
    *   INSERT INTO openivm_data_<view> SELECT <user_cols>
    *   FROM openivm_delta_<view>, generate_series(1, openivm_multiplicity::BIGINT)
    *   WHERE openivm_timestamp > '<ts>'::TIMESTAMP AND openivm_multiplicity > 0
    * }}}
    *
    * Output (three Spark statements, returned in execution order):
    *
    * Statement A — consolidate the view-delta into one net row per
    * `(user_cols)` group (mirroring DuckDB's `openivm_net` CTE at
    * `.temp/openivm/src/upsert/refresh_compiler.cpp:825-826`):
    * {{{
    *   CREATE OR REPLACE TEMPORARY VIEW `openivm_sp_net_<view>` AS
    *     SELECT <user_cols>, SUM(CAST(`openivm_multiplicity` AS BIGINT)) AS __openivm_net
    *     FROM delta.<viewDeltaPath>
    *     GROUP BY <user_cols>
    *     HAVING SUM(CAST(`openivm_multiplicity` AS BIGINT)) != 0
    * }}}
    *
    * Statement B — MERGE-DELETE all MV rows matching any negative-net group.
    * Delta `WHEN MATCHED THEN DELETE` deletes ALL matching MV rows per source
    * row by design here — this is the **over-delete** that Statement C
    * compensates for. Marked with `SimpleProjectionDeleteMergeMarker` so the
    * dispatcher can skip it when the view-delta has no negative-multiplicity
    * rows.
    * {{{
    *   /*OPENIVM_SIMPLE_PROJECTION_DELETE_MERGE*/
    *   MERGE INTO <mv> AS v
    *   USING (SELECT <user_cols> FROM `openivm_sp_net_<view>` WHERE __openivm_net < 0) AS d
    *   ON v.<c1> IS NOT DISTINCT FROM d.<c1> AND ...
    *   WHEN MATCHED THEN DELETE
    * }}}
    *
    * Statement C — INSERT the bag-correct count for every affected group:
    *   - For groups with `_net > 0`: insert `_net` copies (positive-side
    *     INSERT, equivalent to DuckDB's
    *     `INSERT … FROM openivm_net, generate_series(1, _net)` at
    *     `refresh_compiler.cpp:854-860`).
    *   - For groups with `_net < 0`: re-INSERT `max(0, _cur + _net)` copies
    *     where `_cur` is the **pre-DELETE** MV bag-count for the group, read
    *     via Delta time travel `delta.<mvLocation> VERSION AS OF <V>`. This
    *     restores the `(_cur - |_net|)` copies that Statement B over-deleted.
    *
    * Reference DuckDB-side `rowid + ROW_NUMBER()` per-group delete
    * (`refresh_compiler.cpp:828-852`) is functionally equivalent: it removes
    * exactly `|_net|` copies per group. Spark Delta has no exposed `rowid`
    * usable in a MERGE/DELETE predicate, so we instead over-delete and
    * replenish from a Delta-time-travel snapshot of the MV taken at
    * `mvVersionBeforeRefresh` — the version visible at refresh start, which
    * is the pre-DELETE state because no other statements in the SP refresh
    * program touch `<mv>` between refresh-start and Statement B.
    *
    * Bag-correctness guarantee: for every `(user_cols)` group `g`, letting
    * `cur_g` be the pre-refresh MV bag-count and `net_g` be the delta net,
    *   - `net_g >  0` → MV ends with `cur_g + net_g` copies of `g`
    *                   (DELETE skips `g`, INSERT adds `net_g` new copies).
    *   - `net_g <  0` → MV ends with `max(0, cur_g + net_g)` copies of `g`
    *                   (DELETE removes all `cur_g` copies, INSERT adds
    *                   `max(0, cur_g + net_g)` back).
    *   - `net_g == 0` → MV unchanged.
    *
    * Failure mode this fixes: when an upstream cascade compaction (or even
    * the initial CREATE, which inserts each source row independently) leaves
    * the MV with N value-equal copies of a tuple, and a subsequent
    * incremental refresh retracts ONLY M < N of those source rows (delta
    * carries `_net = -M`), the pre-fix value-equality
    * `MERGE … WHEN MATCHED THEN DELETE` removed ALL N copies, leaving
    * `N - M` MV rows missing. This was the SF=10 `gold.fact_holdings
    * diff=18` failure shape and the `fact_watches` SF=3 failure documented
    * in `.research/OPENIVM-BUG.md`. See `SimpleProjectionBagDeleteSpec`
    * for the unit-scale regression coverage.
    *
    * Multiplicity expansion via `LATERAL VIEW EXPLODE(SEQUENCE(...))` is the
    * Spark-side equivalent of openivm's `generate_series(1, mul::BIGINT)`
    * (`refresh_compiler.cpp:813-820, 854-860`). The positive-multiplicity
    * filter MUST stay inside the inner subquery so that `SEQUENCE(1, n)` is
    * never evaluated with `n <= 0` — Spark's `SEQUENCE` defaults step to
    * `-1` when `stop < start` and returns the descending `[1, 0]` /
    * `[1, 0, -1]` etc., which would over-insert.
    *
    * If `mvVersionBeforeRefresh` is `None`, falls back to reading the
    * post-DELETE MV state (which yields `_cur = 0` for every retracted
    * group, so the bag-replenish becomes a no-op — i.e. the pre-fix
    * over-delete behaviour). REFRESH supplies the recorded version or a
    * proven row-equivalent snapshot after target maintenance.
    */
  private def rewriteSimpleProjectionDataInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      mvLocation: String,
      viewDeltaPath: String,
      mvVersionBeforeRefresh: Option[Long],
      floatingColumns: Set[String] = Set.empty,
      storedTypes: Map[String, DataType] = Map.empty
  ): Seq[String] = {
    // Extract user columns from the SIMPLE_PROJECTION apply statement. Older
    // openivm emitted FROM openivm_delta_<view> directly; current openivm first
    // materialises an openivm_net CTE and inserts from that net relation.
    val insertSelectPrefix = (
      "(?is)^INSERT\\s+INTO\\s+openivm_data_" + java.util.regex.Pattern.quote(viewLogicalName) + "\\s+SELECT\\b"
    ).r
    val sourceName = "openivm_net|openivm_delta_" + java.util.regex.Pattern.quote(viewLogicalName)
    val source     = ("(?is)^FROM\\s+(?:`(?:" + sourceName + ")`|(?:" + sourceName + "))(?=\\s|[,;]|$)").r
    val userCols = (for {
      insert <- findTopLevelSqlKeyword(stmt, 0, stmt.length, "INSERT")
      prefix <- insertSelectPrefix.findPrefixMatchOf(stmt.substring(insert))
      start = insert + prefix.end
      from <- findTopLevelSqlKeyword(stmt, start, stmt.length, "FROM")
      if source.findPrefixMatchOf(stmt.substring(from)).nonEmpty
    } yield splitTopLevelCsv(stmt.substring(start, from)).map(normalizeColumnRef)).getOrElse(Nil)

    if (userCols.isEmpty) return Nil

    // Unique-per-MV temp view name. `viewLogicalName` is the short MV name
    // (`TableIdentifier.table`), normally a bare ident; backtick-escaped at
    // the use site to be safe.
    simpleProjectionBagApply(
      userCols,
      s"openivm_sp_net_$viewLogicalName",
      mvName,
      mvLocation,
      viewDeltaPath,
      mvVersionBeforeRefresh,
      floatingColumns,
      storedTypes
    )
  }

  /** Statements A, B and C of [[rewriteSimpleProjectionDataInsert]] for a view delta whose rows hold `userCols`
    * and their multiplicity, with the net view named `netView`.
    */
  private[spark] def simpleProjectionBagApply(
      userCols: Seq[String],
      netView: String,
      mvName: TableIdentifier,
      mvLocation: String,
      viewDeltaPath: String,
      mvVersionBeforeRefresh: Option[Long],
      floatingColumns: Set[String],
      storedTypes: Map[String, DataType]
  ): Seq[String] = {
    val mv                = backtickMvName(mvName)
    val deltaRef          = s"delta.`${viewDeltaPath.replace("`", "``")}`"
    val colList           = userCols.mkString(", ")
    val netViewBackticked = s"`${netView.replace("`", "``")}`"

    // NULL-safe value-equality (mirrors DuckDB's `IS NOT DISTINCT FROM`)
    val signedZero = signedZeroColumns(userCols, floatingColumns)
    val nullSafeEq = (lhs: String, rhs: String) => bagRowEquality(lhs, rhs, userCols, signedZero)
    // A change row carries the refresh program's type for its value, which a view created before its DECIMAL product
    // or quotient took Spark's type (#353) does not store. Net and match change rows at the stored type, the value
    // each stored copy holds, however the Spark line widens a comparison.
    def stored(c: String): String =
      storedTypes
        .get(c.stripPrefix("`").stripSuffix("`").replace("``", "`").toLowerCase(java.util.Locale.ROOT))
        .fold(c)(dataType => s"CAST($c AS ${dataType.sql})")
    // Spark's grouping turns -0.0 into 0.0. Group floating-point values by their text,
    // which differs for the two zeros, and keep the stored value of each group.
    def grouped(prefix: String, value: String => String): (String, String) = {
      val selected = userCols.map { c =>
        val v = value(s"$prefix$c")
        if (signedZero(c)) s"MAX($v) AS $c" else if (v == c) c else s"$v AS $c"
      }
      val keys = userCols.map { c =>
        val v = value(s"$prefix$c")
        if (signedZero(c)) s"CAST($v AS STRING)" else v
      }
      (selected.mkString(", "), keys.mkString(", "))
    }
    val (netColumns, netKeys)     = grouped("", stored)
    val (currentColumns, curKeys) = grouped("v.", identity)

    // ─── Statement A: consolidate the view-delta into one net row per group ───
    val createNetView =
      s"""|CREATE OR REPLACE TEMPORARY VIEW $netViewBackticked AS
          |SELECT $netColumns,
          |       SUM(CAST(`openivm_multiplicity` AS BIGINT)) AS __openivm_net
          |FROM $deltaRef
          |GROUP BY $netKeys
          |HAVING SUM(CAST(`openivm_multiplicity` AS BIGINT)) != 0""".stripMargin

    // ─── Statement B: MERGE-DELETE all MV rows in any negative-net group ───
    // This deletes ALL matching copies (Delta MERGE semantics), which
    // over-deletes when MV has more value-equal copies than |_net|.
    // Statement C compensates by re-inserting the bag-correct count.
    val deleteMergeSql = markSimpleProjectionDeleteMerge(
      s"""|MERGE INTO $mv AS v
          |USING (
          |  SELECT $colList
          |  FROM $netViewBackticked
          |  WHERE __openivm_net < 0
          |) AS d
          |ON ${nullSafeEq("v", "d")}
          |WHEN MATCHED THEN DELETE""".stripMargin
    )

    // ─── Statement C: bag-correct INSERT ───
    // Combines:
    //   • positive-net groups → insert `_net` copies (no over-delete to undo).
    //   • negative-net groups → insert `max(0, _cur + _net)` copies, where
    //                            `_cur` is the **pre-DELETE** MV bag-count
    //                            read via Delta time travel.
    val escapedMvLocation = mvLocation.replace("`", "``")
    val mvSnapshotRef = mvVersionBeforeRefresh match {
      case Some(v) => s"delta.`$escapedMvLocation` VERSION AS OF $v"
      case None    => s"delta.`$escapedMvLocation`"
    }

    val insertSql =
      s"""|INSERT INTO $mv
          |SELECT $colList
          |FROM (
          |  SELECT ${userCols.map(c => s"n.$c AS $c").mkString(", ")},
          |    CASE
          |      WHEN n.__openivm_net > 0 THEN n.__openivm_net
          |      WHEN n.__openivm_net < 0
          |        THEN GREATEST(
          |               CAST(0 AS BIGINT),
          |               COALESCE(a.__openivm_cur, CAST(0 AS BIGINT)) + n.__openivm_net
          |             )
          |      ELSE CAST(0 AS BIGINT)
          |    END AS __openivm_to_insert
          |  FROM $netViewBackticked n
          |  LEFT JOIN (
          |    SELECT $currentColumns, COUNT(*) AS __openivm_cur
          |    FROM $mvSnapshotRef v
          |    JOIN $netViewBackticked n2
          |      ON n2.__openivm_net < 0 AND ${nullSafeEq("v", "n2")}
          |    GROUP BY $curKeys
          |  ) a ON ${nullSafeEq("n", "a")}
          |) __openivm_src
          |LATERAL VIEW EXPLODE(
          |  SEQUENCE(CAST(1 AS BIGINT), __openivm_src.__openivm_to_insert)
          |) __openivm_lv AS __openivm_idx
          |WHERE __openivm_src.__openivm_to_insert > 0""".stripMargin

    Seq(createNetView, deleteMergeSql, insertSql)
  }

  // ── SIMPLE_AGGREGATE Statements C/D/E rewrite (ScalarUpdate) ─────────────

  /** Rewrites SIMPLE_AGGREGATE statements that target `openivm_data_<view>`:
    *
    *   C (CTE form): `WITH openivm_delta AS (SELECT SUM(mult*col) AS d_col FROM openivm_delta_<view> WHERE ts) UPDATE openivm_data_<view> SET col = COALESCE(col,0) + COALESCE((SELECT d_col FROM openivm_delta),0)`
    *     → Spark SQL doesn't support `WITH` before `UPDATE`, so the CTE is inlined
    *       into scalar subqueries: `UPDATE <mv> SET col = COALESCE(col,0) + COALESCE((SELECT SUM(mult*col) FROM delta.<viewDeltaPath>),0)`
    *
    *   D (recompute form): `UPDATE openivm_data_<view> SET col = <expr>`  (no WHERE)
    *     → `UPDATE <mv> SET col = <expr>`
    *
    *   E (null-reset form): `UPDATE openivm_data_<view> SET col=NULL WHERE NOT EXISTS (SELECT 1 FROM memory.main.<src> LIMIT 1)`
    *     → Delta Lake doesn't support subqueries in the UPDATE WHERE clause, so this
    *       is rewritten as a MERGE that evaluates the source row-count in the USING clause:
    *       `MERGE INTO <mv> AS v USING (SELECT COUNT(*) AS _cnt FROM \`<src>\`) AS _chk ON TRUE WHEN MATCHED AND _chk._cnt = 0 THEN UPDATE SET col=NULL`
    */
  private def rewriteScalarUpdate(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      viewDeltaPath: String
  ): String = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    val deltaRef    = s"delta.`$escapedPath`"
    val mvRef       = backtickMvName(mvName)

    // Replace openivm_data_<view> → actual MV name
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))

    // Rewrite memory.main.<source> for the null-reset NOT EXISTS subquery
    s = rewriteMemoryMainPrefix(s)

    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    val hasCte = s.trim.toUpperCase.startsWith("WITH")
    if (hasCte || deltaViewRe.findFirstIn(s).isDefined) {
      s = stripTimestampPredicate(deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(deltaRef)))
    }
    if (hasCte) {
      // CTE form (Statement C): Spark SQL doesn't support WITH before UPDATE; inline the CTE
      s = inlineOpeniVmDeltaCte(s, deltaRef)
    } else if (s.toUpperCase.contains("WHERE NOT EXISTS")) {
      // Null-reset form (Statement E): Delta doesn't support subqueries in UPDATE WHERE;
      // rewrite as MERGE using the source table count in the USING clause.
      s = rewriteNullResetAsMerge(s, mvRef)
    } else if (s.contains("openivm_touched")) {
      s = rewriteGroupSignFixupAsMerge(s, mvRef, deltaRef)
    }
    // Recompute form (Statement D) needs no special handling beyond name replacement.
    s
  }

  /** Rewrites `DELETE FROM openivm_data_<view>` → `DELETE FROM <mv>`.
    *
    * Emitted by openivm for:
    *   - non-additive aggregates (MIN/MAX) before the full-recompute INSERT
    *     (no WHERE clause, no timestamp predicate);
    *   - GROUP_RECOMPUTE statement 2 (WHERE EXISTS referencing
    *     `openivm_affected_<view>` temp object — no timestamp predicate);
    *   - AGGREGATE_GROUP + has_minmax: `DELETE FROM openivm_data_<view> AS
    *     openivm_tgt WHERE EXISTS (SELECT 1 FROM (SELECT DISTINCT <keys>
    *     FROM openivm_delta_<view>) AS openivm_aff WHERE …)` — inline affected-
    *     keys subquery, needs `openivm_delta_<view>` → `delta.<viewDeltaPath>`
    *     substitution AND the surrounding `DELETE … WHERE EXISTS` reshaped to
    *     a `MERGE … WHEN MATCHED THEN DELETE` because Delta Lake disallows
    *     subqueries in DELETE WHERE conditions
    *     (refresh_compiler.cpp:372-387, refresh_helpers.cpp:195-218);
    *   - WINDOW_PARTITION delete-by-partition (WHERE <part_col> IN (SELECT
    *     DISTINCT <part_col> FROM openivm_delta_<source> WHERE openivm_timestamp > '<ts>'::TIMESTAMP)
    *     — the timestamp predicate must be stripped because the Spark-side
    *     staging-delta temp view already restricts visible rows to the pending
    *     batch).
    *
    * `stripTimestampPredicate` is a safe no-op when the inner subquery has no
    * timestamp filter (MIN/MAX, AGGREGATE_GROUP+minmax, and GROUP_RECOMPUTE shapes).
    */
  private def rewriteScalarDeleteMv(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      viewDeltaPath: String
  ): Seq[String] = {
    val mvRef = backtickMvName(mvName)
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))
    s = rewriteMemoryMainPrefix(s)
    s = stripTimestampPredicate(s)
    // AGGREGATE_GROUP+minmax affected-keys subquery references the view delta
    // table inline (no separate openivm_affected_<view> temp object).  Repoint
    // those references at the per-refresh CTAS Delta path.  No-op for SIMPLE_
    // AGGREGATE MIN/MAX (no openivm_delta_<view> reference in the DELETE) and
    // for GROUP_RECOMPUTE (which uses the openivm_affected_<view> temp view).
    val escapedPath = viewDeltaPath.replace("`", "``")
    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    s = deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(s"delta.`$escapedPath`"))
    // openivm's self-join SIMPLE_PROJECTION delete keys on the virtual `rowid`
    // column of `openivm_data_<v>` (a DuckDB-only pseudo-column). Spark Delta
    // has no rowid, so the rewrite cannot be executed. Drop the DELETE so the
    // CREATE-time apply probe demotes the MV to FULL_REFRESH via
    // `simple_projection_no_apply` instead of producing a runtime error.
    if (referencesRowid(s)) return Seq.empty
    // Delta Lake forbids DELETE subqueries and DELETE ... USING. Rewrite the
    // affected-key delete forms that openivm emits for outer-join partial
    // recompute into Delta-compatible MERGE ... WHEN MATCHED THEN DELETE.
    val usingRewritten = rewriteDeleteUsingAsMerge(s, mvRef)
    if (usingRewritten != s) return Seq(usingRewritten)
    val inRewritten = rewriteDeleteInAsMerge(s, mvRef)
    if (inRewritten.nonEmpty) return inRewritten
    val existsRewritten = rewriteDeleteExistsDisjunctionAsMerges(s, mvRef)
    if (existsRewritten.nonEmpty) return existsRewritten
    Seq(rewriteDeleteExistsAsMerge(s, mvRef))
  }

  /** Rewrites the full-recompute `INSERT INTO openivm_data_<view> WITH scan_0 … SELECT … FROM memory.main.<src>`
    * into `INSERT INTO <mv> WITH scan_0 … SELECT … FROM \`<src>\``.
    *
    * Emitted by openivm for:
    *   - non-additive aggregates (MIN/MAX) — the MV is cleared by a preceding
    *     ScalarDeleteMv statement and then fully re-populated from the live source;
    *   - GROUP_RECOMPUTE statement 3 (`WHERE EXISTS … openivm_affected_<view>`);
    *   - AGGREGATE_GROUP + has_minmax: `INSERT INTO openivm_data_<view> SELECT *
    *     FROM (<view_query_sql>) openivm_recompute WHERE EXISTS (SELECT 1 FROM
    *     (SELECT DISTINCT <keys> FROM openivm_delta_<view>) AS openivm_aff
    *     WHERE …)` — inline affected-keys subquery, needs `openivm_delta_<view>`
    *     → `delta.<viewDeltaPath>` substitution
    *     (refresh_compiler.cpp:372-387, refresh_helpers.cpp:195-218);
    *   - WINDOW_PARTITION recompute INSERT (`SELECT * FROM (<view_body>) openivm_recompute
    *     WHERE <part_col> IN (SELECT DISTINCT <part_col> FROM openivm_delta_<source>
    *     WHERE openivm_timestamp > '<ts>'::TIMESTAMP)`) — the timestamp predicate
    *     must be stripped because the Spark-side staging-delta temp view already
    *     restricts visible rows to the pending batch.
    *
    * `stripTimestampPredicate` is a safe no-op for the MIN/MAX, AGGREGATE_GROUP+minmax,
    * and GROUP_RECOMPUTE shapes (their INSERT WHERE clauses reference temp objects
    * or inline subqueries, not delta tables with timestamps).
    */
  private def rewriteScalarFullRecomputeInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      mvLocation: String,
      viewDeltaPath: String
  ): String = {
    val mvRef = backtickMvName(mvName)
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))
    s = rewriteMemoryMainPrefix(s)
    s = stripTimestampPredicate(s)
    // AGGREGATE_GROUP+minmax: inline affected-keys subquery references the
    // view delta table.  Repoint at the per-refresh CTAS Delta path.  No-op
    // for SIMPLE_AGGREGATE MIN/MAX and for the temp-table GROUP_RECOMPUTE form.
    val escapedPath = viewDeltaPath.replace("`", "``")
    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    s = deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(s"delta.`$escapedPath`"))
    val escapedLocation = mvLocation.replace("`", "``")
    s = rewriteInsertSelectStarFromSubquery(s, mvRef, s"delta.`$escapedLocation`")
    s
  }

  private def rewriteInsertSelectStarFromSubquery(stmt: String, mvRef: String, writeTargetRef: String): String = {
    val prefixRe = ("(?is)\\bINSERT\\s+INTO\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "\\s+SELECT\\s+\\*\\s+FROM\\s*\\(").r
    prefixRe.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val openIdx  = m.end - 1
        val closeIdx = findMatchingCloseParen(stmt, openIdx)
        if (closeIdx < 0) return stmt
        val afterSubquery = stmt.substring(closeIdx + 1)
        val aliasRe       = """(?is)^\s+(?:AS\s+)?((?!AS\b|WHERE\b)(?:`(?:``|[^`])+`|"(?:[a-zA-Z0-9_]+)"|\w+))(.*)$""".r
        aliasRe.findFirstMatchIn(afterSubquery) match {
          case None => stmt
          case Some(aliasMatch) =>
            val alias = aliasMatch.group(1)
            val rest  = aliasMatch.group(2)
            val inner = stmt.substring(openIdx + 1, closeIdx)
            finalSelectAliases(inner) match {
              case Nil => stmt
              case aliases =>
                val statementPrefix = stmt.substring(0, m.start).trim
                val projection      = aliases.map(c => s"$alias.$c").mkString(", ")
                val insertCols      = aliases.mkString(", ")
                val sourceSql =
                  if (statementPrefix.nonEmpty) {
                    s"""|(
                        |$statementPrefix
                        |SELECT $projection FROM ($inner) $alias$rest
                        |)""".stripMargin
                  } else {
                    s"""|(
                        |SELECT $projection FROM ($inner) $alias$rest
                        |)""".stripMargin
                  }
                val values = aliases.map(c => s"d.$c").mkString(", ")
                s"""|MERGE INTO $writeTargetRef AS v
                    |USING $sourceSql AS d
                    |ON false
                    |WHEN NOT MATCHED THEN INSERT ($insertCols) VALUES ($values)""".stripMargin
            }
        }
    }
  }

  private def finalSelectAliases(sql: String): Seq[String] = {
    val code = maskSqlComments(sql)
    (for {
      select <- findTopLevelSqlKeyword(code, 0, code.length, "SELECT")
      start    = skipWhitespace(code, select + "SELECT".length)
      modifier = Seq("DISTINCT", "ALL").find(startsWithSqlKeyword(code, start, _))
      columns  = modifier.fold(start)(word => start + word.length)
      from <- findTopLevelSqlKeyword(code, columns, code.length, "FROM")
      if !SqlSetOperators.exists(word => findTopLevelSqlKeyword(code, 0, from, word).nonEmpty)
      aliases = splitTopLevelCsv(code.substring(columns, from)).map(selectItemAlias)
      if aliases.forall(_.isDefined)
    } yield aliases.flatten).getOrElse(Nil)
  }

  private def selectItemAlias(item: String): Option[String] = {
    val asRe = s"(?is)^.+\\s+AS\\s+($SqlColumnIdentifier)$$".r
    asRe.findFirstMatchIn(item).map(m => normalizeColumnRef(m.group(1))).orElse {
      val sparkItem = SqlDelimitedIdentifier.r.replaceAllIn(
        item,
        m => java.util.regex.Matcher.quoteReplacement(translateNativeIdentifier(m.matched))
      )
      Try(CatalystSqlParser.parseExpression(sparkItem)).toOption.collect { case attribute: UnresolvedAttribute =>
        quoteColumnName(attribute.nameParts.last)
      }
    }
  }

  private[common] def findTopLevelSqlKeyword(
      sql: String,
      start: Int,
      endExclusive: Int,
      keyword: String
  ): Option[Int] = {
    var depth = 0
    var i     = start
    while (i < endExclusive) {
      sql.charAt(i) match {
        case '-' if i + 1 < endExclusive && sql.charAt(i + 1) == '-' =>
          i = consumeSqlLineComment(sql, i).min(endExclusive)
        case '/' if i + 1 < endExclusive && sql.charAt(i + 1) == '*' =>
          i = consumeSqlBlockComment(sql, i).min(endExclusive)
        case '\'' => i = consumeSqlSingleQuoted(sql, i).min(endExclusive)
        case '"'  => i = consumeSqlDoubleQuoted(sql, i).min(endExclusive)
        case '`'  => i = skipDelimited(sql, i, '`').min(endExclusive)
        case '('  => depth += 1; i += 1
        case ')'  => depth -= 1; i += 1
        case _ if depth == 0 && startsWithSqlKeyword(sql, i, keyword) => return Some(i)
        case _                                                        => i += 1
      }
    }
    None
  }

  private[common] def startsWithSqlKeyword(sql: String, start: Int, keyword: String): Boolean = {
    val end = start + keyword.length
    end <= sql.length &&
    sql.regionMatches(true, start, keyword, 0, keyword.length) &&
    (start == 0 || !isSqlIdentifierPart(sql.charAt(start - 1))) &&
    (end == sql.length || !isSqlIdentifierPart(sql.charAt(end)))
  }

  private def isSqlIdentifierPart(c: Char): Boolean = c.isLetterOrDigit || c == '_'

  private def consumeSqlSingleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '\'' && i + 1 < sql.length && sql.charAt(i + 1) == '\'') i += 2
      else if (sql.charAt(i) == '\'') return i + 1
      else i += 1
    }
    sql.length
  }

  private def consumeSqlLineComment(sql: String, start: Int): Int = {
    var i = start + 2
    while (i < sql.length && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') i += 1
    i
  }

  private def consumeSqlBlockComment(sql: String, start: Int): Int = {
    var depth = 1
    var i     = start + 2
    while (i < sql.length && depth > 0) {
      if (i + 1 < sql.length && sql.charAt(i) == '/' && sql.charAt(i + 1) == '*') {
        depth += 1
        i += 2
      } else if (i + 1 < sql.length && sql.charAt(i) == '*' && sql.charAt(i + 1) == '/') {
        depth -= 1
        i += 2
      } else i += 1
    }
    i
  }

  private def consumeSqlDoubleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '"' && i + 1 < sql.length && sql.charAt(i + 1) == '"') i += 2
      else if (sql.charAt(i) == '"') return i + 1
      else i += 1
    }
    sql.length
  }

  /** Rewrites `DELETE FROM <mv> AS t USING <source> s WHERE <match>` into a
    * Delta-compatible delete MERGE. Handles an optional leading CTE by moving it
    * inside the MERGE source subquery.
    */
  private def rewriteDeleteUsingAsMerge(stmt: String, mvRef: String): String = {
    val deleteRe = ("(?is)^(.*?)\\bDELETE\\s+FROM\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "(?:\\s+AS\\s+(\\w+))?\\s+USING\\s+(\\S+)\\s+(?:AS\\s+)?(\\w+)\\s+WHERE\\s+(.+?)\\s*;?\\s*$").r
    deleteRe.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val ctePrefix = m.group(1).trim
        val tgtAlias  = Option(m.group(2)).getOrElse("v")
        val src       = m.group(3).trim
        val srcAlias  = m.group(4).trim
        val onCond    = m.group(5).trim
        // openivm's self-join SIMPLE_PROJECTION delete keys on the virtual
        // `rowid` column of `openivm_data_<v>`. Spark Delta tables have no
        // rowid, so rewriting that shape would emit a MERGE referencing a
        // non-existent column. Decline and let the CREATE-time apply probe
        // demote the MV to FULL_REFRESH via `simple_projection_no_apply`.
        if (referencesRowid(onCond)) stmt
        else {
          val usingSql =
            if (ctePrefix.nonEmpty) s"(\n$ctePrefix\nSELECT * FROM $src\n)"
            else src
          s"""|MERGE INTO $mvRef AS $tgtAlias
              |USING $usingSql AS $srcAlias
              |ON $onCond
              |WHEN MATCHED THEN DELETE""".stripMargin
        }
    }
  }

  private val rowidColumnRe = "(?i)(?<![A-Za-z0-9_])rowid(?![A-Za-z0-9_])".r

  private def referencesRowid(sql: String): Boolean =
    rowidColumnRe.findFirstIn(sql).isDefined

  /** Rewrites `DELETE FROM <mv> WHERE <col> IN (<subquery>) [OR ...]` into one
    * delete MERGE per top-level IN clause. Handles an optional leading CTE by
    * moving it inside each MERGE source subquery. Used for FULL OUTER projection
    * partial recompute over `openivm_left_key` / `openivm_right_key`.
    */
  private def rewriteDeleteInAsMerge(stmt: String, mvRef: String, nullSafeOnly: Boolean = false): Seq[String] = {
    val deleteRe = ("(?is)^(.*?)\\bDELETE\\s+FROM\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "(?:\\s+(?:AS\\s+)?(\\w+))?\\s+WHERE\\s+(.+?)\\s*;?\\s*$").r
    deleteRe.findFirstMatchIn(stmt) match {
      case None => Nil
      case Some(m) =>
        val ctePrefix = m.group(1).trim
        val tgtAlias  = Option(m.group(2)).getOrElse("v")
        val whereBody = m.group(3).trim
        rewriteNullSafeDeleteMemberships(whereBody, mvRef, tgtAlias, ctePrefix) match {
          case rewritten if rewritten.nonEmpty => rewritten
          case _ if nullSafeOnly               => Nil
          case _ =>
            val clauses = splitTopLevelOr(whereBody)
            val merges =
              clauses.flatMap(clause => inClauseToMergeWithOptionalCte(clause.trim, mvRef, tgtAlias, ctePrefix))
            if (merges.size == clauses.size) merges else Nil
        }
    }
  }

  // The IN projection and the NULL probe must reference the same key and affected relation.
  private val nullSafeDeleteMembership = {
    val ref = s"$SqlColumnIdentifier(?:\\s*\\.\\s*$SqlColumnIdentifier)*"
    (s"(?is)^(?<target>$ref)\\s+IN\\s*\\(\\s*SELECT\\s+(?:DISTINCT\\s+)?" +
      s"(?<affectedAlias>\\w+)\\s*\\.\\s*(?<key>$SqlColumnIdentifier)\\s+FROM\\s+(?<rel>$ref|\\(.+?\\))" +
      """\s+(?:AS\s+)?\k<affectedAlias>\s*\)\s+OR\s+\(\s*\k<target>\s+IS\s+NULL\s+AND\s+""" +
      """EXISTS\s*\(\s*SELECT\s+1\s+FROM\s+\k<rel>\s+(?:AS\s+)?\k<affectedAlias>\s+WHERE\s+""" +
      """\k<affectedAlias>\s*\.\s*\k<key>\s+IS\s+NULL\s*\)\s*\)$""").r
  }

  private def unwrapDeleteCondition(condition: String): String =
    if (condition.startsWith("(") && findMatchingCloseParen(condition, 0) == condition.length - 1)
      condition.substring(1, condition.length - 1).trim
    else condition

  private def rewriteNullSafeDeleteMemberships(
      where: String,
      mvRef: String,
      targetAlias: String,
      ctePrefix: String
  ): Seq[String] = {
    def merge(clause: String): Option[String] =
      rewriteNullSafeDeleteMembership(unwrapDeleteCondition(clause.trim), mvRef, targetAlias, ctePrefix)

    merge(where).map(Seq(_)).getOrElse {
      val clauses = splitTopLevelOr(unwrapDeleteCondition(where))
      val merges  = clauses.flatMap(merge)
      if (merges.size == clauses.size) merges else Nil
    }
  }

  private def rewriteNullSafeDeleteMembership(
      where: String,
      mvRef: String,
      targetAlias: String,
      ctePrefix: String
  ): Option[String] = {
    val targetRef = (s"(?is)^(?:${java.util.regex.Pattern.quote(targetAlias)}\\s*\\.\\s*)?($SqlColumnIdentifier)$$").r
    for {
      membership <- nullSafeDeleteMembership.findFirstMatchIn(where)
      target     <- targetRef.findFirstMatchIn(membership.group("target"))
      relation = membership.group("rel")
      if !relation.startsWith("(") || findMatchingCloseParen(relation, 0) == relation.length - 1
      using  = if (ctePrefix.isEmpty) relation else s"(\n$ctePrefix\nSELECT * FROM $relation\n)"
      key    = translateNativeIdentifier(membership.group("key"))
      column = translateNativeIdentifier(target.group(1))
    } yield s"""|MERGE INTO $mvRef AS v
                |USING $using AS d
                |ON v.$column <=> d.$key
                |WHEN MATCHED THEN DELETE""".stripMargin
  }

  private def inClauseToMergeWithOptionalCte(
      clause: String,
      mvRef: String,
      tgtAlias: String,
      ctePrefix: String
  ): Option[String] = {
    val openIdx = clause.toUpperCase.indexOf(" IN ")
    if (openIdx < 0) return None
    val lhs  = clause.substring(0, openIdx).trim
    val rest = clause.substring(openIdx + 4).trim
    if (!rest.startsWith("(")) return None
    val close = findMatchingCloseParen(rest, 0)
    if (close < 0) return None
    val subq = rest.substring(1, close).trim
    if (rest.substring(close + 1).trim.nonEmpty) return None
    val rhsCol = selectedColumnAlias(subq).getOrElse(return None)
    // openivm's self-join SIMPLE_PROJECTION delete keys on the virtual `rowid`
    // column. Spark Delta has no rowid, so decline and let the CREATE-time
    // apply probe demote the MV to FULL_REFRESH via `simple_projection_no_apply`.
    if (referencesRowid(lhs) || referencesRowid(subq)) return None
    val source =
      if (ctePrefix.nonEmpty) s"(\n$ctePrefix\n$subq\n)"
      else s"($subq)"
    Some(
      s"""|MERGE INTO $mvRef AS $tgtAlias
          |USING $source AS d
          |ON $tgtAlias.$lhs IS NOT DISTINCT FROM d.$rhsCol
          |WHEN MATCHED THEN DELETE""".stripMargin
    )
  }

  private def selectedColumnAlias(selectSql: String): Option[String] = {
    val re = """(?is)^\s*SELECT\s+(?:DISTINCT\s+)?(.+?)\s+FROM\s+.+$""".r
    re.findFirstMatchIn(selectSql).flatMap { m =>
      val items = splitSelectList(m.group(1).trim)
      if (items.size != 1) None
      else {
        val item = items.head.trim
        val asRe = """(?is)^.+\s+AS\s+(`[^`]+`|\"[^\"]+\"|\w+)\s*$""".r
        val raw  = asRe.findFirstMatchIn(item).map(_.group(1)).getOrElse(item.split("\\.").last.trim)
        Some(normalizeColumnRef(raw))
      }
    }
  }

  private def normalizeColumnRef(col: String): String = {
    val token = translateNativeIdentifier(col.trim)
    if (token.startsWith("`") && token.endsWith("`")) token else quoteColumnName(token)
  }

  private def translateNativeIdentifier(token: String): String =
    if (token.length >= 2 && token.startsWith("\"") && token.endsWith("\""))
      quoteColumnName(token.substring(1, token.length - 1).replace("\"\"", "\""))
    else token

  private def quoteColumnName(name: String): String = s"`${name.replace("`", "``")}`"

  /** Rewrites the AGGREGATE_GROUP+minmax `DELETE FROM <mv> AS openivm_tgt
    * WHERE EXISTS (SELECT 1 FROM (<inner>) AS openivm_aff WHERE <match>)` form
    * into a Delta-compatible `MERGE INTO <mv> AS openivm_tgt USING (<inner>)
    * AS openivm_aff ON <match> WHEN MATCHED THEN DELETE`.
    *
    * Delta Lake's DELETE does not allow subqueries in the WHERE clause (it
    * raises DELTA_UNSUPPORTED_SUBQUERY), but MERGE accepts an arbitrary source
    * subquery, so reshaping is the only path that preserves the affected-keys
    * semantics.
    *
    * Returns the input unchanged if no such pattern is found (e.g. MIN/MAX
    * bare DELETE statements with no WHERE clause, or the GROUP_RECOMPUTE form
    * that already references a temp view rather than an inline subquery).
    *
    * Uses paren-aware extraction so nested subqueries inside the affected-keys
    * block (which the existing AGGREGATE_GROUP+minmax shape emits) are
    * captured correctly.
    */
  private def rewriteDeleteExistsAsMerge(stmt: String, mvRef: String): String = {
    val headerRe = ("(?is)\\bDELETE\\s+FROM\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "(?:\\s+(?:AS\\s+)?(\\w+))?\\s+WHERE\\s+EXISTS\\s*\\(").r
    headerRe.findFirstMatchIn(stmt) match {
      case None    => stmt
      case Some(m) =>
        // The EXISTS source can refer to CTEs defined before DELETE. Keep
        // those definitions in the MERGE source's query scope.
        val ctePrefix   = stmt.substring(0, m.start).trim
        val tgtAlias    = Option(m.group(1)).getOrElse("v")
        val existsOpen  = m.end - 1
        val existsClose = findMatchingCloseParen(stmt, existsOpen)
        if (existsClose < 0) return stmt
        val existsBody = stmt.substring(existsOpen + 1, existsClose).trim
        val trailing   = stmt.substring(existsClose + 1).trim
        // DuckDB's indexed GROUP_RECOMPUTE path retains target rows that also
        // occur in openivm_recompute_<view>, then applies INSERT OR REPLACE.
        // Delta has no matching unique-index restriction, and Spark rewrites
        // that later upsert to a plain INSERT. Delete every affected group here
        // so the pair remains equivalent without nesting EXISTS in Delta DELETE.
        val indexedGroupRecomputeGuard =
          trailing.toUpperCase.startsWith("AND") && trailing.toUpperCase.contains("NOT EXISTS") &&
            trailing.toUpperCase.contains("OPENIVM_RECOMPUTE_")
        // Other trailing predicates mean the surrounding context is more
        // complex than a supported affected-key form.
        if (trailing.nonEmpty && trailing != ";" && !indexedGroupRecomputeGuard) return stmt

        // EXISTS body forms (from refresh_helpers.cpp:195-218):
        //   (a) inline subquery — `SELECT 1 FROM (<sub>) AS <aff> WHERE <cond>`
        //   (b) temp object     — `SELECT 1 FROM <temp_obj> AS <aff> WHERE <cond>`
        val inlineRe = """(?is)^\s*SELECT\s+\S+\s+FROM\s+\(""".r
        inlineRe.findFirstMatchIn(existsBody) match {
          case Some(b) =>
            val subOpen  = b.end - 1
            val subClose = findMatchingCloseParen(existsBody, subOpen)
            if (subClose < 0) return stmt
            val subBody = existsBody.substring(subOpen + 1, subClose).trim
            val tail    = existsBody.substring(subClose + 1).trim
            val tailRe  = """(?is)^(?:AS\s+)?(\w+)\s+WHERE\s+(.+?)\s*$""".r
            tailRe
              .findFirstMatchIn(tail)
              .map { t =>
                val affAlias = t.group(1)
                val onCond   = normalizeDeleteExistsMatchAliases(t.group(2), tgtAlias, affAlias)
                val source   = if (ctePrefix.isEmpty) subBody else s"$ctePrefix\n$subBody"
                s"""|MERGE INTO $mvRef AS v
                  |USING (
                  |$source
                  |) AS d
                  |ON $onCond
                  |WHEN MATCHED THEN DELETE""".stripMargin
              }
              .getOrElse(stmt)
          case None =>
            val tempRe = """(?is)^\s*SELECT\s+\S+\s+FROM\s+(\S+)\s+(?:(?:AS\s+)?(\w+)\s+)?WHERE\s+(.+?)\s*$""".r
            tempRe
              .findFirstMatchIn(existsBody)
              .map { t =>
                val src = t.group(1)
                val onCond = Option(t.group(2)) match {
                  case Some(affAlias) => normalizeDeleteExistsMatchAliases(t.group(3), tgtAlias, affAlias)
                  case None if src.equalsIgnoreCase("openivm_affected") =>
                    // Native FULL OUTER projection deletes use an alias-free
                    // one-column affected-key CTE. Qualify its key separately
                    // from the target's two hidden join keys for Delta MERGE.
                    val keys = "(?i)(?<![A-Za-z0-9_.])(_k|openivm_left_key|openivm_right_key)(?![A-Za-z0-9_])".r
                    keys.replaceAllIn(
                      t.group(3),
                      k => s"${if (k.group(1).equalsIgnoreCase("_k")) "d" else "v"}.${k.group(1)}"
                    )
                  case None => normalizeDeleteExistsMatchAliases(t.group(3), tgtAlias, src)
                }
                val usingSql = if (ctePrefix.isEmpty) src else s"(\n$ctePrefix\nSELECT * FROM $src\n)"
                s"""|MERGE INTO $mvRef AS v
                  |USING $usingSql AS d
                  |ON $onCond
                  |WHEN MATCHED THEN DELETE""".stripMargin
              }
              .getOrElse(stmt)
        }
    }
  }

  /** Rewrites the composite WINDOW_PARTITION delete emitted as one EXISTS per
    * partition column, joined by top-level OR, into independent Delta MERGEs.
    * Sequential deletes preserve the original disjunction semantics while
    * avoiding Delta's unsupported DELETE subqueries.
    */
  private def rewriteDeleteExistsDisjunctionAsMerges(stmt: String, mvRef: String): Seq[String] = {
    val deleteRe = ("(?is)^\\s*DELETE\\s+FROM\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "(?:\\s+(?:AS\\s+)?(\\w+))?\\s+WHERE\\s+(.+?)\\s*;?\\s*$").r
    deleteRe.findFirstMatchIn(stmt).toSeq.flatMap { m =>
      val tgtAlias = Option(m.group(1)).getOrElse("v")
      val clauses  = splitTopLevelOr(m.group(2).trim)
      if (clauses.size < 2 || clauses.exists(c => !c.trim.toUpperCase.startsWith("EXISTS"))) Seq.empty
      else {
        val rewritten = clauses.map { clause =>
          val one = s"DELETE FROM $mvRef AS $tgtAlias WHERE ${clause.trim}"
          rewriteDeleteExistsAsMerge(one, mvRef)
        }
        if (rewritten.exists(_.trim.toUpperCase.startsWith("DELETE FROM"))) Seq.empty else rewritten
      }
    }
  }

  private def normalizeDeleteExistsMatchAliases(
      onCond: String,
      targetAlias: String,
      affectedAlias: String
  ): String =
    qualifyAlias(qualifyAlias(onCond, targetAlias, "v"), affectedAlias, "d")

  // ── WINDOW_PARTITION (RefreshType 5) statement rewrites ───────────────────

  /** Returns `true` when `upperCaseStmt` contains an `IN (SELECT …)` clause
    * (top-level, with a top-level `SELECT`). Used by the classifier to
    * distinguish the WINDOW_PARTITION DELETE/INSERT shapes from the MIN/MAX
    * and GROUP_RECOMPUTE / AGGREGATE_GROUP+minmax shapes.
    */
  private def containsInSubquery(upperCaseStmt: String): Boolean = {
    val re = """\bIN\s*\(\s*SELECT\b""".r
    re.findFirstIn(upperCaseStmt).isDefined
  }

  // Backreferences require the NULL probe to use the identical columns and relation,
  // including any literals inside an inline query.
  private[spark] val NullSafePartitionMembership =
    (raw"""(?s)\(openivm_target\.($SqlColumnIdentifier) IN \(SELECT openivm_aff\.($SqlColumnIdentifier) """ +
      raw"""FROM ($SqlColumnIdentifier|\(SELECT .+?\)) openivm_aff\) OR \(openivm_target\.\1 IS NULL AND """ +
      raw"""EXISTS \(SELECT 1 FROM \3 openivm_aff WHERE openivm_aff\.\2 IS NULL\)\)\)""").r

  /** Rewrites a WINDOW_PARTITION DELETE statement into one or more `MERGE INTO
    * <mv> AS v USING (<subquery>) AS d ON v.<col> <=> d.<col> WHEN MATCHED THEN
    * DELETE` statements, one per `IN (SELECT …)` clause in the WHERE.
    *
    * openivm emits the WINDOW_PARTITION DELETE as:
    * {{{
    *   DELETE FROM openivm_data_<v> WHERE
    *     <part_col_1> IN (SELECT DISTINCT <src_col_1> FROM openivm_delta_<src> WHERE openivm_timestamp > '<ts>'::TIMESTAMP)
    *     OR <part_col_2> IN (SELECT DISTINCT <src_col_2> FROM openivm_delta_<src> WHERE …)
    *     OR …
    * }}}
    * (One IN-clause per (partition column × source table) pair, OR-joined —
    * `refresh_compiler_aux.cpp:265-291`).
    *
    * Delta Lake does not support `IN (subquery)` in `DELETE` (see
    * `DeltaErrors.subqueryNotSupportedException`), so we split the OR-joined
    * IN-clauses and emit one MERGE per clause.  Running the MERGEs in
    * sequence is semantically equivalent: each MERGE deletes the rows
    * satisfying its clause, and the union of deletions matches the original
    * OR-joined predicate.
    *
    * The inner timestamp filter is stripped: the Spark staging delta temp
    * view already restricts visible rows to the pending refresh batch.
    *
    * @return one MERGE statement per IN-clause; an empty Seq if no IN-clause
    *         is found (callers should fall back to the original statement).
    */
  private def rewritePartitionScopedDelete(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier
  ): Seq[String] = {
    val mvRef = backtickMvName(mvName)
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))
    s = stripTimestampPredicate(s)

    val whereRe = ("(?is)^\\s*DELETE\\s+FROM\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "(?:\\s+AS\\s+(openivm_target))?\\s+WHERE\\s+(.+?)\\s*;?\\s*$").r
    val header = whereRe.findFirstMatchIn(s)
    // BuildNullSafeKeyMembership emits IN plus a NULL probe against the same keys.
    // Only lower a complete disjunction. An unmatched arm must never be dropped.
    val native = header.filter(_.group(1) != null).fold(Seq.empty[String]) { h =>
      val clauses = splitTopLevelOr(h.group(2).trim)
      val merges = clauses.collect {
        case NullSafePartitionMembership(target, key, source)
            if !source.startsWith("(") || findMatchingCloseParen(source, 0) == source.length - 1 =>
          s"""|MERGE INTO $mvRef AS v
              |USING $source AS d
              |ON d.$key <=> v.$target
              |WHEN MATCHED THEN DELETE""".stripMargin
      }
      if (merges.size == clauses.size) merges else Nil
    }
    if (native.nonEmpty) native
    else {
      // Other spellings of the same membership, as the native path misses them, lower here.
      val nullSafe = rewriteDeleteInAsMerge(s, mvRef, nullSafeOnly = true)
      if (nullSafe.nonEmpty) nullSafe
      else
        header match {
          case Some(h) if h.group(1) == null =>
            val clauses = splitTopLevelOr(h.group(2).trim)
            val merges  = clauses.flatMap(clause => inClauseToMerge(clause.trim, mvRef))
            if (merges.size == clauses.size && merges.nonEmpty) merges else Seq(s)
          case _ => Seq(s)
        }
    }
  }

  private case class ParsedInClause(targetCol: String, sourceExpr: String, subquery: String)

  private def parseSingleColumnInClause(clause: String): Option[ParsedInClause] = {
    val openIdx = clause.toUpperCase.indexOf(" IN ")
    if (openIdx < 0) return None
    val lhs = clause.substring(0, openIdx).trim
    if (lhs.startsWith("(") || lhs.contains(",")) return None
    val rest = clause.substring(openIdx + 4).trim
    if (!rest.startsWith("(")) return None
    val close = findMatchingCloseParen(rest, 0)
    if (close < 0) return None
    val subq     = rest.substring(1, close).trim
    val selectRe = """(?is)^\s*SELECT\s+(?:DISTINCT\s+)?(.+?)\s+FROM\s+.+$""".r
    selectRe.findFirstMatchIn(subq).flatMap { m =>
      val sourceExpr = stripProjectionAlias(m.group(1).trim)
      if (sourceExpr.contains(",")) None
      else Some(ParsedInClause(stripSqlIdentifier(lhs), sourceExpr, subq))
    }
  }

  private def stripProjectionAlias(expr: String): String =
    """(?is)^(.+?)\s+AS\s+(`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)\s*$""".r
      .findFirstMatchIn(expr)
      .map(_.group(1).trim)
      .getOrElse(expr)

  private def stripSqlIdentifier(ident: String): String =
    ident.trim.stripPrefix("`").stripSuffix("`")

  private def quoteIfNeeded(ident: String): String = {
    val clean = stripSqlIdentifier(ident)
    if (clean.matches("[A-Za-z_][A-Za-z0-9_]*")) clean
    else s"`${clean.replace("`", "``")}`"
  }

  /** Convert a single `<col> IN (SELECT …)` clause to a `MERGE INTO <mv> AS v
    * USING (<subquery>) AS d ON v.<col> <=> d.<col> WHEN MATCHED THEN DELETE`
    * statement.  Returns None when `clause` doesn't match the expected shape
    * (in which case the caller should bail out).
    */
  private def inClauseToMerge(clause: String, mvRef: String): Option[String] = {
    val openIdx = clause.toUpperCase.indexOf(" IN ")
    if (openIdx < 0) return None
    val lhs  = clause.substring(0, openIdx).trim
    val rest = clause.substring(openIdx + 4).trim // skip " IN "
    if (!rest.startsWith("(")) return None
    val close = findMatchingCloseParen(rest, 0)
    if (close < 0) return None
    if (rest.substring(close + 1).trim.nonEmpty) return None
    val subq = rest.substring(1, close).trim

    // Single-column IN: align the affected-key subquery's projection with the
    // target (MV) column name.  The DELETE LHS is the MV column, but the
    // subquery projects the *source* column; when the MV renames the base
    // column (`<src> AS <mvKey>`, e.g. `t_id AS trade_id`) the two differ, so
    // the ON clause's `d.<mvKey>` would reference a column the subquery never
    // exposes (UNRESOLVED_COLUMN).  Alias the source expression to the MV
    // column name so `d.<mvKey>` resolves.  This also keeps the shape valid after a
    // later dedup wrap (`rewriteDeleteMergeWithDedup`), whose outer projection
    // selects the MV key name from this source.
    if (!(lhs.startsWith("(") && lhs.endsWith(")"))) {
      parseSingleColumnInClause(clause) match {
        case Some(parsed) =>
          val keyAlias = quoteIfNeeded(parsed.targetCol)
          val aliasedSub =
            s"SELECT DISTINCT ${parsed.sourceExpr} AS $keyAlias FROM (${parsed.subquery}) openivm_key_src"
          return Some(
            s"""|MERGE INTO $mvRef AS v
                |USING ($aliasedSub) AS d
                |ON v.$keyAlias IS NOT DISTINCT FROM d.$keyAlias
                |WHEN MATCHED THEN DELETE""".stripMargin
          )
        case None => // fall through to the generic (composite / unparsable) shape
      }
    }

    // Strip surrounding parens on lhs (composite tuple form) if present —
    // although openivm's non-DuckLake path only emits single-column IN clauses.
    val lhsCols = if (lhs.startsWith("(") && lhs.endsWith(")")) {
      lhs.stripPrefix("(").stripSuffix(")").split(",").map(_.trim)
    } else {
      Array(lhs)
    }
    val onCond = lhsCols
      .map(c => s"v.$c IS NOT DISTINCT FROM d.$c")
      .mkString(" AND ")
    Some(
      s"""|MERGE INTO $mvRef AS v
          |USING ($subq) AS d
          |ON $onCond
          |WHEN MATCHED THEN DELETE""".stripMargin
    )
  }

  /** Split a SQL boolean expression on top-level `OR` (whitespace-delimited,
    * case-insensitive), respecting nesting of `(` `)` and single-quoted
    * string literals (with `''` as the escape for an embedded quote).
    *
    * Used to break the OR-joined IN-clauses in a WINDOW_PARTITION DELETE
    * predicate into independent per-clause units.
    */
  private def splitTopLevelOr(expr: String): Seq[String] = {
    val pieces = scala.collection.mutable.ArrayBuffer[String]()
    val sb     = new StringBuilder
    var depth  = 0
    var i      = 0
    while (i < expr.length) {
      val c = expr(i)
      c match {
        case '\'' =>
          sb += c
          i += 1
          var done = false
          while (i < expr.length && !done) {
            val sc = expr(i)
            sb += sc
            i += 1
            if (sc == '\'') {
              if (i < expr.length && expr(i) == '\'') {
                sb += expr(i)
                i += 1
              } else {
                done = true
              }
            }
          }
        case '(' =>
          depth += 1
          sb += c
          i += 1
        case ')' =>
          depth -= 1
          sb += c
          i += 1
        case _
            if depth == 0 &&
              i + 4 <= expr.length &&
              (expr(i) == 'O' || expr(i) == 'o') &&
              (expr(i + 1) == 'R' || expr(i + 1) == 'r') &&
              (i == 0 || expr(i - 1).isWhitespace) &&
              expr(i + 2).isWhitespace =>
          // Found a top-level OR (preceded by whitespace, followed by whitespace, depth 0).
          pieces += sb.toString
          sb.clear()
          i += 3 // skip "OR "
        case _ =>
          sb += c
          i += 1
      }
    }
    pieces += sb.toString
    pieces.toSeq.map(_.trim).filter(_.nonEmpty)
  }

  /** Rewrites the WINDOW_PARTITION INSERT: substitute `openivm_data_<v>` →
    * backticked MV name, `memory.main.<src>` → `` `<src>` `` for source-table
    * references, and strip the inner `openivm_timestamp > '<ts>'::TIMESTAMP`
    * predicate.
    *
    * Spark/Delta `INSERT INTO <table> SELECT … WHERE <col> IN (subquery)` is
    * supported (the IN-subquery restriction only applies to DELETE/UPDATE),
    * so the OR-joined IN-clauses are kept verbatim.
    */
  private def rewritePartitionScopedInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier
  ): String = {
    val mvRef = backtickMvName(mvName)
    val dataViewRe = ("(?i)\\bopenivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))
    s = rewriteMemoryMainPrefix(s)
    s = stripTimestampPredicate(s)
    s
  }

  private def rewriteCreateOrReplaceTempTableAsView(stmt: String): String =
    stageCreatePrefix.replaceFirstIn(stmt, "CREATE OR REPLACE TEMPORARY VIEW")

  /** Rewrite a WINDOW running-suffix `openivm_run_*` TEMP TABLE create.
    *
    * openivm emits these as materialised `CREATE OR REPLACE TEMP TABLE`s — they
    * are per-partition SNAPSHOTS (bounds/fast/fallback read the MV data table;
    * state reads the MV + run_fast) taken BEFORE the program mutates the MV
    * (the fallback DELETE+INSERT and the fast INSERT). A naive rewrite to a
    * lazy Spark `TEMPORARY VIEW` re-evaluates the snapshot AFTER the MV is
    * mutated, so bounds/fallback/state go stale (the backdated partition loses
    * its recomputed rows; the fast cascade reads post-insert state). We
    * therefore eagerly cache snapshots at creation time. The fast/fallback
    * filters stay lazy over cached bounds and need no separate materialization.
    * This matches openivm's materialised-temp-table
    * semantics. The trailing `DROP VIEW` (RunningWindowTempDrop) auto-uncaches.
    */
  private def rewriteRunningWindowTempCreate(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      mvLocation: String,
      mvVersionBeforeRefresh: Option[Long]
  ): Seq[String] = {
    // Bounds and state are pre-refresh reads. The live name is the fallback
    // when the caller cannot supply a Delta version.
    val ref = mvVersionBeforeRefresh match {
      case Some(version) => s"delta.`${mvLocation.replace("`", "``")}` VERSION AS OF $version"
      case None          => backtickMvName(mvName)
    }
    val s = rewriteRunningWindowSqlRefs(rewriteCreateOrReplaceTempTableAsView(stmt), viewLogicalName, ref)
    val nameRe =
      "(?is)CREATE\\s+OR\\s+REPLACE\\s+TEMPORARY\\s+VIEW\\s+`?([A-Za-z0-9_]+)`?\\s+AS".r
    nameRe.findFirstMatchIn(s) match {
      case Some(m)
          if m.group(1).equalsIgnoreCase(s"openivm_run_fast_$viewLogicalName") ||
            m.group(1).equalsIgnoreCase(s"openivm_run_fallback_$viewLogicalName") =>
        Seq(s)
      case Some(m) => Seq(s, s"CACHE TABLE `${m.group(1)}`")
      case None    => Seq(s)
    }
  }

  /** Rewrite the WINDOW running-suffix fast-path cascade delta INSERT.
    *
    * openivm emits (for a cascade-source cumulative window):
    * {{{
    *   INSERT INTO openivm_delta_<view>
    *   SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP
    *   FROM openivm_run_result_<view>
    * }}}
    *
    * The fallback cascade (`openivm_old`/`openivm_new` signed-multiset, emitted
    * earlier as a [[StatementKind.ViewDeltaInsert]]) CTAS-creates the
    * `viewDeltaPath`; this statement APPENDS the fast suffix rows to it. The
    * body's `openivm_data_<view>` / `memory.main.` / EXCLUDE / timestamp refs
    * are rewritten with the same helper as the fast MV insert so the two stay
    * consistent.
    */
  private def rewriteRunningWindowCascadeInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier,
      viewDeltaPath: String
  ): String = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    val insertTargetRe = ("(?i)INSERT\\s+INTO\\s+`?openivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "`?").r
    val retargeted = insertTargetRe.replaceFirstIn(
      stmt,
      java.util.regex.Matcher.quoteReplacement(s"INSERT INTO delta.`$escapedPath`")
    )
    rewriteRunningWindowSqlRefs(retargeted, viewLogicalName, backtickMvName(mvName))
  }

  private def rewriteRunningWindowSqlRefs(stmt: String, viewLogicalName: String, mvRef: String): String = {
    val rebound = replaceMvDataRef(stmt, viewLogicalName, mvRef)
    rewriteExcludeAsExcept(rewriteMemoryMainPrefix(stripTimestampPredicate(rebound)))
  }

  private def replaceMvDataRef(stmt: String, viewLogicalName: String, mvRef: String): String = {
    val dataViewRe = ("(?i)\\bopenivm_data_" + java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    dataViewRe.replaceAllIn(stmt, java.util.regex.Matcher.quoteReplacement(mvRef))
  }

  private def nativeReadPattern(name: String): scala.util.matching.Regex = {
    val quoted = java.util.regex.Pattern.quote(name)
    (s"(?i)\\bFROM\\s+(`$quoted`|$quoted)(?![\\w.$$`])").r
  }

  private def rewriteSnapshotCascadeReads(stmt: String, viewLogicalName: String, mvName: TableIdentifier): String = {
    if (nativeReadPattern(s"openivm_old_$viewLogicalName").findFirstIn(stmt).isEmpty) return stmt
    val matcher = nativeReadPattern(s"openivm_data_$viewLogicalName").pattern.matcher(stmt)
    val target  = backtickMvName(mvName)
    val out     = new StringBuilder
    var last    = 0
    scanSql(stmt) { (i, c, _) =>
      if ((c == 'F' || c == 'f') && isKeywordAt(stmt, i, "FROM") && matcher.region(i, stmt.length).lookingAt()) {
        out.append(stmt.substring(last, matcher.start(1))).append(target)
        last = matcher.end()
      }
    }
    if (last == 0) stmt else out.append(stmt.substring(last)).toString
  }

  private def rewriteRunningWindowTempDrop(stmt: String, viewLogicalName: String): String = {
    val re = ("(?i)^\\s*DROP\\s+TABLE\\s+IF\\s+EXISTS\\s+(`?openivm_run_[A-Za-z0-9_]+_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "`?)\\s*;?\\s*$").r
    stmt match {
      case re(name) => s"DROP VIEW IF EXISTS `${name.stripPrefix("`").stripSuffix("`")}`"
      case _        => stmt.replaceFirst("(?i)DROP\\s+TABLE", "DROP VIEW")
    }
  }

  /** Rewrites the pragma-gated `openivm_old_<view>` snapshot create into a
    * TEMPORARY VIEW over the MV's pre-refresh Delta version.
    */
  private def rewriteOldSnapshotCreate(
      stmt: String,
      viewLogicalName: String,
      mvLocation: String,
      mvVersionBeforeRefresh: Option[Long],
      materialize: Boolean
  ): String = {
    // A copyable program without a version must persist the old rows before modifying the MV.
    val snapshot = if (materialize) {
      val name   = s"openivm_old_$viewLogicalName"
      val prefix = (stageCreatePrefix.regex + s"\\s+`?${java.util.regex.Pattern.quote(name)}`?\\s+AS\\b").r
      prefix.replaceFirstIn(stmt, java.util.regex.Matcher.quoteReplacement(s"CREATE TABLE `$name` USING DELTA AS"))
    } else rewriteCreateOrReplaceTempTableAsView(stmt)
    replaceMvDataRef(
      stripTimestampPredicate(snapshot),
      viewLogicalName,
      deltaSnapshotRef(mvLocation, mvVersionBeforeRefresh)
    )
  }

  private def deltaSnapshotRef(location: String, version: Option[Long]): String = {
    val table = s"delta.`${location.replace("`", "``")}`"
    version.fold(table)(v => s"$table VERSION AS OF $v")
  }

  /** Rewrites current-diff and new-state source snapshots into Spark TEMPORARY
    * VIEWs. Their queries stay live over stable source staging / base tables
    * during the current refresh.
    */
  private def rewriteSourceSnapshotCreate(stmt: String): String = {
    var s = rewriteCreateOrReplaceTempTableAsView(stmt)
    s = stripTimestampPredicate(s)
    s = rewriteMemoryMainPrefix(s)
    s = rewriteExcludeAsExcept(s)
    s
  }

  /** Retargets a snapshot INSERT into the actual MV. Terminal current-diff
    * refreshes read openivm_current_<view> directly through the affected-key
    * filter instead of staging openivm_new_<view> for cascade.
    */
  private def rewriteSnapshotDataInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier
  ): String = {
    val insertTargetRe = ("(?i)\\bINSERT\\s+INTO\\s+openivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    insertTargetRe.replaceFirstIn(
      stmt,
      java.util.regex.Matcher.quoteReplacement(s"INSERT INTO ${backtickMvName(mvName)}")
    )
  }

  /** A full-table recompute has already written exactly the rows in openivm_new.
    * Read those published rows for the positive cascade delta instead of running
    * the entire recompute a second time. A partition/group replacement cannot
    * use this path because its target also contains unaffected rows.
    */
  private def reuseFullyReplacedTargetInCascade(
      statements: Seq[String],
      mvName: TableIdentifier,
      viewLogicalName: String
  ): Seq[String] = {
    val target     = backtickMvName(mvName)
    val newView    = s"openivm_new_$viewLogicalName"
    val fullDelete = s"DELETE FROM $target"
    val fullInsert = s"INSERT INTO $target SELECT * FROM $newView"
    def fromScratch(name: String) =
      ("(?i)\\bFROM\\s+(?:`" + java.util.regex.Pattern.quote(name) + "`|" +
        java.util.regex.Pattern.quote(name) + ")(?![\\w`])").r
    val newSource = fromScratch(newView)
    val oldSource = fromScratch(s"openivm_old_$viewLogicalName")

    statements.indices
      .collectFirst {
        case insertIdx
            if insertIdx > 0 && insertIdx + 1 < statements.size &&
              statements(insertIdx - 1).trim.equalsIgnoreCase(fullDelete) &&
              statements(insertIdx).trim.equalsIgnoreCase(fullInsert) &&
              statements(insertIdx + 1).trim.toUpperCase.startsWith("CREATE OR REPLACE TABLE DELTA.") &&
              oldSource.findFirstIn(statements(insertIdx + 1)).isDefined &&
              newSource.findAllIn(statements(insertIdx + 1)).size == 1 =>
          val cascade = statements(insertIdx + 1)
          statements.updated(
            insertIdx + 1,
            newSource.replaceFirstIn(
              cascade,
              java.util.regex.Matcher.quoteReplacement(s"FROM $target")
            )
          )
      }
      .getOrElse(statements)
  }

  private def rewriteCurrentSnapshotDrop(viewLogicalName: String): String =
    s"DROP VIEW IF EXISTS `openivm_current_$viewLogicalName`"

  private def rewriteSnapshotDrop(stmt: String, viewLogicalName: String, materializeOldSnapshot: Boolean): String = {
    val upper = stmt.toUpperCase
    if (upper.contains(s"OPENIVM_OLD_${viewLogicalName.toUpperCase}")) {
      val kind = if (materializeOldSnapshot) "TABLE" else "VIEW"
      s"DROP $kind IF EXISTS `openivm_old_$viewLogicalName`"
    } else
      s"DROP VIEW IF EXISTS `openivm_new_$viewLogicalName`"
  }

  // ── GROUP_RECOMPUTE (RefreshType 6) statement rewrites ────────────────────

  /** Rewrites the GROUP_RECOMPUTE Statement B into a Spark-executable
    * `CREATE OR REPLACE TEMPORARY VIEW` of the affected group keys.
    *
    * Input (DuckDB-target):
    * {{{
    *   CREATE OR REPLACE TEMP TABLE openivm_affected_<view> AS
    *     SELECT DISTINCT <keys> FROM (
    *       WITH scan_0 (…) AS (
    *         SELECT … FROM (SELECT * EXCLUDE (openivm_multiplicity, openivm_timestamp)
    *                        FROM openivm_delta_<src>
    *                        WHERE openivm_timestamp >= '<ts>'::TIMESTAMP)
    *       ), …
    *       SELECT … FROM projection_N
    *     ) openivm_src_<i>_<occ>
    *     UNION
    *     SELECT DISTINCT <keys> FROM (… memory.main.<src> …) openivm_src_<j>_<occ>;
    * }}}
    *
    * Output (Spark-executable):
    * {{{
    *   CREATE OR REPLACE TEMPORARY VIEW openivm_affected_<view> AS
    *     SELECT DISTINCT <keys> FROM (
    *       WITH scan_0 (…) AS (
    *         SELECT … FROM (SELECT * EXCEPT (openivm_multiplicity, openivm_timestamp)
    *                        FROM `openivm_delta_<src>`)
    *       ), …
    *       SELECT … FROM projection_N
    *     ) openivm_src_<i>_<occ>
    *     UNION …
    * }}}
    *
    * Transformations applied (in order):
    *   1. `CREATE OR REPLACE TEMP TABLE` → `CREATE OR REPLACE TEMPORARY VIEW`
    *   2. Strip `openivm_timestamp >= '…'::TIMESTAMP` predicates (Spark-side
    *      `openivm_delta_<src>` TEMP VIEWs already restrict visible rows to the
    *      pending batch, and the timestamp value references openivm's own
    *      bookkeeping which is not present on the Spark side).
    *   3. `memory.main.<src>` → `` `<src>` ``
    *   4. `SELECT * EXCLUDE (…)` → `SELECT * EXCEPT (…)`  (Spark 3.4+ syntax).
    */
  private def rewriteGroupRecomputeAffectedCreate(
      stmt: String,
      viewLogicalName: String,
      mvLocation: String,
      mvVersionBeforeRefresh: Option[Long]
  ): String =
    replaceMvDataRef(
      rewriteSourceSnapshotCreate(deduplicateCurrentDiffKeys(stmt)),
      viewLogicalName,
      deltaSnapshotRef(mvLocation, mvVersionBeforeRefresh)
    )

  private val CurrentDiffKeySelect = "(?is)^.*?\\bAS\\s+SELECT\\s+DISTINCT\\s+".r
  private val CurrentDiffRowAlias  = "(?i)\\)\\s+(?:AS\\s+)?`?openivm_changed`?\\s*;?\\s*$".r
  private val BareCurrentDiffKey   = "(?:[A-Za-z_][A-Za-z0-9_]*|`(?:[^`]|``)+`)".r

  private def deduplicateCurrentDiffKeys(stmt: String): String = {
    if (CurrentDiffRowAlias.findFirstIn(stmt).isEmpty) return stmt
    val start = CurrentDiffKeySelect.findPrefixMatchOf(stmt).map(_.end).getOrElse(return stmt)
    val end   = findTopLevelSqlKeyword(stmt, start, stmt.length, "FROM").getOrElse(return stmt)
    val keys  = splitTopLevelCsv(stmt.substring(start, end)).map(_.trim)
    if (!keys.forall(key => BareCurrentDiffKey.pattern.matcher(key).matches())) return stmt
    // Repeated key coordinates don't change DISTINCT or the downstream name-based predicates.
    val seen = scala.collection.mutable.Set.empty[String]
    val kept = keys.filter(key => seen.add(key.stripPrefix("`").stripSuffix("`").replace("``", "`")))
    if (kept.size == keys.size) stmt
    else stmt.substring(0, start) + kept.mkString(", ") + " " + stmt.substring(end)
  }

  private def rewriteGroupRecomputeAffectedInsert(
      stmt: String,
      viewLogicalName: String,
      mvLocation: String
  ): String = {
    val target   = deltaSnapshotRef(mvLocation, None)
    val dataName = java.util.regex.Pattern.quote(s"openivm_data_$viewLogicalName")
    val prefix   = s"(?i)^INSERT\\s+INTO\\s+`?$dataName`?(?=\\s|\\()".r
    val bound    = prefix.replaceFirstIn(stmt, java.util.regex.Matcher.quoteReplacement(s"INSERT INTO $target"))
    rewriteExcludeAsExcept(rewriteMemoryMainPrefix(stripTimestampPredicate(bound)))
  }

  /** Materialises the current rows for affected GROUP_RECOMPUTE keys as a
    * Spark temporary view. The native compiler uses a DuckDB TEMP TABLE here
    * because it subsequently performs INSERT OR REPLACE; Spark only needs a
    * stable relation shared by the delete and insert statements.
    */
  private def rewriteGroupRecomputeRowsCreate(
      stmt: String,
      viewLogicalName: String,
      viewDeltaPath: String
  ): String = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    val deltaViewRe = ("(?i)\\bopenivm_delta_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    var s = rewriteCreateOrReplaceTempTableAsView(stmt)
    s = rewriteMemoryMainPrefix(s)
    s = stripTimestampPredicate(s)
    s = rewriteExcludeAsExcept(s)
    s = deltaViewRe.replaceAllIn(s, java.util.regex.Matcher.quoteReplacement(s"delta.`$escapedPath`"))
    s
  }

  /** Replaces DuckDB's `INSERT OR REPLACE` half of indexed GROUP_RECOMPUTE
    * with a plain append. The preceding Spark MERGE deletes every affected
    * group, so no target row can conflict with the recomputed survivors.
    */
  private def rewriteGroupRecomputeRowsInsert(
      stmt: String,
      viewLogicalName: String,
      mvName: TableIdentifier
  ): String = {
    val targetRe = ("(?is)\\bINSERT\\s+OR\\s+REPLACE\\s+INTO\\s+openivm_data_" +
      java.util.regex.Pattern.quote(viewLogicalName) + "\\b").r
    targetRe.replaceFirstIn(stmt, java.util.regex.Matcher.quoteReplacement(s"INSERT INTO ${backtickMvName(mvName)}"))
  }

  private def rewriteGroupRecomputeRowsDrop(viewLogicalName: String): String =
    s"DROP VIEW IF EXISTS `openivm_recompute_$viewLogicalName`"

  /** Rewrites `SELECT * EXCLUDE (col1, col2)` (DuckDB) by stripping the
    * `EXCLUDE (...)` clause entirely.
    *
    * Spark 3.5 does not support either `SELECT * EXCLUDE` (DuckDB) or
    * `SELECT * EXCEPT (...)` (Databricks / Spark 4.0+) column-exclusion
    * syntax. In the openivm-emitted GROUP_RECOMPUTE program the inner
    * subquery `(SELECT * EXCLUDE (openivm_multiplicity, openivm_timestamp)
    * FROM openivm_delta_<src>)` is always wrapped by an outer SELECT that
    * lists the user-facing columns by name, so stripping the EXCLUDE clause
    * just lets the hidden `openivm_multiplicity` / `openivm_timestamp`
    * columns flow through to the outer SELECT, which then ignores them.
    *
    * Scoped to `EXCLUDE` immediately preceded by `*` and followed by a
    * parenthesised column list — unrelated occurrences of `EXCLUDE` (e.g.
    * inside identifiers or string literals) are left alone.
    */
  private def rewriteExcludeAsExcept(sql: String): String = {
    val re = """(?is)(\*\s*)EXCLUDE\s*\([^)]*\)""".r
    re.replaceAllIn(sql, m => java.util.regex.Matcher.quoteReplacement(m.group(1)))
  }

  /** Expand DuckDB-style `SELECT * EXCEPT (col1, col2) FROM <openivm_delta_short>`
    * into an explicit column list `SELECT <c_a>, <c_b>, … FROM …`.
    *
    * Spark 3.5 does NOT support `SELECT * EXCEPT (col, …)` for column exclusion
    * — the SQL parser interprets `EXCEPT` as the set operation and raises
    * `PARSE_SYNTAX_ERROR` on the first column inside the parenthesised list.
    * openivm emits this syntax inside `scan_<i>` CTEs of GROUP_RECOMPUTE
    * affected-keys queries (and other multi-source refresh programs) to strip
    * `openivm_multiplicity` / `openivm_timestamp` before joining the delta with
    * other relations — see `openivm/src/rules/join.cpp` and the staging delta
    * temp view shape in [[StagingDeltaView.buildSourceDeltaViewSql]].
    *
    * `sourceSchemas` maps each source's short table name to its user-facing
    * column list (NOT including bookkeeping columns).  For a match against
    * `openivm_delta_<short>` we emit the source columns minus the EXCEPT list.
    * Unknown source tables, or absence of a matching schema, leave the
    * statement unchanged so the failing parser path surfaces a clear error
    * during refresh rather than silently dropping the clause.
    */
  private def expandSelectStarExcept(sql: String, sourceSchemas: Map[String, Seq[String]]): String = {
    if (sourceSchemas.isEmpty) return sql
    // Match `SELECT * EXCEPT (a, b, …) FROM <table>` where the table is one of
    // the openivm delta temp views.  Allow optional whitespace, backticks, and
    // an optional table alias after FROM.  The trailing `)` / token boundary
    // is captured so we can splice cleanly.
    val re =
      """(?is)SELECT\s+\*\s+(?:EXCEPT|EXCLUDE)\s*\(([^)]+)\)\s+FROM\s+`?(openivm_delta_[A-Za-z0-9_]+)`?""".r
    re.replaceAllIn(
      sql,
      mm => {
        val excludedCols = mm
          .group(1)
          .split(",")
          .map { c =>
            c.trim.stripPrefix("`").stripSuffix("`").stripPrefix("\"").stripSuffix("\"").toLowerCase
          }
          .toSet
        val tableName = mm.group(2)
        val shortName = tableName.stripPrefix("openivm_delta_")
        sourceSchemas.get(shortName) match {
          case None => java.util.regex.Matcher.quoteReplacement(mm.matched)
          case Some(cols) =>
            val kept = cols.filterNot(c => excludedCols.contains(c.toLowerCase))
            val projection =
              if (kept.isEmpty) "NULL"
              else kept.map(c => s"`${c.replace("`", "``")}`").mkString(", ")
            java.util.regex.Matcher.quoteReplacement(s"SELECT $projection FROM `$tableName`")
        }
      }
    )
  }

  /** Rewrite the null-reset UPDATE as a MERGE that counts the source table rows.
    *
    * Input:  `UPDATE <mv> SET col=NULL WHERE NOT EXISTS (SELECT 1 FROM \`src\` LIMIT 1)`
    * Output: `MERGE INTO <mv> AS v USING (SELECT COUNT(*) AS _cnt FROM \`src\`) AS _chk ON TRUE WHEN MATCHED AND _chk._cnt = 0 THEN UPDATE SET col=NULL`
    */
  private def rewriteNullResetAsMerge(stmt: String, mvRef: String): String = {
    val re = ("(?is)UPDATE\\s+" + java.util.regex.Pattern.quote(mvRef) +
      "\\s+SET\\s+(.+?)\\s+WHERE\\s+NOT\\s+EXISTS\\s*" +
      "\\(\\s*SELECT\\s+1\\s+FROM\\s+(\\S+)\\s+LIMIT\\s+1\\s*\\)\\s*$").r
    re.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val setClause = m.group(1).trim
        val srcRef    = m.group(2).trim
        s"""|MERGE INTO $mvRef AS v
            |USING (SELECT COUNT(*) AS _cnt FROM $srcRef) AS _chk
            |ON TRUE
            |WHEN MATCHED AND _chk._cnt = 0 THEN UPDATE SET $setClause""".stripMargin
    }
  }

  /** Delta disallows a correlated EXISTS in the signed-zero UPDATE. Match the same touched groups
    * with a deduplicated MERGE source. Rename source keys so unqualified SET expressions still
    * resolve to the original target row.
    */
  private def rewriteGroupSignFixupAsMerge(stmt: String, mvRef: String, deltaRef: String): String = {
    val target = java.util.regex.Pattern.quote(mvRef)
    val stage  = java.util.regex.Pattern.quote(deltaRef)
    val update = (s"(?is)^\\s*UPDATE\\s+$target\\s+AS\\s+openivm_target\\s+SET\\s+(.+?)\\s+WHERE\\s+(.+?)" +
      s"\\s+AND\\s+EXISTS\\s*\\(\\s*SELECT\\s+1\\s+FROM\\s+$stage\\s+openivm_touched\\s+WHERE\\s+(.+)\\)\\s*$$").r
    val ident = """(?:`(?:``|[^`])+`|"(?:""|[^"])+"|[A-Za-z_][A-Za-z0-9_]*)"""
    val equality =
      s"(?is)^openivm_target\\.($ident)\\s*(?:<=>|IS\\s+NOT\\s+DISTINCT\\s+FROM)\\s*openivm_touched\\.($ident)$$".r
    stmt match {
      case update(assignments, flips, predicates) =>
        val terms  = splitTopLevelAnd(predicates).map(_.trim).filterNot(_.equalsIgnoreCase("TRUE"))
        val keys   = terms.collect { case equality(targetKey, sourceKey) => targetKey -> sourceKey }
        val prefix = "__openivm_touched_key_"
        if (keys.isEmpty || keys.size != terms.size || stmt.toLowerCase(java.util.Locale.ROOT).contains(prefix))
          return stmt
        val pairs      = keys.zipWithIndex
        val projection = pairs.map { case ((_, sourceKey), index) => s"$sourceKey AS $prefix$index" }.mkString(", ")
        val on = pairs
          .map { case ((targetKey, _), index) =>
            s"openivm_target.$targetKey <=> openivm_touched.$prefix$index"
          }
          .mkString(" AND ")
        s"""MERGE INTO $mvRef AS openivm_target
           |USING (SELECT DISTINCT $projection FROM $deltaRef) AS openivm_touched
           |ON $on
           |WHEN MATCHED AND $flips THEN UPDATE SET $assignments""".stripMargin
      case _ => stmt
    }
  }

  // Native scalar programs prefix the already-quoted output name: d_`days`,
  // not `d_days`. Treat that compiler token as one alias until it is inlined.
  private val ScalarDeltaAliasToken = """(?:d_)?(?:`(?:``|[^`])*`|"(?:[^"]|"")*"|\w+)"""

  /** Inline the `WITH openivm_delta AS (<cte>) UPDATE` pattern into a plain UPDATE.
    *
    * Finds `WITH openivm_delta AS (` in `stmt`, paren-matches the CTE body, builds
    * an alias→expression map from the CTE's SELECT list, then replaces every
    * `(SELECT <alias> FROM openivm_delta)` scalar-subquery reference in the UPDATE
    * with `(SELECT <expression> FROM <deltaRef>)`.  Returns only the `UPDATE` part.
    */
  private def inlineOpeniVmDeltaCte(stmt: String, deltaRef: String): String = {
    val cteMarkerRe = "(?i)WITH\\s+openivm_delta\\s+AS\\s*\\(".r
    cteMarkerRe.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val openParenIdx  = m.end - 1
        val closeParenIdx = findMatchingCloseParen(stmt, openParenIdx)
        if (closeParenIdx < 0) return stmt
        val cteBody    = stmt.substring(openParenIdx + 1, closeParenIdx).trim
        val updatePart = stmt.substring(closeParenIdx + 1).trim
        val aliasMap   = parseCteSelectAliases(cteBody)
        val refRe      = ("""(?i)\(\s*SELECT\s+(""" + ScalarDeltaAliasToken + """)\s+FROM\s+openivm_delta\s*\)""").r
        refRe.replaceAllIn(
          updatePart,
          mm => {
            val alias = mm.group(1).toUpperCase(java.util.Locale.ROOT)
            val replacement = aliasMap
              .get(alias)
              .map(expr => s"(SELECT $expr FROM $deltaRef)")
              .getOrElse(mm.matched)
            java.util.regex.Matcher.quoteReplacement(replacement)
          }
        )
    }
  }

  /** Find the index of the `)` that closes the `(` at `openIdx`, respecting
    * nesting, string literals and delimited identifiers with doubled escapes.
    * Returns -1 if not found.
    */
  private[spark] def findMatchingCloseParen(s: String, openIdx: Int): Int = {
    var depth = 0
    var i     = openIdx
    while (i < s.length) {
      s(i) match {
        case '`'                                               => i = skipDelimited(s, i, '`')
        case '"'                                               => i = skipDelimited(s, i, '"')
        case '-' if i + 1 < s.length && s.charAt(i + 1) == '-' => i = consumeSqlLineComment(s, i)
        case '/' if i + 1 < s.length && s.charAt(i + 1) == '*' => i = consumeSqlBlockComment(s, i)
        case '\'' =>
          i += 1
          var done = false
          while (i < s.length && !done) {
            if (s(i) == '\'' && i + 1 < s.length && s(i + 1) == '\'') {
              i += 2
            } else if (s(i) == '\'') {
              done = true
              i += 1
            } else {
              i += 1
            }
          }
        case '(' =>
          depth += 1
          i += 1
        case ')' =>
          depth -= 1
          if (depth == 0) return i
          i += 1
        case _ =>
          i += 1
      }
    }
    -1
  }

  /** Extract alias → expression pairs from the SELECT list of a CTE body.
    *
    * Example: `SELECT SUM(openivm_multiplicity * total) AS d_total FROM delta.\`path\``
    * → Map("D_TOTAL" → "SUM(openivm_multiplicity * total)")
    */
  private def parseCteSelectAliases(cteBody: String): Map[String, String] = {
    val selectStart = if (startsWithSqlKeyword(cteBody, 0, "SELECT")) 6 else return Map.empty

    var depth   = 0
    var fromIdx = -1
    var i       = selectStart
    while (i < cteBody.length && fromIdx < 0) {
      cteBody(i) match {
        case '\'' => i = skipSingleQuoted(cteBody, i)
        case '`'  => i = skipDelimited(cteBody, i, '`')
        case '"'  => i = skipDelimited(cteBody, i, '"')
        case '('  => depth += 1; i += 1
        case ')'  => depth -= 1; i += 1
        case _ if depth == 0 && startsWithSqlKeyword(cteBody, i, "FROM") =>
          fromIdx = i
        case _ => i += 1
      }
    }

    val selectList =
      if (fromIdx > 0) cteBody.substring(selectStart, fromIdx).trim
      else cteBody.substring(selectStart).trim

    splitTopLevelCsv(selectList).flatMap { item =>
      val trimmed = item.trim
      val asRe    = ("""(?i)\s+AS\s+(""" + ScalarDeltaAliasToken + """)\s*$""").r
      asRe.findFirstMatchIn(trimmed).map { m =>
        m.group(1).toUpperCase(java.util.Locale.ROOT) -> trimmed.substring(0, m.start).trim
      }
    }.toMap
  }

  /** Split a SELECT list on commas at nesting depth 0. */
  private def splitSelectList(selectList: String): Seq[String] = {
    val items = scala.collection.mutable.ArrayBuffer[String]()
    val sb    = new StringBuilder
    var depth = 0
    for (c <- selectList) {
      c match {
        case '(' => depth += 1; sb += c
        case ')' => depth -= 1; sb += c
        case ',' if depth == 0 =>
          items += sb.toString
          sb.clear()
        case _ => sb += c
      }
    }
    items += sb.toString
    items.toSeq
  }

  /** Rename duplicate CTE column aliases by appending a counter suffix.
    *
    * DuckDB allows duplicate column alias names in CTE column lists (the first
    * definition wins when both are referenced by name); Spark SQL rejects them.
    * openivm produces duplicates in the scan CTE for COUNT(*) aggregates, e.g.:
    *   `scan_0 (t3_openivm_multiplicity, t3_openivm_multiplicity) AS (SELECT openivm_multiplicity, openivm_multiplicity …)`
    * The renamed copies are never referenced by downstream CTEs, so renaming
    * them is safe.
    */
  private[common] def deduplicateCteColumnAliases(sql: String, caseSensitive: Boolean = false): String = {
    val replacements = cteHeaders(sql).flatMap { header =>
      val renamed = uniqueCteColumnAliases(header.columns.map(_.token), caseSensitive)
      header.columns.zip(renamed).collect {
        case (column, alias) if alias != column.token => (column.start, column.end, alias)
      }
    }
    replaceSqlRanges(sql, replacements.sortBy(_._1))
  }

  private final case class CteColumn(token: String, start: Int, end: Int)
  private final case class CteHeader(name: String, depth: Int, columns: Seq[CteColumn])

  private def cteHeaders(sql: String): Seq[CteHeader] = {
    val code = maskSqlComments(sql)
    val cteHeader = ("(?is)(" + SqlColumnIdentifier + """)\s*+(?:\((""" + SqlColumnList +
      """)\)\s*+)?AS\b\s*+(?:(?:NOT\s+)?MATERIALIZED\s++)?\(""").r.pattern.matcher(code)
    val columnToken = SqlColumnIdentifier.r.pattern.matcher(code)
    val headers     = scala.collection.mutable.ArrayBuffer.empty[CteHeader]
    scanSql(code) { (offset, c, depth) =>
      if ((c == 'W' || c == 'w') && startsWithSqlKeyword(code, offset, "WITH")) {
        var next = skipWhitespace(code, offset + 4)
        if (startsWithSqlKeyword(code, next, "RECURSIVE"))
          next = skipWhitespace(code, next + "RECURSIVE".length)
        while (next < code.length && cteHeader.region(next, code.length).lookingAt()) {
          if (cteHeader.start(2) >= 0) {
            columnToken.region(cteHeader.start(2), cteHeader.end(2))
            val columns = Vector.newBuilder[CteColumn]
            while (columnToken.find())
              columns += CteColumn(columnToken.group(), columnToken.start(), columnToken.end())
            headers += CteHeader(unquoteSqlIdentifier(cteHeader.group(1)), depth, columns.result())
          }
          val bodyEnd   = findMatchingCloseParen(code, cteHeader.end() - 1)
          val separator = if (bodyEnd < 0) code.length else skipWhitespace(code, bodyEnd + 1)
          next =
            if (separator < code.length && code.charAt(separator) == ',') skipWhitespace(code, separator + 1)
            else code.length
        }
      }
    }
    headers.toVector
  }

  // Keep the original offsets so that only renamed alias tokens are replaced.
  private def maskSqlComments(sql: String): String = {
    if (!sql.contains("/*") && !sql.contains("--")) return sql
    val masked = sql.toCharArray
    scanSql(sql) { (offset, c, _) =>
      if (c == '-' && sql.startsWith("--", offset))
        java.util.Arrays.fill(masked, offset, consumeSqlLineComment(sql, offset), ' ')
      else if (c == '/' && sql.startsWith("/*", offset))
        java.util.Arrays.fill(masked, offset, consumeSqlBlockComment(sql, offset), ' ')
    }
    new String(masked)
  }

  private def unquoteSqlIdentifier(token: String): String =
    if (token.startsWith("`")) token.substring(1, token.length - 1).replace("``", "`")
    else if (token.startsWith("\"")) token.substring(1, token.length - 1).replace("\"\"", "\"")
    else token

  private def uniqueCteColumnAliases(columns: Seq[String], caseSensitive: Boolean): Seq[String] = {
    val ordering   = if (caseSensitive) java.util.Comparator.naturalOrder[String]() else String.CASE_INSENSITIVE_ORDER
    val names      = columns.map(unquoteSqlIdentifier)
    val used       = new java.util.TreeSet[String](ordering)
    val nextSuffix = new java.util.TreeMap[String, Int](ordering)
    names.foreach(used.add)
    columns.zip(names).map { case (token, column) =>
      if (!nextSuffix.containsKey(column)) {
        nextSuffix.put(column, 1)
        token
      } else {
        var suffix = nextSuffix.get(column)
        while (!used.add(s"${column}_$suffix")) suffix += 1
        nextSuffix.put(column, suffix + 1)
        val renamed = s"${column}_$suffix"
        if (token.startsWith("`") || token.startsWith("\"")) quoteColumnName(renamed) else renamed
      }
    }
  }

  private val BareEmptyDeltaInsert =
    ("""(?is)^INSERT\s+INTO\s+openivm_delta_\w+\s*(?:\(""" + SqlColumnList +
      """\))?\s+SELECT\s+(.+)\s+WHERE\s+FALSE\s*$""").r

  /** Returns `true` if the compiled openivm SQL contains at least one
    * [[StatementKind.ViewDeltaInsert]] that reads from real staging data
    * (i.e. is NOT a bare `SELECT … WHERE false` empty-placeholder).
    *
    * openivm emits a bare `INSERT INTO openivm_delta_<view> … SELECT NULL … WHERE false`
    * for multi-source JOINs where it cannot compute incremental deltas.  Callers
    * that detect this case may choose to fall back to a full recompute instead of
    * executing a refresh program that would be a no-op.
    *
    * @param compiledSql       Full multi-statement refresh SQL as emitted by openivm.
    * @param viewLogicalName   The bare view name (the `<view>` in `openivm_delta_<view>`).
    */
  def hasRealDelta(compiledSql: String, viewLogicalName: String): Boolean = {
    val stmts      = splitStatements(compiledSql).map(stmt => maskSqlComments(stmt).trim)
    val deltaTbl   = s"openivm_delta_$viewLogicalName".toUpperCase
    val compactTbl = s"openivm_old_compact_$viewLogicalName".toUpperCase
    val deltaStmts = stmts.filter { stmt =>
      stmt.toUpperCase.contains(s"INSERT INTO $deltaTbl")
    }
    // Filter out openivm-internal bookkeeping INSERTs that don't carry actual
    // delta semantics:
    //   - AGGREGATE_GROUP retract/add companions (`force_view_delta_cascade=true`):
    //     SELECT body references `openivm_delta_<view>` in the FROM clause
    //     (self-join). The main delta-query CTAS reads from a CTE alias.
    //   - compact_delta_view post-processing (emitted when has_downstream=true):
    //     `INSERT INTO openivm_delta_<view> SELECT ... FROM openivm_old_compact_<view>`.
    //     This collapses sign-cancelling rows in the duck-side delta — irrelevant
    //     for the Spark-side view-delta path (which is per-refresh scratch).
    val realDeltaStmts = deltaStmts.filterNot { stmt =>
      val upper     = stmt.toUpperCase
      val insertIdx = upper.indexOf(s"INSERT INTO $deltaTbl")
      val tail      = if (insertIdx >= 0) upper.substring(insertIdx + s"INSERT INTO $deltaTbl".length) else upper
      tail.contains(deltaTbl) || tail.contains(compactTbl)
    }
    realDeltaStmts.exists {
      case BareEmptyDeltaInsert(selectList) =>
        (Seq("FROM", "WHERE") ++ SqlSetOperators)
          .exists(keyword => findTopLevelSqlKeyword(selectList, 0, selectList.length, keyword).nonEmpty)
      case _ => true
    }
  }

  /** Split SQL on semicolons outside quoted tokens and comments. */
  def splitStatements(sql: String): Seq[String] = splitStatements(sql, allowMarkedSparkLiterals = false)

  private[common] def splitStatements(sql: String, allowMarkedSparkLiterals: Boolean): Seq[String] = {
    val statements = scala.collection.mutable.ArrayBuffer.empty[String]
    var start      = 0
    var i          = 0
    while (i < sql.length) {
      sql.charAt(i) match {
        case quote @ ('\'' | '"' | '`') => i = skipDelimited(sql, i, quote)
        case '-' if i + 1 < sql.length && sql.charAt(i + 1) == '-' =>
          i = consumeSqlLineComment(sql, i)
        case '/' if i + 1 < sql.length && sql.charAt(i + 1) == '*' =>
          val literal = i + NativeSparkLiteralMarker.length
          if (
            allowMarkedSparkLiterals && literal < sql.length && sql.charAt(literal) == '\'' &&
            sql.startsWith(NativeSparkLiteralMarker, i)
          )
            i = skipDelimited(sql, literal, '\'', backslashEscapes = true)
          else i = consumeSqlBlockComment(sql, i)
        case ';' =>
          statements += sql.substring(start, i)
          i += 1
          start = i
        case _ => i += 1
      }
    }
    val tail = sql.substring(start).trim
    if (tail.nonEmpty) statements += tail
    statements.toSeq
  }

  // ── Helpers ──────────────────────────────────────────────────────────────

  private def backtickMvName(id: TableIdentifier): String = {
    val parts = id.catalog.toSeq ++ id.database.toSeq ++ Seq(id.table)
    parts.map(p => s"`${p.replace("`", "``")}`").mkString(".")
  }

  /** Fix MERGE alias references: when a MERGE INTO targets a multi-part MV
    * name with an alias (e.g. `MERGE INTO \`db\`.\`table\` AS v USING ...`),
    * Spark/Delta requires the ON / WHEN clauses to use the alias (`v.col`)
    * rather than the fully-qualified name (`\`db\`.\`table\`.col`).
    *
    * Runs as a top-level pass on every rewritten statement — after all
    * per-statement rewriters and before the dialect postProcess — so it
    * catches cases regardless of which rewriter produced the MERGE.
    */
  private def fixMergeAliasRefs(stmt: String, mvName: TableIdentifier): String = {
    val mvSqlName = backtickMvName(mvName)
    val mvDot     = mvSqlName + "."

    // Quick exit: no MV-qualified column references to fix.
    if (!stmt.contains(mvDot)) return stmt

    // Detect: MERGE INTO <mv> [AS] <alias> <whitespace> USING
    val mergeRe = ("(?is)MERGE\\s+INTO\\s+" +
      java.util.regex.Pattern.quote(mvSqlName) +
      "\\s+(?:AS\\s+)?\"?(\\w+)\"?\\s+USING\\b").r

    mergeRe.findFirstMatchIn(stmt) match {
      case Some(m) =>
        val alias     = m.group(1)
        val bodyStart = m.end - "USING".length // keep USING in the body
        val body      = stmt.substring(bodyStart)
        val fixedBody = body.replace(mvDot, alias + ".")
        stmt.substring(0, bodyStart) + fixedBody
      case None => stmt
    }
  }

  /** Dedupe the USING source of a DELETE-only MERGE whose ON clause uses
    * `IS NOT DISTINCT FROM` predicates.
    *
    * Why: OpenIVM emits MERGE statements like
    *   {{{
    *     MERGE INTO openivm_data_<v> AS v
    *     USING openivm_delta_<v> AS _d
    *     ON _d.openivm_left_key IS NOT DISTINCT FROM v.openivm_left_key
    *     WHEN MATCHED THEN DELETE
    *   }}}
    * to retract MV rows whose hidden join-key column matches any key in the
    * view-delta. The predicate is intentionally NULL-safe — openivm packs all
    * LEFT/FULL OUTER dangling rows under a NULL key, and they must all be
    * recomputed when the right-side delta touches the NULL group (see
    * .temp/openivm/docs/operators/full-outer-join.md:61).
    *
    * The problem is **duplicate keys in the source**: if the view-delta has
    * many rows sharing the same key value (e.g. 200 NULL-keyed rows for the
    * LEFT-dangling group, or a hot non-NULL key duplicated many times), the
    * MERGE join with the MV's same-keyed rows produces an N×M intermediate
    * — a Cartesian explosion that overflows Spark's broadcast cap (8 GiB) and
    * fails with `Cannot broadcast the table that is larger than 8.0 GiB`.
    *
    * The fix is to wrap the USING source with a `SELECT DISTINCT <key_cols>
    * FROM (<orig_source>)` projection. This:
    *   1. Preserves the NULL-safe `IS NOT DISTINCT FROM` semantic openivm
    *      requires (NULL still matches NULL — once).
    *   2. Removes the duplicate-key amplification (one source row per
    *      affected key).
    *   3. Gives Spark accurate row-count statistics for the MERGE join
    *      planning.
    *
    * Triggers only when:
    *   - statement is a MERGE INTO the rewritten MV target
    *   - the only WHEN clause is `WHEN MATCHED THEN DELETE` (no
    *     INSERT/UPDATE branches that would reference non-key source columns)
    *   - the ON clause contains at least one `IS NOT DISTINCT FROM`
    *
    * Safe no-op otherwise.
    */
  private def deduplicateNullSafeMergeSource(stmt: String, mvName: TableIdentifier): String = {
    val mvSqlName = backtickMvName(mvName)

    // Detect MERGE INTO <mv> [AS] <alias> USING <source> [AS] <usingAlias> ON <pred> WHEN <when-body>
    // Use paren-aware parsing for the source so subquery `(…)` forms are
    // captured correctly.
    val headerRe = ("(?is)\\bMERGE\\s+INTO\\s+" +
      java.util.regex.Pattern.quote(mvSqlName) +
      "(?:\\s+AS)?\\s+\"?(\\w+)\"?\\s+USING\\s+").r

    headerRe.findFirstMatchIn(stmt) match {
      case None => stmt
      case Some(m) =>
        val afterUsing = m.end
        // Find the source token: either `(<paren-balanced>)` or a non-whitespace token.
        val srcEnd =
          if (afterUsing < stmt.length && stmt(afterUsing) == '(') {
            val close = findMatchingCloseParen(stmt, afterUsing)
            if (close < 0) return stmt
            close + 1
          } else scanSqlTableRef(stmt, afterUsing)
        val source = stmt.substring(afterUsing, srcEnd)

        // Parse "[AS] <alias> ON <on-predicate> WHEN <when-body>"
        val tailRe         = """(?is)^\s*(?:AS\s+)?(\w+)\s+ON\s+""".r
        val tailMatch      = tailRe.findPrefixMatchOf(stmt.substring(srcEnd)).getOrElse(return stmt)
        val usingAlias     = tailMatch.group(1)
        val predicateStart = srcEnd + tailMatch.end
        val whenBodyStart  = findTopLevelSqlKeyword(stmt, predicateStart, stmt.length, "WHEN").getOrElse(return stmt)
        val onPredicate    = stmt.substring(predicateStart, whenBodyStart)
        val whenBody       = stmt.substring(whenBodyStart)

        // Gate 1: NULL-safe predicate is the trigger we care about.
        if (!onPredicate.toUpperCase.contains("IS NOT DISTINCT FROM")) return stmt
        // A bag apply matches floating-point values by text to keep -0.0 apart from 0.0.
        // DISTINCT would turn -0.0 into 0.0 before that comparison.
        if (onPredicate.toUpperCase.contains(" AS STRING) IS NOT DISTINCT FROM CAST(")) return stmt

        // Gate 2: only DELETE WHEN clauses (no INSERT/UPDATE that would need
        // non-key source columns).  Look at the WHEN-body up to the next
        // semicolon (or end-of-statement); reject if it contains INSERT or
        // UPDATE.
        val whenBodyUpper = whenBody.toUpperCase
        if (whenBodyUpper.contains("INSERT") || whenBodyUpper.contains("UPDATE")) return stmt

        // Extract the columns referenced via the USING alias in the ON clause.
        // Match `<alias>.<col>` where col is either an unquoted identifier or
        // a backticked identifier.
        val aliasColRe = ("(?i)\\b" + java.util.regex.Pattern.quote(usingAlias) +
          "\\s*\\.\\s*(" + SqlColumnIdentifier + ")|" + SqlDelimitedIdentifier + "|'(?:''|[^'])*+'").r
        val keyCols = aliasColRe.findAllMatchIn(onPredicate).flatMap(m => Option(m.group(1))).toList.distinct
        if (keyCols.isEmpty) return stmt

        // Build the deduped source.  Wrap the original source in a derived
        // table that selects DISTINCT on just the key columns referenced by
        // the ON clause.  The original source may be a bare table reference
        // (`delta.\`<path>\``), a backticked identifier, or a parenthesized
        // subquery — `SELECT DISTINCT … FROM <source>` works for all three.
        // (For a paren-wrapped subquery, the wrapping parens are preserved by
        // `source` substring.)
        val dedupedSource = s"(SELECT DISTINCT ${keyCols.mkString(", ")} FROM $source AS _openivm_dedup_src)"

        // Rebuild the statement: original head up to USING, dedupedSource,
        // " AS <usingAlias> ON ", onPredicate, trailing.
        val head = stmt.substring(0, afterUsing)
        s"$head$dedupedSource AS $usingAlias ON $onPredicate$whenBody"
    }
  }

  // A FULL OUTER projection program selects the recomputed rows of each affected key by either join key. One EXISTS
  // per key is an equi-join; the disjunction inside one EXISTS can only run as a nested loop over every row.
  private val FullOuterKeyProbe =
    ("(?is)\\bEXISTS\\s*\\(\\s*SELECT\\s+1\\s+FROM\\s+openivm_affected\\s+WHERE\\s+" +
      "_k\\s*<=>\\s*openivm_left_key\\s+OR\\s+_k\\s*<=>\\s*openivm_right_key\\s*\\)").r

  private[common] def splitFullOuterKeyProbe(stmt: String): String = {
    if (FullOuterKeyProbe.findFirstIn(stmt).isEmpty) return stmt
    val code = sqlCodeMask(stmt)
    FullOuterKeyProbe.replaceSomeIn(
      stmt,
      m =>
        if (code.regionMatches(m.start, stmt, m.start, m.end - m.start))
          Some(
            "(EXISTS (SELECT 1 FROM openivm_affected WHERE _k <=> openivm_left_key) OR " +
              "EXISTS (SELECT 1 FROM openivm_affected WHERE _k <=> openivm_right_key))"
          )
        else None
    )
  }

  /** Rewrites a recompute-INSERT MERGE whose source body filters via
    * `WHERE EXISTS (SELECT 1 FROM <ref> _d WHERE _d.<col> IS NOT DISTINCT FROM
    * <outer>.<col> [AND …])` into a `LEFT SEMI JOIN (SELECT DISTINCT <cols>
    * FROM <ref>) _openivm_ak ON <outer>.<col> <=> _openivm_ak.<col>` shape.
    *
    * Why this rewrite exists
    * -----------------------
    * openivm's SIMPLE_PROJECTION (and AGGREGATE_GROUP+has_minmax) recompute
    * INSERT shape is, post-rewrite:
    * {{{
    *   MERGE INTO delta.`<mvLocation>` AS v
    *   USING ( SELECT openivm_lj.<cols>, openivm_lj.openivm_left_key
    *           FROM (<full openivm view body, CTE-chained>) openivm_lj
    *           WHERE EXISTS (SELECT 1 FROM delta.`<viewDeltaPath>` _d
    *                         WHERE _d.openivm_left_key IS NOT DISTINCT FROM
    *                               openivm_lj.openivm_left_key)
    *         ) AS d
    *   ON false
    *   WHEN NOT MATCHED THEN INSERT (...) VALUES (d....)
    * }}}
    *
    * When the view body has joins that range-expand (e.g. SCD2 timestamp
    * ranges) Catalyst cannot push the correlated `WHERE EXISTS … IS NOT
    * DISTINCT FROM` filter through the CTE chain into the source scans, so
    * it materialises the FULL view-body join first and then filters. The
    * resulting intermediate can overflow Spark's hard-coded 8 GiB
    * BroadcastExchangeExec cap (observed: 57.6 GiB at SF=10 for
    * `gold.fact_market_history`'s SCD2 daily-market × dim-security range
    * join with only ~2.4k affected keys in the delta).
    *
    * Rewriting to `LEFT SEMI JOIN (SELECT DISTINCT …)` engages Catalyst's
    * `PushDownLeftSemiAntiJoin` rule, which DOES push the semi-join through
    * the view body's joins, pruning the SCD2 range join to only affected
    * rows.  `<=>` (EqualNullSafe) preserves the NULL-safe matching of
    * `IS NOT DISTINCT FROM` and is recognised as an equi-join key by
    * `ExtractEquiJoinKeys` (no broadcast-cap escalation).  `SELECT DISTINCT`
    * gives Catalyst accurate row-count statistics for the build side.
    *
    * Cardinality preservation
    * ------------------------
    * `LEFT SEMI JOIN (SELECT DISTINCT k FROM X) ON o.k <=> i.k` is
    * row-by-row equivalent to `WHERE EXISTS (SELECT 1 FROM X WHERE x.k IS
    * NOT DISTINCT FROM o.k)`:
    *
    *   - outer-side duplicates are preserved (semi-join is left-side bounded);
    *   - inner-side duplicates do not amplify outer rows (semi-join, not inner);
    *   - NULL outer keys still match NULL inner keys exactly once (`<=>`).
    *
    * The `DISTINCT` is technically redundant under LEFT SEMI semantics but
    * is kept for build-side stat accuracy and to keep the equivalence proof
    * trivial if the semi-join were ever lowered to an inner-join form by a
    * downstream optimisation.
    *
    * Strict gating (see `tryParseExistsKeyPredicates` for predicate shape):
    *   - statement is `MERGE INTO … USING (…) AS <alias> ON FALSE WHEN NOT
    *     MATCHED THEN INSERT` (DELETE / UPDATE / non-`ON FALSE` merges are
    *     out of scope — they already have their own dedupe path);
    *   - source body's outermost WHERE clause is **exactly** one `EXISTS
    *     (SELECT 1 FROM <ref> _d WHERE <preds>)` (no other conjuncts);
    *   - every predicate inside the EXISTS body is `_d.<col> IS NOT
    *     DISTINCT FROM <outer_alias>.<col>` joined by AND (no other ops, no
    *     OR, no functions, no constants);
    *   - `<ref>` is a single source ref (table or `delta.`<path>``, optional
    *     `AS _d` / bare `_d`), no joins inside the EXISTS subquery.
    *
    * Safe no-op otherwise.  Idempotent: the rewrite removes the `WHERE
    * EXISTS … IS NOT DISTINCT FROM` shape, so a second pass cannot re-fire.
    */
  private def rewriteRecomputeWhereExistsAsAffectedKeysJoin(stmt: String): String = {
    // Detect a MERGE statement whose USING body we may need to rewrite.
    // Match `MERGE INTO <target> [AS] <alias> USING (` paren-aware.
    val mergeHeaderRe = "(?is)\\bMERGE\\s+INTO\\s+".r
    val mergeHeader   = mergeHeaderRe.findFirstMatchIn(stmt).getOrElse(return stmt)

    // Skip the target (could be `delta.`<path>`` or backticked multi-part).
    // Walk until we hit `USING\s*(` at depth=0 from the MERGE token.
    val mergeHeaderEnd = mergeHeader.end
    val usingOpenIdx   = findMergeUsingOpenParen(stmt, mergeHeaderEnd).getOrElse(return stmt)
    val closeIdx       = findMatchingCloseParen(stmt, usingOpenIdx)
    if (closeIdx < 0) return stmt

    // Tail must be `AS <alias> ON false WHEN NOT MATCHED ...` — explicitly
    // require `ON false` so we never strip an active match predicate.
    val tail    = stmt.substring(closeIdx + 1)
    val tailRe  = "(?is)^\\s*(?:AS\\s+)?\\w+\\s+ON\\s+(?:FALSE|\\(\\s*FALSE\\s*\\))\\s+WHEN\\s+NOT\\s+MATCHED\\b".r
    val matched = tailRe.findFirstMatchIn(tail)
    if (matched.isEmpty) return stmt

    val source          = stmt.substring(usingOpenIdx + 1, closeIdx)
    val rewrittenSource = rewriteSourceWhereExistsAsSemiJoin(source).getOrElse(return stmt)
    stmt.substring(0, usingOpenIdx + 1) + rewrittenSource + stmt.substring(closeIdx)
  }

  /** Locate the `(` of `... USING (` starting at `from`, paren-aware. Skips
    * over any nested parens that might appear in the MERGE target (none today,
    * but `delta.`<path>`` could contain `(`-shaped chars in some FS paths).
    * Returns the index of the `(` or None if no USING is found at depth 0.
    */
  private def findMergeUsingOpenParen(stmt: String, from: Int): Option[Int] = {
    var depth = 0
    var i     = from
    while (i < stmt.length) {
      stmt.charAt(i) match {
        case '\'' => i = consumeSqlSingleQuoted(stmt, i)
        case '`'  =>
          // Skip backticked identifier
          i += 1
          while (i < stmt.length && stmt.charAt(i) != '`') i += 1
          if (i < stmt.length) i += 1
        case '('                                                       => depth += 1; i += 1
        case ')'                                                       => depth -= 1; i += 1
        case _ if depth == 0 && startsWithSqlKeyword(stmt, i, "USING") =>
          // Find the next `(` at this depth, skipping whitespace.
          var j = i + "USING".length
          while (j < stmt.length && Character.isWhitespace(stmt.charAt(j))) j += 1
          if (j < stmt.length && stmt.charAt(j) == '(') return Some(j)
          // Not a parenthesised USING source — out of scope.
          return None
        case _ => i += 1
      }
    }
    None
  }

  /** Locate and rewrite an outermost (depth=0 within `source`) `WHERE EXISTS
    * (SELECT 1 FROM <ref> _d WHERE <key_preds>)` clause into a `LEFT SEMI
    * JOIN (SELECT DISTINCT <cols> FROM <ref>) _openivm_ak ON …` clause
    * attached to the immediately-preceding FROM-clause tail.
    *
    * Returns None on any deviation from the strict shape (so the caller no-ops).
    */
  private def rewriteSourceWhereExistsAsSemiJoin(source: String): Option[String] = {
    // Find the WHERE keyword at depth 0 inside the source body.
    val whereStart = findTopLevelSqlKeyword(source, 0, source.length, "WHERE").getOrElse(return None)

    // The clause must start with `WHERE` followed by `EXISTS (`. Nothing else
    // is allowed (no conjuncts before or after EXISTS).
    val afterWhere = skipWhitespace(source, whereStart + "WHERE".length)
    if (!startsWithSqlKeyword(source, afterWhere, "EXISTS")) return None
    val afterExists = skipWhitespace(source, afterWhere + "EXISTS".length)
    if (afterExists >= source.length || source.charAt(afterExists) != '(') return None

    val existsClose = findMatchingCloseParen(source, afterExists)
    if (existsClose < 0) return None

    // After the EXISTS subquery's `)`, only whitespace is allowed (no
    // trailing `AND …` / `OR …` / `GROUP BY …` / `LIMIT …` / etc.).
    val afterExistsClose = skipWhitespace(source, existsClose + 1)
    if (afterExistsClose != source.length) return None

    val existsBody = source.substring(afterExists + 1, existsClose)
    val parsed     = tryParseExistsKeyPredicates(existsBody).getOrElse(return None)

    // Build the LEFT SEMI JOIN form.
    val deltaAlias   = "_openivm_ak"
    val distinctCols = parsed.predicates.map(_.innerCol).distinct
    val distinctList = distinctCols.mkString(", ")
    val joinPredicate = parsed.predicates
      .map(p => s"${p.outerAlias}.${p.outerCol} <=> $deltaAlias.${p.innerCol}")
      .mkString(" AND ")
    val semiJoinClause =
      s"LEFT SEMI JOIN (SELECT DISTINCT $distinctList FROM ${parsed.fromRef}) $deltaAlias ON $joinPredicate"

    // Splice: replace `[whitespace] WHERE EXISTS (…)` with `[space]<semiJoin>`.
    // Use a single space separator so the previous FROM-clause tail (e.g. an
    // alias) gets a clean break before `LEFT SEMI JOIN`.
    val head = source.substring(0, whereStart).stripTrailing()
    Some(s"$head $semiJoinClause")
  }

  /** A single null-safe key predicate from an `EXISTS` WHERE clause.
    * E.g. `_d.openivm_left_key IS NOT DISTINCT FROM openivm_lj.openivm_left_key`.
    */
  private case class ExistsKeyPredicate(
      innerAlias: String,
      innerCol: String,
      outerAlias: String,
      outerCol: String
  )

  /** Parsed shape of `SELECT 1 FROM <ref> [AS] <innerAlias> WHERE <p1> AND <p2> …`
    * where every `<pn>` is `<innerAlias>.<col> IS NOT DISTINCT FROM
    * <outerAlias>.<col>` (or the symmetric reversed form).
    */
  private case class ParsedExistsBody(
      fromRef: String,
      innerAlias: String,
      predicates: Seq[ExistsKeyPredicate]
  )

  private def tryParseExistsKeyPredicates(body: String): Option[ParsedExistsBody] = {
    // Must start with `SELECT 1 FROM <ref> [AS] <alias> WHERE <preds>`.
    val headerRe = "(?is)^\\s*SELECT\\s+1\\s+FROM\\s+".r
    val header   = headerRe.findFirstMatchIn(body).getOrElse(return None)
    val refStart = header.end

    // Tokenise the FROM ref: a single source until whitespace, but respect
    // backticked identifiers and `delta.`<path>`` forms which embed
    // back-ticked path segments that can contain `:`, `/`, etc.
    val refEnd = scanSqlTableRef(body, refStart)
    if (refEnd <= refStart) return None
    val fromRef = body.substring(refStart, refEnd)

    // After ref: optional `AS`, then required alias word.
    var i = skipWhitespace(body, refEnd)
    if (startsWithSqlKeyword(body, i, "AS")) {
      i = skipWhitespace(body, i + "AS".length)
    }
    val aliasStart = i
    while (i < body.length && isSqlIdentifierPart(body.charAt(i))) i += 1
    if (i == aliasStart) return None
    val innerAlias = body.substring(aliasStart, i)

    // Then required `WHERE`.
    i = skipWhitespace(body, i)
    if (!startsWithSqlKeyword(body, i, "WHERE")) return None
    i = skipWhitespace(body, i + "WHERE".length)

    val predsText = body.substring(i).trim
    val preds     = splitTopLevelAnd(predsText)
    if (preds.isEmpty) return None

    val parsedPreds = preds.flatMap { p =>
      parseIsNotDistinctFrom(p, innerAlias)
    }
    if (parsedPreds.length != preds.length) return None
    Some(ParsedExistsBody(fromRef, innerAlias, parsedPreds))
  }

  /** Parse `<a>.<col> IS NOT DISTINCT FROM <b>.<col>` (or its reverse).
    * Returns the predicate with the inner side identified by `innerAlias`.
    * Rejects anything else.
    */
  private def parseIsNotDistinctFrom(text: String, innerAlias: String): Option[ExistsKeyPredicate] = {
    val re =
      "(?is)^\\s*(\\w+|`[^`]+`)\\s*\\.\\s*(\\w+|`[^`]+`)\\s+IS\\s+NOT\\s+DISTINCT\\s+FROM\\s+(\\w+|`[^`]+`)\\s*\\.\\s*(\\w+|`[^`]+`)\\s*$".r
    re.findFirstMatchIn(text).flatMap { m =>
      val lhsAlias = stripBackticks(m.group(1))
      val lhsCol   = m.group(2)
      val rhsAlias = stripBackticks(m.group(3))
      val rhsCol   = m.group(4)
      if (lhsAlias == innerAlias && rhsAlias != innerAlias) {
        Some(ExistsKeyPredicate(lhsAlias, lhsCol, rhsAlias, rhsCol))
      } else if (rhsAlias == innerAlias && lhsAlias != innerAlias) {
        Some(ExistsKeyPredicate(rhsAlias, rhsCol, lhsAlias, lhsCol))
      } else None
    }
  }

  private[common] def stripBackticks(s: String): String =
    if (s.startsWith("`") && s.endsWith("`")) s.substring(1, s.length - 1).replace("``", "`")
    else s

  /** Split a SQL predicate text on top-level `AND` (depth=0, case-insensitive,
    * word-boundary aware). Empty input yields Nil.
    */
  private[common] def splitTopLevelAnd(text: String): Seq[String] = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    var depth = 0
    var i     = 0
    var start = 0
    while (i < text.length) {
      text.charAt(i) match {
        case '\'' => i = consumeSqlSingleQuoted(text, i)
        case '"'  => i = consumeSqlDoubleQuoted(text, i)
        case '`' =>
          i += 1
          while (i < text.length && text.charAt(i) != '`') i += 1
          if (i < text.length) i += 1
        case '(' => depth += 1; i += 1
        case ')' => depth -= 1; i += 1
        case _ if depth == 0 && startsWithSqlKeyword(text, i, "AND") =>
          parts += text.substring(start, i).trim
          i += "AND".length
          start = i
        case _ => i += 1
      }
    }
    val tail = text.substring(start).trim
    if (tail.nonEmpty) parts += tail
    parts.toSeq.filter(_.nonEmpty)
  }

  /** Scan a single SQL table reference starting at `start`. Handles
    * dotted identifiers, backticked segments (`delta.`<path>``), and stops
    * at the first un-backticked whitespace (so a following alias / keyword
    * is not consumed). Returns the end index (exclusive).
    */
  private def scanSqlTableRef(text: String, start: Int): Int = {
    var i          = start
    var inBacktick = false
    while (i < text.length) {
      val c = text.charAt(i)
      if (c == '`') {
        inBacktick = !inBacktick
        i += 1
      } else if (!inBacktick && Character.isWhitespace(c)) {
        return i
      } else {
        i += 1
      }
    }
    i
  }

  private def skipWhitespace(text: String, from: Int): Int = {
    var i = from
    while (i < text.length && Character.isWhitespace(text.charAt(i))) i += 1
    i
  }

  private def scd2RangeJoins(sql: String): Seq[Scd2RangeJoin] = {
    val rangeRe =
      ("""(?is)((?:CAST\s*\(\s*)?([A-Za-z_]\w*)\s*\.\s*(`?[A-Za-z_]\w*`?)""" +
        """(?:\s+AS\s+(?:TIMESTAMP|DATE)\s*\))?)\s+BETWEEN\s+""" +
        """([A-Za-z_]\w*)\s*\.\s*(`?(?:effective_timestamp|effective_ts|eff)`?)\s+AND\s+""" +
        """\4\s*\.\s*(`?(?:end_timestamp|end_ts|endts)`?)""").r

    rangeRe
      .findAllMatchIn(sql)
      .map { m =>
        Scd2RangeJoin(
          probeAlias = m.group(2),
          probeExpr = m.group(1),
          dimAlias = m.group(4),
          effectiveExpr = s"${m.group(4)}.${m.group(5)}",
          endExpr = s"${m.group(4)}.${m.group(6)}"
        )
      }
      .toVector
      .distinct
  }

  private def injectScd2OverlapPredicates(sql: String, joins: Seq[Scd2RangeJoin]): String = {
    val relationByAlias = relationsByAlias(sql)
    joins.zipWithIndex.foldLeft(sql) { case (current, (join, idx)) =>
      relationByAlias.get(join.probeAlias).filter(isSourceDeltaRelation) match {
        case None => current
        case Some(probeRelation) =>
          val subAlias       = s"__openivm_scd2_probe_$idx"
          val probeExprInSub = qualifyAlias(join.probeExpr, join.probeAlias, subAlias)
          val overlap =
            s" /*__openivm_scd2_range_accel__*/ AND ${join.effectiveExpr} <= " +
              s"(SELECT MAX($probeExprInSub) FROM $probeRelation AS $subAlias) AND ${join.endExpr} >= " +
              s"(SELECT MIN($probeExprInSub) FROM $probeRelation AS $subAlias)"
          val needle = java.util.regex.Pattern.quote(join.probeExpr) +
            "\\s+BETWEEN\\s+" +
            java.util.regex.Pattern.quote(join.effectiveExpr) +
            "\\s+AND\\s+" +
            java.util.regex.Pattern.quote(join.endExpr)
          val rangeRe = ("(?is)" + needle).r
          rangeRe.findFirstMatchIn(current) match {
            case None => current
            case Some(m) =>
              current.substring(0, m.end) + overlap + current.substring(m.end)
          }
      }
    }
  }

  private def qualifyAlias(expr: String, fromAlias: String, toAlias: String): String = {
    val aliasDot = ("(?i)\\b" + java.util.regex.Pattern.quote(fromAlias) + "\\s*\\.").r
    aliasDot.replaceAllIn(expr, java.util.regex.Matcher.quoteReplacement(toAlias + "."))
  }

  private def isSourceDeltaRelation(relation: String): Boolean =
    normalizeSqlIdentifier(relation).split("\\.").lastOption.exists(_.startsWith("openivm_delta_"))

  private def relationsByAlias(sql: String): Map[String, String] =
    selectKeywordOffsets(sql)
      .flatMap { selectIdx =>
        val block = sql.substring(selectIdx, selectBlockEnd(sql, selectIdx))
        relationRefsInBlock(block)
      }
      .map(ref => ref.alias -> ref.relation)
      .toMap

  private def relationRefsInBlock(block: String): Seq[SqlRelationRef] = {
    val refs = scala.collection.mutable.ArrayBuffer[SqlRelationRef]()
    scanSql(block) { (idx, _, depth) =>
      if (depth == 0 && (isKeywordAt(block, idx, "FROM") || isKeywordAt(block, idx, "JOIN"))) {
        val keywordEnd = idx + (if (isKeywordAt(block, idx, "FROM")) "FROM".length else "JOIN".length)
        val refStart   = skipWhitespace(block, keywordEnd)
        if (refStart < block.length && block.charAt(refStart) != '(') {
          val refEnd   = scanSqlTableRef(block, refStart)
          val relation = block.substring(refStart, refEnd).replaceAll("\\s+", "")
          val short    = normalizeSqlIdentifier(relation).split("\\.").lastOption.getOrElse(relation)
          var aliasAt  = skipWhitespace(block, refEnd)
          if (isKeywordAt(block, aliasAt, "AS")) aliasAt = skipWhitespace(block, aliasAt + "AS".length)
          val aliasEnd = aliasTokenEnd(block, aliasAt)
          val alias =
            if (aliasEnd > aliasAt) block.substring(aliasAt, aliasEnd).stripPrefix("`").stripSuffix("`")
            else short
          if (!sqlClauseKeywords.contains(alias.toUpperCase)) refs += SqlRelationRef(relation, alias)
        }
      }
    }
    refs.toVector
  }

  private def normalizeSqlIdentifier(value: String): String =
    value
      .split("\\.")
      .map(_.trim.stripPrefix("`").stripSuffix("`"))
      .filter(_.nonEmpty)
      .mkString(".")
      .toLowerCase

  private val sqlClauseKeywords: Set[String] =
    Set(
      "ON",
      "WHERE",
      "JOIN",
      "LEFT",
      "RIGHT",
      "FULL",
      "INNER",
      "OUTER",
      "CROSS",
      "GROUP",
      "ORDER",
      "HAVING",
      "LIMIT",
      "UNION",
      "WHEN",
      "USING"
    )

  private def injectBroadcastHintsForAliases(sql: String, aliases: Set[String]): String = {
    val cleanAliases = aliases.filter(_.matches("[A-Za-z_]\\w*"))
    if (cleanAliases.isEmpty) sql
    else {
      val edits = selectKeywordOffsets(sql).flatMap { selectIdx =>
        val blockEnd     = selectBlockEnd(sql, selectIdx)
        val block        = sql.substring(selectIdx, blockEnd)
        val blockAliases = relationRefsInBlock(block).map(_.alias).filter(cleanAliases.contains).distinct.sorted
        if (blockAliases.isEmpty) None
        else Some(selectIdx + "SELECT".length -> s" /*+ BROADCAST(${blockAliases.mkString(", ")}) */")
      }
      replaceSqlRanges(sql, edits.map { case (offset, text) => (offset, offset, text) })
    }
  }

  private def broadcastAliasesInBlock(block: String, broadcastNames: Set[String]): Seq[String] = {
    val aliases = scala.collection.mutable.ArrayBuffer[String]()
    scanSql(block) { (idx, _, depth) =>
      if (depth == 0 && (isKeywordAt(block, idx, "FROM") || isKeywordAt(block, idx, "JOIN"))) {
        val keywordEnd = idx + (if (isKeywordAt(block, idx, "FROM")) "FROM".length else "JOIN".length)
        val refStart   = skipWhitespace(block, keywordEnd)
        if (refStart < block.length && block.charAt(refStart) != '(') {
          val refEnd   = scanSqlTableRef(block, refStart)
          val relation = normalizeSqlIdentifier(block.substring(refStart, refEnd).replaceAll("\\s+", ""))
          val short    = relation.split("\\.").lastOption.getOrElse(relation)
          var aliasAt  = skipWhitespace(block, refEnd)
          if (isKeywordAt(block, aliasAt, "AS")) aliasAt = skipWhitespace(block, aliasAt + "AS".length)
          val aliasEnd = aliasTokenEnd(block, aliasAt)
          val alias =
            if (aliasEnd > aliasAt) block.substring(aliasAt, aliasEnd)
            else short
          if (
            (broadcastNames.contains(relation) || broadcastNames.contains(short)) &&
            !sqlClauseKeywords.contains(alias.toUpperCase)
          ) aliases += alias
        }
      }
    }
    aliases.toVector.distinct.sortBy(_.toLowerCase)
  }

  // A quoted alias, such as the one a collected snapshot keeps its source name by, is one token like a bare one.
  private def aliasTokenEnd(block: String, at: Int): Int =
    if (at < block.length && block.charAt(at) == '`') skipDelimited(block, at, '`') else scanBareToken(block, at)

  private def scanBareToken(text: String, start: Int): Int = {
    var i = start
    while (i < text.length && (Character.isLetterOrDigit(text.charAt(i)) || text.charAt(i) == '_')) i += 1
    i
  }

  private def isKeywordAt(sql: String, idx: Int, keyword: String): Boolean =
    idx >= 0 &&
      idx + keyword.length <= sql.length &&
      sql.regionMatches(true, idx, keyword, 0, keyword.length) &&
      isWordBoundary(sql, idx - 1) &&
      isWordBoundary(sql, idx + keyword.length)

  private def selectKeywordOffsets(sql: String): Seq[Int] = {
    val offsets = scala.collection.mutable.ArrayBuffer[Int]()
    scanSql(sql) { (idx, c, _) =>
      if (
        (c == 'S' || c == 's') &&
        sql.regionMatches(true, idx, "SELECT", 0, "SELECT".length) &&
        isWordBoundary(sql, idx - 1) &&
        isWordBoundary(sql, idx + "SELECT".length)
      ) offsets += idx
    }
    offsets.toSeq
  }

  private def selectBlockEnd(sql: String, selectIdx: Int): Int = {
    val depths     = depthBeforeOffsets(sql, Set(selectIdx))
    val startDepth = depths.getOrElse(selectIdx, 0)
    var end        = sql.length
    scanSql(sql, selectIdx + "SELECT".length) { (idx, c, depthBefore) =>
      if (end == sql.length && c == ')' && depthBefore <= startDepth) end = idx
    }
    end
  }

  private def depthBeforeOffsets(sql: String, offsets: Set[Int]): Map[Int, Int] = {
    val found = scala.collection.mutable.Map[Int, Int]()
    scanSql(sql) { (idx, _, depthBefore) =>
      if (offsets.contains(idx)) found += idx -> depthBefore
    }
    found.toMap
  }

  private def scanSql(sql: String, start: Int = 0)(f: (Int, Char, Int) => Unit): Unit = {
    var depth = 0
    var i     = 0
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (i >= start) f(i, c, depth)
      c match {
        case quote @ ('\'' | '"' | '`') =>
          i = skipDelimited(sql, i, quote)
        case '-' if i + 1 < sql.length && sql.charAt(i + 1) == '-' =>
          i = consumeSqlLineComment(sql, i)
        case '/' if i + 1 < sql.length && sql.charAt(i + 1) == '*' =>
          i = consumeSqlBlockComment(sql, i)
        case '(' =>
          depth += 1
          i += 1
        case ')' =>
          depth = math.max(0, depth - 1)
          i += 1
        case _ =>
          i += 1
      }
    }
  }
}
