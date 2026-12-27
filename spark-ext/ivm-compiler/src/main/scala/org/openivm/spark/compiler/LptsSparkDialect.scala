package org.openivm.spark.compiler

import java.util.Locale

/** Post-processor for the lpts/openivm-emitted refresh SQL. Applies
  * dialect-leak fixes for tokens openivm emits outside the lpts pipeline
  * (e.g. `generate_series`, `::TIMESTAMP` casts, interval literals).
  *
  * Pure function — no Spark or DuckDB dependencies; operates on strings.
  * Idempotent — applying twice yields the same output.
  */
object LptsSparkDialect {

  // ── Compiled regex patterns (object-level to avoid recompilation per call) ──

  /** `now()::timestamp` — must be rewritten before the generic `::TYPE` pass
    * so that `now()` is never wrapped in a redundant `CAST(... AS TIMESTAMP)`.
    */
  private val NowTsRe = """(?i)now\s*\(\s*\)\s*::\s*timestamp""".r

  private val DblQuoteIdentRe = """"((?:[^"]|"")*+)"""".r
  private val BacktickIdentRe = """`(?:``|[^`])*+`""".r

  /** `generate_series(` — word-boundary anchored so partial matches
    * (e.g. `my_generate_series(`) are not rewritten.
    */
  private val GenSeriesRe = """(?i)\bgenerate_series\s*\(""".r

  /** `<expr>::TYPE[(...)]` on the placeholder-substituted string.
    *
    * Expression alternatives (group 1):
    *   - qualified identifier: `foo`, `foo.bar`, `foo.bar.baz`
    *   - number: `123`, `3.14`
    *   - string-literal placeholder: `__STRLIT_N__`
    *
    * Type (group 2): one or more uppercase letters optionally followed by
    * `(digits[, digits])`, e.g. `TIMESTAMP`, `DECIMAL(10,2)`.
    *
    * The leading `(?<![a-zA-Z0-9_.])` negative lookbehind anchors the match to a
    * token boundary. Without it, `Matcher.find` restarts one character at a time
    * inside a long identifier-class run (the group-1 class includes `.`), and the
    * greedy `[a-zA-Z0-9_.]*` re-scans to the run's end from every offset — O(L^2)
    * on a single long token that is NOT followed by `::`. A large LPTS refresh SQL
    * that contained such a token drove a single `translate` call to spend 30+
    * minutes here (openivm SIMPLE_PROJECTION has-data probe). The lookbehind makes
    * interior offsets fail in O(1), restoring linear scanning; leftmost-match
    * semantics are unchanged for all well-formed SQL (tokens always begin at a
    * non-token-char boundary).
    */
  private val CastRe =
    """(?<![a-zA-Z0-9_.])((?:[a-zA-Z_][a-zA-Z0-9_.]*|[0-9]+(?:\.[0-9]+)?|__STRLIT_[0-9]+__))::([A-Z]+(?:\([0-9]+(?:,\s*[0-9]+)?\))?)""".r

  // DuckDB's parsed fallback query renders the DATE type as a quoted name.
  private val QuotedNullCastRe = """(?i)\bCAST\s*\(\s*NULL\s+AS\s+["`]([A-Z]+)["`]\s*\)""".r

  /** Matches a closing paren immediately followed by `::TYPE`.
    *
    * Used by [[rewriteParenthesisedCasts]] to find function-call postfix-cast
    * patterns such as `COALESCE(a, b)::DOUBLE` that [[CastRe]] cannot match
    * because the expression before `::` is not a simple identifier or number.
    */
  private val CloseParenCastRe =
    """\)::([A-Z]+(?:\([0-9]+(?:,\s*[0-9]+)?\))?)""".r

  /** `INTERVAL 'N unit'` — strips the surrounding quotes and uppercases the
    * unit keyword to match Spark's `INTERVAL N UNIT` syntax.
    */
  private val IntervalRe = """(?i)INTERVAL\s+'(\d+)\s+(\w+)'""".r

  private val NativeMicrosecondInterval =
    """(?i)(?:"add"|add)\s*\(\s*(?:"add"|add)\s*\(\s*to_months\s*\(\s*0\s*\)\s*,\s*to_days\s*\(\s*0\s*\)\s*\)\s*,\s*to_microseconds\s*\(\s*(?:CAST\s*\(\s*([+-]?\d+)\s+AS\s+BIGINT\s*\)|([+-]?\d+))\s*\)\s*\)""".r.pattern

  /** `count_star()` — DuckDB's count-star spelling. Rewritten to Spark's
    * standard `COUNT(*)` form.
    */
  private val CountStarRe = """(?i)\bcount_star\s*\(\s*\)""".r

  /** Bare `count()` (empty argument list) — DuckDB serializes a windowed
    * `COUNT(*) OVER (...)` as an argument-less `count()` window function (the
    * star is implicit in its plan node). Re-emitted verbatim this is invalid in
    * Spark, which rejects a zero-arg `count` (`WRONG_NUM_ARGS`). A zero-arg
    * `count()` is never legal SQL, so it is unambiguously the star form and is
    * rewritten to `COUNT(*)`. The `_star` spelling is matched separately above;
    * `\bcount` won't match inside `approx_count_distinct` / `bit_count(x)`.
    */
  private val CountEmptyRe = """(?i)\bcount\s*\(\s*\)""".r

  /** `error(<args>)` — DuckDB function used by lpts when emitting assertion-style
    * checks (e.g. divide-by-zero guards in scalar-subquery rewrites).  Spark has
    * no `error` builtin; the equivalent is `raise_error(<args>)`.
    *
    * We anchor on a word-boundary + opening-paren so partial matches
    * (e.g. `division_error(`) are not rewritten.
    */
  private val ErrorFnRe = """(?i)\berror\s*\(""".r

  /** `to_timestamp(CAST('<literal>' AS DOUBLE))` — openivm's DuckDB binder
    * resolves the user's `to_timestamp('<date-string>')` to the only matching
    * DuckDB signature `to_timestamp(DOUBLE)` (UNIX epoch seconds), inserting
    * a `CAST(<string-literal> AS DOUBLE)` around the original arg. In Spark,
    * `CAST('9999-12-31 23:59:59.999' AS DOUBLE)` evaluates to NULL because
    * the string isn't a valid number, and `to_timestamp(NULL)` returns NULL.
    *
    * Restore Spark semantics by stripping the spurious `CAST(... AS DOUBLE)`
    * wrapper when its argument is a single-quoted string literal.
    *
    * Matches:
    *   - `to_timestamp(CAST('...' AS DOUBLE))`              → `to_timestamp('...')`
    *   - `to_timestamp(CAST(__STRLIT_N__ AS DOUBLE))`       (placeholder form)
    *
    * Numeric / column arguments (real UNIX epochs) are intentionally NOT
    * matched so genuine `to_timestamp(<double>)` calls remain untouched.
    */
  private val ToTimestampDoubleCastRe =
    """(?is)\bto_timestamp\s*\(\s*CAST\s*\(\s*('(?:''|[^'])*')\s*AS\s*DOUBLE\s*\)\s*\)""".r

  private val AntiJoinProjectionRe =
    """(?i)\bANTI\s+JOIN\s+(t\d+_projection_materialized_for_join)\s+ON\b""".r

  private val MaterializedCteRe =
    """(?i)\bAS\s+(?:NOT\s+)?MATERIALIZED(?=\s*\(\s*(?:SELECT|WITH)\b(?!\s*[,)]))""".r.pattern

  private val EqualityAnySubquery = """(?i)(?<![<>=!:])=\s*ANY(?=\s*\()""".r.pattern

  private val QueryStart = """(?i)(?:SELECT|WITH)\b""".r.pattern

  private val QueryContinuation = """(?i)(?:UNION|INTERSECT|EXCEPT|ORDER\s+BY|LIMIT|OFFSET)\b""".r.pattern

  private val BareWhereParenRe = """(?i)WHERE\s+\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)""".r

  private val MarkIdentifier = "(?:[a-z_][a-z0-9_$]*|`(?:``|[^`])+`)"
  private val MarkColumn     = s"(?:$MarkIdentifier\\s*\\.\\s*)?$MarkIdentifier"
  private val MarkCastType   = "[a-z_][a-z0-9_]*(?:\\s*\\(\\s*[0-9]+(?:\\s*,\\s*[0-9]+)?\\s*\\))?"
  private val MarkOperand    = s"(?:$MarkColumn|(?:TRY_)?CAST\\s*\\(\\s*$MarkColumn\\s+AS\\s+$MarkCastType\\s*\\))"
  private val BareMarkColumn = s"(?i)$MarkColumn".r.pattern
  private val MarkOperandColumn = (
    s"(?i)(?:(?:TRY_)?CAST\\s*\\(\\s*)?(?:($MarkIdentifier)\\s*\\.\\s*)?($MarkIdentifier)"
  ).r.pattern
  private val ScalarMarkJoin = (
    "(?i)__mark_join_marker\\s+FROM\\s+(" + MarkIdentifier + ")\\s+JOIN\\s+BY\\s*\\(\\s*TYPE\\s+MARK\\s*\\)\\s+(" +
      MarkIdentifier + ")\\s+ON\\s*\\(\\s*\\(\\s*(" + MarkOperand + ")\\s*\\)\\s*=\\s*\\(\\s*(" +
      MarkOperand + ")\\s*\\)\\s*\\)(?=\\s*(?:[);]|$))"
  ).r.pattern

  // ── Public API ───────────────────────────────────────────────────────────────

  // Legacy token rewrites can match SQL-like text inside an identifier. Keep those
  // names opaque while retaining identifier delimiters for the surrounding SQL.
  private def preserveDelimitedNames(sql: String)(rewrite: String => String): String = {
    if (sql.indexOf('"') < 0 && sql.indexOf('`') < 0) return rewrite(sql)
    var prefix = "__openivm_quoted_ident_"
    val lower  = sql.toLowerCase(Locale.ROOT)
    while (lower.contains(prefix)) prefix += "_"
    val names        = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
    val placeholders = scala.collection.mutable.Map.empty[String, Int]
    val protectedSql = SparkFunctionShimSql.rewriteOutsideProtected(sql, protectDoubleQuotes = false) { start =>
      val delimiter = sql.charAt(start)
      val end = delimiter match {
        case '"' => SparkFunctionShimSql.consumeDoubleQuoted(sql, start)
        case '`' => SparkFunctionShimSql.consumeBacktickQuoted(sql, start)
        case _   => start
      }
      if (end == start) None
      else {
        val token = sql.substring(start, end)
        val name = token match {
          case DblQuoteIdentRe(content) =>
            Some(content -> quoteSparkIdentifier(content.replace("\"\"", "\"")))
          case BacktickIdentRe() => Some(token.substring(1, token.length - 1) -> token)
          case _                 => None
        }
        name.collect {
          case (content, sparkToken) if !content.forall(c => c.isLetterOrDigit || c == '_' || c == '$') =>
            val index = placeholders.getOrElseUpdate(
              token, {
                names += ((token, sparkToken))
                names.size - 1
              }
            )
            end -> s"$delimiter$prefix${index}__$delimiter"
        } match {
          case Some(replacement) => Some(replacement)
          case None              => Some(end -> token)
        }
      }
    }
    val translated = rewrite(protectedSql)
    if (names.isEmpty) translated
    else {
      val placeholder = ("""(["`])""" + prefix + """(\d+)__\1""").r
      placeholder.replaceAllIn(
        translated,
        m => {
          val (native, spark) = names(m.group(2).toInt)
          java.util.regex.Matcher.quoteReplacement(if (m.group(1) == "`") spark else native)
        }
      )
    }
  }

  private def quoteSparkIdentifier(name: String): String = s"`${name.replace("`", "``")}`"

  /** Run all post-processing passes in order.
    *
    * Pass order matters:
    *   - [[rewriteNowTimestamp]] must precede [[rewritePostfixCasts]] so that
    *     `now()::timestamp` becomes `current_timestamp()` rather than
    *     `CAST(now() AS timestamp)`.
    *   - [[rewriteDoubleQuotedIdentifiers]] runs before [[rewriteTrimTwoArg]]
    *     so DuckDB's `"trim"(...)` spelling has already become the
    *     backtick-quoted `` `trim`(...) `` [[SparkFunctionShimSql]] matches.
    *   - [[rewriteTrimTwoArg]] must run before [[rewriteBareBackslashLiterals]]
    *     so the latter sees the (possibly relocated, never mutated) literal
    *     arguments in their final position.
    *   - [[rewriteBareBackslashLiterals]] runs after all literal rewrites, so it
    *     sees the exact string-literal content Spark's parser will receive.
    */
  def translate(sql: String): String = {
    // Resolve system.main calls before masking names: both qualification passes
    // would otherwise unquote a placeholder as if it were a builtin.
    val qualified   = SparkFunctionShimSql.rewriteQualifiedSystemIntervals(stripMaterializedCteHints(sql))
    val unqualified = stripNativeBuiltinQualification(qualified)
    val offsets = preserveDelimitedNames(unqualified) { input =>
      val counts    = SparkFunctionShimSql.restoreCountIf(rewriteWhereBooleanColumn(input))
      val castTypes = rewriteQuotedCastTypes(SparkFunctionShimSql.restorePositionalExtrema(counts))
      val windows   = SparkFunctionShimSql.rewriteOffsetWindowFrames(castTypes)
      val operators = rewriteNowTimestamp(rewriteLikeOperators(windows))
      SparkFunctionShimSql.restoreRowsFrameLiterals(SparkFunctionShimSql.restoreWindowOffsetLiterals(operators))
    }
    // Struct restoration reads the decoded names to construct Spark field-name literals.
    val structs = SparkFunctionShimSql.restoreStructAggregateInputs(
      SparkFunctionShimSql.restoreArgExtrema(SparkFunctionShimSql.restoreDistinctCountStructs(offsets))
    )
    val functions = preserveDelimitedNames(structs) { input =>
      rewriteTimestampWithTimeZone(rewriteSparkFunctionInlinings(rewriteToTimestampDoubleCast(input)))
    }
    val extracted = rewriteStructExtract(functions)
    preserveDelimitedNames(extracted) { expressions =>
      val casts = rewriteBareHugeIntCast(rewriteBareVarcharCast(rewritePostfixCasts(expressions)))
      val intervals = rewriteIntervalLiterals(
        rewriteToTemporalUnit(
          SparkFunctionShimSql.rewriteNativeAddCalls(rewriteNativeMicrosecondInterval(rewriteGenerateSeries(casts)))
        )
      )
      val nativeCalls =
        SparkFunctionShimSql.restoreNativeOperatorCalls(SparkFunctionShimSql.simplifyNativeNullTupleCasts(intervals))
      val identifiers = rewriteDoubleQuotedIdentifiers(rewriteErrorFn(rewriteCountStar(nativeCalls)))
      val translated  = rewriteBareBackslashLiterals(rewriteTrimTwoArg(rewriteNativeInfinityAndTrim(identifiers)))
      deduplicateAntiJoinProjectionInputs(
        rewriteParenthesizedBareWhere(rewriteScalarMarkJoins(rewriteEqualityAnySubqueries(translated)))
      )
    }
  }

  // Equality ANY over a subquery is IN, including its three-valued NULL semantics. DuckDB writes each operand of a
  // set operation in parentheses, as in `= ANY((SELECT a FROM t) UNION (SELECT b FROM u))`, and the row of a
  // multi-column membership as `row(a, b)`, which Spark writes `(a, b)`. Parentheses that enclose the whole query
  // are dropped, because Spark reads `IN ((SELECT a FROM t))` as a comparison with a scalar subquery.
  private def rewriteEqualityAnySubqueries(sql: String): String = {
    if (!EqualityAnySubquery.matcher(sql).find()) return sql
    val dropped = scala.collection.mutable.Set.empty[Int]
    def row(nameEnd: Int): Option[(Int, String)] =
      SparkFunctionShimSql.parenthesizedRange(sql, nameEnd).flatMap { case (open, close) =>
        membershipAt(sql, SparkFunctionShimSql.skipTriviaForward(sql, close + 1, sql.length))
          .map(_ => (close + 1) -> sql.substring(open, close + 1))
      }
    SparkFunctionShimSql.rewriteOutsideProtected(sql) { i =>
      sql.charAt(i) match {
        case '(' | ')' if dropped(i) => Some((i + 1) -> "")
        case '=' =>
          membershipAt(sql, i).map { case (any, open, close) =>
            var group = enclosingGroup(sql, open + 1, close)
            while (group.isDefined) {
              val (inner, innerClose) = group.get
              dropped += inner
              dropped += innerClose
              group = enclosingGroup(sql, inner + 1, innerClose)
            }
            val space = if (i > 0 && sql.charAt(i - 1).isWhitespace) "" else " "
            any -> s"${space}IN"
          }
        case '`' =>
          val end      = SparkFunctionShimSql.consumeBacktickQuoted(sql, i)
          val rowValue = if (sql.substring(i, end).equalsIgnoreCase("`row`")) row(end) else None
          Some(rowValue.getOrElse(end -> sql.substring(i, end)))
        case 'r' | 'R'
            if sql.regionMatches(true, i, "row", 0, 3) &&
              (i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || "_$.".contains(sql.charAt(i - 1)))) &&
              (i + 3 >= sql.length || !(sql.charAt(i + 3).isLetterOrDigit || "_$".contains(sql.charAt(i + 3)))) =>
          row(i + 3)
        case _ => None
      }
    }
  }

  /** The end of an `= ANY` at `i` and the parentheses of its argument, when the argument is a query. */
  private[compiler] def membershipAt(sql: String, i: Int): Option[(Int, Int, Int)] = {
    if (i >= sql.length || sql.charAt(i) != '=') return None
    val any = EqualityAnySubquery.matcher(sql)
    any.useTransparentBounds(true)
    if (!any.region(i, sql.length).lookingAt()) None
    else {
      val end = any.end()
      SparkFunctionShimSql.parenthesizedRange(sql, end).collect {
        case (open, close) if isQuery(sql, open + 1, close) => (end, open, close)
      }
    }
  }

  /** Whether `sql[start, end)` is a query: one that starts with SELECT or WITH, or a parenthesized query that a set
    * operation, ORDER BY, LIMIT or OFFSET may follow.
    */
  private def isQuery(sql: String, start: Int, end: Int): Boolean = {
    val first = SparkFunctionShimSql.skipTriviaForward(sql, start, end)
    if (first >= end) false
    else if (sql.charAt(first) != '(') lookingAt(QueryStart, sql, first, end)
    else
      SparkFunctionShimSql.parenthesizedRange(sql, first).exists { case (open, close) =>
        close < end && isQuery(sql, open + 1, close) && {
          val next = SparkFunctionShimSql.skipTriviaForward(sql, close + 1, end)
          next >= end || lookingAt(QueryContinuation, sql, next, end)
        }
      }
  }

  /** The parentheses of a group that spans all of `sql[start, end)` apart from whitespace and comments. */
  private def enclosingGroup(sql: String, start: Int, end: Int): Option[(Int, Int)] = {
    val first = SparkFunctionShimSql.skipTriviaForward(sql, start, end)
    if (first >= end || sql.charAt(first) != '(') None
    else
      SparkFunctionShimSql
        .parenthesizedRange(sql, first)
        .filter { case (_, close) => SparkFunctionShimSql.skipTriviaForward(sql, close + 1, end) >= end }
  }

  private def lookingAt(pattern: java.util.regex.Pattern, sql: String, start: Int, end: Int): Boolean = {
    val m = pattern.matcher(sql)
    m.useTransparentBounds(true)
    m.region(start, end).lookingAt()
  }

  private def localMarkOperand(operand: String, relation: String, qualify: Boolean): Option[String] = {
    def identifierKey(identifier: String): String = {
      val unquoted =
        if (identifier.startsWith("`")) identifier.substring(1, identifier.length - 1).replace("``", "`")
        else identifier
      unquoted.toLowerCase(Locale.ROOT)
    }
    val column = MarkOperandColumn.matcher(operand)
    if (!column.lookingAt()) None
    else {
      val qualifier = Option(column.group(1))
      if (qualifier.exists(q => identifierKey(q) != identifierKey(relation))) None
      // Do not let an unqualified subquery column bind to the outer relation.
      else if (qualify && qualifier.isEmpty)
        Some(operand.substring(0, column.start(2)) + relation + "." + operand.substring(column.start(2)))
      else Some(operand)
    }
  }

  /** Native scalar equality MARK joins from stored recompute queries express IN, not
    * EXISTS: the mark can be NULL and duplicate matches must not multiply the left row.
    */
  private def rewriteScalarMarkJoins(sql: String): String = {
    if (!sql.contains("__mark_join_marker")) return sql
    val matcher = ScalarMarkJoin.matcher(sql)
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      if (
        sql.charAt(i) == '_' &&
        (i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || "_$.".contains(sql.charAt(i - 1)))) &&
        matcher.region(i, sql.length).lookingAt()
      ) {
        val left      = matcher.group(1)
        val right     = matcher.group(2)
        val leftExpr  = matcher.group(3)
        val rightExpr = matcher.group(4)
        val qualify   = !BareMarkColumn.matcher(leftExpr).matches() || !BareMarkColumn.matcher(rightExpr).matches()
        for {
          leftKey  <- localMarkOperand(leftExpr, left, qualify)
          rightKey <- localMarkOperand(rightExpr, right, qualify)
        } yield matcher.end() -> s"($leftKey IN (SELECT $rightKey FROM $right)) AS __mark_join_marker FROM $left"
      } else None
    }
  }

  // Native SQL can request physical materialization for large generated CTEs.
  // Keep the CTE and its references; Spark plans its own materialization.
  private def stripMaterializedCteHints(sql: String): String = {
    val matcher = MaterializedCteRe.matcher(sql)
    if (!matcher.find()) return sql
    matcher.useTransparentBounds(true)
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      if (sql.regionMatches(true, i, "AS", 0, 2) && matcher.region(i, sql.length).lookingAt())
        Some(matcher.end() -> sql.substring(i, i + 2))
      else None
    }
  }

  /** Spark analyzes `WHERE (flag)` as a row expression in generated CTEs,
    * producing an alias-arity error when the source has multiple columns.
    * The parentheses around one boolean column carry no SQL semantics.
    */
  private[compiler] def rewriteParenthesizedBareWhere(sql: String): String = {
    val matcher = BareWhereParenRe.pattern.matcher(sql)
    if (!matcher.find()) return sql
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
      if (
        !sql.regionMatches(true, index, "WHERE", 0, 5) ||
        (index > 0 && (Character.isLetterOrDigit(sql.charAt(index - 1)) || sql.charAt(index - 1) == '_'))
      ) None
      else {
        if (matcher.region(index, sql.length).lookingAt()) Some((matcher.end(), s"WHERE ${matcher.group(1)}")) else None
      }
    }
  }

  /** Spark keeps DISTINCT on a generated anti-join RHS as a hash aggregate.
    * The DuckDB 2.0 optimizer omits it because the anti join is semantically
    * unchanged, but duplicate RHS keys make Spark shuffle far more rows.
    * Preserve bag semantics when the CTE is also referenced outside anti joins.
    */
  private[compiler] def deduplicateAntiJoinProjectionInputs(sql: String): String = {
    val rhsNames = AntiJoinProjectionRe.findAllMatchIn(sql).map(_.group(1)).toVector.distinct
    rhsNames.foldLeft(sql) { (current, name) =>
      val allUses  = ("(?i)\\b" + java.util.regex.Pattern.quote(name) + "\\b(?!\\s*\\.)").r.findAllIn(current).length
      val antiUses = AntiJoinProjectionRe.findAllMatchIn(current).count(_.group(1).equalsIgnoreCase(name))
      if (allUses != antiUses + 1) current
      else {
        val header =
          ("(?im)^([ \\t]*(?:WITH\\s+)?" + java.util.regex.Pattern.quote(name) +
            "\\s*\\([^)]*\\)\\s+AS\\s*\\(\\s*)SELECT(?!\\s+DISTINCT\\b)").r
        header.findFirstMatchIn(current) match {
          case Some(m) =>
            current.substring(0, m.start) + m.group(1) + "SELECT DISTINCT" + current.substring(m.end)
          case None => current
        }
      }
    }
  }

  // Spark can parse WHERE (column) as a relation alias with a column list.
  private val WhereBooleanColumn =
    """(?i)where(\s*)\((\s*(?:[a-z_][a-z0-9_$]*|`(?:``|[^`])+`|"(?:""|[^"])+")\s*)\)""".r.pattern

  private[compiler] def rewriteWhereBooleanColumn(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
      val boundary = index == 0 || {
        val previous = sql.charAt(index - 1)
        !previous.isLetterOrDigit && previous != '_' && previous != '$' && previous != '.'
      }
      val matcher = WhereBooleanColumn.matcher(sql).region(index, sql.length)
      if (boundary && matcher.lookingAt())
        Some(matcher.end() -> (sql.substring(index, index + 5) + " ((" + matcher.group(2) + "))"))
      else None
    }

  private val NativeBuiltinQualifier =
    """(?i)(?:`system`|"system"|system)\s*\.\s*(?:`main`|"main"|main)\s*\.\s*(`-`|"-"|`[a-z_][a-z0-9_$]*`|"[a-z_][a-z0-9_$]*"|[a-z_][a-z0-9_$]*)(?=\s*\()""".r.pattern

  /** DuckDB 2 qualifies bound builtins with its private system catalog. */
  private[compiler] def stripNativeBuiltinQualification(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtectedWithPrevious(sql, protectDoubleQuotes = false) { (index, previous) =>
      val boundary = previous != '.' && (index == 0 || !(sql.charAt(index - 1).isLetterOrDigit ||
        sql.charAt(index - 1) == '_' || sql.charAt(index - 1) == '$'))
      val matcher = NativeBuiltinQualifier.matcher(sql).region(index, sql.length)
      if (boundary && matcher.lookingAt()) {
        val token = matcher.group(1)
        val name = token.head match {
          case '`' | '"' => token.substring(1, token.length - 1)
          case _         => token
        }
        val replacement =
          if (name != "-") name
          else if (SparkFunctionShimSql.hasSingleArgument(sql, matcher.end())) "negative"
          else matcher.group()
        Some(matcher.end() -> replacement)
      } else if (sql.charAt(index) == '`') {
        val end = SparkFunctionShimSql.consumeBacktickQuoted(sql, index)
        Some(end -> sql.substring(index, end))
      } else None
    }

  private val NativeMainTrim = """(?i)main\s*\.\s*(`trim`|trim)\s*(?=\()""".r.pattern

  /** Restore DuckDB's non-finite double literal and its qualified builtin trim. */
  private[compiler] def rewriteNativeInfinityAndTrim(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
      def tokenChar(c: Char): Boolean = c.isLetterOrDigit || c == '_' || c == '$' || c == '.'
      val infinity                    = "1e1000"
      val end                         = index + infinity.length
      val leftBoundary                = index == 0 || !tokenChar(sql.charAt(index - 1))
      val rightBoundary               = end >= sql.length || !tokenChar(sql.charAt(end))
      if (
        leftBoundary && end <= sql.length && rightBoundary && sql.regionMatches(
          true,
          index,
          infinity,
          0,
          infinity.length
        )
      )
        Some(end -> "CAST('Infinity' AS DOUBLE)")
      else if (sql.charAt(index) == 'm' || sql.charAt(index) == 'M') {
        var before = index - 1
        while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
        val unqualified = leftBoundary && (before < 0 || sql.charAt(before) != '.')
        val matcher     = NativeMainTrim.matcher(sql).region(index, sql.length)
        if (unqualified && matcher.lookingAt()) Some(matcher.end() -> matcher.group(1))
        else None
      } else None
    }

  /** Normalize DuckDB pattern operators without changing literals or identifiers.
    *
    * @param sql generated SQL in the compiler output dialect
    */
  private[compiler] def rewriteLikeOperators(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
      Seq("!~~*" -> "NOT ILIKE", "!~~" -> "NOT LIKE", "~~*" -> "ILIKE", "~~" -> "LIKE")
        .collectFirst {
          case (operator, keyword) if sql.startsWith(operator, index) =>
            (index + operator.length, s" $keyword ")
        }
    }

  private def rewriteCodeMatches(sql: String, pattern: scala.util.matching.Regex)(
      replacement: scala.util.matching.Regex.Match => String
  ): String = {
    val matches = pattern.findAllMatchIn(sql).buffered
    if (!matches.hasNext) sql
    else
      SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
        while (matches.hasNext && matches.head.start < index) matches.next()
        if (matches.hasNext && matches.head.start == index) {
          val matched = matches.next()
          Some(matched.end -> replacement(matched))
        } else None
      }
  }

  /** Removes the spurious `CAST(<string-literal> AS DOUBLE)` wrapper that
    * openivm inserts around `to_timestamp('<date-string>')` arguments due to
    * a DuckDB function-binder collision. See [[ToTimestampDoubleCastRe]]
    * for details. Idempotent; numeric/column args are untouched.
    */
  private[compiler] def rewriteToTimestampDoubleCast(sql: String): String =
    rewriteCodeMatches(sql, ToTimestampDoubleCastRe)(m => s"to_timestamp(${m.group(1)})")

  /** Reverse the inlining of Spark-function shim macros registered by
    * [[org.openivm.spark.compiler.OpenIvmCompiler.sparkFunctionShimsPrologue]].
    *
    * openivm serializes the macro's expansion — NOT the original Spark
    * function name — into the emitted refresh SQL. Spark therefore sees the
    * inlined DuckDB-side body unless we translate it back here.
    *
    * Current back-translations:
    *   - `regexp_matches(s, p)`                    -> `regexp_like(s, p)`
    *   - `CAST(strptime(s, '%Y-%m-%d') AS DATE)`  -> `to_date(s)`
    *   - `CAST(strptime(s, fmt) AS DATE)`         -> `to_date(s, fmt)`
    *   - `strptime(s, '%Y-%m-%d %H:%M:%S')`       -> `to_timestamp(s)`
    *   - `strptime(s, fmt)`                       -> `to_timestamp(s, fmt)`
    *   - `strftime(d, fmt)`                       -> `date_format(d, fmt)`
    *   - `__sparkfn_make_interval` marker body    -> `make_interval(...)`
    *   - `__sparkfn_get_json_object` marker body  -> `get_json_object(...)`
    *   - `last_value(expr IGNORE NULLS) OVER (...)` -> `last_value(expr, true) OVER (...)`
    *   - `last(expr) OVER (...)`                  -> `last_value(expr) OVER (...)`
    *
    * These shim rewrites use the shared quote/comment-aware scanner in
    * [[SparkFunctionShimSql]] so only full call-shapes are rewritten, never
    * text inside string literals or comments.
    */
  private[compiler] def rewriteSparkFunctionInlinings(sql: String): String = {
    // regexp_matches(s, p) → regexp_like(s, p)
    // Spark has regexp_like; not regexp_matches. The shim macro body
    // (`regexp_matches(s, p)`) gets inlined by openivm's LPTS serializer
    // — undo that here so Spark's analyzer binds against the built-in.
    val regexpMatches = """(?i)\bregexp_matches\s*\(""".r
    SparkFunctionShimSql.rewriteInlinedSparkShimCalls(
      rewriteCodeMatches(sql, regexpMatches)(_ => "regexp_like(")
    )
  }

  /** Rewrites DuckDB's native positional 2-arg `` `trim`(<str>, <chars>) ``
    * call (produced once [[rewriteDoubleQuotedIdentifiers]] has turned
    * DuckDB's own `"trim"(...)` spelling into a Spark-legal backtick
    * identifier) into Spark's unambiguous ANSI `TRIM(<chars> FROM <str>)`
    * form. See [[SparkFunctionShimSql.rewriteTrimTwoArgToAnsiFrom]] for why
    * the positional argument order must be swapped, not merely renamed.
    */
  private[compiler] def rewriteTrimTwoArg(sql: String): String =
    SparkFunctionShimSql.rewriteTrimTwoArgToAnsiFrom(sql)

  private def normalizeSparkTypeName(rawType: String): String =
    rawType.toUpperCase match {
      case "VARCHAR" | "CHAR" | "TEXT" => "STRING"
      case "TIMESTAMP_US"              => "TIMESTAMP"
      case "HUGEINT" | "UHUGEINT"      => "BIGINT"
      case t                           => t
    }

  /** DuckDB can serialize built-in cast types as identifiers, e.g. `"DATE"`.
    * Spark requires an unquoted type name. Track CAST parentheses so a column
    * alias named DATE remains an identifier, including inside subqueries.
    */
  private[compiler] def rewriteQuotedCastTypes(sql: String): String = {
    val castStart = "(?i)(?:TRY_)?CAST\\s*\\(".r.pattern.matcher(sql)
    val castType =
      "(?i)AS\\s+(?:([\"`])([A-Za-z][A-Za-z0-9_]*)\\1|(TIMESTAMP_US))(?=\\s*[()])".r.pattern.matcher(sql)
    var castParens = List.empty[Boolean]
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { index =>
      val boundary = index == 0 || !(sql.charAt(index - 1).isLetterOrDigit || sql.charAt(index - 1) == '_')
      castStart.region(index, sql.length)
      castType.region(index, sql.length)
      if (boundary && castStart.lookingAt()) {
        castParens = true :: castParens
        Some(castStart.end() -> sql.substring(index, castStart.end()))
      } else if (boundary && castParens.headOption.contains(true) && castType.lookingAt()) {
        val name = Option(castType.group(2)).getOrElse(castType.group(3))
        Some(castType.end() -> s"AS ${normalizeSparkTypeName(name)}")
      } else {
        sql.charAt(index) match {
          case '(' => castParens = false :: castParens
          case ')' => castParens = castParens.drop(1)
          case _   =>
        }
        None
      }
    }
  }

  /** Rewrites DuckDB interval constructors using the shared quote-aware SQL scanner. */
  private[compiler] def rewriteToTemporalUnit(sql: String): String =
    SparkFunctionShimSql.rewriteTemporalUnitConstructors(sql)

  // ── Individual passes ────────────────────────────────────────────────────────

  /** Rewrites DuckDB's `TIMESTAMP WITH TIME ZONE` (and `WITHOUT`) to Spark's
    * `TIMESTAMP`. Spark 3.5 does not accept the SQL-standard `WITH TIME ZONE`
    * suffix in CAST or column-type contexts.
    *
    * openivm emits `CAST(<expr> AS TIMESTAMP WITH TIME ZONE)` when the source
    * column is a tz-aware timestamp (TPC-DI `_ActionTS` for example).
    *
    * Both variants collapse to the same Spark type because Spark's
    * `TIMESTAMP` is timezone-aware (TIMESTAMP_LTZ); `TIMESTAMP_NTZ` is
    * available since Spark 3.4 but openivm-emitted SQL never targets it.
    */
  private[compiler] def rewriteTimestampWithTimeZone(sql: String): String = {
    val timezone = """(?i)\bTIMESTAMP\s+WITH(?:OUT)?\s+TIME\s+ZONE\b""".r
    rewriteCodeMatches(sql, timezone)(_ => "TIMESTAMP")
  }

  /** Rewrites DuckDB's `struct_extract(<struct_expr>, '<field>')` →
    * Spark's dot-notation field access `<struct_expr>.<field>`.
    *
    * openivm emits `struct_extract` when the source-table schema contains
    * STRUCT columns and the user query accesses a nested field. Spark's
    * SQL parser does not recognise `struct_extract`, so the openivm-emitted
    * initial-load and refresh SQL fails with PARSE_SYNTAX_ERROR otherwise.
    *
    * Nested calls and complex expressions are rewritten using balanced
    * parsing outside quoted text and comments.
    *
    * Field names go through Spark backtick quoting if they contain anything
    * other than a leading letter/underscore + alphanumerics/underscores,
    * including escaped backticks in field names.
    */
  private[compiler] def rewriteStructExtract(sql: String): String =
    SparkFunctionShimSql.rewriteStructExtract(sql)

  private def intervalLiteral(matcher: java.util.regex.Matcher): Option[String] =
    scala.util.Try(Option(matcher.group(1)).getOrElse(matcher.group(2)).toLong).toOption.map { micros =>
      s"INTERVAL '${java.math.BigDecimal.valueOf(micros, 6).toPlainString}' SECOND"
    }

  private[compiler] def nativeMicrosecondLiteral(sql: String): Option[String] = {
    val matcher = NativeMicrosecondInterval.matcher(sql)
    if (matcher.matches()) intervalLiteral(matcher) else None
  }

  private[compiler] def rewriteNativeMicrosecondInterval(sql: String): String = {
    var previous = '\u0000'
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true, protectDoubleQuotes = false) { i =>
      val qualified = previous == '.'
      if (!sql.charAt(i).isWhitespace) previous = sql.charAt(i)
      val boundary = i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || sql.charAt(i - 1) == '_')
      if (!boundary || qualified || (sql.charAt(i) != '"' && !sql.regionMatches(true, i, "add", 0, 3))) None
      else {
        val matcher = NativeMicrosecondInterval.matcher(sql).region(i, sql.length)
        if (!matcher.lookingAt()) None
        else intervalLiteral(matcher).map(literal => matcher.end() -> literal)
      }
    }
  }

  /** Rewrites `now()::timestamp` (any case) to `current_timestamp()`.
    * Must run before [[rewritePostfixCasts]].
    */
  private[compiler] def rewriteNowTimestamp(sql: String): String =
    rewriteCodeMatches(sql, NowTsRe)(_ => "current_timestamp()")

  /** Rewrites `generate_series(a, b[, c])` to `sequence(a, b[, c])`. */
  private[compiler] def rewriteGenerateSeries(sql: String): String =
    rewriteCodeMatches(sql, GenSeriesRe)(_ => "sequence(")

  /** Rewrites DuckDB postfix casts (`<expr>::TYPE`) to Spark
    * `CAST(<expr> AS TYPE)`, skipping occurrences that are inside
    * single-quoted SQL string literals.
    *
    * Implementation: replace every string literal with a numbered
    * placeholder `__STRLIT_N__`, apply the regex, then restore the literals.
    */
  private[compiler] def rewritePostfixCasts(sql: String): String = {
    // ── Step 1: extract string literals → placeholders ──────────────────────
    val literals = scala.collection.mutable.ArrayBuffer[String]()
    val withPlaceholders: String = {
      val sb = new StringBuilder
      var i  = 0
      while (i < sql.length) {
        if (sql(i) == '\'') {
          val start = i
          i += 1
          // Scan to the end of the SQL string literal.
          // In SQL, '' is an escaped single quote inside a string.
          var closed = false
          while (i < sql.length && !closed) {
            if (sql(i) == '\'') {
              i += 1
              if (i >= sql.length || sql(i) != '\'') {
                closed = true // closing quote; i is now one past it
              } else {
                i += 1 // '' escape — skip both chars
              }
            } else {
              i += 1
            }
          }
          val literal = sql.substring(start, i)
          val ph      = s"__STRLIT_${literals.size}__"
          literals += literal
          sb ++= ph
        } else {
          sb += sql(i)
          i += 1
        }
      }
      sb.toString
    }

    // ── Step 2: rewrite ::TYPE on the placeholder-substituted SQL ───────────
    // Normalise DuckDB type names that Spark cannot parse bare:
    //   VARCHAR (without length) → STRING
    //   CHAR / TEXT              → STRING
    //   HUGEINT / UHUGEINT       → BIGINT
    val rewritten = CastRe.replaceAllIn(
      withPlaceholders,
      m => s"CAST(${m.group(1)} AS ${normalizeSparkTypeName(m.group(2))})"
    )

    // ── Step 2b: rewrite func(...)::TYPE (parenthesised postfix casts) ───────
    // OpenIVM AGGREGATE_GROUP MERGE emits patterns like:
    //   COALESCE(v.sum + d.sum, v.sum, d.sum)::DOUBLE
    // which CastRe above cannot match because the expression before '::' ends
    // with ')' rather than a simple identifier or number literal.
    val rewrittenWithParens = QuotedNullCastRe.replaceAllIn(
      rewriteParenthesisedCasts(rewritten),
      m => s"CAST(NULL AS ${normalizeSparkTypeName(m.group(1))})"
    )

    // ── Step 3: restore string literal placeholders ──────────────────────────
    literals.zipWithIndex.foldLeft(rewrittenWithParens) { case (s, (literal, idx)) =>
      s.replace(s"__STRLIT_${idx}__", literal)
    }
  }

  /** Iteratively rewrites `func(args)::TYPE` patterns to `CAST(func(args) AS TYPE)`.
    *
    * Called by [[rewritePostfixCasts]] after [[CastRe]] to handle postfix casts
    * on function-call expressions (e.g. `COALESCE(a, b)::DOUBLE`).  Runs on
    * the placeholder-substituted string so string literal contents are opaque.
    *
    * The outer loop repeats until no more `)::TYPE` patterns remain so that
    * nested casts like `CAST(func(...)::DOUBLE AS DOUBLE)` (after an earlier
    * pass rewrote an inner fragment) are also handled.
    */
  private[compiler] def rewriteParenthesisedCasts(sql: String): String = {
    var s       = sql
    var changed = true
    while (changed) {
      changed = false
      CloseParenCastRe.findFirstMatchIn(s) match {
        case None => ()
        case Some(m) =>
          val closeParenIdx = m.start // index of ')'
          val castType      = m.group(1)
          // Scan backward to find the matching open paren.
          var depth        = 1
          var j            = closeParenIdx - 1
          var openParenIdx = -1
          while (j >= 0 && openParenIdx < 0) {
            s(j) match {
              case ')' => depth += 1
              case '(' =>
                depth -= 1
                if (depth == 0) openParenIdx = j
              case _ => ()
            }
            if (openParenIdx < 0) j -= 1
          }
          if (openParenIdx >= 0) {
            // Extend backward over any preceding identifier characters (function name / qualifier).
            var exprStart = openParenIdx
            while (
              exprStart > 0 && {
                val c = s(exprStart - 1)
                c.isLetterOrDigit || c == '_' || c == '.'
              }
            ) exprStart -= 1
            val sparkType = normalizeSparkTypeName(castType)
            val prefix    = s.substring(0, exprStart)
            val expr      = s.substring(exprStart, closeParenIdx + 1) // up to and including ')'
            val after     = s.substring(m.end)                        // after ::TYPE
            s = s"${prefix}CAST($expr AS $sparkType)$after"
            changed = true
          }
      }
    }
    s
  }

  /** Rewrites `INTERVAL 'N unit'` to `INTERVAL N UNIT`, stripping the
    * surrounding quotes and uppercasing the unit keyword to match Spark's
    * `INTERVAL <N> <UNIT>` syntax.
    */
  private[compiler] def rewriteIntervalLiterals(sql: String): String =
    rewriteCodeMatches(sql, IntervalRe)(m => s"INTERVAL ${m.group(1)} ${m.group(2).toUpperCase}")

  /** Rewrites DuckDB's `count_star()` to standard SQL `COUNT(*)`. */
  private[compiler] def rewriteCountStar(sql: String): String =
    rewriteCodeMatches(rewriteCodeMatches(sql, CountStarRe)(_ => "COUNT(*)"), CountEmptyRe)(_ => "COUNT(*)")

  /** Rewrites bare `error(...)` to Spark's `raise_error(...)`.
    *
    * Skipped inside SQL string literals so that a user-supplied `'error('` in a
    * text column is preserved verbatim. The transform uses the same
    * placeholder-based literal-protection scheme as [[rewritePostfixCasts]].
    */
  private[compiler] def rewriteErrorFn(sql: String): String = {
    val literals = scala.collection.mutable.ArrayBuffer[String]()
    val withPlaceholders: String = {
      val sb = new StringBuilder
      var i  = 0
      while (i < sql.length) {
        if (sql(i) == '\'') {
          val start = i
          i += 1
          var closed = false
          while (i < sql.length && !closed) {
            if (sql(i) == '\'') {
              i += 1
              if (i >= sql.length || sql(i) != '\'') closed = true else i += 1
            } else i += 1
          }
          val literal = sql.substring(start, i)
          val idx     = literals.size
          literals += literal
          sb.append(s"__STRLIT_${idx}__")
        } else {
          sb.append(sql(i))
          i += 1
        }
      }
      sb.toString
    }
    val rewritten = ErrorFnRe.replaceAllIn(withPlaceholders, "raise_error(")
    val restoreRe = """__STRLIT_(\d+)__""".r
    restoreRe.replaceAllIn(rewritten, m => java.util.regex.Matcher.quoteReplacement(literals(m.group(1).toInt)))
  }

  /** Rewrites bare `CAST(<expr> AS VARCHAR)` (no length) to `CAST(<expr> AS STRING)`.
    *
    * DuckDB and openivm/lpts emit `VARCHAR` without a length in some contexts
    * (e.g. `COALESCE(col, CAST('<orphan>' AS VARCHAR))` for FULL OUTER JOIN's
    * NULL-placeholder values).  Spark 3.5 requires every `VARCHAR` to carry an
    * explicit length parameter — `VARCHAR` alone raises `DATATYPE_MISSING_SIZE`.
    * Spark's `STRING` type is the closest semantic match (variable-length text
    * with no encoding limit), so we map bare `VARCHAR` / `CHAR` / `TEXT` to it.
    *
    * Preserves `CAST(x AS VARCHAR(n))` and `CAST(x AS CHAR(n))` (which Spark
    * supports) by matching only when the type identifier is NOT followed by an
    * open-paren length spec.
    */
  private[compiler] def rewriteBareVarcharCast(sql: String): String = {
    val re = """(?i)\bAS\s+(VARCHAR|CHAR|TEXT)\b(?!\s*\()""".r
    rewriteCodeMatches(sql, re)(_ => "AS STRING")
  }

  /** Rewrites bare `CAST(<expr> AS HUGEINT|UHUGEINT)` to `CAST(<expr> AS BIGINT)`.
    *
    * DuckDB promotes some integer aggregates (e.g. `SUM(BIGINT)`) to 128-bit
    * `HUGEINT` / `UHUGEINT` in the compiled SQL. Spark 3.5 does not recognize
    * those type names, but the matching Spark aggregate/result type is BIGINT.
    */
  private[compiler] def rewriteBareHugeIntCast(sql: String): String = {
    val re = """(?i)\bAS\s+(UHUGEINT|HUGEINT)\b""".r
    rewriteCodeMatches(sql, re)(_ => "AS BIGINT")
  }

  /** Converts DuckDB identifiers to Spark delimiters, preserving the decoded
    * name and leaving Spark backticks, literals, and comments intact.
    */
  private[compiler] def rewriteDoubleQuotedIdentifiers(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true, protectDoubleQuotes = false) { i =>
      if (sql.charAt(i) != '"') None
      else {
        val end = SparkFunctionShimSql.consumeDoubleQuoted(sql, i)
        sql.substring(i, end) match {
          case DblQuoteIdentRe(name) => Some(end -> quoteSparkIdentifier(name.replace("\"\"", "\"")))
          case _                     => None
        }
      }
    }

  /** Rewrites every single-quoted string literal in the final emitted
    * refresh SQL that contains a backslash or an escaped quote into an
    * unambiguous `concat(...)` / `chr(...)` expression Spark can re-parse
    * exactly as DuckDB intended, instead of leaving it as DuckDB-native
    * literal syntax.
    *
    * DuckDB's own literal syntax recognizes only doubled-quote (`''`) as an
    * escape (a bare backslash has no special meaning and is serialized raw).
    * This project's Spark build, however, does NOT reliably decode either
    * of those forms the way Spark itself needs to re-parse them:
    *   - A bare `\` immediately before the closing quote (or before any
    *     character) desyncs Spark's mandatory two-character escape-pair
    *     scanning.
    *   - Two adjacent `'` tokens are treated as the boundary between two
    *     (here, empty) adjacent string literals that are silently
    *     concatenated, not as an escaped quote -- so `''''` (DuckDB's
    *     encoding of a lone `'` character) would round-trip to Spark as an
    *     EMPTY string, silently dropping the quote.
    *
    * Re-escaping instead to Spark's own backslash-escape convention
    * (`\\`, `\'`) would fix a single `translate` application, but this
    * method is invoked twice on the same SQL text in production (once while
    * parsing the compiled initial-load SQL, again by the extension when
    * materializing it), and backslash-escaped text is INDISTINGUISHABLE at
    * the character level from raw DuckDB-native text containing the same
    * literal backslash/quote characters -- so a second application would
    * mis-decode the first application's own output (double-escaping it).
    * `concat(chr(N), ...)` sidesteps the ambiguity entirely: the affected
    * characters are lifted out of string-literal syntax altogether (as a
    * decimal codepoint, `92` for `\`, `39` for `'`), so nothing resembling
    * a special character remains inside any surviving quoted segment, and a
    * second scan is a guaranteed no-op -- a genuine fixed point.
    *
    * This is the refresh-SQL-emission counterpart of
    * [[SparkFunctionShimSql.translateSparkStringLiteralEscapes]], which
    * performs the opposite (Spark → DuckDB) translation on the way in — for
    * example, the `normalize_os_name` fragment's `'\\'` (Spark: one
    * backslash) round-trips to DuckDB's `'\'` (one raw backslash, rewritten
    * here to `concat(chr(92))`) and its `'\''` (Spark: one quote) round-trips
    * to DuckDB's `''''` (rewritten here to `concat(chr(39))`).
    *
    * Only single-quoted literal regions are rewritten; everything else is
    * copied through unchanged. A no-op for the overwhelming majority of
    * literals, which contain neither character.
    */
  private[compiler] def rewriteBareBackslashLiterals(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true, protectSingleQuotes = false) { start =>
      if (sql.charAt(start) == '\'') {
        var i       = start + 1
        val content = new StringBuilder
        var closed  = false
        while (i < sql.length && !closed) {
          if (sql.charAt(i) == '\'') {
            if (i + 1 < sql.length && sql.charAt(i + 1) == '\'') { content += '\''; i += 2 }
            else { closed = true; i += 1 }
          } else {
            content += sql.charAt(i)
            i += 1
          }
        }
        val text = content.toString
        val replacement =
          if (text.indexOf('\\') < 0 && text.indexOf('\'') < 0) sql.substring(start, i)
          else unsafeLiteralToConcatExpr(text)
        Some(i -> replacement)
      } else None
    }

  /** Renders a decoded literal VALUE (containing at least one backslash or
    * quote character) as a `concat(...)` expression: runs of ordinary
    * characters become plain `'...'` segments, and each backslash/quote
    * character becomes `chr(92)`/`chr(39)` respectively. See
    * [[rewriteBareBackslashLiterals]] for why this representation -- rather
    * than a backslash-escaped literal -- is required for idempotency.
    */
  private def unsafeLiteralToConcatExpr(text: String): String = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    val seg   = new StringBuilder
    def flushSeg(): Unit = {
      if (seg.nonEmpty) { parts += s"'${seg.toString}'"; seg.clear() }
    }
    text.foreach {
      case '\\' => flushSeg(); parts += "chr(92)"
      case '\'' => flushSeg(); parts += "chr(39)"
      case c    => seg += c
    }
    flushSeg()
    s"concat(${parts.mkString(", ")})"
  }
}
