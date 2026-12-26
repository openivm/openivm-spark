package org.openivm.spark.compiler

import java.util.Locale
import org.openivm.spark.common.SparkRefreshRewriter.NativeSparkLiteralMarker

/** Quote/comment-aware SQL scanner shared by the compile-bridge pre-pass and
  * the LPTS post-pass for Spark function shims.
  *
  * The scanner treats single-quoted string literals (with `''` escapes),
  * double-quoted identifiers (with `""` escapes), `--` line comments, and
  * slash-star block comments as opaque. Function-call matching and comma
  * counting only happen outside those regions.
  */
private[compiler] object SparkFunctionShimSql {

  private[compiler] val MakeIntervalMarker: String         = "__openivm_spark_make_interval__"
  private[compiler] val GetJsonObjectMarker: String        = "__openivm_spark_get_json_object__"
  private[compiler] val MarkerArgSeparator: String         = "|"
  private[compiler] val PercentileApproxCompilerSampleSize = 8193

  private final case class FunctionCall(
      openParen: Int,
      closeParen: Int,
      topLevelCommaCount: Int
  ) {
    def args(sql: String): String = sql.substring(openParen + 1, closeParen)
  }

  private final case class RenameRule(
      replacementByTopLevelCommaCount: Map[Int, String]
  ) {
    def replacementFor(call: FunctionCall): Option[String] =
      replacementByTopLevelCommaCount.get(call.topLevelCommaCount)
  }

  private val OneArgToDateLiteral      = "'%Y-%m-%d'"
  private val OneArgToTimestampLiteral = "'%Y-%m-%d %H:%M:%S'"

  // Window functions whose Spark signature takes an INT literal, by name: the accepted argument counts and the
  // position of that literal.
  private val IntLiteralWindowArguments = Seq(
    "lead"      -> (Set(2, 3), 1),
    "lag"       -> (Set(2, 3), 1),
    "ntile"     -> (Set(1), 0),
    "nth_value" -> (Set(2), 1)
  )

  /** DuckDB binds the LEAD/LAG and NTH_VALUE offsets and the NTILE bucket count to BIGINT. Spark requires INT
    * literals there: NTILE rejects a BIGINT bucket count, and a later offset type coercion makes an offset window's
    * automatically assigned frame inconsistent. Restore int-range literals before Spark resolves the windows.
    */
  def restoreWindowOffsetLiterals(sql: String): String = {
    val offsetCast =
      """(?is)CAST\s*\(\s*([+-]?\d{1,10})\s+AS\s+(?:TINYINT|SMALLINT|INT|INTEGER|BIGINT|HUGEINT)\s*\)""".r
    val replacements = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, String)]
    val _ = rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      val possibleName = "lLnN".indexOf(sql.charAt(i).toInt) >= 0
      val qualified =
        if (!possibleName) true
        else {
          var before = i - 1
          while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
          before >= 0 && sql.charAt(before) == '.'
        }
      if (!qualified) {
        IntLiteralWindowArguments.foreach { case (name, (arities, position)) =>
          parseFunctionCallAt(sql, i, name)
            .filter(call => hasOverClause(sql, call.closeParen + 1))
            .filter(call => !sql.substring(call.openParen, call.closeParen).contains('`'))
            .flatMap(call => splitTopLevelArgs(sql, call))
            .filter(args => arities.contains(args.size))
            .foreach { args =>
              val (start, end) = args(position)
              val original     = sql.substring(start, end)
              val trimmed      = original.trim
              trimmed match {
                case offsetCast(value) if value.toLong >= Int.MinValue && value.toLong <= Int.MaxValue =>
                  val offset = original.indexOf(trimmed)
                  replacements += ((
                    start,
                    end,
                    original.substring(0, offset) + value +
                      original.substring(offset + trimmed.length)
                  ))
                case _ =>
              }
            }
        }
      }
      None
    }
    replacements.sortBy(-_._1).iterator.foldLeft(sql) { case (text, (start, end, value)) =>
      text.substring(0, start) + value + text.substring(end)
    }
  }

  private val BigIntFrameCast = """CAST\s*\(\s*([+-]?\d{1,10})\s+AS\s+BIGINT\s*\)"""
  private val RowsFrameBound =
    s"(?:CURRENT\\s+ROW|(?:UNBOUNDED|[+-]?\\d+|$BigIntFrameCast)\\s+(?:PRECEDING|FOLLOWING))"
  private val RowsFrame =
    s"(?i)ROWS\\s+(?:BETWEEN\\s+$RowsFrameBound\\s+AND\\s+$RowsFrameBound|$RowsFrameBound)\\s*".r.pattern
  private val BigIntFrameLiteral = ("(?i)" + BigIntFrameCast).r

  /** DuckDB serializes numeric ROWS bounds as BIGINT casts; Spark requires INT literals. */
  private[compiler] def restoreRowsFrameLiterals(sql: String): String = {
    val frame = RowsFrame.matcher(sql)
    if (!frame.find()) return sql
    val replacements = scala.collection.mutable.ArrayBuffer.empty[(Int, Int, String)]
    val _ = rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      if (isKeywordAt(sql, i, "OVER")) {
        parseFunctionCall(sql, i + 4).foreach { window =>
          var cursor = window.openParen + 1
          while (cursor < window.closeParen) {
            findTopLevelKeyword(sql, cursor, window.closeParen, "ROWS") match {
              case Some(start) if frame.region(start, window.closeParen).matches() =>
                val original = frame.group()
                val restored = BigIntFrameLiteral.replaceAllIn(
                  original,
                  m =>
                    if (m.group(1).toLong >= Int.MinValue && m.group(1).toLong <= Int.MaxValue) m.group(1)
                    else m.matched
                )
                replacements += ((start, window.closeParen, restored))
                cursor = window.closeParen
              case Some(start) => cursor = start + 4
              case None        => cursor = window.closeParen
            }
          }
        }
      }
      None
    }
    replacements.sortBy(-_._1).iterator.foldLeft(sql) { case (text, (start, end, value)) =>
      text.substring(0, start) + value + text.substring(end)
    }
  }

  /** Carries direct-column Spark calls through native planning without evaluating them there. */
  private[compiler] final class ScalarDialectMarkers {
    private val prefix = "__openivm_scalar_" + java.util.UUID.randomUUID().toString.replace("-", "") + "_"
    private val calls  = scala.collection.mutable.Map.empty[String, (String, Int)]
    private val seen   = scala.collection.mutable.Set.empty[String]
    private val column =
      """(?s)(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+")(?:(?:\s*\.\s*)(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+"))*""".r
    private val unqualifiedColumn = """(?s)(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+")""".r
    private var unsafeArguments   = false

    def nonEmpty: Boolean           = calls.nonEmpty
    def hasUnsafeArguments: Boolean = unsafeArguments

    def rewrite(sql: String): String =
      rewriteOutsideProtected(sql) { i =>
        Seq("unix_timestamp", "timestampdiff", "lower").iterator
          .flatMap { name =>
            parseFunctionCallAt(sql, i, name).flatMap { call =>
              var before = i - 1
              while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
              if (before >= 0 && sql.charAt(before) == '.') None
              else {
                splitTopLevelArgs(sql, call).flatMap { ranges =>
                  val args = ranges.map { case (start, end) => sql.substring(start, end).trim }
                  val values =
                    if (name == "timestampdiff" && args.size == 3 && args.head.equalsIgnoreCase("SECOND"))
                      args.tail
                    else if (name != "timestampdiff" && args.size == 1) args
                    else Seq.empty
                  val keywords = Set("TRUE", "FALSE", "NULL", "CURRENT_DATE", "CURRENT_TIMESTAMP")
                  if (
                    values.isEmpty || !values.forall(arg =>
                      column.pattern.matcher(arg).matches() && !keywords.contains(arg.toUpperCase(Locale.ROOT))
                    )
                  ) {
                    unsafeArguments = true
                    None
                  } else if (!values.forall(arg => unqualifiedColumn.pattern.matcher(arg).matches())) {
                    unsafeArguments = true
                    None
                  } else {
                    val id = prefix + calls.size + "__"
                    calls.put(id, name -> values.size)
                    val payload = s"concat('$id', CAST(row(${values.mkString(", ")}) AS VARCHAR))"
                    val encoded = if (name == "lower") payload else s"CAST($payload AS BIGINT)"
                    Some(call.closeParen + 1 -> encoded)
                  }
                }
              }
            }
          }
          .take(1)
          .toSeq
          .headOption
      }

    def restore(sql: String): String = {
      val restored = rewriteOutsideProtected(sql, protectBackticks = true) { i =>
        parseFunctionCallAt(sql, i, "concat").flatMap { call =>
          splitTopLevelArgs(sql, call).flatMap {
            case Seq(markerRange, castRange) =>
              val literal = sql.substring(markerRange._1, markerRange._2).trim
              val id =
                if (literal.length >= 2 && literal.head == '\'' && literal.last == '\'')
                  literal.substring(1, literal.length - 1)
                else ""
              calls.get(id).flatMap { case (name, arity) =>
                parseSingleFunctionCallInRange(sql, castRange, "cast").flatMap { cast =>
                  val begin = cast.openParen + 1
                  findTopLevelKeyword(sql, begin, cast.closeParen, "AS").flatMap { as =>
                    val target = sql.substring(as + 2, cast.closeParen).trim
                    if (!target.equalsIgnoreCase("VARCHAR") && !target.equalsIgnoreCase("STRING")) None
                    else
                      parseSingleFunctionCallInRange(sql, (begin, as), "row", allowQuoted = true).flatMap { row =>
                        splitTopLevelArgs(sql, row).filter(_.size == arity).map { ranges =>
                          val args = ranges.map { case (start, end) => sql.substring(start, end).trim }
                          seen += id
                          val rendered =
                            if (name == "timestampdiff") s"timestampdiff(SECOND, ${args.mkString(", ")})"
                            else s"$name(${args.mkString(", ")})"
                          call.closeParen + 1 -> rendered
                        }
                      }
                  }
                }
              }
            case _ => None
          }
        }
      }
      if (restored.contains(prefix))
        throw new IllegalStateException("Unresolved Spark scalar marker in native SQL")
      restored
    }

    def requireAllSeen(): Unit =
      if (calls.keySet.exists(id => !seen.contains(id)))
        throw new IllegalStateException("Native compiler lost a Spark scalar marker")

    def clearSeen(): Unit = seen.clear()
  }

  private val QualifiedSystemAdd =
    """(?i)(?:"system"|`system`|system)\s*\.\s*(?:"main"|`main`|main)\s*\.\s*(?:"add"|`add`|add)""".r.pattern
  private val QualifiedSystemInterval =
    """(?i)(?:"system"|`system`|system)\s*\.\s*(?:"main"|`main`|main)\s*\.\s*(?:"(to_(?:microseconds|milliseconds|seconds|minutes|hours|days|months|years))"|`(to_(?:microseconds|milliseconds|seconds|minutes|hours|days|months|years))`|(to_(?:microseconds|milliseconds|seconds|minutes|hours|days|months|years)))""".r.pattern
  private val QualifiedSystemFunction =
    """(?i)(?:"system"|`system`|system)\s*\.\s*(?:"main"|`main`|main)\s*\.\s*(?:"([a-z_][a-z_0-9]*)"|`([a-z_][a-z_0-9]*)`|([a-z_][a-z_0-9]*))""".r.pattern

  /** DuckDB 2.0 qualifies built-in functions with system.main. Restore the
    * unqualified calls before Spark dialect rewrites, including interval
    * arithmetic that must become an infix expression.
    */
  private[compiler] def rewriteQualifiedSystemIntervals(sql: String): String = {
    // The scanner changes the region on these matchers as it moves through the SQL.
    val builtin = QualifiedSystemFunction.matcher(sql)
    if (!builtin.find()) return sql
    val add  = QualifiedSystemAdd.matcher(sql)
    val unit = QualifiedSystemInterval.matcher(sql)
    rewriteOutsideProtected(sql, protectBackticks = true, protectDoubleQuotes = false) { i =>
      var before = i - 1
      while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
      val boundary =
        (i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || sql.charAt(i - 1) == '_' || sql.charAt(i - 1) == '$')) &&
          (before < 0 || sql.charAt(before) != '.')
      if (!boundary) None
      else {
        if (add.region(i, sql.length).lookingAt()) {
          parseFunctionCall(sql, add.end()).filter(_.topLevelCommaCount == 1).flatMap { call =>
            splitTopLevelArgs(sql, call).collect { case Seq(left, right) =>
              val original    = sql.substring(i, call.closeParen + 1)
              val unqualified = LptsSparkDialect.stripNativeBuiltinQualification(original)
              val replacement = LptsSparkDialect.nativeMicrosecondLiteral(unqualified).getOrElse {
                val lhs = rewriteQualifiedSystemIntervals(sql.substring(left._1, left._2).trim)
                val rhs = rewriteQualifiedSystemIntervals(sql.substring(right._1, right._2).trim)
                s"(($lhs) + ($rhs))"
              }
              (call.closeParen + 1, replacement)
            }
          }
        } else {
          if (unit.region(i, sql.length).lookingAt() && parseFunctionCall(sql, unit.end()).isDefined)
            Some(unit.end() -> Seq(unit.group(1), unit.group(2), unit.group(3)).find(_ != null).get)
          else {
            if (builtin.region(i, sql.length).lookingAt() && parseFunctionCall(sql, builtin.end()).isDefined)
              Some(builtin.end() -> Seq(builtin.group(1), builtin.group(2), builtin.group(3)).find(_ != null).get)
            else None
          }
        }
      }
    }
  }

  private val NativeAdd = """(?i)(?:"add"|add)""".r.pattern

  /** DuckDB serializes `+` on intervals as an unqualified two-argument
    * `add(...)` call, e.g. `DATE + INTERVAL (-365) DAY` becomes
    * `add(add(to_months(0), to_days(-365)), to_microseconds(0))`. Spark has no
    * `add` builtin, so every such call is the native operator: restore infix `+`.
    */
  private[compiler] def rewriteNativeAddCalls(sql: String): String = {
    val add = NativeAdd.matcher(sql)
    if (!add.find()) return sql
    rewriteOutsideProtected(sql, protectBackticks = true, protectDoubleQuotes = false) { i =>
      var before = i - 1
      while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
      val boundary =
        (i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || sql.charAt(i - 1) == '_' || sql.charAt(i - 1) == '$')) &&
          (before < 0 || sql.charAt(before) != '.')
      if (!boundary || !add.region(i, sql.length).lookingAt()) None
      else
        parseFunctionCall(sql, add.end()).filter(_.topLevelCommaCount == 1).flatMap { call =>
          splitTopLevelArgs(sql, call).collect { case Seq(left, right) =>
            val lhs = rewriteNativeAddCalls(sql.substring(left._1, left._2).trim)
            val rhs = rewriteNativeAddCalls(sql.substring(right._1, right._2).trim)
            (call.closeParen + 1, s"(($lhs) + ($rhs))")
          }
        }
    }
  }

  private val OffsetWindowFunction = "(?i)(?:lag|lead)".r.pattern

  /** DuckDB serializes a frame for LAG/LEAD even though these functions do
    * not use it. Spark rejects any explicit frame on either function.
    */
  private[compiler] def rewriteOffsetWindowFrames(sql: String): String = {
    val offset = OffsetWindowFunction.matcher(sql)
    if (!offset.find()) return sql
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      var before = i - 1
      while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
      val boundary = (i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || sql.charAt(i - 1) == '_')) &&
        (before < 0 || sql.charAt(before) != '.')
      if (!boundary) None
      else {
        if (!offset.region(i, sql.length).lookingAt()) None
        else
          parseFunctionCall(sql, offset.end()).flatMap { args =>
            val overStart = skipTriviaForward(sql, args.closeParen + 1, sql.length)
            val overEnd   = overStart + 4
            if (
              overEnd > sql.length || !sql.regionMatches(true, overStart, "OVER", 0, 4) ||
              !hasRightIdentifierBoundary(sql, overEnd)
            ) None
            else
              parseFunctionCall(sql, overEnd).flatMap { window =>
                var cursor = window.openParen + 1
                var frame  = Option.empty[Int]
                while (cursor < window.closeParen && frame.isEmpty) {
                  val next = Seq("ROWS", "RANGE", "GROUPS")
                    .flatMap(unit => findTopLevelKeyword(sql, cursor, window.closeParen, unit).map(_ -> unit))
                    .sortBy(_._1)
                    .headOption
                  next match {
                    case Some((start, unit)) =>
                      val after = skipTriviaForward(sql, start + unit.length, window.closeParen)
                      val beginsFrame = after < window.closeParen &&
                        (Seq("BETWEEN", "UNBOUNDED", "CURRENT").exists(startsWithKeyword(sql, after, _)) ||
                          sql.charAt(after).isDigit)
                      if (beginsFrame) frame = Some(start)
                      else cursor = start + unit.length
                    case None => cursor = window.closeParen
                  }
                }
                frame.map { start =>
                  val prefix = sql.substring(i, start).reverse.dropWhile(_.isWhitespace).reverse
                  (window.closeParen + 1, prefix + ")")
                }
              }
          }
      }
    }
  }

  private val TemporalUnitCall =
    """(?i)to_(microseconds|milliseconds|seconds|minutes|hours|days|weeks|months|years)""".r.pattern

  private[compiler] def rewriteTemporalUnitConstructors(sql: String): String = {
    val unit = TemporalUnitCall.matcher(sql)
    if (!unit.find()) return sql
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      val boundary =
        i == 0 || !(sql.charAt(i - 1).isLetterOrDigit || sql.charAt(i - 1) == '_' || sql.charAt(i - 1) == '.')
      if (!boundary) None
      else {
        if (!unit.region(i, sql.length).lookingAt()) None
        else
          parseFunctionCall(sql, unit.end()).filter(_.topLevelCommaCount == 0).map { call =>
            val arg   = rewriteTemporalUnitConstructors(call.args(sql)).trim
            val parts = Array.fill(7)("0")
            unit.group(1).toLowerCase(Locale.ROOT) match {
              case "years"        => parts(0) = arg
              case "months"       => parts(1) = arg
              case "weeks"        => parts(2) = arg
              case "days"         => parts(3) = arg
              case "hours"        => parts(4) = arg
              case "minutes"      => parts(5) = arg
              case "seconds"      => parts(6) = arg
              case "milliseconds" => parts(6) = s"(($arg) / 1000.0)"
              case "microseconds" => parts(6) = s"(($arg) / 1000000.0)"
            }
            (call.closeParen + 1, s"make_interval(${parts.mkString(", ")})")
          }
      }
    }
  }

  private val sparkFunctionRenameRules: Map[String, RenameRule] = Map(
    "try_to_timestamp" -> RenameRule(Map(1 -> "__sparkfn_try_to_timestamp")),
    "to_date" -> RenameRule(
      Map(
        0 -> "__sparkfn_to_date_1arg",
        1 -> "__sparkfn_to_date"
      )
    ),
    "to_timestamp" -> RenameRule(
      Map(
        0 -> "__sparkfn_to_timestamp_1arg",
        1 -> "__sparkfn_to_timestamp"
      )
    ),
    "date_format" -> RenameRule(
      Map(
        1 -> "__sparkfn_date_format"
      )
    ),
    "date_add" -> RenameRule(
      Map(1 -> "__sparkfn_date_add")
    ),
    "date_sub" -> RenameRule(
      Map(1 -> "__sparkfn_date_sub")
    ),
    "datediff" -> RenameRule(
      Map(1 -> "__sparkfn_datediff")
    ),
    "percentile" -> RenameRule(
      Map(1 -> "__sparkfn_percentile")
    ),
    "percentile_approx" -> RenameRule(
      Map(1 -> "__sparkfn_percentile_approx")
    ),
    "make_interval" -> RenameRule(
      Map(
        6 -> "__sparkfn_make_interval"
      )
    ),
    "get_json_object" -> RenameRule(
      Map(
        1 -> "__sparkfn_get_json_object"
      )
    ),
    "initcap" -> RenameRule(Map(0 -> "__sparkfn_initcap")),
    "last_value" -> RenameRule(
      Map(
        1 -> "__sparkfn_last_value"
      )
    ),
    "first_value" -> RenameRule(
      Map(
        1 -> "__sparkfn_first_value"
      )
    ),
    "collect_list" -> RenameRule(Map(0 -> "list")),
    "sort_array"   -> RenameRule(Map(0 -> "list_sort")),
    "startswith"   -> RenameRule(Map(1 -> "prefix")),
    "endswith"     -> RenameRule(Map(1 -> "suffix")),
    "current_date" -> RenameRule(
      Map(
        0 -> "__sparkfn_current_date"
      )
    ),
    "current_timestamp" -> RenameRule(
      Map(
        0 -> "__sparkfn_current_timestamp"
      )
    )
  )

  def rewriteDuckdbIncompatibleTokens(sql: String): String =
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      val collation = "collation"
      val end       = i + collation.length
      if (sql.startsWith("<=>", i)) Some((i + 3) -> " IS NOT DISTINCT FROM ")
      else if (
        hasLeftIdentifierBoundary(sql, i) && end <= sql.length &&
        sql.regionMatches(true, i, collation, 0, collation.length) && hasRightIdentifierBoundary(sql, end)
      ) {
        val next = skipTriviaForward(sql, end, sql.length)
        if (next < sql.length && sql.charAt(next) == '(') None
        else Some(end -> ("\"" + sql.substring(i, end) + "\""))
      } else None
    }

  /** Pre-pass for the compile bridge: rename Spark function spellings that
    * DuckDB would otherwise parse or bind incompatibly to collision-free
    * `__sparkfn_*` spellings before the SQL reaches DuckDB.
    *
    * Only the function NAME is rewritten for generic shim calls; argument text is
    * preserved verbatim. The Spark-only literal-boolean `last_value(expr,
    * ignoreNulls)` / `first_value(expr, ignoreNulls)` spellings are instead
    * translated to DuckDB's native window modifier so ignore-null semantics
    * survive planning. Current coverage:
    *   - 1-arg / 2-arg `to_date(...)`
    *   - 1-arg / 2-arg `to_timestamp(...)`
    *   - 2-arg `date_format(...)`
    *   - 2-arg `date_add(...)` / `date_sub(...)`
    *   - 2-arg `datediff(end, start)`
    *   - 2-arg `percentile(value, p)` / `percentile_approx(value, p)`
    *   - 7-arg `make_interval(...)`
    *   - 2-arg `get_json_object(...)`
    *   - 1-arg `initcap(...)`
    *   - 2-arg `last_value(expr, true|false)`
    *   - 2-arg `first_value(expr, true|false)`
    *   - 2-arg `startswith` / `endswith` (DuckDB `prefix` / `suffix`, restored on emission)
    *   - 1-arg `collect_list` / `sort_array` (DuckDB `list` / `list_sort`, restored on emission)
    *   - 0-arg `current_date()`
    *   - 0-arg `current_timestamp()`
    */
  def renameSparkFunctionShimCalls(sql: String): String =
    rewriteOutsideProtected(sql) { i =>
      if (!isIdentifierStart(sql.charAt(i)) || !hasLeftIdentifierBoundary(sql, i)) None
      else {
        val identEnd = readIdentifierEnd(sql, i)
        val lower    = sql.substring(i, identEnd).toLowerCase(Locale.ROOT)
        parseSparkWindowLiteralBoolRewrite(sql, i, identEnd, "last_value")
          .orElse(parseSparkWindowLiteralBoolRewrite(sql, i, identEnd, "first_value"))
          .orElse {
            sparkFunctionRenameRules.get(lower).flatMap { rule =>
              parseFunctionCall(sql, identEnd)
                .flatMap(call => rule.replacementFor(call).map(replacement => identEnd -> replacement))
            }
          }
      }
    }

  private val DistinctCountFieldPrefix = "__openivm_distinct_count_arg_"
  private val DistinctCountField =
    raw"""(?i)\s*(?:(["`])$DistinctCountFieldPrefix\d+\1|$DistinctCountFieldPrefix\d+)(?=\s|:=)""".r.pattern

  /** DuckDB only accepts one distinct argument. Filter null components outside
    * the struct. Fixed field names let LPTS render the typed NULL introduced
    * when native refresh compilation lowers the filter to a CASE expression.
    */
  def rewriteMultiArgumentDistinctCount(sql: String): String =
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseFunctionCallAt(sql, i, "count").filter(_.topLevelCommaCount > 0).flatMap { call =>
        val start = skipTriviaForward(sql, call.openParen + 1, call.closeParen)
        val end   = start + "distinct".length
        if (
          end >= call.closeParen || !sql.regionMatches(true, start, "distinct", 0, 8) ||
          !hasRightIdentifierBoundary(sql, end)
        ) None
        else
          splitTopLevelArgs(sql, call).map { ranges =>
            val args = ranges.zipWithIndex.map { case ((from, to), index) =>
              rewriteMultiArgumentDistinctCount(sql.substring(if (index == 0) end else from, to))
            }
            val afterCount = call.closeParen + 1
            val filter = parseFunctionCallAt(sql, skipTriviaForward(sql, afterCount, sql.length), "filter")
              .flatMap { clause =>
                val where = skipTriviaForward(sql, clause.openParen + 1, clause.closeParen)
                if (isKeywordAt(sql, where, "where"))
                  Some(clause.closeParen + 1 -> sql.substring(where + "where".length, clause.closeParen))
                else None
              }
            val predicates = filter.map { case (_, predicate) =>
              s"(${rewriteMultiArgumentDistinctCount(predicate)})"
            }.toSeq ++ args.map(arg => s"($arg) IS NOT NULL")
            val tuple = args.zipWithIndex
              .map { case (arg, index) => s"$DistinctCountFieldPrefix${index + 1} := ($arg)" }
              .mkString("struct_pack(", ", ", ")")
            filter.fold(afterCount)(_._1) ->
              s"count(DISTINCT $tuple) FILTER (WHERE ${predicates.mkString(" AND ")})"
          }
      }
    }

  private val CountIfMarker = "__openivm_spark_count_if__"
  private val CountIfCaseTail =
    s"(?is)\\s*(?:cast\\(\\s*)?'$CountIfMarker'(?:\\s+as\\s+varchar\\s*\\))?" +
      "(?:\\s+else\\s+(?:null|cast\\(\\s*null\\s+as\\s+varchar\\s*\\)))?\\s+end\\s*"
  private val CountIfCaseTailPattern = CountIfCaseTail.r.pattern

  def rewriteCountIf(sql: String): String =
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseFunctionCallAt(sql, i, "count_if").filter(_.topLevelCommaCount == 0).flatMap { call =>
        val start = skipTriviaForward(sql, call.openParen + 1, call.closeParen)
        val modifier =
          if (isKeywordAt(sql, start, "DISTINCT")) "DISTINCT"
          else if (isKeywordAt(sql, start, "ALL")) "ALL"
          else ""
        val predicateStart = skipTriviaForward(sql, start + modifier.length, call.closeParen)
        if (predicateStart >= call.closeParen) None
        else {
          val distinct  = if (modifier == "DISTINCT") "DISTINCT " else ""
          val predicate = rewriteCountIf(sql.substring(predicateStart, call.closeParen))
          Some(call.closeParen + 1 -> s"count(${distinct}CASE WHEN ($predicate) THEN '$CountIfMarker' END)")
        }
      }
    }

  def restoreCountIf(sql: String): String = {
    if (!sql.contains(CountIfMarker)) return sql
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseFunctionCallAt(sql, i, "count").filter(_.topLevelCommaCount == 0).flatMap { call =>
        val start     = skipTriviaForward(sql, call.openParen + 1, call.closeParen)
        val distinct  = isKeywordAt(sql, start, "DISTINCT")
        val caseStart = skipTriviaForward(sql, start + (if (distinct) "DISTINCT".length else 0), call.closeParen)
        val whenStart = skipTriviaForward(sql, caseStart + "CASE".length, call.closeParen)
        if (!isKeywordAt(sql, caseStart, "CASE") || !isKeywordAt(sql, whenStart, "WHEN")) None
        else {
          val predicateStart = whenStart + "WHEN".length
          findTopLevelKeywordRespectingCase(sql, predicateStart, call.closeParen, "THEN")
            .filter { thenStart =>
              CountIfCaseTailPattern.matcher(sql).region(thenStart + "THEN".length, call.closeParen).matches()
            }
            .map { thenStart =>
              val modifier  = if (distinct) "DISTINCT " else ""
              val predicate = restoreCountIf(sql.substring(predicateStart, thenStart).trim)
              call.closeParen + 1 -> s"count_if($modifier$predicate)"
            }
        }
      }
    }
  }

  private def hasDistinctCountFields(sql: String, call: FunctionCall): Boolean =
    splitTopLevelArgs(sql, call).exists(_.forall { case (start, end) =>
      DistinctCountField.matcher(sql).region(start, end).lookingAt()
    })

  private val NullDistinctStructCast = "(?i)CAST\\s*\\(\\s*NULL\\s+AS\\s+STRUCT".r.pattern

  /** Spark infers the type of the generated CASE's NULL from its struct_pack branch. */
  private def simplifyDistinctCountNull(sql: String): String = {
    val cast     = NullDistinctStructCast.matcher(sql)
    val castEnds = scala.collection.mutable.Map.empty[Int, Int]
    def findCast(i: Int): Option[(Int, Int)] =
      parseFunctionCallAt(sql, i, "count").flatMap { call =>
        val end = call.closeParen
        def after(start: Int, word: String): Option[Int] = {
          val pos = skipTriviaForward(sql, start, end)
          if (pos + word.length <= end && isKeywordAt(sql, pos, word)) Some(pos + word.length) else None
        }
        for {
          distinct  <- after(call.openParen + 1, "DISTINCT")
          caseBody  <- after(distinct, "CASE")
          predicate <- after(caseBody, "WHEN")
          thenStart <- findTopLevelKeywordRespectingCase(sql, predicate, end, "THEN")
          pack      <- parseFunctionCallAt(sql, skipTriviaForward(sql, thenStart + "THEN".length, end), "struct_pack")
          if hasDistinctCountFields(sql, pack)
          elseValue <- after(pack.closeParen + 1, "ELSE")
          castStart = skipTriviaForward(sql, elseValue, end)
          if cast.region(castStart, end).lookingAt()
          structType <- parseFunctionCall(sql, cast.end())
          if hasDistinctCountFields(sql, structType)
          castClose = skipTriviaForward(sql, structType.closeParen + 1, end)
          if castClose < end && sql.charAt(castClose) == ')'
          caseEnd <- after(castClose + 1, "END")
          if isTriviaOnly(sql, caseEnd, end)
        } yield castStart -> (castClose + 1)
      }

    // Replace each cast when the scanner reaches it, after it has visited any nested counts.
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      castEnds.remove(i).map(_ -> "NULL").orElse {
        if (previous != '.') findCast(i).foreach { case (start, end) => castEnds.update(start, end) }
        None
      }
    }
  }

  def restoreDistinctCountStructs(sql: String): String = {
    val simplified = simplifyDistinctCountNull(sql)
    rewriteOutsideProtectedWithPrevious(simplified, protectBackticks = true) { (i, previous) =>
      parseFunctionCallAt(simplified, i, "struct_pack")
        .filter(call => previous != '.' && hasDistinctCountFields(simplified, call))
        .map { call =>
          val end = call.closeParen + 1
          end -> SparkExpressionMarker.restoreStructPacks(simplified.substring(i, end))
        }
    }
  }

  private val NullTupleCast = "(?i)CAST\\s*\\(\\s*NULL\\s+AS\\s+TUPLE".r.pattern

  def simplifyNativeNullTupleCasts(sql: String): String = {
    val cast = NullTupleCast.matcher(sql)
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      if (!hasLeftIdentifierBoundary(sql, i) || !cast.region(i, sql.length).lookingAt()) None
      else
        parseFunctionCall(sql, cast.end()).flatMap { tuple =>
          val close = skipTriviaForward(sql, tuple.closeParen + 1, sql.length)
          if (close < sql.length && sql.charAt(close) == ')') Some(close + 1 -> "NULL") else None
        }
    }
  }

  private val SparkOperatorBuiltins = "(?i)(?:add|prefix|suffix|row|list_sort|list)".r.pattern

  def restoreNativeOperatorCalls(sql: String): String = {
    val names = SparkOperatorBuiltins.matcher(sql)
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true, protectDoubleQuotes = false) { (i, previous) =>
      val quoted = sql.charAt(i) == '"'
      val start  = if (quoted) i + 1 else i
      if (!hasLeftIdentifierBoundary(sql, i) || !names.region(start, sql.length).lookingAt() || previous == '.') None
      else {
        val end = names.end()
        if (
          (quoted && (end >= sql.length || sql.charAt(end) != '"')) ||
          (!quoted && !hasRightIdentifierBoundary(sql, end))
        ) None
        else
          parseFunctionCall(sql, if (quoted) end + 1 else end).flatMap { call =>
            val name = names.group().toLowerCase(Locale.ROOT)
            name match {
              case "prefix" if call.topLevelCommaCount == 1    => Some((if (quoted) end + 1 else end) -> "startswith")
              case "suffix" if call.topLevelCommaCount == 1    => Some((if (quoted) end + 1 else end) -> "endswith")
              case "list_sort" if call.topLevelCommaCount == 0 => Some((if (quoted) end + 1 else end) -> "sort_array")
              case "list" if call.topLevelCommaCount == 0      => Some((if (quoted) end + 1 else end) -> "collect_list")
              case "row"
                  if LptsSparkDialect
                    .membershipAt(sql, skipTriviaForward(sql, call.closeParen + 1, sql.length))
                    .isDefined =>
                // The row of a membership, which LptsSparkDialect writes as Spark's `(a, b)`.
                None
              case "row" =>
                // Native tuples have positional fields. Spark's struct(...) would
                // instead infer names from column references and make CASE types disagree.
                splitTopLevelArgs(sql, call).map { ranges =>
                  val fields = ranges.zipWithIndex.map { case ((from, to), index) =>
                    val value = restoreNativeOperatorCalls(sql.substring(from, to).dropWhile(_.isWhitespace))
                    s"'col${index + 1}', $value"
                  }
                  call.closeParen + 1 -> fields.mkString("named_struct(", ", ", ")")
                }
              case "add" =>
                splitTopLevelArgs(sql, call).collect { case Seq((left, comma), (right, close)) =>
                  val lhs = restoreNativeOperatorCalls(sql.substring(left, comma).trim)
                  val rhs = restoreNativeOperatorCalls(sql.substring(right, close).trim)
                  call.closeParen + 1 -> s"(($lhs) + ($rhs))"
                }
              case _ => None
            }
          }
      }
    }
  }

  private val nonColumnKeywords = Set(
    "NULL",
    "TRUE",
    "FALSE",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "CURRENT_USER",
    "SESSION_USER",
    "USER",
    "CURRENT_ROLE",
    "CURRENT_SCHEMA",
    "CURRENT_CATALOG"
  )

  private def isSimpleColumn(value: String): Boolean = {
    val ident = """(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+")"""
    value.matches(s"$ident(?:\\s*\\.\\s*$ident)*") &&
    !nonColumnKeywords.contains(value.toUpperCase(Locale.ROOT))
  }

  // A ranking struct only orders rows, so its fields need no names of their own: number them. This packs fields that
  // aren't plain columns, such as `struct(t, a + b)`.
  private def rankingStructPack(sql: String): Option[String] =
    if (sql.isEmpty) None
    else
      parseFunctionCallAt(sql, 0, "struct").filter(_.closeParen == sql.length - 1).flatMap { call =>
        splitTopLevelArgs(sql, call).flatMap { ranges =>
          val values = ranges
            .map { case (start, end) =>
              findTopLevelKeywordRespectingCase(sql, start, end, "AS")
                .fold(sql.substring(start, end))(sql.substring(start, _))
            }
            .map(_.trim)
          if (values.isEmpty || values.exists(v => v.isEmpty || v == "*" || v.endsWith(".*"))) None
          else
            Some(
              values.zipWithIndex
                .map { case (v, i) => s"__openivm_rank_${i + 1} := $v" }
                .mkString("struct_pack(", ", ", ")")
            )
        }
      }

  private def namedStructPack(sql: String): Option[String] = {
    if (sql.isEmpty) return None
    parseFunctionCallAt(sql, 0, "struct").filter(_.closeParen == sql.length - 1).flatMap { call =>
      splitTopLevelArgs(sql, call).flatMap { ranges =>
        val fields = ranges.map { case (start, end) =>
          findTopLevelKeywordRespectingCase(sql, start, end, "AS") match {
            case Some(as) =>
              val value = sql.substring(start, as).trim
              val name  = sql.substring(as + 2, end).trim
              val validName = name.matches("[A-Za-z_][A-Za-z0-9_$]*") ||
                name.matches("\"(?:[^\"]|\"\")+\"")
              if (value.nonEmpty && validName) Some(s"$name := $value") else None
            case None =>
              val value = sql.substring(start, end).trim
              val ident = """(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+")"""
              if (isSimpleColumn(value)) {
                val name = (s"""$ident$$""").r.findFirstIn(value).get
                Some(s"$name := $value")
              } else None
          }
        }
        if (fields.nonEmpty && fields.forall(_.isDefined)) Some(s"struct_pack(${fields.flatten.mkString(", ")})")
        else None
      }
    }
  }

  private def rewriteNamedStructs(sql: String): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      parseFunctionCallAt(sql, i, "named_struct").filter(_ => previous != '.').flatMap { call =>
        splitTopLevelArgs(sql, call).filter(args => args.nonEmpty && args.size % 2 == 0).flatMap { args =>
          val fields = args
            .grouped(2)
            .map { pair =>
              val name  = sql.substring(pair.head._1, pair.head._2).trim
              val value = rewriteNamedStructs(sql.substring(pair.last._1, pair.last._2).trim)
              val simpleValue = isSimpleColumn(value) ||
                Set("NULL", "TRUE", "FALSE").contains(value.toUpperCase(Locale.ROOT)) ||
                value.matches("'(?:[^']|'')*'") || value.matches("[+-]?[0-9]+(?:\\.[0-9]+)?") ||
                (value.nonEmpty && Seq("struct_pack", "__openivm_spark_expression")
                  .exists(fn => parseFunctionCallAt(value, 0, fn).exists(_.closeParen == value.length - 1)))
              if (name.matches("'(?:[^']|'')+'") && simpleValue) {
                val decoded = name.substring(1, name.length - 1).replace("''", "'").replace("\"", "\"\"")
                Some(s""""$decoded" := $value""")
              } else None
            }
            .toSeq
          if (fields.forall(_.isDefined))
            Some(call.closeParen + 1 -> s"struct_pack(${fields.flatten.mkString(", ")})")
          else None
        }
      }
    }

  private[compiler] def namedStructTypeSeed(sql: String): Option[String] = {
    if (sql.isEmpty) return None
    parseFunctionCallAt(sql, 0, "named_struct").filter(_.closeParen == sql.length - 1).flatMap { call =>
      splitTopLevelArgs(sql, call).filter(args => args.nonEmpty && args.size % 2 == 0).flatMap { args =>
        val fields = args
          .grouped(2)
          .map { pair =>
            val name  = sql.substring(pair.head._1, pair.head._2).trim
            val value = sql.substring(pair.last._1, pair.last._2).trim
            if (
              !translateSparkStringLiteralEscapes(name).matches("'(?:[^']|'')+'") ||
              value.isEmpty || value.equalsIgnoreCase("NULL")
            ) None
            else {
              val seed =
                if (parseFunctionCallAt(value, 0, "named_struct").isDefined) namedStructTypeSeed(value)
                else Some(s"CASE WHEN FALSE THEN $value ELSE NULL END")
              seed.map(v => s"$name, $v")
            }
          }
          .toSeq
        if (fields.forall(_.isDefined)) Some(s"named_struct(${fields.flatten.mkString(", ")})") else None
      }
    }
  }

  private def markerStructSeedToPack(sql: String): Option[String] = {
    if (sql.isEmpty) return None
    parseFunctionCallAt(sql, 0, "named_struct").filter(_.closeParen == sql.length - 1).flatMap { call =>
      splitTopLevelArgs(sql, call).filter(args => args.nonEmpty && args.size % 2 == 0).flatMap { args =>
        val fields = args
          .grouped(2)
          .map { pair =>
            val name  = sql.substring(pair.head._1, pair.head._2).trim
            val value = sql.substring(pair.last._1, pair.last._2).trim
            if (!name.matches("'(?:[^']|'')+'") || value.isEmpty) None
            else {
              val decoded = name.substring(1, name.length - 1).replace("''", "'").replace("\"", "\"\"")
              val converted =
                if (parseFunctionCallAt(value, 0, "named_struct").isDefined)
                  markerStructSeedToPack(value)
                else Some(value)
              converted.map(v => s""""$decoded" := $v""")
            }
          }
          .toSeq
        if (fields.forall(_.isDefined)) Some(s"struct_pack(${fields.flatten.mkString(", ")})") else None
      }
    }
  }

  private def rewriteStructMarkerSeeds(sql: String): String =
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseFunctionCallAt(sql, i, "__openivm_spark_expression").flatMap { call =>
        splitTopLevelArgs(sql, call).filter(_.size >= 3).flatMap { ranges =>
          val args = ranges.map { case (start, end) => sql.substring(start, end).trim }
          markerStructSeedToPack(args(1)).map { seed =>
            call.closeParen + 1 -> s"__openivm_spark_expression(${(args.take(1) ++ Seq(seed) ++ args.drop(2)).mkString(", ")})"
          }
        }
      }
    }

  private[compiler] def rewriteStructMaxBy(sql: String): String = rewriteStructMaxByCalls(rewriteStructMarkerSeeds(sql))

  /** DuckDB has no `collect_set`. Its values are the distinct values `collect_list` collects, in no defined order. */
  private[compiler] def rewriteCollectSet(sql: String): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      parseFunctionCallAt(sql, i, "collect_set")
        .filter(call => previous != '.' && call.topLevelCommaCount == 0)
        .map { call =>
          val argument = rewriteCollectSet(sql.substring(call.openParen + 1, call.closeParen))
          (call.closeParen + 1) -> s"array_distinct(collect_list($argument))"
        }
    }

  private[compiler] def rewriteStructAggregateInputs(sql: String): String =
    mapStructAggregateInputs(sql, "named_struct")(rewriteNamedStructs)

  private[compiler] def restoreStructAggregateInputs(sql: String): String =
    mapStructAggregateInputs(sql, "struct_pack")(SparkExpressionMarker.restoreStructPacks)

  private def mapStructAggregateInputs(sql: String, constructor: String)(rewrite: String => String): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      Seq("max", "count").iterator
        .flatMap { name =>
          parseFunctionCallAt(sql, i, name)
            .filter(call => call.topLevelCommaCount == 0 && previous != '.')
            .flatMap { call =>
              val start = skipTriviaForward(sql, call.openParen + 1, call.closeParen)
              val input =
                if (name == "max") Some(start)
                else if (isKeywordAt(sql, start, "DISTINCT")) Some(skipTriviaForward(sql, start + 8, call.closeParen))
                else None
              input.flatMap { argStart =>
                parseFunctionCallAt(sql, argStart, constructor)
                  .filter { arg =>
                    skipTriviaForward(sql, arg.closeParen + 1, call.closeParen) == call.closeParen
                  }
                  .flatMap { arg =>
                    val original = sql.substring(argStart, arg.closeParen + 1)
                    val packed   = rewrite(original)
                    if (original == packed) None
                    else
                      Some(
                        call.closeParen + 1 -> (sql.substring(i, argStart) + packed + sql
                          .substring(arg.closeParen + 1, call.closeParen + 1))
                      )
                  }
              }
            }
        }
        .take(1)
        .toList
        .headOption
    }

  private def rewriteStructMaxByCalls(sql: String): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      parseFunctionCallAt(sql, i, "max_by")
        .map(_ -> "arg_max")
        .orElse(parseFunctionCallAt(sql, i, "min_by").map(_ -> "arg_min"))
        .filter(_ => previous != '.')
        .flatMap { case (call, extremum) =>
          splitTopLevelArgs(sql, call).filter(_.size == 2).flatMap { ranges =>
            val args = ranges.map { case (start, end) => sql.substring(start, end).trim }
            val structs = args.zipWithIndex.map { case (arg, index) =>
              namedStructPack(arg)
                .orElse {
                  if (
                    arg.nonEmpty && parseFunctionCallAt(arg, 0, "named_struct").exists(_.closeParen == arg.length - 1)
                  ) {
                    val converted = rewriteNamedStructs(arg)
                    if (parseFunctionCallAt(converted, 0, "struct_pack").exists(_.closeParen == converted.length - 1))
                      Some(converted)
                    else None
                  } else None
                }
                .orElse(if (index == 1) rankingStructPack(arg) else None)
            }
            val unsupportedStruct = args.zip(structs).exists { case (arg, converted) =>
              converted.isEmpty && arg.nonEmpty && parseFunctionCallAt(arg, 0, "struct").isDefined
            }
            if (structs.exists(_.isDefined) && !unsupportedStruct)
              Some(
                (
                  call.closeParen + 1,
                  s"$extremum(${args.zip(structs).map { case (arg, converted) => converted.getOrElse(arg) }.mkString(", ")})"
                )
              )
            else None
          }
        }
    }

  private[compiler] def restoreArgExtrema(sql: String): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks = true) { (i, previous) =>
      val call = parseFunctionCallAt(sql, i, "arg_min")
        .map(_ -> "min_by")
        .orElse(parseFunctionCallAt(sql, i, "arg_max").map(_ -> "max_by"))
      call.filter(_ => previous != '.').flatMap { case (extremum, function) =>
        splitTopLevelArgs(sql, extremum).filter(_.size == 2).map { ranges =>
          val args = ranges.map { case (start, end) =>
            val arg = sql.substring(start, end).trim
            restoreArgExtrema(SparkExpressionMarker.restoreStructPacks(arg))
          }
          (extremum.closeParen + 1) -> s"$function(${args.mkString(", ")})"
        }
      }
    }

  /** Post-pass for the LPTS serializer: reverse the inlined DuckDB macro bodies
    * back to Spark's original shim spellings.
    *
    * Rewrites:
    *   - `CAST(CASE WHEN s IS NOT NULL THEN NULL WHEN s IS NULL THEN NULL END AS DATE)` -> `to_date(s)`
    *   - `CAST(strptime(s, '%Y-%m-%d') AS DATE)`                                         -> `to_date(s)`
    *   - `CAST(strptime(s, fmt) AS DATE)`                                                 -> `to_date(s, fmt)`
    *   - `CAST(CASE WHEN s IS NOT NULL THEN NULL WHEN s IS NULL THEN NULL END AS TIMESTAMP)` -> `to_timestamp(s)`
    *   - `strptime(s, '%Y-%m-%d %H:%M:%S')`                                               -> `to_timestamp(s)`
    *   - `strptime(s, fmt)`                                                               -> `to_timestamp(s, fmt)`
    *   - `strftime(d, fmt)`                                                               -> `date_format(d, fmt)`
    *   - the `__sparkfn_make_interval` marker expansion                                    -> `make_interval(...)`
    *   - the `__sparkfn_get_json_object` marker expansion                                  -> `get_json_object(...)`
    *   - `last_value(expr IGNORE NULLS) OVER (...)`                                      -> `last_value(expr, true) OVER (...)`
    *   - `last(expr) OVER (...)`                                                          -> `last_value(expr) OVER (...)`
    *   - `first_value(expr IGNORE NULLS) OVER (...)`                                     -> `first_value(expr, true) OVER (...)`
    *   - `first(expr) OVER (...)`                                                         -> `first_value(expr) OVER (...)`
    *   - `CAST(get_current_timestamp() AS TIMESTAMP)`                                     -> `current_timestamp()`
    *   - `CAST(CAST(get_current_timestamp() AS TIMESTAMP) AS DATE)`                       -> `current_date()`
    *
    * The 1-arg date/time rewrites trigger when the inlined body matches either
    * the legacy fixed-format `strptime` shim or the current polymorphic
    * `CASE WHEN expr IS [NOT] NULL THEN NULL ...` shim registered by
    * [[OpenIvmCompiler.sparkFunctionShimsPrologue]]. Nested shim expansions are
    * rewritten recursively so expressions like
    * `strftime(CAST(strptime(x, f) AS DATE), g)` become
    * `date_format(to_date(x, f), g)`.
    */
  def rewriteInlinedSparkShimCalls(sql: String): String =
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseMakeIntervalShim(sql, i)
        .orElse(parseGetJsonObjectShim(sql, i))
        .orElse(parseCastShim(sql, i))
        .orElse(parseFunctionRewrite(sql, i, "quantile_cont", "percentile"))
        .orElse(parsePercentileApproxShim(sql, i))
        .orElse(parseFunctionRewrite(sql, i, "strptime", "to_timestamp", Some(OneArgToTimestampLiteral)))
        .orElse(parseFunctionRewrite(sql, i, "try_strptime", "try_to_timestamp"))
        .orElse(parseFunctionRewrite(sql, i, "strftime", "date_format"))
        .orElse(parseWindowIgnoreNullsRewrite(sql, i, "last_value"))
        .orElse(parseWindowIgnoreNullsRewrite(sql, i, "first_value"))
        .orElse(parseWindowFunctionNameRewrite(sql, i, "last", "last_value"))
        .orElse(parseWindowFunctionNameRewrite(sql, i, "first", "first_value"))
    }

  private def parsePercentileApproxShim(sql: String, start: Int): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, "reservoir_quantile").flatMap { call =>
      splitTopLevelArgs(sql, call).collect {
        case Seq(value, probability, (sampleStart, sampleEnd))
            if sql.substring(sampleStart, sampleEnd).trim == PercentileApproxCompilerSampleSize.toString =>
          call.closeParen + 1 -> s"percentile_approx(${restoreArguments(sql, value, probability)})"
      }
    }

  private def restoreArguments(sql: String, args: (Int, Int)*): String =
    args.iterator
      .map { case (start, end) => rewriteInlinedSparkShimCalls(sql.substring(start, end).trim) }
      .mkString(", ")

  private def parseDateDiffShim(sql: String, expr: (Int, Int)): Option[String] =
    parseSingleFunctionCallInRange(sql, expr, "date_diff").flatMap { call =>
      splitTopLevelArgs(sql, call).collect {
        case Seq(unit, start, end) if argEqualsSingleQuotedLiteral(sql, unit, "'day'") =>
          s"datediff(${restoreArguments(sql, end, start)})"
      }
    }

  /** Rewrites DuckDB's native positional 2-arg `trim(<str>, <chars>)` call
    * (bare, or backtick-quoted as `` `trim`(<str>, <chars>) `` once
    * [[LptsSparkDialect.rewriteDoubleQuotedIdentifiers]] has already turned
    * DuckDB's own `"trim"(...)` spelling into a Spark-legal identifier) into
    * Spark's unambiguous ANSI `TRIM(<chars> FROM <str>)` form.
    *
    * DuckDB's `trim(string, characters)` builtin takes the source string
    * first and the trim-character set second. Spark's parser instead
    * resolves a *positional* 2-arg `trim(a, b)` call to `TRIM(a FROM b)` --
    * the OPPOSITE argument order -- so re-parsing DuckDB's serialized call
    * verbatim under Spark silently swaps the operands with no parse error:
    * `` `trim`(<longExpr>, '_') `` becomes "trim every character that
    * occurs in `<longExpr>` off the two-character string `'_'`", which
    * erases it to an empty string for every row (this is how the nested
    * `normalize_os_name` REPLACE/TRIM fragment produced empty strings after
    * a CREATE/refresh round-trip, even though its literal escaping was
    * already correct).
    *
    * The rewritten ANSI `TRIM(... FROM ...)` form is not itself a 2-arg
    * positional call (no top-level comma), so re-running this pass over its
    * own output is a no-op.
    *
    * Only the 2-arg positional shape is rewritten -- 1-arg `trim(s)`
    * (whitespace trim) and the native `TRIM([BOTH|LEADING|TRAILING] chars
    * FROM str)` spelling (zero top-level commas) already match between the
    * two dialects and are left untouched.
    */
  def rewriteTrimTwoArgToAnsiFrom(sql: String): String =
    rewriteOutsideProtected(sql) { i =>
      parseTrimIdentifier(sql, i).flatMap { nameEnd =>
        parseFunctionCall(sql, nameEnd)
          .filter(_.topLevelCommaCount == 1)
          .flatMap { call =>
            splitTopLevelArgs(sql, call).collect { case Seq((s1, e1), (s2, e2)) =>
              val strArg   = sql.substring(s1, e1).trim
              val charsArg = sql.substring(s2, e2).trim
              call.closeParen + 1 -> s"TRIM($charsArg FROM $strArg)"
            }
          }
      }
    }

  /** Matches the identifier `trim` at `start`, either bare or
    * backtick-quoted (e.g. `` `trim` ``), returning the index immediately
    * after the name (including the closing backtick, if quoted) provided a
    * legal identifier boundary follows. Case-insensitive, matching Spark's
    * identifier resolution.
    */
  private def parseTrimIdentifier(sql: String, start: Int): Option[Int] =
    if (sql.charAt(start) == '`') {
      val nameStart = start + 1
      val nameEnd   = nameStart + 4
      if (nameEnd < sql.length && sql.regionMatches(true, nameStart, "trim", 0, 4) && sql.charAt(nameEnd) == '`')
        Some(nameEnd + 1)
      else None
    } else if (isIdentifierStart(sql.charAt(start)) && hasLeftIdentifierBoundary(sql, start)) {
      val nameEnd = start + 4
      if (
        nameEnd <= sql.length && sql
          .regionMatches(true, start, "trim", 0, 4) && hasRightIdentifierBoundary(sql, nameEnd)
      )
        Some(nameEnd)
      else None
    } else None

  /** Pre-pass step that translates Spark single-quoted string literals into
    * DuckDB-compatible syntax before any other rewriting happens.
    *
    * Spark string literals accept both the SQL-standard doubled-quote escape
    * (`''`) AND backslash escapes (`\\`, `\'`, `\n`, ... — see
    * https://spark.apache.org/docs/latest/sql-ref-literals.html). DuckDB has
    * no backslash-escape convention at all: a bare `\` is an ordinary
    * character and only `''` represents an embedded quote. Left unrewritten,
    * a Spark literal like `'\''` (one embedded quote character) is rejected
    * outright by DuckDB's parser (`Parser Error: syntax error at or near
    * "\"`), and `'\\'` (one embedded backslash character) is silently
    * misread as containing TWO backslash characters — no exception, wrong
    * value. This decodes each literal's Spark-escaped value and re-encodes
    * it using DuckDB's doubled-quote convention so both failure modes are
    * fixed (e.g. the nested `REPLACE(..., '\\', '_'), ..., '\'', '_')`
    * fragment in the dbt `normalize_os_name` macro).
    *
    * Recognized Spark escapes (per the Spark SQL literal grammar):
    *   `\0 \b \n \r \t \Z \\ \' \"` -> the corresponding literal character
    *   `\%` `\_`                    -> preserved verbatim (Spark keeps the
    *                                   backslash for LIKE-pattern escapes)
    *   `\<any other char>`          -> that character, backslash dropped
    *   `''`                        -> a literal quote (already valid in both
    *                                   dialects; copied through unchanged)
    *
    * Comments and quoted identifiers are left untouched. Use this method for
    * Spark source SQL and [[decodeNativeSparkLiterals]] for compiled SQL,
    * which can contain both Spark and DuckDB fragments.
    */
  def translateSparkStringLiteralEscapes(sql: String): String = reencodeStringLiterals(sql, markedOnly = false)

  /** The native compiler marks Spark literals before combining them with DuckDB fragments. */
  def decodeNativeSparkLiterals(sql: String): String =
    if (sql.contains(NativeSparkLiteralMarker)) reencodeStringLiterals(sql, markedOnly = true) else sql

  private def reencodeStringLiterals(sql: String, markedOnly: Boolean): String = {
    val out = new StringBuilder(sql.length)
    var i   = 0
    while (i < sql.length) {
      val literalStart = i + NativeSparkLiteralMarker.length
      if (startsLineComment(sql, i)) {
        val end = consumeLineComment(sql, i)
        out ++= sql.substring(i, end)
        i = end
      } else if (
        markedOnly && sql.startsWith(NativeSparkLiteralMarker, i) &&
        literalStart < sql.length && sql.charAt(literalStart) == '\''
      ) {
        val (literal, end) = reencodeSparkSingleQuotedLiteral(sql, literalStart)
        out ++= literal
        i = end
      } else if (startsBlockComment(sql, i)) {
        val end = consumeBlockComment(sql, i)
        out ++= sql.substring(i, end)
        i = end
      } else if (sql.charAt(i) == '"' || sql.charAt(i) == '`') {
        val end = if (sql.charAt(i) == '`') consumeBacktickQuoted(sql, i) else consumeDoubleQuoted(sql, i)
        out ++= sql.substring(i, end)
        i = end
      } else if (markedOnly && sql.charAt(i) == '\'') {
        val end = consumeSingleQuoted(sql, i)
        out ++= sql.substring(i, end)
        i = end
      } else if (sql.charAt(i) == '\'') {
        val (literal, end) = reencodeSparkSingleQuotedLiteral(sql, i)
        out ++= literal
        i = end
      } else {
        out += sql.charAt(i)
        i += 1
      }
    }
    out.toString
  }

  /** Decodes a single Spark single-quoted literal starting at `sql(start)`
    * (which must be `'`) and re-encodes it using DuckDB's doubled-quote-only
    * convention. Returns the re-encoded literal (including surrounding
    * quotes) and the index just past the literal's closing quote.
    */
  private def reencodeSparkSingleQuotedLiteral(sql: String, start: Int): (String, Int) = {
    val body = new StringBuilder
    var i    = start + 1
    var done = false
    while (i < sql.length && !done) {
      val ch = sql.charAt(i)
      if (ch == '\\' && i + 1 < sql.length) {
        body ++= decodeSparkEscapeForDuckdb(sql.charAt(i + 1))
        i += 2
      } else if (ch == '\'') {
        if (i + 1 < sql.length && sql.charAt(i + 1) == '\'') {
          body ++= "''"
          i += 2
        } else {
          done = true
          i += 1
        }
      } else {
        body += ch
        i += 1
      }
    }
    ("'" + body.toString + "'", i)
  }

  /** Decodes one Spark backslash-escaped character (the character following
    * `\`) and re-encodes the result for DuckDB's single-quoted literal
    * syntax (only `'` needs doubling; every other character is literal).
    */
  private def decodeSparkEscapeForDuckdb(escaped: Char): String = escaped match {
    case '0'   => "\u0000"
    case 'b'   => "\b"
    case 'n'   => "\n"
    case 'r'   => "\r"
    case 't'   => "\t"
    case 'Z'   => "\u001A"
    case '\\'  => "\\"
    case '\''  => "''"
    case '"'   => "\""
    case '%'   => "\\%"
    case '_'   => "\\_"
    case other => other.toString
  }

  /** Spark-dialect single-quoted literal boundary scanner: unlike
    * [[consumeSingleQuoted]] (DuckDB dialect — doubled-quote only), this
    * additionally recognizes Spark's backslash-escape convention so a
    * two-character escape pair (`\` + any character, including `\'` and
    * `\\`) is never mistaken for the closing quote. Used to keep the outer
    * identifier scan in [[OpenIvmCompiler.stripSparkBacktickIdentifiers]]
    * correctly positioned when it must skip over — but not otherwise touch —
    * a Spark-dialect string literal.
    */
  private[compiler] def consumeSparkSingleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      val ch = sql.charAt(i)
      if (ch == '\\' && i + 1 < sql.length) {
        i += 2
      } else if (ch == '\'') {
        if (i + 1 < sql.length && sql.charAt(i + 1) == '\'') i += 2
        else return i + 1
      } else {
        i += 1
      }
    }
    sql.length
  }

  /** Matches Spark's literal-boolean `<functionName>(expr, true|false)`
    * spelling (only ever meaningful for `last_value` / `first_value`) and
    * rewrites it to DuckDB's native `IGNORE NULLS` window-function modifier.
    */
  private def parseSparkWindowLiteralBoolRewrite(
      sql: String,
      start: Int,
      identEnd: Int,
      functionName: String
  ): Option[(Int, String)] = {
    if (
      identEnd - start != functionName.length || !sql.regionMatches(true, start, functionName, 0, functionName.length)
    ) None
    else {
      parseFunctionCall(sql, identEnd)
        .filter(_.topLevelCommaCount == 1)
        .flatMap { call =>
          splitTopLevelArgs(sql, call).flatMap {
            case Seq(exprRange, boolRange) =>
              parseBooleanLiteralArg(sql, boolRange).map { ignoreNulls =>
                val expr = sql.substring(exprRange._1, exprRange._2).trim
                val replacement =
                  if (ignoreNulls) s"$functionName($expr IGNORE NULLS)"
                  else s"$functionName($expr)"
                call.closeParen + 1 -> replacement
              }
            case _ => None
          }
        }
    }
  }

  private def parseWindowIgnoreNullsRewrite(sql: String, start: Int, functionName: String): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, functionName)
      .filter(_.topLevelCommaCount == 0)
      .filter(call => hasOverClause(sql, call.closeParen + 1))
      .flatMap { call =>
        findTopLevelKeyword(sql, call.openParen + 1, call.closeParen, "IGNORE").flatMap { ignoreStart =>
          val nullsStart = skipTriviaForward(sql, ignoreStart + "IGNORE".length, call.closeParen)
          val expr       = sql.substring(call.openParen + 1, ignoreStart).trim
          if (expr.isEmpty || !isKeywordAt(sql, nullsStart, "NULLS")) None
          else if (!isTriviaOnly(sql, nullsStart + "NULLS".length, call.closeParen)) None
          else Some(call.closeParen + 1 -> s"$functionName(${rewriteInlinedSparkShimCalls(expr)}, true)")
        }
      }

  private def parseMakeIntervalShim(sql: String, start: Int): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, "coalesce")
      .filter(_.topLevelCommaCount == 1)
      .flatMap { call =>
        splitTopLevelArgs(sql, call).flatMap {
          case Seq(markerRange, _) =>
            parseMakeIntervalMarkerArgs(sql, markerRange).map { args =>
              call.closeParen + 1 -> s"make_interval(${args.mkString(", ")})"
            }
          case _ => None
        }
      }

  private def parseMakeIntervalMarkerArgs(sql: String, range: (Int, Int)): Option[Seq[String]] =
    parseSingleFunctionCallInRange(sql, range, "to_seconds")
      .filter(_.topLevelCommaCount == 0)
      .flatMap { secondsCall =>
        parseSingleFunctionCallInRange(
          sql,
          (secondsCall.openParen + 1, secondsCall.closeParen),
          "try_cast"
        )
      }
      .flatMap { tryCastCall =>
        val bodyStart = tryCastCall.openParen + 1
        val bodyEnd   = tryCastCall.closeParen
        findTopLevelKeyword(sql, bodyStart, bodyEnd, "AS").flatMap { asStart =>
          val typeStart = skipTriviaForward(sql, asStart + "AS".length, bodyEnd)
          if (typeStart >= bodyEnd) None
          else {
            val typeEnd = readIdentifierEnd(sql, typeStart)
            if (
              !sql.substring(typeStart, typeEnd).equalsIgnoreCase("DOUBLE") ||
              !isTriviaOnly(sql, typeEnd, bodyEnd)
            ) None
            else {
              parseSingleFunctionCallInRange(sql, (bodyStart, asStart), "concat")
                .filter(_.topLevelCommaCount == 13)
                .flatMap(splitTopLevelArgs(sql, _))
                .filter { args =>
                  args.size == 14 &&
                  argEqualsSingleQuotedLiteral(sql, args.head, s"'$MakeIntervalMarker'") &&
                  (2 until 13 by 2).forall { idx =>
                    argEqualsSingleQuotedLiteral(sql, args(idx), s"'$MarkerArgSeparator'")
                  }
                }
                .map { args =>
                  (1 until 14 by 2).map(idx => restoreMakeIntervalArg(sql, args(idx)))
                }
            }
          }
        }
      }

  private def parseGetJsonObjectShim(sql: String, start: Int): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, "concat")
      .filter(_.topLevelCommaCount == 3)
      .flatMap { call =>
        splitTopLevelArgs(sql, call).flatMap {
          case Seq(marker, jsonText, separator, path)
              if argEqualsSingleQuotedLiteral(sql, marker, s"'$GetJsonObjectMarker'") &&
                argEqualsSingleQuotedLiteral(sql, separator, s"'$MarkerArgSeparator'") =>
            val jsonArg = restoreSerializedStringArg(sql, jsonText)
            val pathArg = restoreSerializedStringArg(sql, path)
            Some(call.closeParen + 1 -> s"get_json_object($jsonArg, $pathArg)")
          case _ => None
        }
      }

  def restoreInitcap(sql: String, marker: String): String =
    if (!sql.contains(marker)) sql
    else
      rewriteOutsideProtected(sql, protectBackticks = true) { start =>
        parseFunctionCallAt(sql, start, "concat")
          .filter(_.topLevelCommaCount == 1)
          .flatMap { call =>
            splitTopLevelArgs(sql, call).collect {
              case Seq(prefix, value) if argEqualsSingleQuotedLiteral(sql, prefix, s"'$marker'") =>
                call.closeParen + 1 -> s"initcap(${restoreInitcap(restoreSerializedStringArg(sql, value), marker)})"
            }
          }
      }

  private def parseSingleFunctionCallInRange(
      sql: String,
      range: (Int, Int),
      functionName: String,
      allowQuoted: Boolean = false
  ): Option[FunctionCall] = {
    val (start, endExclusive) = range
    val callStart             = skipTriviaForward(sql, start, endExclusive)
    if (callStart >= endExclusive) None
    else {
      val quoteEnd = callStart + functionName.length + 1
      val call =
        if (
          allowQuoted && sql.charAt(callStart) == '"' && quoteEnd < endExclusive &&
          sql.regionMatches(true, callStart + 1, functionName, 0, functionName.length) &&
          sql.charAt(quoteEnd) == '"'
        ) parseFunctionCall(sql, quoteEnd + 1)
        else parseFunctionCallAt(sql, callStart, functionName)
      call
        .filter(call => call.closeParen < endExclusive && isTriviaOnly(sql, call.closeParen + 1, endExclusive))
    }
  }

  private def restoreMakeIntervalArg(sql: String, range: (Int, Int)): String = {
    val restored = restoreSerializedStringArg(sql, range)
    if (
      restored.length >= 2 &&
      restored.head == '\'' &&
      restored.last == '\'' &&
      scala.util.Try(BigDecimal(restored.substring(1, restored.length - 1))).isSuccess
    ) restored.substring(1, restored.length - 1)
    else restored
  }

  private def restoreSerializedStringArg(sql: String, range: (Int, Int)): String = {
    val (start, endExclusive) = range
    val argStart              = skipTriviaForward(sql, start, endExclusive)
    if (argStart >= endExclusive) ""
    else {
      parseFunctionCallAt(sql, argStart, "cast")
        .filter(call => call.closeParen < endExclusive && isTriviaOnly(sql, call.closeParen + 1, endExclusive))
        .flatMap { castCall =>
          val bodyStart = castCall.openParen + 1
          val bodyEnd   = castCall.closeParen
          findTopLevelKeyword(sql, bodyStart, bodyEnd, "AS").flatMap { asStart =>
            val typeStart = skipTriviaForward(sql, asStart + "AS".length, bodyEnd)
            if (typeStart >= bodyEnd) None
            else {
              val typeEnd = readIdentifierEnd(sql, typeStart)
              val isStringCast =
                sql.substring(typeStart, typeEnd).equalsIgnoreCase("STRING") ||
                  sql.substring(typeStart, typeEnd).equalsIgnoreCase("VARCHAR")
              if (!isStringCast || !isTriviaOnly(sql, typeEnd, bodyEnd)) None
              else Some(rewriteInlinedSparkShimCalls(sql.substring(bodyStart, asStart).trim))
            }
          }
        }
        .getOrElse(rewriteInlinedSparkShimCalls(sql.substring(argStart, endExclusive).trim))
    }
  }

  private def parseCastShim(sql: String, start: Int): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, "cast").flatMap { castCall =>
      val bodyStart = castCall.openParen + 1
      val bodyEnd   = castCall.closeParen
      findTopLevelKeyword(sql, bodyStart, bodyEnd, "AS").flatMap { asStart =>
        val exprStart = skipTriviaForward(sql, bodyStart, bodyEnd)
        val typeStart = skipTriviaForward(sql, asStart + 2, bodyEnd)
        if (exprStart >= bodyEnd || typeStart >= bodyEnd) None
        else {
          val typeEnd = readIdentifierEnd(sql, typeStart)
          if (typeEnd <= typeStart || !isTriviaOnly(sql, typeEnd, bodyEnd)) None
          else {
            val replacement =
              sql.substring(typeStart, typeEnd).toUpperCase(Locale.ROOT) match {
                case "DATE" =>
                  parseCurrentDateShim(sql, exprStart, asStart)
                    .orElse(rewriteCastTemporalBody(sql, exprStart, asStart, "to_date", Some(OneArgToDateLiteral)))
                case "TIMESTAMP" =>
                  parseCurrentTimestampShim(sql, exprStart, asStart)
                    .orElse(
                      rewriteCastTemporalBody(sql, exprStart, asStart, "to_timestamp", Some(OneArgToTimestampLiteral))
                    )
                case integral @ ("TINYINT" | "SMALLINT" | "INTEGER" | "INT" | "BIGINT") =>
                  // DuckDB inserts trunc before interval integer casts. Spark's
                  // numeric CAST already truncates; its trunc() is date-only.
                  parseFunctionCallAt(sql, exprStart, "trunc")
                    .filter(call =>
                      call.topLevelCommaCount == 0 && call.closeParen < asStart &&
                        isTriviaOnly(sql, call.closeParen + 1, asStart)
                    )
                    .map(call => s"CAST(${rewriteInlinedSparkShimCalls(call.args(sql))} AS $integral)")
                    .orElse {
                      if (integral == "INTEGER" || integral == "INT") parseDateDiffShim(sql, (exprStart, asStart))
                      else None
                    }
                case _ =>
                  None
              }
            replacement.map(rewritten => (castCall.closeParen + 1, rewritten))
          }
        }
      }
    }

  /** Matches `CAST(get_current_timestamp() AS TIMESTAMP)` — or the newer
    * native spelling `CAST(current_timestamp() AS TIMESTAMP)` emitted by some
    * OpenIVM/LPTS pins — and restores Spark's `current_timestamp()` spelling.
    */
  private def parseCurrentTimestampShim(sql: String, exprStart: Int, exprEndExclusive: Int): Option[String] =
    if (isCurrentTimestampLikeCall(sql, exprStart, exprEndExclusive)) Some("current_timestamp()") else None

  /** Matches `CAST(CAST(get_current_timestamp() AS TIMESTAMP) AS DATE)` — or
    * the newer native spelling with `current_timestamp()` already inlined —
    * and restores Spark's `current_date()` spelling.
    *
    * The inner `CAST(get_current_timestamp() AS TIMESTAMP)` is itself a
    * [[parseCastShim]] match, so the cheap `CAST(` prefix guard below
    * avoids wastefully recursing into ordinary `to_date` shim shapes (which
    * never start with a nested `CAST`), and the recursive
    * [[rewriteInlinedSparkShimCalls]] call normalizes the inner expression
    * before comparing — it always terminates after exactly one extra level
    * since the inner text bottoms out at the direct-equality check in
    * [[parseCurrentTimestampShim]].
    */
  private def parseCurrentDateShim(sql: String, exprStart: Int, exprEndExclusive: Int): Option[String] = {
    val trimmedExpr = sql.substring(exprStart, exprEndExclusive).trim
    if (!trimmedExpr.regionMatches(true, 0, "CAST(", 0, "CAST(".length)) None
    else if (rewriteInlinedSparkShimCalls(trimmedExpr).equalsIgnoreCase("current_timestamp()")) Some("current_date()")
    else None
  }

  private def isCurrentTimestampLikeCall(sql: String, start: Int, endExclusive: Int): Boolean = {
    val expr = sql.substring(start, endExclusive).trim
    expr.equalsIgnoreCase("get_current_timestamp()") || expr.equalsIgnoreCase("current_timestamp()")
  }

  private def rewriteCastTemporalBody(
      sql: String,
      exprStart: Int,
      exprEndExclusive: Int,
      sparkName: String,
      oneArgLiteral: Option[String]
  ): Option[String] =
    parseFunctionCallAt(sql, exprStart, "strptime")
      .filter(call => isTriviaOnly(sql, call.closeParen + 1, exprEndExclusive) && call.topLevelCommaCount == 1)
      .flatMap(call => rewriteSparkDateCall(sql, call, sparkName, oneArgLiteral))
      .orElse(
        parseCaseNullShimArg(sql, exprStart, exprEndExclusive).map { expr =>
          val rewrittenExpr = rewriteInlinedSparkShimCalls(expr)
          s"$sparkName($rewrittenExpr)"
        }
      )

  private def parseFunctionRewrite(
      sql: String,
      start: Int,
      duckdbName: String,
      sparkName: String,
      oneArgLiteral: Option[String] = None
  ): Option[(Int, String)] =
    parseFunctionCallAt(sql, start, duckdbName)
      .filter(_.topLevelCommaCount == 1)
      .flatMap { call =>
        rewriteSparkDateCall(sql, call, sparkName, oneArgLiteral)
          .map(replacement => (call.closeParen + 1, replacement))
      }

  private def parseWindowFunctionNameRewrite(
      sql: String,
      start: Int,
      duckdbName: String,
      sparkName: String
  ): Option[(Int, String)] =
    if (!isIdentifierStart(sql.charAt(start)) || !hasLeftIdentifierBoundary(sql, start)) None
    else {
      val nameEnd = start + duckdbName.length
      if (nameEnd > sql.length || !sql.regionMatches(true, start, duckdbName, 0, duckdbName.length)) None
      else if (!hasRightIdentifierBoundary(sql, nameEnd)) None
      else {
        parseFunctionCall(sql, nameEnd)
          .filter(_.topLevelCommaCount == 0)
          .filter(call => hasOverClause(sql, call.closeParen + 1))
          .map(_ => nameEnd -> sparkName)
      }
    }

  private def rewriteSparkDateCall(
      sql: String,
      call: FunctionCall,
      sparkName: String,
      oneArgLiteral: Option[String]
  ): Option[String] =
    splitTopLevelArgs(sql, call).map { argRanges =>
      oneArgLiteral
        .filter(literal => argRanges.size == 2 && argEqualsSingleQuotedLiteral(sql, argRanges(1), literal))
        .map { _ =>
          val expr = rewriteInlinedSparkShimCalls(sql.substring(argRanges.head._1, argRanges.head._2))
          s"$sparkName($expr)"
        }
        .getOrElse {
          val args = rewriteInlinedSparkShimCalls(call.args(sql))
          s"$sparkName($args)"
        }
    }

  private def parseCaseNullShimArg(sql: String, start: Int, endExclusive: Int): Option[String] = {
    val caseStart = skipTriviaForward(sql, start, endExclusive)
    if (!isKeywordAt(sql, caseStart, "CASE")) None
    else {
      val when1Start = skipTriviaForward(sql, caseStart + "CASE".length, endExclusive)
      if (!isKeywordAt(sql, when1Start, "WHEN")) None
      else {
        val cond1Start = skipTriviaForward(sql, when1Start + "WHEN".length, endExclusive)
        findTopLevelKeywordRespectingCase(sql, cond1Start, endExclusive, "THEN").flatMap { then1Start =>
          parseIsNullConditionExpr(sql, cond1Start, then1Start, expectsNot = true).flatMap { expr1 =>
            val then1ValueStart = skipTriviaForward(sql, then1Start + "THEN".length, endExclusive)
            findTopLevelKeywordRespectingCase(sql, then1ValueStart, endExclusive, "WHEN").flatMap { when2Start =>
              if (!isBareNull(sql, then1ValueStart, when2Start)) None
              else {
                val cond2Start = skipTriviaForward(sql, when2Start + "WHEN".length, endExclusive)
                findTopLevelKeywordRespectingCase(sql, cond2Start, endExclusive, "THEN").flatMap { then2Start =>
                  parseIsNullConditionExpr(sql, cond2Start, then2Start, expectsNot = false).flatMap { expr2 =>
                    if (expr1 != expr2) None
                    else {
                      val then2ValueStart = skipTriviaForward(sql, then2Start + "THEN".length, endExclusive)
                      val elseStart = findTopLevelKeywordRespectingCase(sql, then2ValueStart, endExclusive, "ELSE")
                      val endStart  = findTopLevelKeywordRespectingCase(sql, then2ValueStart, endExclusive, "END")
                      endStart.flatMap { endPos =>
                        val tailOk = elseStart match {
                          case Some(elsePos) if elsePos < endPos =>
                            isBareNull(sql, then2ValueStart, elsePos) &&
                            isBareNull(sql, elsePos + "ELSE".length, endPos) &&
                            isTriviaOnly(sql, endPos + "END".length, endExclusive)
                          case _ =>
                            isBareNull(sql, then2ValueStart, endPos) &&
                            isTriviaOnly(sql, endPos + "END".length, endExclusive)
                        }
                        if (tailOk) Some(expr1) else None
                      }
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  private def parseIsNullConditionExpr(
      sql: String,
      start: Int,
      endExclusive: Int,
      expectsNot: Boolean
  ): Option[String] =
    findTopLevelKeywordRespectingCase(sql, start, endExclusive, "IS").flatMap { isStart =>
      val expr = sql.substring(skipTriviaForward(sql, start, isStart), isStart).trim
      if (expr.isEmpty) None
      else {
        val afterIs = skipTriviaForward(sql, isStart + "IS".length, endExclusive)
        val nullStart =
          if (expectsNot) {
            if (!isKeywordAt(sql, afterIs, "NOT")) -1
            else skipTriviaForward(sql, afterIs + "NOT".length, endExclusive)
          } else afterIs
        if (nullStart < 0 || !isKeywordAt(sql, nullStart, "NULL")) None
        else if (!isTriviaOnly(sql, nullStart + "NULL".length, endExclusive)) None
        else Some(expr)
      }
    }

  private def isBareNull(sql: String, start: Int, endExclusive: Int): Boolean = {
    val nullStart = skipTriviaForward(sql, start, endExclusive)
    isKeywordAt(sql, nullStart, "NULL") && isTriviaOnly(sql, nullStart + "NULL".length, endExclusive)
  }

  private def hasOverClause(sql: String, start: Int): Boolean = {
    val overStart = skipTriviaForward(sql, start, sql.length)
    overStart < sql.length &&
    startsWithKeyword(sql, overStart, "OVER") &&
    hasLeftIdentifierBoundary(sql, overStart) &&
    hasRightIdentifierBoundary(sql, overStart + "OVER".length)
  }

  private[compiler] def rewriteStructExtract(sql: String): String = {
    val segment  = """(?:[A-Za-z_][A-Za-z0-9_$]*|`(?:[^`]|``)+`|"(?:[^"]|"")+")"""
    val path     = (s"(?s)$segment(?:\\s*\\.\\s*$segment)*").r
    var previous = '\u0000'
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      val qualified = previous == '.'
      if (!sql.charAt(i).isWhitespace) previous = sql.charAt(i)
      if (qualified) None
      else
        parseFunctionCallAt(sql, i, "struct_extract")
          .filter(_.topLevelCommaCount == 1)
          .flatMap(call =>
            splitTopLevelArgs(sql, call).flatMap {
              case Seq(exprRange, fieldRange) =>
                val rawExpr = sql.substring(exprRange._1, exprRange._2)
                val expr    = rawExpr.trim
                val literal = sql.substring(fieldRange._1, fieldRange._2).trim
                if (expr.isEmpty || !literal.matches("(?s)'(?:''|[^'])*'")) None
                else {
                  val field     = literal.substring(1, literal.length - 1).replace("''", "'")
                  val rewritten = rewriteStructExtract(expr)
                  val base =
                    if (
                      path.pattern.matcher(rewritten).matches() && !Set("NULL", "TRUE", "FALSE")
                        .contains(rewritten.toUpperCase(Locale.ROOT))
                    ) rewritten
                    else s"($rewritten${rawExpr.reverse.takeWhile(_.isWhitespace).reverse})"
                  val rendered =
                    if (field.matches("[A-Za-z_][A-Za-z0-9_]*")) field
                    else s"`${field.replace("`", "``")}`"
                  Some(call.closeParen + 1 -> s"$base.$rendered")
                }
              case _ => None
            }
          )
    }
  }

  private val BoundArgumentLabel = """\s*(?:[A-Za-z_][\w$]*|"(?:[^"]|"")*"|`(?:[^`]|``)*`)\s*:=\s*""".r.pattern

  // DuckDB serializes expression aliases as named arguments even for these
  // variadic positional builtins. Keep labels inside other calls (e.g. struct_pack).
  private[compiler] def restorePositionalExtrema(sql: String): String = {
    if (!sql.contains(":=")) return sql
    val label = BoundArgumentLabel.matcher(sql)
    rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      val call = parseFunctionCallAt(sql, i, "greatest").orElse(parseFunctionCallAt(sql, i, "least"))
      call
        .filter { _ =>
          var before = i - 1
          while (before >= 0 && sql.charAt(before).isWhitespace) before -= 1
          before < 0 || sql.charAt(before) != '.'
        }
        .flatMap { fn =>
          splitTopLevelArgs(sql, fn).map { ranges =>
            val args = ranges.map { case (start, end) =>
              label.region(start, end)
              val exprStart = if (label.lookingAt()) label.end() else start
              val leading   = if (exprStart == start) "" else sql.substring(start, end).takeWhile(_.isWhitespace)
              leading + restorePositionalExtrema(sql.substring(exprStart, end))
            }
            fn.closeParen + 1 -> (sql.substring(i, fn.openParen + 1) + args.mkString(",") + ")")
          }
        }
    }
  }

  private def splitTopLevelArgs(sql: String, call: FunctionCall): Option[Seq[(Int, Int)]] = {
    val args     = scala.collection.mutable.ArrayBuffer.empty[(Int, Int)]
    var depth    = 1
    var argStart = call.openParen + 1
    var i        = argStart
    while (i < call.closeParen) {
      if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i).min(call.closeParen)
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i).min(call.closeParen)
      } else {
        sql.charAt(i) match {
          case '\'' => i = consumeSingleQuoted(sql, i).min(call.closeParen)
          case '"'  => i = consumeDoubleQuoted(sql, i).min(call.closeParen)
          case '`'  => i = consumeBacktickQuoted(sql, i).min(call.closeParen)
          case '(' =>
            depth += 1
            i += 1
          case ')' =>
            depth -= 1
            i += 1
          case ',' if depth == 1 =>
            args += ((argStart, i))
            argStart = i + 1
            i += 1
          case _ =>
            i += 1
        }
      }
    }
    if (depth != 1) None
    else {
      args += ((argStart, call.closeParen))
      Some(args.toSeq)
    }
  }

  private def parseBooleanLiteralArg(sql: String, argRange: (Int, Int)): Option[Boolean] = {
    val (start, endExclusive) = argRange
    val literalStart          = skipTriviaForward(sql, start, endExclusive)
    if (isKeywordAt(sql, literalStart, "TRUE") && isTriviaOnly(sql, literalStart + "TRUE".length, endExclusive)) {
      Some(true)
    } else if (
      isKeywordAt(sql, literalStart, "FALSE") && isTriviaOnly(
        sql,
        literalStart + "FALSE".length,
        endExclusive
      )
    ) {
      Some(false)
    } else None
  }

  private def argEqualsSingleQuotedLiteral(
      sql: String,
      argRange: (Int, Int),
      expectedLiteral: String
  ): Boolean = {
    val (start, endExclusive) = argRange
    val literalStart          = skipTriviaForward(sql, start, endExclusive)
    if (literalStart >= endExclusive || sql.charAt(literalStart) != '\'') false
    else {
      val literalEnd = consumeSingleQuoted(sql, literalStart).min(endExclusive)
      literalEnd <= endExclusive &&
      sql.substring(literalStart, literalEnd) == expectedLiteral &&
      isTriviaOnly(sql, literalEnd, endExclusive)
    }
  }

  private[compiler] def rewriteOutsideProtected(
      sql: String,
      protectBackticks: Boolean = false,
      protectSingleQuotes: Boolean = true,
      protectDoubleQuotes: Boolean = true
  )(
      matcher: Int => Option[(Int, String)]
  ): String =
    rewriteOutsideProtectedWithPrevious(sql, protectBackticks, protectSingleQuotes, protectDoubleQuotes) { (i, _) =>
      matcher(i)
    }

  /** The previous source character outside whitespace and comments, or a space at the start. */
  private[compiler] def rewriteOutsideProtectedWithPrevious(
      sql: String,
      protectBackticks: Boolean = false,
      protectSingleQuotes: Boolean = true,
      protectDoubleQuotes: Boolean = true
  )(
      matcher: (Int, Char) => Option[(Int, String)]
  ): String = {
    val out      = new StringBuilder(sql.length)
    var i        = 0
    var previous = ' '
    while (i < sql.length) {
      val c = sql.charAt(i)
      val commentEnd =
        if (startsLineComment(sql, i)) consumeLineComment(sql, i)
        else if (startsBlockComment(sql, i)) consumeBlockComment(sql, i)
        else i
      val protectedEnd =
        if (commentEnd != i) commentEnd
        else if (protectSingleQuotes && c == '\'') consumeSingleQuoted(sql, i)
        else if (protectDoubleQuotes && c == '"') consumeDoubleQuoted(sql, i)
        else if (protectBackticks && c == '`') consumeBacktickQuoted(sql, i)
        else i

      if (protectedEnd != i) {
        out.append(sql.substring(i, protectedEnd))
        if (commentEnd == i) previous = sql.charAt(protectedEnd - 1)
        i = protectedEnd
      } else {
        matcher(i, previous) match {
          case Some((endExclusive, replacement)) =>
            out.append(replacement)
            previous = sql.charAt(endExclusive - 1)
            i = endExclusive
          case None if c == '"' =>
            val end = consumeDoubleQuoted(sql, i)
            out.append(sql.substring(i, end))
            previous = sql.charAt(end - 1)
            i = end
          case None =>
            out.append(c)
            if (!c.isWhitespace) previous = c
            i += 1
        }
      }
    }
    out.toString
  }

  private def parseFunctionCallAt(sql: String, start: Int, expectedName: String): Option[FunctionCall] = {
    if (start >= sql.length || !isIdentifierStart(sql.charAt(start)) || !hasLeftIdentifierBoundary(sql, start))
      return None
    val nameEnd = start + expectedName.length
    if (nameEnd > sql.length || !sql.regionMatches(true, start, expectedName, 0, expectedName.length)) return None
    if (!hasRightIdentifierBoundary(sql, nameEnd)) return None
    parseFunctionCall(sql, nameEnd)
  }

  /** The open and close parentheses of the group that starts at `start` after any whitespace and comments. */
  private[compiler] def parenthesizedRange(sql: String, start: Int): Option[(Int, Int)] =
    parseFunctionCall(sql, start).map(call => (call.openParen, call.closeParen))

  private[compiler] def hasSingleArgument(sql: String, nameEndExclusive: Int): Boolean =
    parseFunctionCall(sql, nameEndExclusive).exists { call =>
      call.topLevelCommaCount == 0 && !isTriviaOnly(sql, call.openParen + 1, call.closeParen)
    }

  private def parseFunctionCall(sql: String, nameEndExclusive: Int): Option[FunctionCall] = {
    val openParen = skipTriviaForward(sql, nameEndExclusive, sql.length)
    if (openParen >= sql.length || sql.charAt(openParen) != '(') return None

    var depth              = 1
    var i                  = openParen + 1
    var topLevelCommaCount = 0
    while (i < sql.length) {
      if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i)
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i)
      } else {
        sql.charAt(i) match {
          case '\'' => i = consumeSingleQuoted(sql, i)
          case '"'  => i = consumeDoubleQuoted(sql, i)
          case '`'  => i = consumeBacktickQuoted(sql, i)
          case '(' =>
            depth += 1
            i += 1
          case ')' =>
            depth -= 1
            if (depth == 0) {
              return Some(FunctionCall(openParen, i, topLevelCommaCount))
            }
            i += 1
          case ',' if depth == 1 =>
            topLevelCommaCount += 1
            i += 1
          case _ =>
            i += 1
        }
      }
    }
    None
  }

  private def findTopLevelKeyword(sql: String, start: Int, endExclusive: Int, keyword: String): Option[Int] = {
    var depth = 0
    var i     = start
    while (i < endExclusive) {
      if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i).min(endExclusive)
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i).min(endExclusive)
      } else {
        sql.charAt(i) match {
          case '\'' =>
            i = consumeSingleQuoted(sql, i).min(endExclusive)
          case '"' =>
            i = consumeDoubleQuoted(sql, i).min(endExclusive)
          case '`' =>
            i = consumeBacktickQuoted(sql, i).min(endExclusive)
          case '(' =>
            depth += 1
            i += 1
          case ')' =>
            depth -= 1
            i += 1
          case _
              if depth == 0 && startsWithKeyword(sql, i, keyword) && hasLeftIdentifierBoundary(sql, i) &&
                hasRightIdentifierBoundary(sql, i + keyword.length) =>
            return Some(i)
          case _ =>
            i += 1
        }
      }
    }
    None
  }

  private def findTopLevelKeywordRespectingCase(
      sql: String,
      start: Int,
      endExclusive: Int,
      keyword: String
  ): Option[Int] = {
    var parenDepth      = 0
    var nestedCaseDepth = 0
    var i               = start
    while (i < endExclusive) {
      if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i).min(endExclusive)
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i).min(endExclusive)
      } else {
        sql.charAt(i) match {
          case '\'' =>
            i = consumeSingleQuoted(sql, i).min(endExclusive)
          case '"' =>
            i = consumeDoubleQuoted(sql, i).min(endExclusive)
          case '`' =>
            i = consumeBacktickQuoted(sql, i).min(endExclusive)
          case '(' =>
            parenDepth += 1
            i += 1
          case ')' =>
            parenDepth -= 1
            i += 1
          case _ if parenDepth == 0 && isKeywordAt(sql, i, "CASE") =>
            nestedCaseDepth += 1
            i += "CASE".length
          case _ if parenDepth == 0 && isKeywordAt(sql, i, "END") =>
            if (nestedCaseDepth == 0 && keyword.equalsIgnoreCase("END")) return Some(i)
            if (nestedCaseDepth > 0) nestedCaseDepth -= 1
            i += "END".length
          case _ if parenDepth == 0 && nestedCaseDepth == 0 && isKeywordAt(sql, i, keyword) =>
            return Some(i)
          case _ =>
            i += 1
        }
      }
    }
    None
  }

  private def isTriviaOnly(sql: String, start: Int, endExclusive: Int): Boolean = {
    var i = start
    while (i < endExclusive) {
      if (sql.charAt(i).isWhitespace) {
        i += 1
      } else if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i).min(endExclusive)
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i).min(endExclusive)
      } else {
        return false
      }
    }
    true
  }

  private[compiler] def skipTriviaForward(sql: String, start: Int, endExclusive: Int): Int = {
    var i       = start
    var changed = true
    while (i < endExclusive && changed) {
      changed = false
      while (i < endExclusive && sql.charAt(i).isWhitespace) {
        i += 1
        changed = true
      }
      if (startsLineComment(sql, i)) {
        i = consumeLineComment(sql, i).min(endExclusive)
        changed = true
      } else if (startsBlockComment(sql, i)) {
        i = consumeBlockComment(sql, i).min(endExclusive)
        changed = true
      }
    }
    i
  }

  private def startsWithKeyword(sql: String, start: Int, keyword: String): Boolean =
    start + keyword.length <= sql.length && sql.regionMatches(true, start, keyword, 0, keyword.length)

  private def isKeywordAt(sql: String, start: Int, keyword: String): Boolean =
    start >= 0 && start + keyword.length <= sql.length &&
      startsWithKeyword(sql, start, keyword) &&
      hasLeftIdentifierBoundary(sql, start) &&
      hasRightIdentifierBoundary(sql, start + keyword.length)

  private def readIdentifierEnd(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length && isIdentifierChar(sql.charAt(i))) i += 1
    i
  }

  private def isIdentifierStart(c: Char): Boolean = c.isLetter || c == '_'

  private def isIdentifierChar(c: Char): Boolean = c.isLetterOrDigit || c == '_'

  private def hasLeftIdentifierBoundary(sql: String, idx: Int): Boolean =
    idx <= 0 || !isIdentifierChar(sql.charAt(idx - 1))

  private def hasRightIdentifierBoundary(sql: String, idx: Int): Boolean =
    idx >= sql.length || !isIdentifierChar(sql.charAt(idx))

  private def startsLineComment(sql: String, idx: Int): Boolean =
    idx + 1 < sql.length && sql.charAt(idx) == '-' && sql.charAt(idx + 1) == '-'

  private def startsBlockComment(sql: String, idx: Int): Boolean =
    idx + 1 < sql.length && sql.charAt(idx) == '/' && sql.charAt(idx + 1) == '*'

  private def consumeSingleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '\'') {
        if (i + 1 < sql.length && sql.charAt(i + 1) == '\'') i += 2
        else return i + 1
      } else {
        i += 1
      }
    }
    sql.length
  }

  private[compiler] def consumeDoubleQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '"') {
        if (i + 1 < sql.length && sql.charAt(i + 1) == '"') i += 2
        else return i + 1
      } else {
        i += 1
      }
    }
    sql.length
  }

  private[compiler] def consumeBacktickQuoted(sql: String, start: Int): Int = {
    var i = start + 1
    while (i < sql.length) {
      if (sql.charAt(i) == '`') {
        if (i + 1 < sql.length && sql.charAt(i + 1) == '`') i += 2
        else return i + 1
      } else {
        i += 1
      }
    }
    sql.length
  }

  private def consumeLineComment(sql: String, start: Int): Int = {
    var i = start + 2
    while (i < sql.length && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') i += 1
    i
  }

  private def consumeBlockComment(sql: String, start: Int): Int = {
    var i     = start + 2
    var depth = 1
    while (i < sql.length && depth > 0) {
      if (sql.startsWith("/*", i)) { depth += 1; i += 2 }
      else if (sql.startsWith("*/", i)) { depth -= 1; i += 2 }
      else i += 1
    }
    i
  }
}
