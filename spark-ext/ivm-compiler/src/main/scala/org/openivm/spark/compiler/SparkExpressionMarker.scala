package org.openivm.spark.compiler

import java.util.UUID
import java.nio.charset.StandardCharsets

import scala.collection.mutable

/** Per-compilation placeholders for expressions evaluated by Spark, not DuckDB.
  *
  * This helper only encodes and decodes expressions; callers must preserve them
  * throughout native planning and reject any compilation that loses a marker.
  */
private[spark] final class SparkExpressionMarker(opaque: Boolean = false, stableToken: Option[String] = None) {
  import SparkExpressionMarker._

  require(stableToken.forall(_.matches("[0-9a-f]{64}")), "Invalid stable Spark expression marker token")
  private val token          = stableToken.getOrElse(UUID.randomUUID().toString.replace("-", ""))
  private val prefix         = s"__openivm_expr_${token}_"
  private val rowLocalPrefix = s"__openivm_row_local_expr_${token}_"
  private val markers        = mutable.Map.empty[String, Marker]
  private val seen           = mutable.Set.empty[String]
  private var dateSeries     = false

  private var generatorProjection = false
  private var unreadDepth         = 0

  def preserveGeneratorProjection(): Unit = generatorProjection = true

  /** Runs `body`, whose markers belong to a CTE the definition never reads. [[requireAllSeen]] doesn't require them. */
  def unread[A](body: => A): A = {
    unreadDepth += 1
    try body
    finally unreadDepth -= 1
  }

  def unreading: Boolean = unreadDepth > 0

  def dailyDateSeries(lo: String, hi: String): String = {
    dateSeries = true
    val epoch                   = "DATE '1970-01-01'"
    def days(d: String): String = s"date_diff('day', $epoch, $d)"
    s"($epoch + CAST(UNNEST(GENERATE_SERIES(${days(lo)}, ${days(hi)}, 1)) AS INTEGER))"
  }

  def encode(args: Seq[String], result: ResultType, publicationHaving: Boolean = false, rowLocal: Boolean = false)(
      render: Seq[String] => String
  ): String = {
    require(args.nonEmpty, "A marker must carry at least one argument")
    require(!opaque || !args.exists(hasStructConstructor), "Opaque marker struct arguments must be flattened")
    val markerPrefix = if (opaque && rowLocal) rowLocalPrefix else prefix
    val id           = s"$markerPrefix${markers.size}__"
    markers.put(id, Marker(args.size, result, publicationHaving, unreading, render))
    if (opaque) {
      val seed = result match {
        case Text => "CAST(NULL AS STRING)"
        // Native Spark serialization does not support a typed NULL BLOB cast.
        case Binary                          => "encode('')"
        case Integer                         => "CAST(NULL AS INTEGER)"
        case Long                            => "CAST(NULL AS BIGINT)"
        case Float64                         => "CAST(NULL AS DOUBLE)"
        case Boolean                         => "CAST(NULL AS BOOLEAN)"
        case TextArray                       => "string_split('openivm_type', ',')"
        case Timestamp                       => "CAST(NULL AS TIMESTAMP)"
        case DateBound                       => "CAST(NULL AS DATE)"
        case DateValue                       => "CAST(NULL AS DATE)"
        case Struct(seed)                    => seed
        case GeneratorArray(seed)            => seed
        case DecimalNumber(precision, scale) => s"CAST(NULL AS DECIMAL($precision,$scale))"
      }
      s"__openivm_spark_expression('$id', $seed, ${args.mkString(", ")})"
    } else {
      val payload = s"concat('$id', CAST(row(${args.mkString(", ")}) AS VARCHAR))"
      result match {
        case Text                            => payload
        case Binary                          => s"CAST($payload AS BLOB)"
        case Integer                         => s"CAST($payload AS INTEGER)"
        case Long                            => s"CAST($payload AS BIGINT)"
        case Float64                         => s"CAST($payload AS DOUBLE)"
        case Boolean                         => s"CAST($payload AS BOOLEAN)"
        case TextArray                       => s"string_split($payload, '${id}separator')"
        case Timestamp                       => s"CAST($payload AS TIMESTAMP)"
        case DateBound                       => s"CAST($payload AS DATE)"
        case DateValue                       => s"CAST($payload AS DATE)"
        case DecimalNumber(precision, scale) => s"CAST($payload AS DECIMAL($precision,$scale))"
        case _: Struct | _: GeneratorArray => throw new IllegalArgumentException("Complex markers require opaque mode")
      }
    }
  }

  /** Restore markers in native-emitted SQL. Call on every emitted fragment
    * before asserting completion with [[requireAllSeen]].
    */
  def restore(sql: String): String = {
    def dateBound(text: String): Option[String] = {
      val trimmed = text.trim
      parseCall(trimmed, 0, "cast").filter(_.end == trimmed.length).flatMap { cast =>
        if (cast.args.size != 1) None
        else {
          val body = cast.args.head.trim
          parseCall(body, 0, "__openivm_spark_expression").flatMap { nested =>
            val idLiteral = nested.args.headOption.map(_.trim).getOrElse("")
            val id =
              if (idLiteral.length >= 2 && idLiteral.head == '\'' && idLiteral.last == '\'')
                idLiteral.substring(1, idLiteral.length - 1)
              else ""
            if (
              markers.get(id).exists(_.result == DateBound) &&
              body.substring(nested.end).trim.equalsIgnoreCase("AS TIMESTAMP")
            )
              Some(body.substring(0, nested.end))
            else None
          }
        }
      }
    }
    val epochDate = "(?i)(?:DATE\\s*'1970-01-01'|CAST\\s*\\(\\s*'1970-01-01'\\s+AS\\s+DATE\\s*\\))"
    val epochAdd  = s"(?i)(?:$epochDate|\\(\\s*$epochDate\\s*\\))\\s*\\+\\s*(\\(\\s*)?".r
    def dateSeriesBounds(unnest: Call): Option[((String, String), (String, String))] = {
      def date(arg: String): Option[(String, String)] =
        parseCall(arg, 0, "date_diff").filter(_.end == arg.length).collect {
          case Call(_, Seq(unit, epoch, d)) if unit.equalsIgnoreCase("'day'") && epoch.matches(epochDate) => d -> epoch
        }
      for {
        arg <- unnest.args.headOption if unnest.args.size == 1
        seq <- parseCall(arg, 0, "sequence").orElse(parseCall(arg, 0, "generate_series"))
        if seq.end == arg.length && seq.args.size == 3
        lo <- date(seq.args.head)
        hi <- date(seq.args(1))
        if seq.args(2).matches("(?i)(?:1|CAST\\s*\\(\\s*1\\s+AS\\s+BIGINT\\s*\\))")
      } yield lo -> hi
    }
    def dateSeriesProjection(i: Int): Option[(Int, String)] = {
      val prefix = epochAdd.pattern.matcher(sql).region(i, sql.length)
      if (!prefix.lookingAt()) return None
      for {
        cast   <- parseCall(sql, prefix.end(), "cast")
        body   <- cast.args.headOption if cast.args.size == 1
        unnest <- parseCall(body, 0, "unnest")
        if body.substring(unnest.end).trim.matches("(?i)AS\\s+(?:INT|INTEGER)")
        bounds <- dateSeriesBounds(unnest)
        end = if (prefix.group(1) == null) cast.end else sql.indexWhere(!_.isWhitespace, cast.end) + 1
        if end >= cast.end && (prefix.group(1) == null || sql.charAt(end - 1) == ')')
      } yield {
        val ((lo, _), (hi, _)) = bounds
        end -> s"explode(sequence(${restore(lo)}, ${restore(hi)}, INTERVAL 1 DAY))"
      }
    }
    def epochDaySeries(i: Int): Option[(Int, String)] =
      for {
        unnest <- parseCall(sql, i, "unnest")
        bounds <- dateSeriesBounds(unnest)
      } yield {
        // LPTS may retain epoch arithmetic in a separate projection above UNNEST.
        def days(bound: (String, String)): String = s"datediff(${restore(bound._1)}, ${bound._2})"
        unnest.end -> s"explode(sequence(${days(bounds._1)}, ${days(bounds._2)}, 1))"
      }
    val hasDateBounds = markers.valuesIterator.exists(_.result == DateBound)
    val out = SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      (if (dateSeries) dateSeriesProjection(i).orElse(epochDaySeries(i)) else None)
        .orElse(
          (if (hasDateBounds) parseCall(sql, i, "unnest") else None)
            .flatMap { unnest =>
              if (unnest.args.size != 1) None
              else {
                val arg = unnest.args.head.trim
                parseCall(arg, 0, "sequence")
                  .filter(seq =>
                    seq.end == arg.length && seq.args.size == 3 && seq.args.take(2).forall(dateBound(_).isDefined)
                  )
                  .map { seq =>
                    val nativeStep = normalizeDateGeneratorStep(seq.args(2))
                    val sequence =
                      if (oneDayGeneratorSteps.contains(nativeStep))
                        s"sequence(${seq.args.take(2).map(restore).mkString(", ")}, INTERVAL 1 DAY)"
                      else restore(arg)
                    unnest.end -> s"explode($sequence)"
                  }
              }
            }
        )
        .orElse {
          if (!generatorProjection) None
          else {
            parseCall(sql, i, "unnest")
              .collect { case Call(end, Seq(input)) =>
                end -> s"explode(${restore(input)})"
              }
              .orElse {
                parseCall(sql, i, "struct_pack").flatMap { call =>
                  val field = "(?s)^\\s*(?:`((?:[^`]|``)+)`|([A-Za-z_][A-Za-z_0-9]*))\\s*:=\\s*(.+)$".r
                  val fields = call.args.collect { case field(quoted, bare, value) =>
                    val name = Option(quoted).map(_.replace("``", "`")).getOrElse(bare)
                    val hex  = name.getBytes(StandardCharsets.UTF_8).map(b => f"$b%02x").mkString
                    s"CAST(X'$hex' AS STRING), ${restore(value)}"
                  }
                  if (fields.size == call.args.size) Some(call.end -> s"named_struct(${fields.mkString(", ")})")
                  else None
                }
              }
          }
        }
        .orElse {
          if (hasDateBounds)
            parseCall(sql, i, "cast").flatMap(cast =>
              dateBound(sql.substring(i, cast.end)).map(marker => cast.end -> restore(marker))
            )
          else None
        }
        .orElse(
          parseCall(sql, i, "__openivm_spark_expression")
            .flatMap { call =>
              if (call.args.size < 3) None
              else {
                val idLiteral = call.args.head.trim
                val id =
                  if (idLiteral.length >= 2 && idLiteral.head == '\'' && idLiteral.last == '\'')
                    idLiteral.substring(1, idLiteral.length - 1)
                  else ""
                markers.get(id).flatMap { marker =>
                  val seed = call.args(1).replaceAll("\\s+", "").toUpperCase(java.util.Locale.ROOT)
                  val allowed = marker.result match {
                    case Text      => Set("CAST(NULLASVARCHAR)", "CAST(NULLASSTRING)").contains(seed)
                    case Binary    => Set("ENCODE('')", "''::BLOB", "CAST(''ASBLOB)", "CAST(''ASBINARY)").contains(seed)
                    case Integer   => Set("CAST(NULLASINTEGER)", "CAST(NULLASINT)").contains(seed)
                    case Long      => Set("CAST(NULLASBIGINT)").contains(seed)
                    case Float64   => seed == "CAST(NULLASDOUBLE)"
                    case Boolean   => Set("CAST(NULLASBOOLEAN)").contains(seed)
                    case Timestamp => Set("CAST(NULLASTIMESTAMP)").contains(seed)
                    case DateBound => Set("CAST(NULLASDATE)").contains(seed)
                    case DateValue => Set("CAST(NULLASDATE)").contains(seed)
                    case DecimalNumber(precision, scale) =>
                      Set(s"CAST(NULLASDECIMAL($precision,$scale))", s"CAST(NULLASNUMERIC($precision,$scale))")
                        .contains(seed)
                    case TextArray =>
                      Set(
                        "STRING_SPLIT('OPENIVM_TYPE',',')",
                        "SPLIT('OPENIVM_TYPE',',')",
                        "ARRAY('OPENIVM_TYPE')",
                        "LIST_VALUE('OPENIVM_TYPE')"
                      ).contains(seed)
                    case _: GeneratorArray =>
                      seed.startsWith("ARRAY(") || seed.startsWith("LIST_VALUE(") ||
                      (seed.startsWith("[") && seed.endsWith("]"))
                    case _: Struct =>
                      (seed.startsWith("{") && seed.endsWith("}")) ||
                      seed.startsWith("STRUCT_PACK(") || seed.startsWith("NAMED_STRUCT(")
                  }
                  if (!allowed) None
                  else Some(call.end -> renderMarker(id, call.args.drop(2).map(stripNativeArgumentName)))
                }
              }
            }
        )
        .orElse {
          parseCall(sql, i, "string_split").flatMap { call =>
            if (call.args.size != 2) None
            else
              parsePayload(call.args.head).flatMap { case (id, args) =>
                val marker = markers(id)
                if (marker.result != TextArray || call.args(1).trim != s"'${id}separator'") None
                else Some(call.end -> renderMarker(id, args))
              }
          }
        }
        .orElse {
          parseCall(sql, i, "concat").flatMap { call =>
            parsePayload(sql.substring(i, call.end)).flatMap { case (id, args) =>
              if (markers(id).result == TextArray) None
              else Some(call.end -> renderMarker(id, args))
            }
          }
        }
    }
    if (out.contains(prefix) || out.contains(rowLocalPrefix))
      throw new IllegalStateException("Unresolved Spark expression marker in native SQL")
    out
  }

  /** Requires every marker of an expression Spark evaluates; one in a CTE the definition never reads may be absent. */
  def requireAllSeen(excludePublicationHaving: Boolean = false): Unit = {
    val missing = markers.iterator.collect {
      case (id, marker)
          if !seen.contains(id) && !marker.unread && !(excludePublicationHaving && marker.publicationHaving) =>
        id
    }.toVector
    if (missing.nonEmpty)
      throw new IllegalStateException(s"Native compiler lost ${missing.size} Spark expression marker(s)")
  }

  def resetSeen(): Unit = seen.clear()

  private def renderMarker(id: String, args: Seq[String]): String = {
    val marker = markers(id)
    if (args.size != marker.arity)
      throw new IllegalStateException("Native compiler changed a Spark expression marker's arity")
    seen += id
    marker.render(args.map(arg => restoreStructPacks(restore(arg))))
  }

  private def stripNativeArgumentName(arg: String): String = arg match {
    case SparkExpressionMarker.NativeNamedArgument(value) =>
      if (value.trim.isEmpty) throw new IllegalStateException("Missing Spark expression marker argument value")
      value.trim
    case _ => arg
  }

  private def parsePayload(text: String): Option[(String, Seq[String])] = {
    val trimmed = text.trim
    parseCall(trimmed, 0, "concat").filter(_.end == trimmed.length).flatMap { concat =>
      if (concat.args.size != 2) None
      else {
        val literal = concat.args.head.trim
        val id =
          if (literal.length >= 2 && literal.head == '\'' && literal.last == '\'')
            literal.substring(1, literal.length - 1)
          else ""
        if (!markers.contains(id)) None
        else {
          val cast = concat.args(1).trim
          parseCall(cast, 0, "cast").filter(_.end == cast.length).flatMap { parsed =>
            if (parsed.args.size != 1) None
            else {
              val inner = parsed.args.head.trim
              parseCall(inner, 0, "row").flatMap { row =>
                val suffix = inner.substring(row.end).trim
                if (!suffix.equalsIgnoreCase("AS STRING") && !suffix.equalsIgnoreCase("AS VARCHAR")) None
                else Some(id -> row.args)
              }
            }
          }
        }
      }
    }
  }
}

private[compiler] object SparkExpressionMarker {
  sealed trait ResultType
  case object Text                                           extends ResultType
  case object Float64                                        extends ResultType
  case object Binary                                         extends ResultType
  case object Integer                                        extends ResultType
  case object Long                                           extends ResultType
  case object Boolean                                        extends ResultType
  case object TextArray                                      extends ResultType
  case object Timestamp                                      extends ResultType
  case object DateBound                                      extends ResultType
  case object DateValue                                      extends ResultType
  final case class Struct(seed: String)                      extends ResultType
  final case class GeneratorArray(seed: String)              extends ResultType
  final case class DecimalNumber(precision: Int, scale: Int) extends ResultType

  private final case class Marker(
      arity: Int,
      result: ResultType,
      publicationHaving: Boolean,
      unread: Boolean,
      render: Seq[String] => String
  )
  private final case class Call(end: Int, args: Seq[String])
  private def normalizeDateGeneratorStep(sql: String): String =
    sql.replaceAll("\\s+", "").toLowerCase(java.util.Locale.ROOT)

  private lazy val oneDayGeneratorSteps: Set[String] = {
    val legacy = "`add`(`add`(((0)*INTERVAL 1 MONTH),((1)*INTERVAL 1 DAY)),to_microseconds(CAST(0 AS BIGINT)))"
    val native = "add(add(to_months(0),to_days(1)),to_microseconds(CAST(0 AS BIGINT)))"
    val qualified =
      """"system".main."add"("system".main."add"("system".main.to_months(0),"system".main.to_days(1)),"system".main.to_microseconds(CAST(0 AS BIGINT)))"""
    Seq(
      legacy,
      LptsSparkDialect.translate(legacy),
      LptsSparkDialect.translate(native),
      LptsSparkDialect.translate(native.replace("add(", "\"add\"(")),
      LptsSparkDialect.translate(qualified)
    ).map(normalizeDateGeneratorStep).toSet
  }

  private val NativeNamedArgument =
    """(?s)^\s*(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")+"|`(?:[^`]|``)+`)\s*:=\s*(.*)$""".r

  private def hasStructConstructor(sql: String): Boolean = {
    var found = false
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      if (Seq("struct_pack", "named_struct", "struct", "row").exists(name => parseCall(sql, i, name).isDefined))
        found = true
      None
    }
    found
  }

  private[compiler] def restoreStructPacks(sql: String): String =
    SparkFunctionShimSql.rewriteOutsideProtected(sql, protectBackticks = true) { i =>
      parseCall(sql, i, "struct_pack").map { call =>
        val fields = call.args.flatMap { arg =>
          val field = arg.trim
          val split =
            if (field.startsWith("\"") || field.startsWith("`")) {
              val quote  = field.head
              var pos    = 1
              var closed = false
              while (pos < field.length && !closed) {
                if (field.charAt(pos) == quote) {
                  pos += 1
                  if (pos < field.length && field.charAt(pos) == quote) pos += 1
                  else closed = true
                } else pos += 1
              }
              if (!closed) throw new IllegalStateException("Unterminated struct field name in native SQL")
              pos
            } else {
              val pos = field.indexOf(":=")
              if (pos < 0) throw new IllegalStateException("Missing struct field assignment in native SQL")
              pos
            }
          val identifier = field.substring(0, split).trim
          val tail       = field.substring(split).trim
          if (!tail.startsWith(":="))
            throw new IllegalStateException("Missing struct field assignment in native SQL")
          val name = if (identifier.startsWith("\"") || identifier.startsWith("`")) {
            val quote = identifier.head
            if (identifier.length < 2 || identifier.last != quote)
              throw new IllegalStateException("Invalid struct field name in native SQL")
            identifier.substring(1, identifier.length - 1).replace(s"$quote$quote", quote.toString)
          } else {
            if (identifier.isEmpty || !identifier.forall(c => c.isLetterOrDigit || c == '_' || c == '$'))
              throw new IllegalStateException("Invalid struct field name in native SQL")
            identifier
          }
          val value = tail.substring(2).trim
          if (value.isEmpty) throw new IllegalStateException("Missing struct field value in native SQL")
          val hex = name.getBytes(StandardCharsets.UTF_8).map(b => f"${b & 0xff}%02x").mkString
          Seq(s"CAST(X'$hex' AS STRING)", restoreStructPacks(value))
        }
        call.end -> s"named_struct(${fields.mkString(", ")})"
      }
    }

  /** Parses one function call without interpreting quoted SQL or comments. */
  private def parseCall(sql: String, start: Int, name: String): Option[Call] = {
    if (start > 0 && (sql.charAt(start - 1).isLetterOrDigit || sql.charAt(start - 1) == '_')) return None
    val nameEnd = start + name.length
    if (nameEnd > sql.length || !sql.regionMatches(true, start, name, 0, name.length)) return None
    var i = nameEnd
    while (i < sql.length && sql.charAt(i).isWhitespace) i += 1
    if (i >= sql.length || sql.charAt(i) != '(') return None
    i += 1
    var argStart = i
    var depth    = 1
    var brackets = 0
    var braces   = 0
    val args     = mutable.ArrayBuffer.empty[String]
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (c == '\'' || c == '"' || c == '`') {
        val quote = c
        i += 1
        var closed = false
        while (i < sql.length && !closed) {
          if (sql.charAt(i) == quote) {
            i += 1
            if (i < sql.length && sql.charAt(i) == quote) i += 1
            else closed = true
          } else i += 1
        }
        if (!closed) return None
      } else if (i + 1 < sql.length && sql.startsWith("--", i)) {
        i = sql.indexOf('\n', i + 2) match {
          case -1  => sql.length
          case end => end + 1
        }
      } else if (i + 1 < sql.length && sql.startsWith("/*", i)) {
        val end = sql.indexOf("*/", i + 2)
        if (end < 0) return None
        i = end + 2
      } else {
        c match {
          case '(' => depth += 1
          case ')' =>
            depth -= 1
            if (depth == 0) {
              val arg = sql.substring(argStart, i).trim
              if (arg.nonEmpty || args.nonEmpty) args += arg
              return Some(Call(i + 1, args.toSeq))
            }
          case '[' => brackets += 1
          case ']' => brackets -= 1
          case '{' => braces += 1
          case '}' => braces -= 1
          case ',' if depth == 1 && brackets == 0 && braces == 0 =>
            args += sql.substring(argStart, i).trim
            argStart = i + 1
          case _ =>
        }
        i += 1
      }
    }
    None
  }
}
