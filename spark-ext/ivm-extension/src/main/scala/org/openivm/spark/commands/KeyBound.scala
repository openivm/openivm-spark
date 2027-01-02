package org.openivm.spark.commands

import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  And,
  EqualTo,
  Expression,
  GreaterThanOrEqual,
  IsNull,
  LessThanOrEqual,
  Literal,
  Or
}
import org.apache.spark.sql.functions.{col, count, expr, max, min, when}
import org.apache.spark.sql.types._

/** The values a set of keys holds in one column: closed ranges, one per day where they fall on few days, and whether a
  * key holds NULL. A refresh matches stored rows to its keys by value, so every stored row of these keys lies within
  * them, and a table ordered by the column keeps the other rows in files Delta skips.
  */
private[commands] final case class KeyBound(
    column: String,
    dataType: DataType,
    ranges: Seq[(Any, Any)],
    nulls: Boolean
) {

  /** True for every value a key holds in the column, NULL included where a key holds NULL. */
  def expression(term: Expression): Expression =
    (ranges.map { case (lo, hi) =>
      if (lo == hi) EqualTo(term, Literal(lo, dataType)): Expression
      else And(GreaterThanOrEqual(term, Literal(lo, dataType)), LessThanOrEqual(term, Literal(hi, dataType)))
    } ++ (if (nulls) Seq(IsNull(term)) else Nil)).reduce(Or(_, _))

  /** The same test in SQL. Its literals need no folding, so a MERGE skips files by them as a scan does. */
  def sql(reference: String): String =
    (ranges.map { case (lo, hi) =>
      val (l, h) = (KeyBound.literal(lo, dataType), KeyBound.literal(hi, dataType))
      if (lo == hi) s"$reference = $l" else s"($reference >= $l AND $reference <= $h)"
    } ++ (if (nulls) Seq(s"$reference IS NULL") else Nil)).mkString("(", " OR ", ")")
}

private[commands] object KeyBound {

  /** Past this many days the keys' values are one range. */
  val MaxRanges = 256

  private val DayMicros = 86400000000L
  private val Micros    = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)

  /** Whether equal values of the type are the same value, and SQL can spell each one exactly. */
  def supported(dataType: DataType): Boolean = dataType match {
    case TimestampType | DateType | ByteType | ShortType | IntegerType | LongType => true
    case _                                                                        => false
  }

  /** The bounds of `keys` in those of `columns` it holds with a supported type. A column whose values SQL can't spell,
    * or whose spelled bound a key falls outside, has none.
    */
  def of(keys: DataFrame, columns: Seq[String]): Seq[KeyBound] = {
    val resolve = keys.sparkSession.sessionState.conf.resolver
    columns
      .flatMap(c => keys.schema.fields.find(f => resolve(f.name, c)))
      .distinct
      .filter(f => supported(f.dataType))
      .flatMap(bound(keys, _))
  }

  private def bound(keys: DataFrame, field: StructField): Option[KeyBound] = {
    val name = DistinctPresence.quote(field.name)
    // Values travel as epoch microseconds or days, never as objects formatted in a zone.
    val value = field.dataType match {
      case TimestampType => expr(s"unix_micros($name)")
      case DateType      => expr(s"unix_date($name)")
      case _             => col(name)
    }
    val day = field.dataType match {
      case TimestampType => expr(s"unix_micros($name) div $DayMicros")
      case _             => value
    }
    def long(v: Any): Long = v.asInstanceOf[Number].longValue()
    val groups = keys
      .groupBy(day.as("day"))
      .agg(min(value).as("lo"), max(value).as("hi"))
      .select("lo", "hi")
      .limit(MaxRanges + 2)
      .collect()
    val (ranges, nulls) =
      if (groups.length <= MaxRanges + 1)
        groups.filterNot(_.isNullAt(0)).map(r => r.get(0) -> r.get(1)).sortBy(r => long(r._1)).toSeq ->
          groups.exists(_.isNullAt(0))
      else {
        val all = keys.agg(min(value), max(value), count(when(col(name).isNull, 1))).head()
        Seq(all.get(0) -> all.get(1)) -> (all.getLong(2) > 0L)
      }
    if (ranges.isEmpty && !nulls) return None
    if (!ranges.forall { case (lo, hi) => spelled(lo, field.dataType) && spelled(hi, field.dataType) }) return None
    val bound = KeyBound(field.name, field.dataType, ranges, nulls)
    // Files are skipped by the SQL spelling. Keep a bound only where every key satisfies that spelling.
    if (keys.where(s"NOT coalesce(${bound.sql(name)}, false)").isEmpty) Some(bound) else None
  }

  private def spelled(value: Any, dataType: DataType): Boolean = (value, dataType) match {
    case (micros: Long, TimestampType) =>
      years(Instant.EPOCH.plus(micros, ChronoUnit.MICROS).atOffset(ZoneOffset.UTC).getYear)
    case (days: Int, DateType) => years(LocalDate.ofEpochDay(days.toLong).getYear)
    case (_: Byte, ByteType) | (_: Short, ShortType) | (_: Int, IntegerType) | (_: Long, LongType) => true
    case _                                                                                         => false
  }

  private def years(year: Int): Boolean = year >= 1 && year <= 9999

  private def literal(value: Any, dataType: DataType): String = (value, dataType) match {
    case (micros: Long, TimestampType) =>
      s"TIMESTAMP '${Micros.format(Instant.EPOCH.plus(micros, ChronoUnit.MICROS))}Z'"
    case (days: Int, DateType) => s"DATE '${LocalDate.ofEpochDay(days.toLong)}'"
    case (n: Byte, ByteType)   => s"${n}Y"
    case (n: Short, ShortType) => s"${n}S"
    case (n: Long, LongType)   => s"${n}L"
    case (n, _)                => n.toString
  }
}
