package org.openivm.spark.optimizer

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, StandardCharsets}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.delta.{DeltaColumnMapping, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.{coalesce, col, from_json, instr, lit, max, substring}
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}

import scala.util.control.NonFatal

/** What a Delta table version's file statistics can misplace when text is compared with one of its columns (#562).
  *
  * Delta records a file's lowest and highest value of a column through a Java string, so bytes that aren't valid
  * UTF-8 become U+FFFD there. Such a bound can sort on the wrong side of a valid non-ASCII value, and data skipping
  * then drops a file that holds rows the value matches. An ASCII value sorts the same against either bound.
  */
private[spark] object TextStatistics {

  /** Whether some file records U+FFFD in its lowest value, in the prefix of its highest value that Delta compares,
    * or anywhere in its highest value, where Delta 3.2 also ends a truncated bound with U+FFFD.
    */
  final case class Suspicion(lowest: Boolean, highestPrefix: Boolean, highest: Boolean) {
    def misplaces(value: Array[Byte]): Boolean = lowest || highestPrefix || highest && supplementary(value)
  }

  val Unknown: Suspicion  = Suspicion(lowest = true, highestPrefix = true, highest = true)
  private val Replacement = "\uFFFD"
  private val Capacity    = 1024

  /** Statistics probes run so far; each table version is probed once per column. */
  private[spark] val probes = new AtomicLong()

  private val known =
    new java.util.LinkedHashMap[(String, String, Long, Seq[String]), Suspicion](64, 0.75f, true) {
      override def removeEldestEntry(
          eldest: java.util.Map.Entry[(String, String, Long, Seq[String]), Suspicion]
      ): Boolean = size() > Capacity
    }

  def ascii(value: Array[Byte]): Boolean = value.forall(_ >= 0)

  def validUtf8(value: Array[Byte]): Boolean =
    try {
      StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value))
      true
    } catch { case _: CharacterCodingException => false }

  // A character beyond U+FFFF has a UTF-8 lead byte above U+FFFD's.
  private def supplementary(value: Array[Byte]): Boolean = value.exists(b => (b & 0xf8) == 0xf0)

  /** The path of `column` (a column and its nested field names) as `snapshot`'s statistics name it. */
  def physicalPath(snapshot: Snapshot, column: Seq[String]): Option[Seq[String]] = {
    def walk(schema: StructType, names: Seq[String]): Option[Seq[String]] =
      schema.fields.find(_.name.equalsIgnoreCase(names.head)).flatMap { field =>
        val physical = DeltaColumnMapping.getPhysicalName(field)
        (field.dataType, names.tail) match {
          case (_, rest) if rest.isEmpty  => Some(Seq(physical))
          case (nested: StructType, rest) => walk(nested, rest).map(physical +: _)
          case _                          => None
        }
      }
    if (column.isEmpty) None else walk(snapshot.metadata.schema, column)
  }

  def of(spark: SparkSession, snapshot: Snapshot, path: Seq[String]): Suspicion = {
    val key = (snapshot.deltaLog.dataPath.toString, snapshot.metadata.id, snapshot.version, path)
    known.synchronized(Option(known.get(key))).getOrElse {
      val found = probe(spark, snapshot, path)
      known.synchronized(known.put(key, found))
      found
    }
  }

  /** Whether a write may let Delta skip `snapshot`'s files by `column` compared with each of `values`: always for
    * ASCII values, and for other valid UTF-8 values unless the statistics could misplace one.
    */
  def pushable(spark: SparkSession, snapshot: Snapshot, column: String, values: Seq[Array[Byte]]): Boolean = {
    val risky = values.filterNot(ascii)
    risky.isEmpty || risky.forall(validUtf8) && physicalPath(snapshot, Seq(column)).exists { path =>
      val suspicion = of(spark, snapshot, path)
      risky.forall(value => !suspicion.misplaces(value))
    }
  }

  private def probe(spark: SparkSession, snapshot: Snapshot, path: Seq[String]): Suspicion =
    try {
      probes.incrementAndGet()
      def nest(names: Seq[String]): DataType =
        if (names.isEmpty) StringType else StructType(Seq(StructField(names.head, nest(names.tail))))
      val bounds = StructType(Seq(StructField("minValues", nest(path)), StructField("maxValues", nest(path))))
      val stats  = from_json(col("stats"), bounds)
      def bound(side: String): Column = path.foldLeft(stats.getField(side))(_.getField(_))
      def holds(text: Column): Column = max(coalesce(instr(text, Replacement) > 0, lit(false)))
      val prefix                      = spark.sessionState.conf.getConf(DeltaSQLConf.DATA_SKIPPING_STRING_PREFIX_LENGTH)
      val found = snapshot.allFiles
        .toDF()
        .agg(
          holds(bound("minValues")),
          holds(substring(bound("maxValues"), 1, prefix)),
          holds(bound("maxValues"))
        )
        .head()
      def flag(i: Int): Boolean = !found.isNullAt(i) && found.getBoolean(i)
      Suspicion(flag(0), flag(1), flag(2))
    } catch { case NonFatal(_) => Unknown }
}
