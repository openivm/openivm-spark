package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, instr, lit, max, struct, to_json, when}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StringType, StructType}
import org.openivm.spark.common.DeltaSourceChanges

/** Change rows read again byte for byte where Delta's change feed lost bytes of their text (#562).
  *
  * Delta's change-data reader yields Java rows, so text that isn't valid UTF-8 arrives as U+FFFD, and a key, bound or
  * hash taken from such a row names other rows. Every lost byte leaves a U+FFFD behind, so a batch whose text holds
  * none lost nothing and is used as read.
  */
private[commands] object ExactChanges {
  private val Replacement = "\uFFFD"

  private def text(dataType: DataType): Boolean = dataType match {
    case _: StringType      => true
    case nested: StructType => nested.fields.exists(field => text(field.dataType))
    case array: ArrayType   => text(array.elementType)
    case map: MapType       => text(map.keyType) || text(map.valueType)
    case _                  => false
  }

  /** Whether some text of `rows`, nested text included, holds U+FFFD as their readers get it. Delta 4.2's change-feed
    * relation applies a filter to its rows before it decodes their text, so no filter there meets that U+FFFD: the
    * check projects each row and aggregates the result.
    */
  def replaced(rows: DataFrame): Boolean = {
    val holds = rows.schema.fields.toSeq.filter(field => text(field.dataType)).map { field =>
      val column = col(s"`${field.name.replace("`", "``")}`")
      instr(
        field.dataType match {
          case _: StringType => column
          case _             => to_json(struct(column))
        },
        Replacement
      ) > 0
    }
    holds.nonEmpty && {
      val seen = rows.select(max(when(holds.reduce(_ || _), lit(1)).otherwise(lit(0)))).head()
      !seen.isNullAt(0) && seen.getInt(0) == 1
    }
  }

  /** Whether a clocked batch read through Delta's change feed must be read again byte for byte. A log input already
    * keeps its bytes, and the byte-exact reader needs strict file reads.
    */
  def rereads(spark: SparkSession, logInput: Boolean, rows: DataFrame): Boolean = {
    val conf = spark.sessionState.conf
    !logInput && !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles && replaced(rows)
  }

  /** `changes` as Delta's change feed reads them, or byte for byte where that turned some of their text into U+FFFD. */
  def read(spark: SparkSession, changes: DeltaSourceChanges.Plan): DataFrame = {
    val rows = changes.read(spark)
    if (replaced(rows)) changes.read(spark, byteExact = true) else rows
  }
}
