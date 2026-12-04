package org.openivm.spark.commands

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.types._

private[commands] object CdfNetChangeGrouping {
  private val doubleBits = udf((value: java.lang.Double) =>
    if (value == null) null else java.lang.Long.valueOf(java.lang.Double.doubleToRawLongBits(value))
  )
  private val floatBits = udf((value: java.lang.Float) =>
    if (value == null) null else java.lang.Integer.valueOf(java.lang.Float.floatToRawIntBits(value))
  )

  def lossless(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | BinaryType | DateType | TimestampType |
        TimestampNTZType =>
      true
    case _: DecimalType => true
    case other          => other == StringType
  }

  def supports(dataType: DataType): Boolean =
    dataType == DoubleType || dataType == FloatType || lossless(dataType)

  def key(field: StructField): Column = {
    val value = col("`" + field.name.replace("`", "``") + "`")
    // Spark's floating-point grouping normalizes signed zero and NaN payloads.
    // The net-zero shortcut needs the original bits, including NULLs as NULLs.
    field.dataType match {
      case DoubleType => doubleBits(value)
      case FloatType  => floatBits(value)
      case _          => value
    }
  }
}
