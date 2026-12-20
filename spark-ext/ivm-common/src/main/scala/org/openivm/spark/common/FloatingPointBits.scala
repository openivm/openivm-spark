package org.openivm.spark.common

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{col, struct, transform, udf, when}
import org.apache.spark.sql.types.{ArrayType, DataType, DoubleType, FloatType, StructType}

/** Spark groups the signs of zero and all NaN payloads together. Keep raw bits until a
  * downstream projection can observe the original value, including inside arrays and structs.
  */
private[spark] object FloatingPointBits {
  val doubleBits = udf((value: java.lang.Double) =>
    if (value == null) null else java.lang.Long.valueOf(java.lang.Double.doubleToRawLongBits(value))
  )
  val floatBits = udf((value: java.lang.Float) =>
    if (value == null) null else java.lang.Integer.valueOf(java.lang.Float.floatToRawIntBits(value))
  )
  private val asDouble = udf((value: java.lang.Long) =>
    if (value == null) null else java.lang.Double.valueOf(java.lang.Double.longBitsToDouble(value))
  )
  private val asFloat = udf((value: java.lang.Integer) =>
    if (value == null) null else java.lang.Float.valueOf(java.lang.Float.intBitsToFloat(value))
  )

  def groupingKey(value: Column, dataType: DataType): Column = convert(value, dataType, encode = true)

  def exceptAll(left: DataFrame, right: DataFrame): DataFrame = {
    val schema = left.schema
    if (!containsFloat(schema)) left.exceptAll(right)
    else {
      def project(rows: DataFrame, encode: Boolean): DataFrame = {
        val columns = schema.fields.toIndexedSeq.map { field =>
          val value = col(s"`${field.name.replace("`", "``")}`")
          if (containsFloat(field.dataType))
            convert(value, field.dataType, encode).as(field.name, field.metadata)
          else value
        }
        rows.select(columns: _*)
      }
      val difference = project(left, encode = true).exceptAll(project(right, encode = true))
      project(difference, encode = false)
    }
  }

  private def containsFloat(dataType: DataType): Boolean = dataType match {
    case DoubleType | FloatType => true
    case ArrayType(element, _)  => containsFloat(element)
    case schema: StructType     => schema.fields.exists(f => containsFloat(f.dataType))
    case _                      => false
  }

  private def convert(value: Column, original: DataType, encode: Boolean): Column = original match {
    case DoubleType => if (encode) doubleBits(value) else asDouble(value)
    case FloatType  => if (encode) floatBits(value) else asFloat(value)
    case ArrayType(element, _) if containsFloat(element) =>
      transform(value, item => convert(item, element, encode))
    case schema: StructType if containsFloat(schema) =>
      val children = schema.fields.toIndexedSeq.map { field =>
        convert(value.getField(field.name), field.dataType, encode).as(field.name, field.metadata)
      }
      // A null struct is not a present struct with all-null fields.
      when(value.isNotNull, struct(children: _*))
    case _ => value
  }
}
