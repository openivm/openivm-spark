package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, Column, DataFrame}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionInfo, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.functions.{col, map_entries, sort_array, struct, transform, udf, when}
import org.apache.spark.sql.types.{ArrayType, DataType, DoubleType, FloatType, LongType, MapType, StructType}

/** Spark groups the signs of zero and all NaN payloads together. Keep raw bits until a
  * downstream projection can observe the original value, including inside arrays and structs.
  */
private[spark] object FloatingPointBits {
  val FunctionName = "openivm_raw_float_bits"

  private case class RawBits(child: Expression) extends UnaryExpression with CodegenFallback {
    override def dataType: DataType = LongType
    override def prettyName: String = FunctionName
    override protected def nullSafeEval(input: Any): Any =
      if (child.dataType == DoubleType) java.lang.Double.doubleToRawLongBits(input.asInstanceOf[Double])
      else java.lang.Float.floatToRawIntBits(input.asInstanceOf[Float]).toLong
    override protected def withNewChildInternal(next: Expression): Expression = copy(child = next)
  }

  def input(e: Expression): Option[Expression] = e match {
    case RawBits(value) => Some(value)
    case _              => None
  }

  val Function: (FunctionIdentifier, ExpressionInfo, Seq[Expression] => Expression) =
    (
      FunctionIdentifier(FunctionName),
      new ExpressionInfo(getClass.getName.stripSuffix("$"), FunctionName),
      {
        case Seq(e) if e.dataType == FloatType || e.dataType == DoubleType => RawBits(e)
        case _ =>
          throw new AnalysisException(
            "_LEGACY_ERROR_TEMP_2273",
            Map("message" -> s"$FunctionName expects FLOAT or DOUBLE")
          )
      }
    )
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

  /** Rows that a set operation compares exactly as the originals. Spark rejects maps at any depth,
    * so each map becomes its entries ordered by encoded key: NULL and empty maps stay distinct.
    */
  def comparable(rows: DataFrame): DataFrame =
    rows.select(rows.schema.fields.toIndexedSeq.map { field =>
      val value = col(s"`${field.name.replace("`", "``")}`")
      if (needsKey(field.dataType)) key(value, field.dataType).as(field.name) else value
    }: _*)

  /** `value`, of `dataType`, as [[comparable]] compares it. */
  def comparable(value: Column, dataType: DataType): Column =
    if (needsKey(dataType)) key(value, dataType) else value

  private def needsKey(dataType: DataType): Boolean = dataType match {
    case DoubleType | FloatType | _: MapType => true
    case ArrayType(element, _)               => needsKey(element)
    case schema: StructType                  => schema.fields.exists(f => needsKey(f.dataType))
    case _                                   => false
  }

  private def key(value: Column, original: DataType): Column = original match {
    case DoubleType => doubleBits(value)
    case FloatType  => floatBits(value)
    case MapType(k, v, _) =>
      sort_array(
        transform(
          map_entries(value),
          entry => struct(key(entry.getField("key"), k).as("key"), key(entry.getField("value"), v).as("value"))
        )
      )
    case ArrayType(element, _) if needsKey(element) => transform(value, item => key(item, element))
    case schema: StructType if needsKey(schema) =>
      val children = schema.fields.toIndexedSeq.zip(fields(value, schema)).map { case (f, field) =>
        key(field, f.dataType).as(f.name)
      }
      when(value.isNotNull, struct(children: _*))
    case _ => value
  }

  private def containsFloat(dataType: DataType): Boolean = dataType match {
    case DoubleType | FloatType => true
    case ArrayType(element, _)  => containsFloat(element)
    case schema: StructType     => schema.fields.exists(f => containsFloat(f.dataType))
    case _                      => false
  }

  /** Each field of `value`, a struct of `schema`. A struct whose field names repeat, as STRUCT(*) over a join does,
    * is read by position: a field name would be ambiguous (#482).
    */
  private def fields(value: Column, schema: StructType): IndexedSeq[Column] = {
    val names = schema.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT))
    if (names.distinct.length == names.length) schema.fieldNames.toIndexedSeq.map(value.getField)
    else {
      val positional = StructType(schema.fields.zipWithIndex.map { case (field, i) => field.copy(name = s"_$i") })
      val renamed    = value.cast(positional)
      schema.fields.indices.map(i => renamed.getField(s"_$i"))
    }
  }

  private def convert(value: Column, original: DataType, encode: Boolean): Column = original match {
    case DoubleType => if (encode) doubleBits(value) else asDouble(value)
    case FloatType  => if (encode) floatBits(value) else asFloat(value)
    case ArrayType(element, _) if containsFloat(element) =>
      transform(value, item => convert(item, element, encode))
    case schema: StructType if containsFloat(schema) =>
      val children = schema.fields.toIndexedSeq.zip(fields(value, schema)).map { case (field, child) =>
        convert(child, field.dataType, encode).as(field.name, field.metadata)
      }
      // A null struct is not a present struct with all-null fields.
      when(value.isNotNull, struct(children: _*))
    case _ => value
  }
}
