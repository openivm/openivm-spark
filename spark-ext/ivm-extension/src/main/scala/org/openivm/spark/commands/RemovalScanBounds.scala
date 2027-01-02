package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.{DeltaColumnMapping, Snapshot, TypeWidening}
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.apache.spark.sql.functions.{count, expr, lit, max, min}
import org.apache.spark.sql.types._
import org.openivm.spark.common.{SnapshotFacts, SparkRefreshRewriter}

private[commands] object RemovalScanBounds {
  import DistinctPresence.quote

  private val MaxPartitionTuples = 32

  // Validate the SQL as resolved in the caller's session, including custom functions and nulls.
  def includesAll(keys: DataFrame, predicate: String): Boolean =
    keys.where(s"NOT (($predicate) <=> true)").isEmpty

  /** A necessary condition only. `keys` must contain every signed image the caller is replacing. */
  def predicate(
      keys: DataFrame,
      head: Snapshot,
      allowStringPartitions: Boolean = true,
      timestampRanges: Boolean = false
  ): Option[String] = {
    // Bounds and partition values may describe an older physical type.
    if (SnapshotFacts.files(head) <= 1 || TypeWidening.isSupported(head.protocol)) return None
    val types = keys.schema.fields.map(f => f.name -> f.dataType).toMap
    val eligible = head.schema.fields.toSeq.filter { field =>
      types.get(field.name).contains(field.dataType) && CharVarcharUtils.getRawType(field.metadata).isEmpty
    }
    val byName    = eligible.map(f => f.name -> f).toMap
    val partition = head.metadata.partitionColumns.flatMap(byName.get)
    val tupleFields = partition
      .filter(f =>
        ordered(f.dataType) || f.dataType == BooleanType || (allowStringPartitions && f.dataType == StringType)
      )
      .take(8)
    partitionTuples(keys, tupleFields)
      .orElse {
        val indexed = head.statsSchema.fields
          .collectFirst { case StructField("minValues", schema: StructType, _, _) =>
            schema.fieldNames.toSet
          }
          .getOrElse(Set.empty[String])
        val clustered = ClusteredTableUtils
          .getClusteringColumnsOptional(head)
          .toSeq
          .flatten
          .collect { case c if c.physicalName.size == 1 => c.physicalName.head }
          .toSet
        val data = eligible
          .filter(f => indexed(DeltaColumnMapping.getPhysicalName(f)))
          .sortBy(f => !clustered(DeltaColumnMapping.getPhysicalName(f)))
        ranges(
          keys,
          (partition ++ data).distinct
            .filter(f => ordered(f.dataType) || (timestampRanges && f.dataType == TimestampType))
            .take(3)
        )
      }
  }

  private def ordered(dataType: DataType): Boolean = dataType match {
    case ByteType | ShortType | IntegerType | LongType | DateType => true
    case _                                                        => false
  }

  private def transport(field: StructField): String = field.dataType match {
    case DateType      => s"unix_date(${quote(field.name)})"
    case TimestampType => s"unix_micros(${quote(field.name)})"
    case StringType    => s"CAST(${quote(field.name)} AS BINARY)"
    case _             => quote(field.name)
  }

  private def literal(value: Any, field: StructField): String = field.dataType match {
    case DateType      => s"date_from_unix_date($value)"
    case TimestampType => s"timestamp_micros(CAST('$value' AS BIGINT))"
    case _             => Literal.create(value, field.dataType).sql
  }

  private def partitionTuples(keys: DataFrame, fields: Seq[StructField]): Option[String] = {
    if (fields.isEmpty) return None
    // Never collect unbounded partition strings. Delta can normalize an empty partition string to NULL.
    val inputs = fields.map { f =>
      val value = transport(f)
      if (f.dataType == StringType)
        s"CASE WHEN length($value) BETWEEN 1 AND 256 THEN $value " +
          s"WHEN $value IS NOT NULL THEN X'' END"
      else value
    }
    val rows = keys.selectExpr(inputs: _*).distinct().limit(MaxPartitionTuples + 1).collect()
    if (rows.isEmpty || rows.length > MaxPartitionTuples) return None
    val tuples = rows.map { row =>
      fields.zipWithIndex
        .map { case (field, i) =>
          val target = quote(field.name)
          if (row.isNullAt(i)) s"$target IS NULL"
          else {
            val value = if (field.dataType == StringType) {
              val bytes = row.getAs[Array[Byte]](i)
              if (bytes.isEmpty) return None
              SparkRefreshRewriter.stringTargetKeyLiteral(bytes).getOrElse(return None)
            } else literal(row.get(i), field)
            s"$target = $value"
          }
        }
        .mkString("(", " AND ", ")")
    }.sorted
    Some(tuples.mkString("(", " OR ", ")")).filter(_.length <= 32768)
  }

  private def ranges(keys: DataFrame, fields: Seq[StructField]): Option[String] = {
    if (fields.isEmpty) return None
    val values = fields.flatMap { field =>
      val value = expr(transport(field))
      Seq(min(value), max(value), count(value))
    }
    val stats = keys.agg(count(lit(1)), values: _*).head()
    val total = stats.getLong(0)
    if (total == 0) return None
    val predicates = fields.zipWithIndex.map { case (field, index) =>
      val i       = index * 3 + 1
      val target  = quote(field.name)
      val nonNull = stats.getLong(i + 2)
      if (nonNull == 0) s"$target IS NULL"
      else {
        val low   = literal(stats.get(i), field)
        val high  = literal(stats.get(i + 1), field)
        val range = if (low == high) s"$target = $low" else s"($target >= $low AND $target <= $high)"
        if (nonNull == total) range else s"($range OR $target IS NULL)"
      }
    }
    Some(predicates.mkString("(", " AND ", ")"))
  }
}
