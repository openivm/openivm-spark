package org.apache.spark.sql.delta.openivm

import org.apache.spark.sql.delta.DeltaOptions
import org.apache.spark.sql.delta.util.PartitionUtils
import org.apache.spark.sql.types.StructType

/** Narrow package bridge for Delta's option map and partition validation. */
object DeltaOptionsAccess {

  def validatePartitions(schema: StructType, columns: Seq[String]): Unit =
    PartitionUtils.validatePartitionColumn(schema, columns, false)

  def rawOptions(options: DeltaOptions): Map[String, String] = options.options.originalMap
}
