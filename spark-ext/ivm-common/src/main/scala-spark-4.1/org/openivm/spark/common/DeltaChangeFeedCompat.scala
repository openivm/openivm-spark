package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaTableUtils, Snapshot}
import org.apache.spark.sql.types.StructType

/** Delta 4.2's change-feed relation hides internal writer and Delta field metadata. */
private[common] object DeltaChangeFeedCompat {
  def readSchema(spark: SparkSession, snapshot: Snapshot): StructType =
    DeltaTableUtils.removeInternalDeltaMetadata(
      spark,
      DeltaTableUtils.removeInternalWriterMetadata(spark, snapshot.metadata.schema)
    )
}
