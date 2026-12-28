package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.StructType

/** Delta 3.2's change-feed relation reads the persisted snapshot schema. */
private[common] object DeltaChangeFeedCompat {
  def readSchema(spark: SparkSession, snapshot: Snapshot): StructType = snapshot.metadata.schema
}
