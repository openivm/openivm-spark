package org.apache.spark.sql.delta

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.stats.AutoCompactPartitionStats

object ColdAutoCompactStats {
  def reset(spark: SparkSession): Unit = AutoCompactPartitionStats.instance(spark).resetTestOnly()
}
