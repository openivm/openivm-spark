package org.openivm.spark.common

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.openivm.{DeltaPathReader, DeltaPathWriter}

/** Reads and writes of a Delta table by path that do not look its provider up.
  *
  * `spark.read.format("delta").load` and `DataFrameWriter.save` each find the provider of "delta" twice, and each
  * lookup loads every registered source from the class path. On a runtime with many jars the two lookups cost more
  * driver time than a small read or write itself. Spark ends both at the provider's `createRelation`, which these
  * call with the options Spark would pass: the read is the relation Spark would scan, and the write runs as the
  * command Spark would run.
  */
object DeltaPaths {

  /** `spark.read.format("delta")`. */
  def reader(spark: SparkSession): DeltaPathReader = new DeltaPathReader(spark)

  /** `rows.write.format("delta")`. */
  def writer(rows: DataFrame): DeltaPathWriter = new DeltaPathWriter(rows)
}
