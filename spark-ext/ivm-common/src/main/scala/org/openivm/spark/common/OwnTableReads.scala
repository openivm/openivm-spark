package org.openivm.spark.common

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess

/** Reads of the Delta tables OpenIVM writes. To resolve a format's name Spark reads the registration of every data
  * source on the class path again, and Java verifies the signatures of signed JARs each time, which takes longer than
  * the rest of the read. A source is read by `spark.read` only: a managed service can decide there how its rows may be
  * read.
  */
private[spark] object OwnTableReads {

  /** `spark.read.format("delta").options(options).load(path)`, as Spark makes it once it has found the format. */
  def load(spark: SparkSession, path: String, options: (String, String)*): DataFrame =
    StreamingDatasetAccess.ofRows(
      spark,
      LogicalRelation(new DeltaDataSource().createRelation(spark.sqlContext, options.toMap + ("path" -> path)))
    )

  /** [[load]] of version `version`, where a missing or corrupt file fails the read. */
  def at(spark: SparkSession, path: String, version: Long): DataFrame =
    load(
      spark,
      path,
      "ignoreMissingFiles" -> "false",
      "ignoreCorruptFiles" -> "false",
      "versionAsOf"        -> version.toString
    )
}
