package org.openivm.spark.common

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaLog, DeltaTableUtils, Snapshot}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.types.StructType

/** Delta 3.2 forms of the Delta log history reads. */
private[spark] object DeltaHistoryCompat {

  /** The schema a catalog read of `snapshot` binds, derived as DeltaTableV2 derives it. */
  def readSchema(spark: SparkSession, snapshot: Snapshot): StructType =
    DeltaColumnMapping.dropColumnMappingMetadata(DeltaTableUtils.removeInternalMetadata(spark, snapshot.schema))

  /** The version of the last commit at or before `timestamp`. */
  def versionAt(log: DeltaLog, timestamp: Timestamp): Long =
    log.history.getActiveCommitAtTime(timestamp, true, false).version

  /** The `_commit_timestamp` Delta 3.2's change-feed reader gives `version`: the time of its commit file, kept
    * increasing over the commits before it. This reader ignores an in-commit timestamp.
    */
  def changeFeedTimestamp(spark: SparkSession, log: DeltaLog, version: Long, inCommit: Option[Long]): Timestamp =
    CDCReader.getTimestampsByVersion(log, version, version, spark).get(version).orNull
}
