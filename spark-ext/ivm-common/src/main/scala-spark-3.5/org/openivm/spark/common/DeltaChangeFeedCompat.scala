package org.openivm.spark.common

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.actions.Action
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.types.StructType

/** Delta 3.2's change-feed relation reads the persisted snapshot schema. */
private[common] object DeltaChangeFeedCompat {
  def readSchema(spark: SparkSession, snapshot: Snapshot): StructType = snapshot.metadata.schema

  /** The change rows that `changes`, the commits from `start` through `end`, hold, as `CDCReader.changesToBatchDF` reads
    * them.
    */
  def changesToDF(
      spark: SparkSession,
      schema: Snapshot,
      start: Long,
      end: Long,
      changes: Iterator[(Long, Seq[Action])],
      startState: Option[Snapshot]
  ): DataFrame =
    CDCReader
      .changesToDF(
        schema,
        start,
        end,
        changes,
        spark,
        startVersionSnapshot = startState
      )
      .fileChangeDf
}
