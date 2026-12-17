package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.execution.streaming.CheckpointFileManager
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener.QueryStartedEvent

private[streaming] object StreamingCheckpointFileManager {
  type CancellableOutputStream = CheckpointFileManager.CancellableFSDataOutputStream

  // Spark 3.5 does not expose an isolated stream session here.
  def onStart(spark: SparkSession, event: QueryStartedEvent, target: StreamingTableTarget): Unit = ()

  def create(path: Path, hadoopConf: Configuration): CheckpointFileManager =
    CheckpointFileManager.create(path, hadoopConf)
}
