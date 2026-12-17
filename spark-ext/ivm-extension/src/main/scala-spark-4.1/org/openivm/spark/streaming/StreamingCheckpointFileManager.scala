package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener.QueryStartedEvent
import org.apache.spark.sql.openivm.StreamingDatasetAccess

private[streaming] object StreamingCheckpointFileManager {
  type CancellableOutputStream = CheckpointFileManager.CancellableFSDataOutputStream

  def onStart(spark: SparkSession, event: QueryStartedEvent, target: StreamingTableTarget): Unit =
    if (spark.sparkContext.isLocal) {
      // Spark starts the microbatch engine only after this synchronous listener returns.
      Option(spark.streams.get(event.id))
        .filter(_.runId == event.runId)
        .flatMap(StreamingDatasetAccess.streamSession)
        .filterNot(_ eq spark)
        .foreach { session =>
          LocalCheckpointFileManager.install(session, new Path(target.checkpointLocation))
        }
    }

  def create(path: Path, hadoopConf: Configuration): CheckpointFileManager =
    CheckpointFileManager.create(path, hadoopConf)
}
