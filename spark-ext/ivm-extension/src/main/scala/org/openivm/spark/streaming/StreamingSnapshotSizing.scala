package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.datasources.DataSource
import org.apache.spark.sql.execution.streaming.Source
import org.apache.spark.sql.openivm.StreamingDatasetAccess

private[streaming] object StreamingSnapshotSizing {
  private val Key = "spark.databricks.delta.snapshotPartitions"

  def initial(frame: DataFrame, paths: Seq[String]): DataFrame = {
    val caller = frame.sparkSession
    if (paths.isEmpty || caller.conf.getOption(Key).nonEmpty) return frame
    val largest = paths.iterator.map { path =>
      val head = DeltaLog.forTable(caller, new Path(path)).unsafeVolatileSnapshot
      head.checksumOpt.fold(head.numOfFiles)(_.numFiles)
    }.max
    val partitions = if (largest <= 0) 1 else (1L + (largest - 1L) / 5000L).min(50L).toInt
    if (partitions == 50) return frame
    val plan = frame.queryExecution.analyzed
    val sized = StreamingPlanCompatibility.mapStreamingSources(plan) { source =>
      new DataSource(
        source.sparkSession,
        source.className,
        source.paths,
        source.userSpecifiedSchema,
        source.partitionColumns,
        source.bucketSpec,
        source.options.updated("openivm.initialSnapshotPartitions", partitions.toString),
        source.catalogTable
      ) {
        // Spark materializes each V1 source under its private microbatch session. Leave the
        // session that owns the Dataset and StreamingQueryManager unchanged.
        override def createSource(metadataPath: String): Source = {
          SparkSession.getActiveSession.filterNot(_ eq caller).foreach { stream =>
            stream.conf.set(Key, partitions.toString)
          }
          source.createSource(metadataPath)
        }
      }
    }
    if (sized eq plan) frame else StreamingDatasetAccess.ofRows(caller, sized)
  }
}
