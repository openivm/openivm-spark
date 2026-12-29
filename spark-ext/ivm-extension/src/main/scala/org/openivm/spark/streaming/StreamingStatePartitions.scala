package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.FeatureGate

import scala.util.Try

private[streaming] object StreamingStatePartitions {

  private val SparkShufflePartitionsKey = "spark.sql.shuffle.partitions"
  private val SparkStatePartitionsKey   = "spark.sql.streaming.internal.stateStore.partitions"
  private val MinimumDefaultPartitions  = 4
  private val MaximumDefaultPartitions  = 16

  def withPinnedForNewCheckpoint[T](
      spark: SparkSession,
      frame: DataFrame,
      checkpointLocation: String
  )(body: (SparkSession, DataFrame) => T): T = {
    val root = new Path(checkpointLocation)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (hasStarted(fs, root)) body(spark, frame)
    else
      configuredPartitions(spark) match {
        case None => body(spark, frame)
        case Some(partitions) =>
          val queryConf = spark.sessionState.conf.clone()
          queryConf.setConfString(partitionSettingKey(spark), partitions.toString)
          SQLConf.withExistingConf(queryConf) {
            val queryFrame = StreamingDatasetAccess.ofRows(spark, frame.queryExecution.logical)
            body(spark, queryFrame)
          }
      }
  }

  private def configuredPartitions(spark: SparkSession): Option[Int] =
    spark.conf.getOption(FeatureGate.StreamingStatePartitionsKey) match {
      case Some(value) if value.trim.equalsIgnoreCase("inherit") => None
      case Some(value) =>
        Some(
          Try(value.trim.toInt).toOption
            .filter(_ > 0)
            .getOrElse(
              StreamingTableErrors.invalid(
                s"Configuration '${FeatureGate.StreamingStatePartitionsKey}' must be a positive integer or 'inherit'."
              )
            )
        )
      case None =>
        Some(
          math.max(
            MinimumDefaultPartitions,
            math.min(MaximumDefaultPartitions, spark.sparkContext.defaultParallelism)
          )
        )
    }

  private def partitionSettingKey(spark: SparkSession): String =
    if (spark.version.startsWith("4.")) SparkStatePartitionsKey else SparkShufflePartitionsKey

  private def hasStarted(fs: FileSystem, checkpoint: Path): Boolean =
    hasNumberedLog(fs, new Path(checkpoint, "offsets")) ||
      hasNumberedLog(fs, new Path(checkpoint, "commits")) ||
      hasStateFiles(fs, new Path(checkpoint, "state"))

  private def hasNumberedLog(fs: FileSystem, path: Path): Boolean =
    fs.exists(path) && fs.listStatus(path).exists(status => status.isFile && status.getPath.getName.matches("[0-9]+"))

  private def hasStateFiles(fs: FileSystem, path: Path): Boolean =
    if (!fs.exists(path)) false
    else fs.listFiles(path, true).hasNext
}
