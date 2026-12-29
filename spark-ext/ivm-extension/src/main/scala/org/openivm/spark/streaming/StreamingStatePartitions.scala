package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryListener}
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.openivm.spark.common.FeatureGate

import scala.util.Try

private[streaming] object StreamingStatePartitions {

  private val SparkShufflePartitionsKey = "spark.sql.shuffle.partitions"
  private val SparkStatePartitionsKey   = "spark.sql.streaming.internal.stateStore.partitions"
  private val MinimumDefaultPartitions  = 4
  private val MaximumDefaultPartitions  = 16

  def start(spark: SparkSession, name: String, checkpointLocation: String)(
      launch: => StreamingQuery
  ): StreamingQuery = {
    val root = new Path(checkpointLocation)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    val pin  = if (hasStarted(fs, root)) None else configuredPartitions(spark)
    pin.fold(launch) { partitions =>
      // Spark registers the query before posting Started synchronously on the stream thread.
      // It initializes offset metadata from its private execution session only after Started returns.
      final class PartitionListener extends StreamingQueryListener {
        @volatile var applied: Option[(java.util.UUID, Try[Unit])] = None

        override def onQueryStarted(event: QueryStartedEvent): Unit =
          if (event.name == name) {
            val result = Try {
              val execution = Option(spark.streams.get(event.id))
                .filter(_.runId == event.runId)
                .flatMap(StreamingDatasetAccess.streamSession)
                .filterNot(_ eq spark)
                .getOrElse(throw new IllegalStateException(s"No execution session for streaming run ${event.runId}"))
              execution.conf.set(partitionSettingKey(spark), partitions.toString)
            }
            applied = Some(event.runId -> result)
          }

        override def onQueryProgress(event: QueryProgressEvent): Unit     = ()
        override def onQueryTerminated(event: QueryTerminatedEvent): Unit = ()
      }
      val settings = new PartitionListener
      spark.streams.addListener(settings)
      try {
        val query = launch
        settings.applied.collect { case (run, result) if run == query.runId => result } match {
          case Some(scala.util.Success(_)) => query
          case failure =>
            query.stop()
            throw new IllegalStateException(
              s"Cannot pin state partitions for streaming run ${query.runId}",
              failure.flatMap(_.failed.toOption).orNull
            )
        }
      } finally spark.streams.removeListener(settings)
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
