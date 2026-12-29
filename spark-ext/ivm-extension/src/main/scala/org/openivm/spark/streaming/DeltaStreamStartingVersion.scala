package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.openivm.DeltaHistoryAccess
import org.apache.spark.sql.openivm.StreamingDatasetAccess

import java.nio.charset.StandardCharsets
import java.util.Locale

private[streaming] object DeltaStreamStartingVersion {
  private val Key        = "startingVersion"
  private val Strategies = Set("earliest", "earliestavailable", "latestinclusive")

  def declared(options: Map[String, String]): Option[(String, String)] = options.collectFirst {
    case (key, value) if key.equalsIgnoreCase(Key) && Strategies(value.trim.toLowerCase(Locale.ROOT)) => key -> value
  }

  def resolve(log: DeltaLog, strategy: String): Long = strategy.trim.toLowerCase(Locale.ROOT) match {
    case "earliest"          => DeltaHistoryAccess.earliestRetained(log)
    case "earliestavailable" => DeltaHistoryAccess.earliestReconstructible(log)
    case "latestinclusive"   => log.update().version
  }

  def forCheckpoint(frame: DataFrame, checkpoint: String): DataFrame = {
    val plan = frame.queryExecution.analyzed
    if (
      !plan.exists(p =>
        StreamingPlanCompatibility.extract(p).exists {
          case r: CompatibleV1StreamingRelation => declared(r.dataSource.options).nonEmpty
          case _                                => false
        }
      )
    ) return frame
    val spark = frame.sparkSession
    val bound = StreamingPlanCompatibility.mapStreamingSources(plan) { source =>
      declared(source.options).fold(source) { case (key, strategy) =>
        val path = StreamingChangeFeed
          .withPath(source.paths, source.options, source.catalogTable)
          .flatMap(_.get("path"))
          .getOrElse(StreamingTableErrors.invalid("Cannot locate Delta source for symbolic startingVersion"))
        val version = checkpointVersion(spark, new Path(checkpoint), new Path(path), strategy)
        source.copy(options = source.options.updated(key, version.toString))
      }
    }
    StreamingDatasetAccess.ofRows(spark, bound)
  }

  // Batch zero may be replayed without a start offset. Reuse the original numeric start even then,
  // rather than substituting a later version or letting Delta read an initial snapshot.
  private def checkpointVersion(spark: SparkSession, root: Path, path: Path, strategy: String): Long = {
    val fs         = root.getFileSystem(spark.sessionState.newHadoopConf())
    val normalized = StreamingTableMetadata.normalizePath(spark, path)
    val identity   = StreamingTableDefinition.sha256(s"$normalized\n${strategy.trim.toLowerCase(Locale.ROOT)}")
    val receipt    = new Path(root, s"${StreamingTableMetadata.OpenIvmDirectory}/starting-versions/$identity")
    if (fs.exists(receipt)) StreamingTableMetadata.readText(fs, receipt).toLong
    else {
      if (fs.exists(new Path(root, "metadata")))
        StreamingTableErrors.invalid(s"Missing checkpoint startingVersion for $path")
      val number = resolve(DeltaLog.forTable(spark, path), strategy)
      StreamingTableMetadata.writeNewAtomically(fs, receipt, number.toString.getBytes(StandardCharsets.UTF_8))
      number
    }
  }
}
