package org.apache.spark.sql.openivm

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, LogicalRelation, SaveIntoDataSourceCommand}

import java.util.Locale

// The reader and writer of [[org.openivm.spark.common.DeltaPaths]]. Spark names a job, a stage and a SQL execution
// after the last call into its own packages and the line that made it. These live in one, so a read or a write stays
// named `load` or `save` at its caller's line, as with Spark's own reader and writer.

/** Like Spark's reader, each call changes this reader and returns it. */
final class DeltaPathReader(spark: SparkSession) {
  private var settings = CaseInsensitiveMap(Map.empty[String, String])

  def option(key: String, value: String): DeltaPathReader = {
    settings += (key -> value)
    this
  }
  def option(key: String, value: Long): DeltaPathReader    = option(key, value.toString)
  def option(key: String, value: Boolean): DeltaPathReader = option(key, value.toString)
  def options(more: scala.collection.Map[String, String]): DeltaPathReader = {
    settings ++= more
    this
  }

  def load(path: String): DataFrame = {
    val relation = new DeltaDataSource().createRelation(spark.sqlContext, settings + ("path" -> path))
    StreamingDatasetAccess.ofRows(spark, LogicalRelation(relation))
  }
}

/** Like Spark's writer, each call changes this writer and returns it. */
final class DeltaPathWriter(rows: DataFrame) {
  private var settings = CaseInsensitiveMap(Map.empty[String, String])
  private var saveMode = SaveMode.ErrorIfExists

  def mode(mode: SaveMode): DeltaPathWriter = {
    saveMode = mode
    this
  }
  def mode(mode: String): DeltaPathWriter = this.mode(mode.toLowerCase(Locale.ROOT) match {
    case "overwrite"                           => SaveMode.Overwrite
    case "append"                              => SaveMode.Append
    case "ignore"                              => SaveMode.Ignore
    case "error" | "errorifexists" | "default" => SaveMode.ErrorIfExists
    case other                                 => throw new IllegalArgumentException(s"Unknown save mode: $other")
  })
  def option(key: String, value: String): DeltaPathWriter = {
    settings += (key -> value)
    this
  }
  def option(key: String, value: Long): DeltaPathWriter    = option(key, value.toString)
  def option(key: String, value: Boolean): DeltaPathWriter = option(key, value.toString)
  def options(more: scala.collection.Map[String, String]): DeltaPathWriter = {
    settings ++= more
    this
  }
  def partitionBy(columns: String*): DeltaPathWriter =
    option(DataSourceUtils.PARTITIONING_COLUMNS_KEY, DataSourceUtils.encodePartitioningColumns(columns))

  def save(path: String): Unit = {
    val target = settings + ("path" -> path)
    val save   = SaveIntoDataSourceCommand(rows.queryExecution.analyzed, new DeltaDataSource, target, saveMode)
    StreamingDatasetAccess.ofRows(rows.sparkSession, save)
    ()
  }
}
