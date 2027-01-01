package org.openivm.spark.common

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, LogicalRelation, SaveIntoDataSourceCommand}
import org.apache.spark.sql.openivm.StreamingDatasetAccess

import java.util.Locale

/** Reads and writes of a Delta table by path that do not look its provider up.
  *
  * `spark.read.format("delta").load` and `DataFrameWriter.save` each find the provider of "delta" twice, and each
  * lookup loads every registered source from the class path. On a runtime with many jars the two lookups cost more
  * driver time than a small read or write itself. Spark ends both at the provider's `createRelation`, which these
  * call with the options Spark would pass: the read is the relation Spark would scan, and the write runs as the
  * command Spark would run.
  */
object DeltaPaths {

  /** `spark.read.format("delta")`. */
  def reader(spark: SparkSession): Reader = new Reader(spark)

  /** `rows.write.format("delta")`. */
  def writer(rows: DataFrame): Writer = new Writer(rows)

  /** Like Spark's reader, each call changes this reader and returns it. */
  final class Reader private[DeltaPaths] (spark: SparkSession) {
    private var settings = CaseInsensitiveMap(Map.empty[String, String])

    def option(key: String, value: String): Reader = {
      settings += (key -> value)
      this
    }
    def option(key: String, value: Long): Reader    = option(key, value.toString)
    def option(key: String, value: Boolean): Reader = option(key, value.toString)
    def options(more: scala.collection.Map[String, String]): Reader = {
      settings ++= more
      this
    }

    def load(path: String): DataFrame = {
      val relation = new DeltaDataSource().createRelation(spark.sqlContext, settings + ("path" -> path))
      StreamingDatasetAccess.ofRows(spark, LogicalRelation(relation))
    }
  }

  /** Like Spark's writer, each call changes this writer and returns it. */
  final class Writer private[DeltaPaths] (rows: DataFrame) {
    private var settings = CaseInsensitiveMap(Map.empty[String, String])
    private var saveMode = SaveMode.ErrorIfExists

    def mode(mode: SaveMode): Writer = {
      saveMode = mode
      this
    }
    def mode(mode: String): Writer = this.mode(mode.toLowerCase(Locale.ROOT) match {
      case "overwrite"                           => SaveMode.Overwrite
      case "append"                              => SaveMode.Append
      case "ignore"                              => SaveMode.Ignore
      case "error" | "errorifexists" | "default" => SaveMode.ErrorIfExists
      case other                                 => throw new IllegalArgumentException(s"Unknown save mode: $other")
    })
    def option(key: String, value: String): Writer = {
      settings += (key -> value)
      this
    }
    def option(key: String, value: Long): Writer    = option(key, value.toString)
    def option(key: String, value: Boolean): Writer = option(key, value.toString)
    def options(more: scala.collection.Map[String, String]): Writer = {
      settings ++= more
      this
    }
    def partitionBy(columns: String*): Writer =
      option(DataSourceUtils.PARTITIONING_COLUMNS_KEY, DataSourceUtils.encodePartitioningColumns(columns))

    def save(path: String): Unit = {
      val target = settings + ("path" -> path)
      val save   = SaveIntoDataSourceCommand(rows.queryExecution.analyzed, new DeltaDataSource, target, saveMode)
      StreamingDatasetAccess.ofRows(rows.sparkSession, save)
      ()
    }
  }
}
