package org.openivm.spark.executor

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.delta.DeltaParquetFileFormat
import org.apache.spark.sql.execution.datasources.PartitionedFile
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType

/** The same Delta format, reading with a [[SourcelessConfiguration]]. */
private[executor] final class SourcelessDeltaFormat(format: DeltaParquetFileFormat)
    extends DeltaParquetFileFormat(
      format.protocol,
      format.metadata,
      format.nullableRowTrackingConstantFields,
      format.nullableRowTrackingGeneratedFields,
      format.optimizationsEnabled,
      format.tablePath,
      format.isCDCRead
    ) {
  // Delta hashes the class name, while this format equals the one it replaces.
  private val hash             = format.hashCode()
  override def hashCode(): Int = hash

  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration
  ): PartitionedFile => Iterator[InternalRow] =
    super.buildReaderWithPartitionValues(
      sparkSession,
      dataSchema,
      partitionSchema,
      requiredSchema,
      filters,
      options,
      new SourcelessConfiguration(hadoopConf)
    )
}
