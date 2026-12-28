package org.openivm.spark.executor

import java.io.DataOutput

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.io.{Text, WritableUtils}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaParquetFileFormat
import org.apache.spark.sql.execution.{ColumnarRule, FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation}
import org.openivm.spark.common.FeatureGate

/** A Hadoop configuration that serializes its properties without their source lists.
  *
  * Hadoop writes the list of files that set a property as one gzip stream per
  * property, and reading each stream ends in a caught `EOFException`. The
  * properties themselves are written as plain strings. A reader gets the same
  * keys and values, and reports them as set programmatically.
  */
private[spark] final class SourcelessConfiguration(conf: Configuration) extends Configuration(conf) {
  override def write(out: DataOutput): Unit = {
    val props = getProps
    WritableUtils.writeVInt(out, props.size())
    props.forEach { (key, value) =>
      Text.writeString(out, key.asInstanceOf[String])
      Text.writeString(out, value.asInstanceOf[String])
      WritableUtils.writeCompressedStringArray(out, null)
    }
  }
}

/** `relation` read through `format`.
  *
  * Delta compares formats by their table schema, so a scan over the new format
  * would equal the scan it replaces and a tree rewrite would keep the old one.
  * This relation equals only another of its kind, from either side.
  */
private[executor] final class SourcelessRelation(relation: HadoopFsRelation, format: FileFormat)
    extends HadoopFsRelation(
      relation.location,
      relation.partitionSchema,
      relation.dataSchema,
      relation.bucketSpec,
      format,
      relation.options
    )(relation.sparkSession) {
  override def canEqual(that: Any): Boolean = that.isInstanceOf[SourcelessRelation]
  override def equals(that: Any): Boolean   = canEqual(that) && super.equals(that)
}

/** Give Delta scans a reader configuration that is cheap to ship to tasks.
  *
  * A Delta scan of a table with deletion vectors captures the Hadoop
  * configuration in its reader closure, so every task of a stage reads one
  * configuration per such scan in that stage. A refresh of a few changed keys
  * runs many small stages over the same lookups, and that read then costs
  * more than the scans themselves.
  */
private[spark] final class SourcelessScanConf(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan =
      if (!FeatureGate.enabled(session)) plan
      else
        plan.transform { case scan: FileSourceScanExec =>
          scan.relation.fileFormat match {
            // A subclass may read differently, so only the stock format is rebuilt.
            case format: DeltaParquetFileFormat if format.getClass == classOf[DeltaParquetFileFormat] =>
              scan.copy(relation = new SourcelessRelation(scan.relation, new SourcelessDeltaFormat(format)))
            case _ => scan
          }
        }
  }
}
