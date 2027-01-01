package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Expression, MetadataAttribute}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.{DeltaParquetFileFormat, ScanWithDeletionVectors}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.files.TahoeFileIndexWithSnapshotDescriptor
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.FeatureGate

/** Settles Delta's deletion-vector question for each scan once per table version instead of once per scan.
  *
  * When Delta plans the scan of a table that can hold deletion vectors, it lists the table's files to learn whether
  * any holds one: a Spark job, and the planning of Delta's own query around it, for every scan, even when the scan's
  * files are already prepared. Spark copies a common table expression into every reference, so a definition whose
  * expressions read one another many times holds hundreds of scans of a few tables and pays that listing for each.
  * A table version's files never change, so this rule asks once per version and settles every prepared scan of it as
  * Delta's planner would: a version with deletion vectors gets Delta's filter of deleted rows, and a version without
  * any is marked the way Delta marks a scan it has settled, so the planner reads it unchanged.
  *
  * It runs after Delta's [[org.apache.spark.sql.delta.stats.PrepareDeltaScan]] pins each scan to a version, and
  * leaves alone any scan that is not pinned, already settled, a change-data read, or planned without
  * `_metadata.row_index`. Delta must also plan scans requesting metadata itself so its row index survives pruning.
  */
final class DeletionVectorScans(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (
      !FeatureGate.enabled(session) || !FeatureGate.deletionVectorScansEnabled(session) ||
      !session.sessionState.conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX)
    ) plan
    else plan.transformUpWithSubqueries { case scan: LogicalRelation => settle(scan).getOrElse(scan) }

  private def settle(scan: LogicalRelation): Option[LogicalPlan] = scan.relation match {
    case relation: HadoopFsRelation =>
      (relation.location, relation.fileFormat) match {
        case (index: PreparedDeltaFileIndex, format: DeltaParquetFileFormat)
            if !format.hasTablePath && !format.isCDCRead && format.optimizationsEnabled &&
              !scan.output.exists(attr => MetadataAttribute.isValid(attr.metadata)) &&
              DeletionVectorUtils.deletionVectorsReadable(index.protocol, index.metadata) =>
          DeletionVectorScans.fileWithDeletionVector(index) match {
            case None =>
              // Delta's format ignores the table path in equality, so the option keeps Spark from discarding the mark.
              val settled = relation.copy(
                fileFormat = format.copyWithDVInfo(index.path.toString, optimizationsEnabled = true),
                options = relation.options + (DeletionVectorScans.SettledOption -> "none")
              )(relation.sparkSession)
              Some(scan.copy(relation = settled))
            case Some(file) =>
              ScanWithDeletionVectors.dvEnabledScanFor(
                scan,
                relation,
                format,
                new DeletionVectorScans.Probe(index, file)
              )
          }
        case _ => None
      }
    case _ => None
  }
}

object DeletionVectorScans {

  /** Marks a scan whose table version holds no deletion vector. */
  val SettledOption: String = "openivm.deletionVectors"

  private val Capacity = 4096

  private val known =
    new java.util.LinkedHashMap[(String, String, Long), Option[AddFile]](64, 0.75f, true) {
      override def removeEldestEntry(eldest: java.util.Map.Entry[(String, String, Long), Option[AddFile]]): Boolean =
        size() > Capacity
    }

  /** A file of `index`'s table version that holds a deletion vector, found by the listing Delta's planner runs, once
    * per table, version and path.
    */
  private[spark] def fileWithDeletionVector(index: PreparedDeltaFileIndex): Option[AddFile] = {
    val key = (index.path.toString, index.metadata.id, index.version)
    known.synchronized(if (known.containsKey(key)) Some(known.get(key)) else None).getOrElse {
      val found = index.matchingFiles(Seq(TrueLiteral), Seq(TrueLiteral)).find(_.deletionVector != null)
      known.synchronized(known.put(key, found))
      found
    }
  }

  /** The index Delta's rewrite asks for files with deletion vectors. It answers with the file found for the version,
    * and Delta takes only its path from it; the rewritten scan keeps the prepared index it read.
    */
  private final class Probe(index: PreparedDeltaFileIndex, file: AddFile)
      extends TahoeFileIndexWithSnapshotDescriptor(
        index.spark,
        index.deltaLog,
        index.path,
        index.preparedScan.scannedSnapshot
      ) {
    override def matchingFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[AddFile] =
      Seq(file)
    override def inputFiles: Array[String] = index.inputFiles
    override def refresh(): Unit           = ()
    override def sizeInBytes: Long         = index.sizeInBytes
  }
}
