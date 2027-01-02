package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate, MvMetadata}
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

private[commands] object BackingRowGroups {
  private val log = LoggerFactory.getLogger(getClass)
  private val key = FeatureGate.ParquetRowGroupProperty

  private def hasSize(properties: Map[String, String]): Boolean =
    properties.keysIterator.exists(_.equalsIgnoreCase(key))

  def stamp(spark: SparkSession, view: MvMetadata): Unit =
    if (FeatureGate.smallParquetRowGroupsEnabled(spark) && !hasSize(view.properties))
      try {
        val table = DeltaLog.forTable(spark, view.location)
        if (!hasSize(table.unsafeVolatileSnapshot.metadata.configuration))
          table.withNewTransaction(None, None) { txn =>
            MaterializedViewLifecycle.requireRegisteredGeneration(spark, view.name, view, txn.snapshot)
            if (!hasSize(txn.metadata.configuration)) {
              val properties = Map(key -> FeatureGate.SmallParquetRowGroupBytes)
              val tag        = spark.conf.getOption(DeltaCommitClassifier.CommitUserMetadataKey)
              spark.conf.unset(DeltaCommitClassifier.CommitUserMetadataKey)
              try {
                txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ properties))
                txn.commit(Nil, DeltaOperations.SetTableProperties(properties))
              } finally tag.foreach(spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, _))
            }
          }
      } catch {
        case NonFatal(failure) =>
          log.warn(s"openivm: could not set $key on view backing table ${view.location}", failure)
      }
}
