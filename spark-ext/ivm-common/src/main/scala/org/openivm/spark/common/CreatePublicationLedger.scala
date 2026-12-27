package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, RocksDBCodec}

/** Records that CREATE reached catalog publication for one target Delta table.
  *
  * A missing file beside the data cannot show that no restored catalog generation published it. The RocksDB entry
  * is written in the publication's state mutation just before the catalog row, so every captured or restored
  * generation that has the row also has the entry, and one without the entry never published that table. The
  * Delta catalog commits a publication durably at once, so its marker beside the data, written just before that
  * commit, records the same fact. Either may also remain after a crash before the row, which only refuses reuse.
  */
private[spark] object CreatePublicationLedger {
  private val Cf     = "published"
  private val Marker = "_openivm-create-published-v1"

  private def dbPath(spark: SparkSession): String = OpenIvmStatePaths.createPublicationDbPath(spark)

  private def marker(location: String): Path = new Path(location, Marker)

  def record(spark: SparkSession, location: String, targetId: String): Unit =
    if (FeatureGate.deltaCatalogEnabled(spark)) {
      val path = marker(location)
      val out  = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
      try out.write(RocksDBCodec.utf8(targetId))
      finally out.close()
    } else
      // Every CREATE and DROP writes this one store, so no application keeps it open between them.
      OpenIvmRocksDBRegistry.withTransient(spark, dbPath(spark), Seq(Cf)) { ledger =>
        ledger.withBatch { batch =>
          OpenIvmRocksDBBatchOps.put(ledger, batch, Cf, RocksDBCodec.utf8(targetId), RocksDBCodec.utf8(location))
        }
        ()
      }

  def published(spark: SparkSession, location: String, targetId: String): Boolean =
    if (FeatureGate.deltaCatalogEnabled(spark))
      marker(location).getFileSystem(spark.sessionState.newHadoopConf()).exists(marker(location))
    else
      OpenIvmRocksDBRegistry
        .read(spark, dbPath(spark), Set(Cf), cacheKey = None)(_.get(Cf, RocksDBCodec.utf8(targetId)).isDefined)
        .contains(true)

  def requireUnpublished(spark: SparkSession, view: String, location: String, targetId: String): Unit =
    if (published(spark, location, targetId))
      throw new OpenIvmCreateNotAdoptedException(
        view,
        location,
        "published",
        s"The Delta data at $location was published by an earlier materialized view, so CREATE will not adopt " +
          "its rows. If no other relation uses that location, remove it and run CREATE again"
      )

  def forget(spark: SparkSession, location: String, targetId: String): Unit =
    if (FeatureGate.deltaCatalogEnabled(spark)) {
      val path = marker(location)
      path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false)
      ()
    } else if (OpenIvmStatePaths.isExistingDb(dbPath(spark)))
      OpenIvmRocksDBRegistry.withTransient(spark, dbPath(spark), Seq(Cf)) { ledger =>
        ledger.withBatch(batch => OpenIvmRocksDBBatchOps.delete(ledger, batch, Cf, RocksDBCodec.utf8(targetId)))
        ()
      }

  /** Withdraws the record of a publication that failed before its catalog row named the target. */
  def forgetUnpublished(spark: SparkSession, name: TableIdentifier, location: String, targetId: String): Unit =
    if (
      !MvCatalog
        .lookupReadOnly(spark, name)
        .exists(_.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(targetId))
    ) forget(spark, location, targetId)
}
