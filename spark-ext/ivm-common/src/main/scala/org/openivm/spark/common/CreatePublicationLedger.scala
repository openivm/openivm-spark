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
  * commit, records the same fact. A first CDF write can also leave a matching, single-use intent in its
  * empty RocksDB shard. All other records, including legacy location-only records, still veto reuse.
  */
private[spark] object CreatePublicationLedger {
  private val Cf     = "published"
  private val Marker = "_openivm-create-published-v1"

  private def dbPath(spark: SparkSession): String = OpenIvmStatePaths.createPublicationDbPath(spark)

  private def marker(location: String): Path = new Path(location, Marker)

  private def intent(name: TableIdentifier, location: String, id: String, commitChain: String): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq("create-v1", RocksDbMvCatalogBackend.serializeName(name), location, id, commitChain).map(RocksDBCodec.utf8)
    )

  def pending(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      id: String,
      commitChain: String
  ): Boolean = {
    val expected = intent(name, location, id, commitChain)
    !FeatureGate.deltaCatalogEnabled(spark) &&
    OpenIvmRocksDBRegistry
      .read(spark, dbPath(spark), Set(Cf), cacheKey = None) { reader =>
        reader.get(Cf, RocksDBCodec.utf8(id)).exists(_.sameElements(expected))
      }
      .contains(true) && RocksDbMvCatalogBackend.pendingPublication(spark, name, expected)
  }

  def record(
      spark: SparkSession,
      location: String,
      targetId: String,
      first: Option[(TableIdentifier, String)] = None
  ): Unit =
    if (FeatureGate.deltaCatalogEnabled(spark)) {
      val path = marker(location)
      val out  = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
      try out.write(RocksDBCodec.utf8(targetId))
      finally out.close()
    } else {
      val value = first.fold(RocksDBCodec.utf8(location)) { case (name, commitChain) =>
        val expected = intent(name, location, targetId, commitChain)
        RocksDbMvCatalogBackend.preparePublication(spark, name, expected)
        expected
      }
      // Every CREATE and DROP writes this one store, so no application keeps it open between them.
      OpenIvmRocksDBRegistry.withTransient(spark, dbPath(spark), Seq(Cf)) { ledger =>
        ledger.withBatch { batch =>
          OpenIvmRocksDBBatchOps.put(ledger, batch, Cf, RocksDBCodec.utf8(targetId), value)
        }
        ()
      }
    }

  def published(spark: SparkSession, location: String, targetId: String): Boolean =
    if (FeatureGate.deltaCatalogEnabled(spark))
      marker(location).getFileSystem(spark.sessionState.newHadoopConf()).exists(marker(location))
    else
      OpenIvmRocksDBRegistry
        .read(spark, dbPath(spark), Set(Cf), cacheKey = None)(_.get(Cf, RocksDBCodec.utf8(targetId)).isDefined)
        .contains(true)

  def requireUnpublished(spark: SparkSession, location: String, targetId: String, resume: => Boolean = false): Unit =
    if (published(spark, location, targetId) && !resume)
      throw new IllegalStateException(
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
  def forgetUnpublished(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      targetId: String,
      commitChain: Option[String] = None
  ): Unit =
    commitChain.filter(pending(spark, name, location, targetId, _)) match {
      case Some(chain) =>
        // A pre-registration shard deliberately fails lookupReadOnly. Only this exact pair proves rollback is safe.
        forget(spark, location, targetId)
        RocksDbMvCatalogBackend.withdrawPublication(spark, name, intent(name, location, targetId, chain))
      case None =>
        if (
          !MvCatalog
            .lookupReadOnly(spark, name)
            .exists(_.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(targetId))
        ) forget(spark, location, targetId)
    }
}
