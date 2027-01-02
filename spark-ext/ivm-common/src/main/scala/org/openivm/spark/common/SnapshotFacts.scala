package org.openivm.spark.common

import org.apache.spark.sql.delta.Snapshot

/** What the checksum of a snapshot's version records about it. Where it has none, Delta reads every commit since the
  * last checkpoint again, on Fabric once for each of these.
  */
private[spark] object SnapshotFacts {
  def bytes(snapshot: Snapshot): Long = snapshot.checksumOpt.fold(snapshot.sizeInBytes)(_.tableSizeBytes)

  def files(snapshot: Snapshot): Long = snapshot.checksumOpt.fold(snapshot.numOfFiles)(_.numFiles)

  /** The last version that application `appId` committed as a Delta transaction. */
  def transaction(snapshot: Snapshot, appId: String): Option[Long] =
    snapshot.checksumOpt
      .flatMap(_.setTransactions)
      .fold(snapshot.transactions.get(appId))(_.find(_.appId == appId).map(_.version))
}
