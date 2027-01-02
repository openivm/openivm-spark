package org.openivm.spark.analyzer

import org.apache.spark.sql.delta.{DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.SetTransaction

private[spark] object DeltaTargetEpoch {
  def appId(snapshot: Snapshot): String = s"openivm.writer.${snapshot.metadata.id}"

  def same(before: Snapshot, after: Snapshot): Boolean =
    before.transactions.get(appId(before)) == after.transactions.get(appId(before))

  def takeover(expected: Snapshot, epoch: Long): Long = {
    require(
      !expected.metadata.configuration.contains("delta.setTransactionRetentionDuration"),
      "MV writer fencing requires retained application transactions; remove delta.setTransactionRetentionDuration"
    )
    DeltaWriteTransactions.fenced(expected) {
      val txn = expected.deltaLog.startTransaction(None, None)
      val app = appId(expected)
      require(epoch > txn.txnVersion(app), s"MV writer epoch $epoch must advance the current target fence")
      txn.commit(Seq(SetTransaction(app, epoch, Some(System.currentTimeMillis()))), DeltaOperations.ManualUpdate)
    }
  }
}
