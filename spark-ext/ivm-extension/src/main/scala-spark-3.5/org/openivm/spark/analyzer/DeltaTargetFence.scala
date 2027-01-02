package org.openivm.spark.analyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{
  DeltaOperations,
  IsolationLevel,
  OptimisticTransaction,
  Serializable,
  Snapshot,
  TransactionExecutionObserver
}
import org.apache.spark.sql.delta.actions.Action
import org.openivm.spark.commands.BackingWrite
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

private[spark] object DeltaTargetFence {
  def apply(
      txn: OptimisticTransaction,
      expected: Snapshot,
      previous: TransactionExecutionObserver
  ): OptimisticTransaction =
    if (txn.deltaLog.dataPath != expected.deltaLog.dataPath) txn
    else {
      if (txn.snapshot.version != expected.version || txn.snapshot.metadata.id != expected.metadata.id) {
        OpenIvmStateSync.checkWriterAfterWriteFailure(SparkSession.active)
        throw new IllegalStateException(
          s"MV target changed before its write transaction: expected ${expected.metadata.id}@${expected.version}, " +
            s"found ${txn.snapshot.metadata.id}@${txn.snapshot.version}"
        )
      }
      class Fenced extends OptimisticTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) {
        override protected def prepareCommit(actions: Seq[Action], op: DeltaOperations.Operation): Seq[Action] =
          super.prepareCommit(WindowChangeFiles.forCommit(this, actions), op)

        // WriteSerializable ignores blind appends. This changes only this transaction, not table metadata.
        override protected def getIsolationLevelToUse(
            preparedActions: Seq[Action],
            op: DeltaOperations.Operation
        ): IsolationLevel = Serializable

        override protected def runPostCommitHooks(
            version: Long,
            postCommitSnapshot: Snapshot,
            committedActions: Seq[Action]
        ): Unit =
          TransactionExecutionObserver.withObserver(previous) {
            super.runPostCommitHooks(version, postCommitSnapshot, committedActions)
          }
      }
      val fenced = if (BackingWrite.keys(txn).isEmpty) new Fenced else new Fenced with BackingWrite
      fenced.readWholeTable()
      fenced.txnVersion(DeltaTargetEpoch.appId(expected))
      fenced
    }
}
