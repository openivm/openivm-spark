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

private[spark] object RetainedInputWriteTransactions {
  def guard[A](session: SparkSession)(body: => A): A = {
    val previous = TransactionExecutionObserver.threadObserver.get()
    val observer = new DeltaWriteTransactions.Recorder(previous) {
      override def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
        val txn   = previous.startingTransaction(f)
        val views = RetainedInputWriteGuard.dependents(session, txn)
        if (views.isEmpty) txn
        else
          new OptimisticTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) {
            private var protectSnapshot = false
            override protected def prepareCommit(actions: Seq[Action], op: DeltaOperations.Operation): Seq[Action] = {
              val prepared = super.prepareCommit(actions, op)
              protectSnapshot = RetainedInputWriteGuard.check(session, this, views, prepared, op)
              if (protectSnapshot) readWholeTable()
              prepared
            }

            override protected def getIsolationLevelToUse(
                preparedActions: Seq[Action],
                op: DeltaOperations.Operation
            ): IsolationLevel = if (protectSnapshot) Serializable else super.getIsolationLevelToUse(preparedActions, op)

            override protected def runPostCommitHooks(
                version: Long,
                postCommitSnapshot: Snapshot,
                committedActions: Seq[Action]
            ): Unit =
              TransactionExecutionObserver.withObserver(previous) {
                super.runPostCommitHooks(version, postCommitSnapshot, committedActions)
              }
          }
      }
    }
    TransactionExecutionObserver.withObserver(observer)(body)
  }
}
