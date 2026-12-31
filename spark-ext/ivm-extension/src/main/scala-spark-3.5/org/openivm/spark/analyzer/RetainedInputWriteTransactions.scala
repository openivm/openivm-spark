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
    val observer = new TransactionExecutionObserver {
      override def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
        val txn = previous.startingTransaction(f)
        val views = RetainedInputWriteGuard.dependents(session, txn)
        if (views.isEmpty) txn
        else {
          val guarded = new OptimisticTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) {
            override protected def prepareCommit(actions: Seq[Action], op: DeltaOperations.Operation): Seq[Action] = {
              val prepared = super.prepareCommit(actions, op)
              RetainedInputWriteGuard.check(session, this, views, prepared, op)
              prepared
            }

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
          guarded.readWholeTable()
          guarded
        }
      }
      override def preparingCommit[T](f: => T): T     = previous.preparingCommit(f)
      override def beginDoCommit(): Unit              = previous.beginDoCommit()
      override def transactionCommitted(): Unit       = previous.transactionCommitted()
      override def transactionAborted(): Unit         = previous.transactionAborted()
    }
    TransactionExecutionObserver.withObserver(observer)(body)
  }
}
