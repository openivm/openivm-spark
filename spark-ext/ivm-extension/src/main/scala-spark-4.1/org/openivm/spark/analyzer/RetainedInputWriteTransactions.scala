package org.openivm.spark.analyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{
  CommittedTransaction,
  DeltaOperations,
  IsolationLevel,
  OptimisticTransaction,
  Serializable,
  TransactionExecutionObserver
}
import org.apache.spark.sql.delta.actions.Action

private[spark] object RetainedInputWriteTransactions {
  def guard[A](session: SparkSession)(body: => A): A = {
    val previous = TransactionExecutionObserver.getObserver
    val observer = new TransactionExecutionObserver {
      override def createChild(): TransactionExecutionObserver = this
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

            override protected def runPostCommitHooks(committedTransaction: CommittedTransaction): Unit =
              TransactionExecutionObserver.withObserver(previous) {
                super.runPostCommitHooks(committedTransaction)
              }
          }
          guarded.readWholeTable()
          guarded
        }
      }
      override def preparingCommit[T](f: => T): T       = previous.preparingCommit(f)
      override def beginDoCommit(): Unit                = previous.beginDoCommit()
      override def beginBackfill(): Unit                = previous.beginBackfill()
      override def beginPostCommit(): Unit              = previous.beginPostCommit()
      override def transactionCommitted(): Unit         = previous.transactionCommitted()
      override def transactionAborted(): Unit           = previous.transactionAborted()
      override def advanceToNextThreadObserver(): Unit   = previous.advanceToNextThreadObserver()
    }
    TransactionExecutionObserver.withObserver(observer)(body)
  }
}
