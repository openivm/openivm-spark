package org.openivm.spark.analyzer

import org.apache.spark.sql.delta.{
  DeltaLog,
  NoOpTransactionExecutionObserver,
  OptimisticTransaction,
  Snapshot,
  TransactionExecutionObserver
}

import org.openivm.spark.common.StatementSnapshots

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._

/** Identifies the Delta transactions a write starts, and the table each one writes, so their commits
  * can be told apart from concurrent commits by other writers and from other tables. Any observer
  * already installed on the thread keeps receiving every callback.
  */
private[spark] object DeltaWriteTransactions {

  /** Run ody, returning its result and the Delta transactions it started on this thread, by id,
    * with the log of the table each one writes.
    */
  def observe[A](body: => A): (A, Map[String, DeltaLog]) =
    recording { writes =>
      val result = body
      (result, writes.transactions)
    }

  /** The Delta transactions started on a thread so far, by id, with the log of the table each one writes. */
  final class Recording private[DeltaWriteTransactions] (logs: ConcurrentHashMap[String, DeltaLog]) {
    def transactions: Map[String, DeltaLog] = logs.asScala.toMap
  }

  /** Run `body` with a recording of the Delta transactions it starts on this thread. */
  def recording[A](body: Recording => A): A = {
    val recorder = new Recorder(TransactionExecutionObserver.getObserver)
    TransactionExecutionObserver.withObserver(recorder)(body(new Recording(recorder.logs)))
  }

  /** Run `body` as another writer would: no recording on this thread sees the transactions it starts. */
  def asAnotherWriter[A](body: => A): A =
    TransactionExecutionObserver.withObserver(NoOpTransactionExecutionObserver)(body)

  def preparing[A](prepare: OptimisticTransaction => OptimisticTransaction)(body: => A): A =
    TransactionExecutionObserver.withObserver(new Recorder(TransactionExecutionObserver.getObserver, prepare))(body)

  /** Run `body` and show `note` each Delta transaction it starts on this thread, without counting them as writes of the
    * statement: a [[recording]] inside still does.
    */
  def watching[A](note: OptimisticTransaction => Unit)(body: => A): A =
    TransactionExecutionObserver.withObserver(
      new Recorder(
        TransactionExecutionObserver.getObserver,
        txn => {
          note(txn)
          txn
        }
      ) {
        override protected def starting(): Unit = ()
      }
    )(body)

  def fenced[A](expected: Snapshot, canAdvance: Snapshot => Boolean = _ => false)(body: => A): A = {
    val previous = TransactionExecutionObserver.getObserver
    val observer = new Recorder(
      previous,
      txn => {
        val snapshot = txn.snapshot
        val anchor =
          if (
            txn.deltaLog.dataPath == expected.deltaLog.dataPath &&
            snapshot.metadata.id == expected.metadata.id && snapshot.version > expected.version && canAdvance(snapshot)
          ) snapshot
          else expected
        DeltaTargetFence(txn, anchor, previous)
      }
    )
    TransactionExecutionObserver.withObserver(observer)(body)
  }

  private[analyzer] class Recorder(
      previous: TransactionExecutionObserver,
      prepare: OptimisticTransaction => OptimisticTransaction = identity[OptimisticTransaction]
  ) extends TransactionExecutionObserver {
    val logs = new ConcurrentHashMap[String, DeltaLog]()

    protected def starting(): Unit = StatementSnapshots.writes()

    override def createChild(): TransactionExecutionObserver = previous.createChild()

    override def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
      starting()
      val txn = previous.startingTransaction(prepare(f))
      logs.put(txn.txnId, txn.deltaLog)
      txn
    }

    override def preparingCommit[T](f: => T): T = previous.preparingCommit(f)

    override def beginDoCommit(): Unit = previous.beginDoCommit()

    override def beginBackfill(): Unit = previous.beginBackfill()

    override def beginPostCommit(): Unit = previous.beginPostCommit()

    override def transactionCommitted(): Unit = previous.transactionCommitted()

    override def transactionAborted(): Unit = previous.transactionAborted()

    override def advanceToNextThreadObserver(): Unit = previous.advanceToNextThreadObserver()
  }
}
