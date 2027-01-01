package org.apache.spark.sql.delta

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.delta.actions.Action

/** Uses Delta's package-private commit information after empty-commit elision and before each write attempt. */
abstract class OpenIvmPrecommitTransaction(log: DeltaLog, table: Option[CatalogTable], readSnapshot: Snapshot)
    extends OptimisticTransaction(log, table, readSnapshot) {
  protected def stageCommit(version: Long, actions: Seq[Action]): Unit

  protected final def suppressAutoCompaction(): Unit =
    unregisterPostCommitHooksWhere(_ eq hooks.AutoCompact)

  override protected def doCommit(
      attemptVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo,
      attemptNumber: Int,
      isolationLevel: IsolationLevel
  ): Snapshot = {
    stageCommit(attemptVersion, currentTransactionInfo.finalActionsToCommit)
    super.doCommit(attemptVersion, currentTransactionInfo, attemptNumber, isolationLevel)
  }
}
