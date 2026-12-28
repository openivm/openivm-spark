package org.openivm.spark.analyzer

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.openivm.spark.analyzer.SourceChangeLedger.{SourceMoved, TablePosition}
import org.openivm.spark.commands.RefreshMutex
import org.openivm.spark.common.{SourceLedgerEntry, StagingDelta}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.insights.OpenIvmInsightsBroker

import scala.util.control.NonFatal

/**
 * Runnable command wrapping CREATE TABLE AS SELECT, REPLACE TABLE and CREATE OR REPLACE TABLE
 * on a base table that feeds materialized views.
 *
 * Spark writes the rows of these commands into an uncommitted `StagedTable`: it cannot be read,
 * Spark 3.5 presents the write as an append, and it commits only after the nested write returns.
 * The command is therefore intercepted whole and run with [[IvmDmlInterceptorRule.bypass]] set,
 * and its change is derived from two snapshots of the Delta table it replaced: at the recorded
 * position and at the replacement's own commit.
 *
 * When both snapshots have the same comparable schema, dependents receive the exact multiset
 * change: `old EXCEPT ALL new` staged as DELETE and `new EXCEPT ALL old` as INSERT. They refresh
 * incrementally, and a rebuild that reproduces the same rows publishes nothing. Otherwise the
 * committed replacement is staged as OVERWRITE, preceded by the prior rows as DELETE when they are
 * readable, which dependents apply as a full refresh. Change records are published only after the
 * replacement commits, at that commit's table identity.
 *
 * When the replacement's own commit to the reconciled table cannot be identified, or the name
 * resolves to another table by then, nothing is published. Reconciliation then finds a changed
 * table identity, and dependents recompute from the table the name resolves to.
 *
 * @param command                    the original CTAS / RTAS / REPLACE TABLE logical plan
 * @param baseTable                  qualified name of the replaced base table
 * @param dependentMaterializedViews identities of MVs whose change feed receives the replacement
 */
case class StagedTableReplacementNode(
    command: LogicalPlan,
    baseTable: String,
    dependentMaterializedViews: Seq[String]
) extends LeafRunnableCommand {

  override lazy val output: Seq[Attribute] = command.output

  override def run(spark: SparkSession): Seq[Row] =
    RefreshMutex.withLock(RefreshMutex.interceptSourceKey(baseTable))(runUnderLock(spark))

  private def runUnderLock(spark: SparkSession): Seq[Row] =
    StagedDmlNode.withBaseTableMutationLock(baseTable) {
      // The replacement commits before its change is staged, so the writer lease is checked first.
      OpenIvmStateSync.requireWriter(spark)
      val previousBypass = IvmDmlInterceptorRule.bypass.get()
      IvmDmlInterceptorRule.bypass.set(true)
      try {
        // Diff from the recorded position, so commits by other writers since are included.
        val before = SourceChangeLedger.reconcilePinned(spark, baseTable)
        val writes =
          DeltaWriteTransactions.observe(spark.sessionState.executePlan(command).executedPlan.executeCollect())._2
        val replaced = before.flatMap(start => SourceChangeLedger.ownCommit(baseTable, start, writes).map(start -> _))
        val published = replaced match {
          case Some((start, own)) => publishOwnChange(spark, start, own)
          case None =>
            leftToReconciliation("its own commit to the recorded Delta table cannot be identified")
        }
        if (OpenIvmInsightsBroker.hasActiveRegularSparkCapture(spark))
          StagedDmlNode.emitChangeCapture(spark, baseTable, published, dependentMaterializedViews)
      } finally {
        IvmDmlInterceptorRule.bypass.set(previousBypass)
      }
      Seq.empty
    }

  /** Derive the change on the replaced table alone and publish it at the replacement's own commit. */
  private def publishOwnChange(spark: SparkSession, start: TablePosition, own: SourceLedgerEntry): Seq[StagingDelta] =
    if (!SourceChangeLedger.resolvesTo(spark, baseTable, start.log))
      leftToReconciliation("the name resolves to another Delta table")
    else
      try {
        val deltas = stageReplacement(spark, start.log, start.entry.version, own.version)
        SourceChangeLedger.publishReplacement(spark, baseTable, own, deltas)
      } catch {
        case _: SourceMoved => leftToReconciliation("the name resolves to another Delta table")
      }

  private def leftToReconciliation(reason: String): Seq[StagingDelta] = {
    logInfo(s"[openivm] replacement of $baseTable is left to reconciliation: $reason")
    Seq.empty
  }

  private def stageReplacement(
      spark: SparkSession,
      log: DeltaLog,
      oldVersion: Long,
      newVersion: Long
  ): Seq[StagingDelta] =
    if (SourceChangeLedger.comparable(spark, baseTable, log, oldVersion, newVersion))
      try SourceChangeLedger.exactChange(spark, baseTable, log, oldVersion, newVersion)
      catch {
        case NonFatal(exactFailure) =>
          logWarning(
            s"[openivm] exact change set for replacement of $baseTable " +
              s"$oldVersion->$newVersion failed; publishing a full replacement instead",
            exactFailure
          )
          try fullReplacement(spark, log, oldVersion, newVersion)
          catch {
            case NonFatal(fallbackFailure) =>
              fallbackFailure.addSuppressed(exactFailure)
              throw fallbackFailure
          }
      }
    else fullReplacement(spark, log, oldVersion, newVersion)

  private def fullReplacement(
      spark: SparkSession,
      log: DeltaLog,
      oldVersion: Long,
      newVersion: Long
  ): Seq[StagingDelta] = {
    val current = snapshot(spark, log, newVersion)
    // Dependents recompute from the live table; the prior rows are informational only.
    val previous =
      try stageAll(spark, Seq((snapshot(spark, log, oldVersion), StagingDelta.OpTypes.Delete, false)))
      catch {
        case NonFatal(error) =>
          logWarning(s"[openivm] prior rows of $baseTable at version $oldVersion are unreadable", error)
          Seq.empty
      }
    try previous ++ stageAll(spark, Seq((current, StagingDelta.OpTypes.Overwrite, true)))
    catch {
      case failure: Throwable =>
        previous.foreach(delta => StagedDmlNode.cleanupStagingPath(spark, delta.stagingPath, failure))
        throw failure
    }
  }

  private def snapshot(spark: SparkSession, log: DeltaLog, version: Long): DataFrame =
    SourceChangeLedger.snapshot(spark, baseTable, log, version)

  private def stageAll(spark: SparkSession, ops: Seq[(DataFrame, String, Boolean)]): Seq[StagingDelta] =
    SourceChangeLedger.stage(spark, baseTable, ops)
}
