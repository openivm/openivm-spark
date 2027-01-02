package org.openivm.spark

import org.apache.spark.sql.SparkSessionExtensions
import org.openivm.spark.analyzer.SparkStrategyCompat
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.SparkPlan
import org.openivm.spark.common.{
  ChangePropagationFactory,
  ExactDecimalAverage,
  FloatingPointBits,
  SnapshotReplayPartitions
}

/**
 * Entry point wired into Spark via `spark.sql.extensions`.
 *
 * Activation:
 * {{{
 *   spark-shell --conf spark.sql.extensions=org.openivm.spark.OpenIvmSparkExtensions \
 *               --conf spark.openivm.enabled=true \
 *               --jars openivm-spark-0.1.0-SNAPSHOT-assembly.jar
 * }}}
 *
 * This is a deliberately small surface: the heavy lifting (parser, analyzer
 * rules, commands, compiler bridge, refresh assemblers) lives in the
 * `ivm-extension`, `ivm-compiler`, and `ivm-common` modules. The bootstrap
 * registers each via the appropriate `inject*` API after consulting the
 * master feature gate ([[org.openivm.spark.common.FeatureGate.EnabledKey]]
 * = `spark.openivm.enabled`).
 *
 * The DML interception rule + planner strategy are only meaningful when the
 * active [[org.openivm.spark.common.ChangePropagation]] requires them — i.e.
 * under `spark.openivm.changeFeed.mode = intercept` (the default).  Under
 * `cdf` mode the source-of-truth for changes is the Delta Change Data Feed
 * itself, so we install [[NoOpRule]] / [[NoOpStrategy]] instead so the
 * inject-point still exists but is inert.
 *
 * If the feature gate is off (the default), every injected rule short-circuits
 * via [[org.openivm.spark.common.FeatureGate.enabled]] and Spark boots up
 * exactly as it would without our jar.
 */
class OpenIvmSparkExtensions extends (SparkSessionExtensions => Unit) {

  override def apply(ext: SparkSessionExtensions): Unit = {
    ext.injectParser((session, parent) => new parser.IvmParser(session, parent))
    // Refreshes of a DECIMAL AVG evaluate it with Spark's own AVG arithmetic (#343).
    ext.injectFunction(ExactDecimalAverage.Function)
    ext.injectFunction(FloatingPointBits.Function)
    ext.injectResolutionRule(session => new analyzer.ResolveStreamingWatermark(session))
    ext.injectResolutionRule(_ => analyzer.ResolvePathInputs)
    // Only a dry run resolves the stand-ins of views it was only asked to explain (#356).
    ext.injectResolutionRule(session => new commands.ResolveDryRunStandIns(session))
    ext.injectPostHocResolutionRule(_ => commands.OwnedInnerLifecycle.Listing)
    ext.injectPostHocResolutionRule(session => new analyzer.RetainedInputWriteGuard(session))
    ext.injectResolutionRule { session =>
      if (ChangePropagationFactory.forSession(session).requiresDmlInterception)
        new analyzer.IvmDmlInterceptorRule(session)
      else
        new NoOpRule
    }
    ext.injectOptimizerRule(session => new commands.RedundantWindowOrder(session))
    ext.injectOptimizerRule(SnapshotReplayPartitions.rule)
    ext.injectOptimizerRule(session => new optimizer.RuntimeDeltaSizeRule(session))
    ext.injectOptimizerRule(session => new optimizer.DistinctJoinReductionRule(session))
    ext.injectOptimizerRule(session => new optimizer.DeltaFirstOuterJoinRule(session))
    ext.injectOptimizerRule(session => new optimizer.KeyTestTransfer(session))
    ext.injectOptimizerRule(session => new optimizer.ReuseStreamProjection(session))
    ext.injectPlannerStrategy(session => new optimizer.BroadcastBoundedJoins(session))
    ext.injectQueryStageOptimizerRule(session => new optimizer.CoalesceBoundedJoinInputs(session))
    ext.injectQueryStageOptimizerRule(session => new optimizer.SkewedExistenceJoins(session))
    // Text that OpenIVM's own plans compare with a column stays exact when a scan is narrowed (#562).
    ext.injectOptimizerRule(session => new optimizer.TextScanGuard(session))
    // Delta's planner lists a table's files for every scan of it; settle each table version once instead.
    ext.injectPreCBORule(session => new optimizer.StreamKeyProjection(session))
    ext.injectPreCBORule(session => new optimizer.DeletionVectorScans(session))
    // A view whose stopped refresh policy change pinned files that VACUUM removed refuses typed (#379).
    ext.injectCheckRule(session => (plan: LogicalPlan) => commands.PinnedViewReads.check(session)(plan))
    ext.injectCheckRule(_ => analyzer.PlanningEnd)
    ext.injectColumnar(session => new streaming.StreamWinnerOutput(session))
    ext.injectColumnar(session => new org.apache.spark.sql.execution.window.WindowRepairPlanning(session))
    ext.injectColumnar(session => new executor.SourcelessScanConf(session))
    ext.injectPlannerStrategy { session =>
      if (ChangePropagationFactory.forSession(session).requiresDmlInterception)
        new analyzer.IvmStrategy(session)
      else
        NoOpStrategy
    }
    // A ROW_NUMBER over no PARTITION BY numbers its rows in every partition of a range-partitioned sort (#556).
    ext.injectPlannerStrategy(session => new optimizer.DistributedRowNumber(session))
  }
}

/** A resolution rule that never rewrites its input — used when DML
  * interception is disabled.
  */
private[spark] class NoOpRule extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan
}

/** A planner strategy that never emits a physical plan — used when DML
  * interception is disabled.
  */
private[spark] object NoOpStrategy extends SparkStrategyCompat {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = Nil
}
