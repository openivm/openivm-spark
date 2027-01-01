package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.openivm.spark.common.{ChangeFeedMode, ChangePropagationFactory, DeltaSourcePolicy, RefreshPolicy}

private[commands] object HiddenMvDefinition {

  /** Eligibility is not execution authority: the lifecycle must still bind the pair, input cut and approval. */
  def admit(
      spark: SparkSession,
      child: TableIdentifier,
      querySql: String,
      analyzed: LogicalPlan,
      sourceOptions: Seq[DeltaSourcePolicy.Declaration]
  ): Option[ClockFreeCore.Split] =
    if (ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf) None
    else
      ClockFreeCore.split(spark, querySql, analyzed).filter { split =>
        val result = MvDryCompile.dryCompile(
          spark,
          child,
          split.coreSql,
          policy = RefreshPolicy.IncrementalStrict,
          sourceOptions = sourceOptions
        )
        MvDefinitionEligibility
          .assess(
            spark,
            child,
            split.coreSql,
            RefreshPolicy.IncrementalStrict,
            sourceOptions,
            Map.empty,
            result
          )
          .blockers
          .isEmpty
      }
}
