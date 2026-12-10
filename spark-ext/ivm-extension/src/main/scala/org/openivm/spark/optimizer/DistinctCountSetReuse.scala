package org.openivm.spark.optimizer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Cast, NamedExpression, Size}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, CollectSet, Count}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.trees.TreePattern.AGGREGATE
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{LongType, StringType}

private[spark] object DistinctCountSetReuse {
  def apply(spark: SparkSession, frame: DataFrame): DataFrame = {
    val analyzed = frame.queryExecution.analyzed
    val rewritten = analyzed.transformUpWithPruning(_.containsPattern(AGGREGATE)) { case aggregate: Aggregate =>
      val sets = aggregate.aggregateExpressions.flatMap(_.collect {
        case expr @ AggregateExpression(set: CollectSet, _, false, None, _)
            if set.child.deterministic && set.child.dataType == StringType =>
          set.child -> expr
      })
      if (sets.isEmpty) aggregate
      else {
        val outputs = aggregate.aggregateExpressions.map { output =>
          output
            .transformUp { case expr @ AggregateExpression(Count(Seq(child)), mode, true, None, _) =>
              // Both aggregates ignore nulls. Binary strings also have identical set equality.
              sets
                .collectFirst {
                  case (input, set) if mode == set.mode && input.semanticEquals(child) =>
                    Cast(Size(set, legacySizeOfNull = false), LongType)
                }
                .getOrElse(expr)
            }
            .asInstanceOf[NamedExpression]
        }
        if (outputs == aggregate.aggregateExpressions) aggregate else aggregate.copy(aggregateExpressions = outputs)
      }
    }
    if (rewritten eq analyzed) frame else StreamingDatasetAccess.ofRows(spark, rewritten)
  }
}
