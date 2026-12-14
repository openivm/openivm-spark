package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Lower, RegExpReplace, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.FeatureGate

/** A nested NULLIF can leave the same string normalization in several adjacent
  * stream projections. Reuse an already needed value. Do not lift expressions
  * out of branches, filters, or across the event-time watermark.
  */
final class ReuseStreamProjection(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!plan.isStreaming || !FeatureGate.enabled(session)) plan
    else
      plan.transformDown { case project @ Project(_, Project(fields, _)) =>
        val available = fields.collect {
          case a @ Alias(e @ (_: RegExpReplace | _: Lower), _)
              if project.references.contains(a.toAttribute) && e.deterministic &&
                !e.exists(_.isInstanceOf[SubqueryExpression]) =>
            (e: Expression) -> a.toAttribute
        }.toMap
        if (available.isEmpty) project
        else
          project.transformExpressionsDown {
            case e @ (_: RegExpReplace | _: Lower) if available.contains(e) => available(e)
          }
      }
}
