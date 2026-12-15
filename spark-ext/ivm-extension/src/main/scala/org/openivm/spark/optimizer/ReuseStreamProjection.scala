package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Literal, Lower, RegExpReplace, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.FeatureGate

/** A nested NULLIF can leave the same string normalization in several adjacent
  * stream projections. Reuse an already needed value. Do not lift expressions
  * out of branches, filters, or across the event-time watermark.
  */
final class ReuseStreamProjection(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!plan.isStreaming || !FeatureGate.enabled(session)) plan
    else
      plan
        .transformDown {
          case p: Project if p.isStreaming =>
            p.transformExpressionsDown { case outer @ RegExpReplace(inner: RegExpReplace, _, _, _) =>
              foldDelimiter(inner, outer)
            }
        }
        .transformDown { case project @ Project(_, Project(fields, _)) =>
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

  // Collapsing runs of a literal and then dropping the final delimiter
  // removes exactly the characters followed by another copy or the end.
  private def foldDelimiter(inner: RegExpReplace, outer: RegExpReplace): RegExpReplace = inner.rep match {
    case Literal(value, StringType) if value != null && inner.subject.dataType == StringType =>
      val c = value.toString
      if (
        c.length == 1 && c.head >= ' ' && c.head <= '~' &&
        !"[](){}.*+?\\^$|".contains(c.head) &&
        inner.regexp == Literal(c + "+") && outer.regexp == Literal(c + "$") && outer.rep == Literal("") &&
        inner.pos == Literal(1) && outer.pos == Literal(1)
      )
        outer.copy(subject = inner.subject, regexp = Literal(c + "(?=" + c + "|$)"))
      else outer
    case _ => outer
  }
}
