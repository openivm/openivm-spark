package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  CaseWhen,
  Expression,
  IsNull,
  Literal,
  Lower,
  NamedExpression,
  RegExpReplace,
  SubqueryExpression,
  XxHash64
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.internal.SQLConf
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
            val shared =
              if (session.sessionState.conf.getConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE)) p else shareGuard(p)
            shared.transformExpressionsDown { case outer @ RegExpReplace(inner: RegExpReplace, _, _, _) =>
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

  // CASE tests its first condition for every row. Share only a value already
  // needed by that null test, never a computation local to just one branch.
  private def shareGuard(p: Project): Project = {
    def guarded(e: Expression): Option[CaseWhen] = e match {
      case XxHash64(Seq(child), _) => guarded(child)
      case CaseWhen(Seq((IsNull(value: CaseWhen), _)), Some(other))
          if value.dataType == StringType && value.deterministic && value.references.nonEmpty &&
            value.references.subsetOf(p.child.outputSet) && value.exists(_.isInstanceOf[RegExpReplace]) &&
            !value.exists(_.isInstanceOf[SubqueryExpression]) && other.exists(_ == value) =>
        Some(value)
      case _ => None
    }

    val inputs = p.projectList.collect { case Alias(e, _) => e }.flatMap(guarded).distinct
    if (inputs.isEmpty) p
    else {
      val aliases = inputs.zipWithIndex.map { case (e, i) => Alias(e, s"_normalized_$i")() }
      val refs    = inputs.zip(aliases.map(_.toAttribute)).toMap
      val columns = p.projectList.map(_.transformDown {
        case e: CaseWhen if refs.contains(e) => refs(e)
      }.asInstanceOf[NamedExpression])
      p.copy(projectList = columns, child = Project(p.child.output ++ aliases, p.child))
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
