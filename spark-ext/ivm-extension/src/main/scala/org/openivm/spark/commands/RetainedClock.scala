package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DateType, TimestampType}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import java.time.{Instant, ZoneId}

// For a ranked summary, a clock can affect its labels but never the group
// membership or ordering. Require all operands of those labels to be stored.
private[commands] final case class RetainedClock(
    frozen: LogicalPlan,
    labels: Map[ExprId, Expression],
    continuous: Boolean
) {
  def update(rows: DataFrame): DataFrame = {
    val plan = rows.queryExecution.analyzed
    require(
      ClockedCdf.sameColumns(plan.output.map(a => a.name -> a.dataType), frozen.output.map(a => a.name -> a.dataType))
    )
    val current = AttributeMap(frozen.output.zip(plan.output))
    StreamingDatasetAccess.ofRows(
      rows.sparkSession,
      Project(
        frozen.output.map { field =>
          labels.get(field.exprId).fold[NamedExpression](current(field)) { e =>
            Alias(e.transform { case a: Attribute => current(a) }, field.name)()
          }
        },
        plan
      )
    )
  }
}

private[commands] object RetainedClock {
  def analyze(root: LogicalPlan, now: Instant, zone: String): RetainedClock = {
    val micros = DateTimeUtils.instantToMicros(now)
    val today  = now.atZone(ZoneId.of(zone, ZoneId.SHORT_IDS)).toLocalDate.toEpochDay.toInt
    def ticks(e: Expression): Boolean = e.exists {
      case _: CurrentTimestamp | _: CurrentDate => true
      case _                                    => false
    }
    def freeze: PartialFunction[Expression, Expression] = {
      case _: CurrentTimestamp => Literal(micros, TimestampType)
      case d: CurrentDate      => require(d.timeZoneId.forall(_ == zone)); Literal(today, DateType)
    }
    def identityOf(e: Expression): Expression = e match {
      case a: Alias                                  => identityOf(a.child)
      case c: Cast if c.dataType == c.child.dataType => identityOf(c.child)
      case _                                         => e
    }
    def visit(p: LogicalPlan): Map[ExprId, Expression] = {
      val input = p.children.flatMap(visit).toMap
      if (input.isEmpty && !p.expressions.exists(ticks)) return Map.empty
      def uses(e: Expression): Boolean = ticks(e) || e.references.exists(a => input.get(a.exprId).exists(ticks))
      p match {
        case project: Project =>
          project.projectList.map { e =>
            require(e.deterministic && !SubqueryExpression.hasSubquery(e))
            e.exprId -> identityOf(e).transformUp { case a: Attribute => input.getOrElse(a.exprId, a) }
          }.toMap
        case _: SubqueryAlias => input
        case j: Join if j.joinType == Inner || j.joinType == LeftOuter =>
          require(!j.condition.exists(uses))
          require(j.joinType == Inner || j.right.output.forall(a => !input.contains(a.exprId)))
          input
        case w: Window =>
          require(!w.expressions.exists(uses))
          input
        case _ => throw new IllegalArgumentException("clock used below projection")
      }
    }
    val printed = visit(root)
    val stable  = root.output.filterNot(e => printed.get(e.exprId).exists(ticks))
    // Substitute the saved value of a complete expression before descending
    // into it. If even one operand is hidden we cannot refresh the label.
    def saved(e: Expression): Option[Attribute] =
      stable.find(col => identityOf(printed.getOrElse(col.exprId, col)) == e)
    val labels = root.output.flatMap { a =>
      printed.get(a.exprId).filter(ticks).map { e =>
        val restored = e.transformDown {
          case sub if sub.references.nonEmpty && !ticks(sub) && saved(sub).isDefined => saved(sub).get
        }
        require(restored.references.subsetOf(AttributeSet(stable)))
        a.exprId -> restored.transform(freeze)
      }
    }.toMap
    require(labels.nonEmpty)
    RetainedClock(
      root.transformAllExpressions(freeze),
      labels,
      root.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp])))
    )
  }
}
