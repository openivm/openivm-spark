package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Max, Min}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types.{DateType, DayTimeIntervalType, TimestampType}
import java.time.Instant
import scala.util.Try

/** A daily calendar from min(start) to a statement cutoff contains every
  * generated interval day up to that cutoff exactly once. If the interval
  * starts come from that same input, remove both the calendar join and the
  * global aggregate. Keep the general repair for any changed calendar bound.
  */
private[commands] object InventoryCalendar {
  private def value(e: Expression): Expression = e match {
    case a: Alias => a.child
    case _        => e
  }
  private def below(p: Project, term: Expression): Expression = {
    val mapping = AttributeMap(p.output.zip(p.projectList.map(value)))
    term.transformUp { case a: Attribute if mapping.contains(a) => mapping(a) }
  }

  def daily(g: Generate): Sequence = {
    require(!g.outer && g.generatorOutput.size == 1 && g.generatorOutput.head.dataType == DateType)
    g.generator match {
      case Explode(seq: Sequence) if seq.start.dataType == DateType && seq.stop.dataType == DateType =>
        val step = seq.stepOpt.get
        require(
          step.dataType.isInstanceOf[DayTimeIntervalType] && step.foldable &&
            step.eval() == java.util.concurrent.TimeUnit.DAYS.toMicros(1L)
        )
        seq
      case _ => throw new IllegalArgumentException("Expected a sequence of days")
    }
  }

  // Trace the interval start through projections and row-preserving windows.
  // Never cross a join that can introduce rows outside the aggregate's input.
  def trace(term: Expression, plan: LogicalPlan, stop: LogicalPlan): Expression = {
    require(term.references.subsetOf(plan.outputSet))
    if (plan eq stop) term
    else
      plan match {
        case p: Project                     => trace(below(p, term), p.child, stop)
        case _: Filter | _: Window          => trace(term, plan.children.head, stop)
        case j: Join if j.joinType == Cross => trace(term, j.left, stop)
        case _                              => throw new IllegalArgumentException(plan.nodeName)
      }
  }

  /** `query` without its calendar. With `sameDay`, only while the calendar ends on the day it ended at `previous`. */
  def local(
      query: LogicalPlan,
      scalar: Join,
      calendar: Join,
      previous: Instant,
      at: Instant,
      sameDay: Boolean = true
  ): Option[LogicalPlan] =
    Try {
      require(calendar.joinType == Inner && scalar.joinType == Cross && scalar.condition.isEmpty)
      val EqualTo(day: Attribute, point: Attribute) = calendar.condition.get: @unchecked
      val columns = calendar.right match {
        case h: ResolvedHint => h.child
        case p               => p
      }
      val (grid, fields) = columns match {
        case p: Project  => (p.child.asInstanceOf[Generate], p.projectList.map(value))
        case g: Generate => (g, g.output)
        case _           => throw new IllegalArgumentException(columns.nodeName)
      }
      val right     = daily(grid)
      val generated = grid.generatorOutput.head
      require(
        columns.outputSet.contains(point) && fields(columns.output.indexWhere(_.semanticEquals(point)))
          .semanticEquals(generated)
      )
      require(fields.forall(_.references.subsetOf(AttributeSet(Seq(generated)))))
      val bounds = grid.child.asInstanceOf[Aggregate]
      require(bounds.sameResult(scalar.right) && bounds.groupingExpressions.isEmpty)
      val Seq(lo, hi) = bounds.output: @unchecked
      require(right.start.semanticEquals(lo))
      val source = bounds.child.asInstanceOf[Join]
      require(source.joinType == Cross && source.condition.isEmpty)
      def term(i: Int) = {
        val a = value(bounds.aggregateExpressions(i)).asInstanceOf[AggregateExpression]
        require(a.filter.isEmpty)
        a.aggregateFunction
      }
      val start  = term(0).asInstanceOf[Min].child
      val end    = term(1).asInstanceOf[Max].child
      val cutoff = source.right.asInstanceOf[Project]
      require(
        cutoff.child.isInstanceOf[OneRowRelation] && end.references.nonEmpty && end.references.subsetOf(
          cutoff.outputSet
        )
      )
      val clock = below(cutoff, end)
      require(clock.exists(_.isInstanceOf[CurrentTimestamp]) && clock.dataType == TimestampType)
      val days = calendar.left match {
        case p: Project  => p.child.asInstanceOf[Generate]
        case g: Generate => g
        case other       => throw new IllegalArgumentException(other.nodeName)
      }
      require(trace(day, calendar.left, days).semanticEquals(days.generatorOutput.head))
      val base   = source.left.asInstanceOf[Project]
      val path   = Iterator.iterate(Option(days.child))(_.flatMap(_.children.headOption)).takeWhile(_.nonEmpty).flatten
      val common = path.find(_.sameResult(base.child)).get
      require(common.output.map(_.dataType) == base.child.output.map(_.dataType))
      val from    = trace(daily(days).start, days.child, common)
      val mapping = AttributeMap(base.child.output.zip(common.output))
      val minimum = below(base, start).transformUp { case a: Attribute => mapping(a) }
      require(from.semanticEquals(minimum))
      def date(e: Expression, key: Attribute): Literal = {
        require(e.references == AttributeSet(Seq(key)))
        def eval(time: Instant) = {
          val fixed = clock.transformUp { case _: CurrentTimestamp =>
            Literal.create(java.sql.Timestamp.from(time), TimestampType)
          }
          val term = e
            .transformUp { case a: Attribute if a.semanticEquals(key) => fixed }
            .transformDown { case r: RuntimeReplaceable => r.replacement }
          require(term.foldable)
          term.eval()
        }
        val d = eval(at)
        require(d != null && (!sameDay || d == eval(previous)))
        Literal.create(d, DateType)
      }
      val last  = date(right.stop, hi)
      val limit = scalar.right.output(1)
      def limitDate(e: Expression): Boolean =
        !e.isInstanceOf[NamedExpression] && e.references == AttributeSet(Seq(limit)) && e.dataType == DateType
      val local = calendar.left
        .transformDown { case j: Join if j eq scalar => j.left }
        .transformAllExpressions {
          case e if limitDate(e) => date(e, limit)
        }
      require(local.resolved)
      val aliases = fields.zip(columns.output).map { case (e, a) =>
        Alias(e.transformUp { case x: Attribute if x.semanticEquals(generated) => day }, a.name)(
          exprId = a.exprId,
          qualifier = a.qualifier
        )
      }
      val result    = Project(local.output ++ aliases, Filter(LessThanOrEqual(day, last), local))
      val rewritten = query.transformDown { case j: Join if j eq calendar => result }
      require(rewritten.resolved && !rewritten.exists(_ eq scalar))
      rewritten
    }.toOption
}
