package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{IntegerType, LongType}

/** A literal domain crossed with a sequence from a singleton aggregate.
  * Each partition has its own running totals, but all see the same calendar.
  * If its endpoints move, all domain keys need repair, even unobserved ones.
  */
private[commands] final case class CalendarDomain(join: Join, bounds: LogicalPlan) {
  def affected(input: ClockedCdf.Inputs, bind: LogicalPlan => LogicalPlan, keys: DataFrame): DataFrame = {
    require(keys.columns.length == 1)
    val spark  = input.spark
    val domain = StreamingDatasetAccess.ofRows(spark, join.left)
    // If changes already cover every calendar partition, an endpoint
    // change cannot widen the repair. Avoid rereading both histories.
    // One feed can cover several labels, even if another input did not
    // publish a version. Only the set of actual keys proves coverage.
    if (domain.schema.head.dataType == keys.schema.head.dataType && domain.except(keys).isEmpty) return keys
    val previous = input.priorRows(input.before.initialRows(spark, bounds))
    val current  = StreamingDatasetAccess.ofRows(spark, bind(bounds))
    // Each side has exactly one row. A one-way difference distinguishes
    // both growth and shrinkage, including NULL transitions.
    val changed = previous.exceptAll(current).select()
    keys.union(domain.crossJoin(changed)).distinct()
  }
}

private[commands] object CalendarDomain {
  private def parameter(plan: LogicalPlan): Option[Expression] = plan match {
    case a: SubqueryAlias => parameter(a.child)
    case Project(Seq(field), child) =>
      val value = field match { case a: Alias => a.child; case _ => field }
      if (value.foldable && value.deterministic && child.isInstanceOf[OneRowRelation]) Some(value)
      else if (child.output.size == 1 && value.semanticEquals(child.output.head)) parameter(child)
      else None
    case _ => None
  }

  // Inline only a scalar SELECT of a constant from exactly one row.
  def constant(s: ScalarSubquery): Expression = parameter(s.plan).getOrElse(s)

  private def literalDomain(node: LogicalPlan): Boolean = node match {
    case a: SubqueryAlias  => literalDomain(a.child)
    case p: Project        => literalDomain(p.child)
    case _: OneRowRelation => true
    case u: Union          => u.children.forall(literalDomain)
    case _                 => false
  }

  def singleton(node: LogicalPlan): Boolean = node match {
    case a: SubqueryAlias                                      => singleton(a.child)
    case p: Project                                            => singleton(p.child)
    case _: OneRowRelation                                     => true
    case a: Aggregate                                          => a.groupingExpressions.isEmpty
    case j: Join if j.joinType == Cross && j.condition.isEmpty => singleton(j.left) && singleton(j.right)
    case _                                                     => false
  }

  private def endpoints(node: LogicalPlan): Option[LogicalPlan] = node match {
    case a: SubqueryAlias => endpoints(a.child)
    case p: Project       => endpoints(p.child)
    case g: Generate
        if singleton(g.child) && g.child.output.forall(a => a.dataType == IntegerType || a.dataType == LongType) =>
      g.generator match {
        case Explode(_: Sequence) => Some(g.child)
        case _                    => None
      }
    case _ => None
  }

  def find(plan: LogicalPlan): Option[CalendarDomain] = plan.collect {
    case j: Join
        if j.joinType == Cross && j.condition.isEmpty && j.left.output.size == 1 &&
          literalDomain(j.left) =>
      endpoints(j.right).map(CalendarDomain(j, _))
  }.flatten match { case Seq(domain) => Some(domain); case _ => None }
}
