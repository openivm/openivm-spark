package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project, SubqueryAlias}
import org.openivm.spark.common.{NestedGroupChanges, RefreshTypeCode}

import scala.util.Try

/** Aggregates over the groups of another aggregate, such as a COUNT(*) over a grouped subquery, whose changes a view's
  * compiled program adds to its stored rows wrongly (#495). A refresh rewrites the inner aggregate's change into the
  * change in its groups' rows ([[NestedGroupChanges]]) where it can. It can't where the program reads the inner
  * aggregate over another aggregate, a join or a union, which [[NestedGroupChanges.proof]] reports, or where the query
  * filters the inner groups, as a HAVING or a WHERE over a grouped subquery does: the program drops that filter. A
  * program that recomputes the view's rows, as it does for a MIN, MAX or COUNT(DISTINCT) of the groups, is exact.
  */
private[commands] object NestedGroups {
  private val Applied =
    Set(RefreshTypeCode.AggregateGroup, RefreshTypeCode.SimpleAggregate, RefreshTypeCode.AggregateHaving)

  /** The inputs of the aggregates over other aggregates' groups whose changes the program of a view of `plan`,
    * compiled as `refreshType` and proven as `proof`, adds to the view wrongly.
    */
  def unmaintained(plan: => LogicalPlan, refreshType: Int, proof: NestedGroupChanges.Proof): Seq[String] =
    if (!Applied(refreshType) || !proof.applied || proof.sources.isEmpty) Nil
    else if (proof.unproven.nonEmpty) proof.unproven
    else if (filtered(plan)) proof.sources
    else Nil

  /** Whether `plan` aggregates the groups of another aggregate. */
  def nested(plan: LogicalPlan): Boolean =
    inlined(plan).exists {
      case a: Aggregate => a.child.exists(_.isInstanceOf[Aggregate])
      case _            => false
    }

  private def filtered(plan: LogicalPlan): Boolean = {
    def through(node: LogicalPlan, seen: Boolean): Boolean = node match {
      case _: Aggregate     => seen
      case f: Filter        => through(f.child, seen = true)
      case p: Project       => through(p.child, seen)
      case a: SubqueryAlias => through(a.child, seen)
      case _                => false
    }
    inlined(plan).exists {
      case a: Aggregate => through(a.child, seen = false)
      case _            => false
    }
  }

  private def inlined(plan: LogicalPlan): LogicalPlan = Try(InlineCTE(alwaysInline = true)(plan)).getOrElse(plan)
}
