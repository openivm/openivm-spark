package org.openivm.spark.commands

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExprId, Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Expand, Generate, LogicalPlan, Repartition, Union}
import org.apache.spark.sql.execution.LogicalRDD

import scala.collection.mutable

private[commands] object StableGrouping {

  /** `rows` for a grouping by all of `columns`, distributed by those that Spark computes the same again.
    *
    * A sum of floating-point values can end in other digits when a lost executor makes Spark add them again, in another
    * order. If those digits chose the partition, a row could then reach two partitions or none. Spark needs no second
    * shuffle to group by all columns after this one. Rows without such a sum stay as they are.
    */
  def distributed(rows: DataFrame, columns: Seq[String]): DataFrame =
    rows.queryExecution.analyzed match {
      case Repartition(1, _, _) => rows
      case plan =>
        val moving = varying(InlineCTE(alwaysInline = true)(plan))
        val keys   = plan.output.filter(a => columns.contains(a.name))
        if (!keys.exists(a => moving(a.exprId))) rows
        else
          keys.filterNot(a => moving(a.exprId) || RepairLimit.floating(a.dataType)) match {
            case Nil    => rows.repartition(1)
            case stable => rows.repartition(stable.map(a => rows.col(DistinctPresence.quote(a.name))): _*)
          }
    }

  /** Whether Spark can compute other rows when it computes `rows` again: a value or the rows themselves depend on a sum
    * of floating-point values, or on staged rows that may (#842).
    */
  def varies(rows: DataFrame): Boolean =
    varying(
      InlineCTE(alwaysInline = true)(rows.queryExecution.analyzed),
      DetachedRows.fixed,
      DetachedRows.varying
    ).nonEmpty

  // The attributes that depend on a sum of floating-point values. Staged rows no longer tell how they were computed,
  // unless they are `fixed`.
  private def varying(
      plan: LogicalPlan,
      fixed: RDD[_] => Boolean = _ => false,
      varied: RDD[_] => Boolean = _ => false
  ): Set[ExprId] = {
    val found = mutable.Set.empty[ExprId]
    def moves(e: Expression): Boolean = e.exists {
      case a: AggregateExpression if RepairLimit.addsFloats(a.aggregateFunction) => true
      case s: SubqueryExpression =>
        val inner = varying(s.plan, fixed, varied)
        s.plan.output.exists(a => inner(a.exprId))
      case a: Attribute => found(a.exprId)
      case _            => false
    }
    plan.foreachUp { node =>
      node match {
        case staged: LogicalRDD if !fixed(staged.rdd) =>
          found ++= staged.output.filter(a => varied(staged.rdd) || RepairLimit.floating(a.dataType)).map(_.exprId)
        case union: Union =>
          found ++= union.output.indices
            .filter(i => union.children.exists(child => found(child.output(i).exprId)))
            .map(i => union.output(i).exprId)
        case expand: Expand =>
          found ++= expand.output.indices
            .filter(i => expand.projections.exists(row => moves(row(i))))
            .map(i => expand.output(i).exprId)
        case generate: Generate if moves(generate.generator) => found ++= generate.generatorOutput.map(_.exprId)
        case _                                               => ()
      }
      node.expressions.foreach(_.foreach {
        case a: Alias if moves(a.child) => found += a.exprId
        case _                          => ()
      })
    }
    found.toSet
  }
}
