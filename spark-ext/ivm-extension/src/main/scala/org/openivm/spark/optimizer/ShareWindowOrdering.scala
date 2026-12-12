package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Ascending,
  Attribute,
  Expression,
  EqualTo,
  Lag,
  Literal,
  NullsFirst,
  RowNumber,
  WindowExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  Repartition,
  Window,
  WindowGroupLimit
}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.StreamingDatasetAccess

/** After top-1 per (K, d), LAG over K ordered by d sees one row per d.
  * Spark can nevertheless shuffle again from hash(K, d, 1) to hash(K, 1).
  * Expose the existing singleton only after ranking. This leaves both
  * partial and final winner selection unchanged, even for ties.
  */
private[spark] object ShareWindowOrdering {
  def apply(frame: DataFrame): DataFrame = {
    val partitions = frame.sparkSession.sessionState.conf.numShufflePartitions
    if (
      partitions != 1 || !frame.queryExecution.analyzed.exists {
        case w: Window => w.windowExpressions.exists(_.exists(_.isInstanceOf[Lag]))
        case _         => false
      }
    ) return frame

    val plan = frame.queryExecution.optimizedPlan
    val updated = plan.transformUp {
      case outer: Window
          if outer.partitionSpec.nonEmpty && outer.orderSpec.size == 1 &&
            outer.partitionSpec.forall(_.isInstanceOf[Attribute]) && outer.orderSpec.head.child
              .isInstanceOf[Attribute] &&
            outer.orderSpec.head.direction == Ascending && outer.orderSpec.head.nullOrdering == NullsFirst &&
            outer.windowExpressions.forall(_.exists(_.isInstanceOf[Lag])) =>
        val complete = outer.partitionSpec :+ outer.orderSpec.head.child
        outer.child match {
          case projected @ Project(fields, Filter(EqualTo(a: Attribute, Literal(1, _)), inner: Window))
              if fields.forall(_.isInstanceOf[Attribute]) && sameKeys(inner.partitionSpec, complete) =>
            (inner.windowExpressions, inner.child) match {
              case (
                    Seq(r @ Alias(WindowExpression(_: RowNumber, _), _)),
                    WindowGroupLimit(keys, order, _: RowNumber, 1, input)
                  )
                  if r.exprId == a.exprId && sameKeys(keys, complete) && order == inner.orderSpec &&
                    ordinaryFileInput(input) =>
                outer.copy(child = Repartition(partitions, shuffle = false, projected))
              case _ => outer
            }
          case _ => outer
        }
    }
    if (updated.fastEquals(plan)) frame
    else {
      val result = StreamingDatasetAccess.ofRows(frame.sparkSession, updated)
      if (result.schema == frame.schema) result else frame
    }
  }

  private def sameKeys(left: Seq[Expression], right: Seq[Expression]): Boolean =
    left.size == right.size && left.zip(right).forall { case (a, b) => a.semanticEquals(b) }

  // A bucketed scan or a user repartition can already supply a clustered
  // multi-task input, even when the session requests a single shuffle partition.
  private def ordinaryFileInput(plan: LogicalPlan): Boolean = plan match {
    case leaf: LogicalRelation =>
      leaf.relation match {
        case files: HadoopFsRelation => files.bucketSpec.isEmpty
        case _                       => false
      }
    case _: Filter | _: Project | _: Join | _: Aggregate => plan.children.forall(ordinaryFileInput)
    case _                                               => false
  }
}
