package org.openivm.spark.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, ExprId, Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Deduplicate,
  EventTimeWatermark,
  Filter,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  Project,
  Sort,
  SubqueryAlias,
  View
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.SourceColumns

import scala.collection.mutable

/** The source columns a streaming table's query reads (#297). A change to any other source column, or to a column
  * comment, cannot change what the stream writes.
  */
private[streaming] object StreamingReadColumns {

  /** IDs of the attributes whose values reach the output or decide which rows `plan` emits. A projection passes on
    * only what its parent uses. A filter, aggregate, join, sort, limit, watermark or deduplication adds what it
    * references. Any other operator, and every subquery, uses all columns of its inputs.
    */
  def used(plan: LogicalPlan): Set[ExprId] = {
    val ids                                             = mutable.HashSet.empty[ExprId]
    def all(node: LogicalPlan): Set[ExprId]             = node.output.map(_.exprId).toSet
    def refs(expressions: Seq[Expression]): Set[ExprId] = expressions.flatMap(_.references.map(_.exprId)).toSet
    def visit(node: LogicalPlan, needed: Set[ExprId]): Unit = {
      ids ++= needed
      node.expressions.foreach(_.foreach {
        case subquery: SubqueryExpression => visit(subquery.plan, all(subquery.plan))
        case _                            => ()
      })
      node match {
        case project: Project     => visit(project.child, refs(project.projectList.filter(e => needed(e.exprId))))
        case filter: Filter       => visit(filter.child, needed ++ refs(Seq(filter.condition)))
        case alias: SubqueryAlias => visit(alias.child, needed)
        case view: View           => visit(view.child, needed)
        case aggregate: Aggregate =>
          visit(aggregate.child, refs(aggregate.groupingExpressions ++ aggregate.aggregateExpressions))
        case join: Join               => join.children.foreach(visit(_, needed ++ refs(join.condition.toSeq)))
        case sort: Sort               => visit(sort.child, needed ++ refs(sort.order))
        case limit: LocalLimit        => visit(limit.child, needed)
        case limit: GlobalLimit       => visit(limit.child, needed)
        case mark: EventTimeWatermark => visit(mark.child, needed + mark.eventTime.exprId)
        case dedup: Deduplicate       => visit(dedup.child, needed ++ dedup.keys.map(_.exprId))
        case other                    => other.children.foreach(child => visit(child, all(child)))
      }
    }
    visit(plan, all(plan))
    ids.toSet
  }

  /** `plan` as far as `used` goes: projections keep only what their parents use, and no column has a comment. */
  def normalized(plan: LogicalPlan, used: Set[ExprId]): LogicalPlan =
    plan
      .transformUp { case project: Project =>
        project.copy(projectList = project.projectList.filter(e => used(e.exprId)))
      }
      .transformAllExpressions {
        case attribute: AttributeReference if attribute.metadata.contains("comment") =>
          attribute.withMetadata(SourceColumns.withoutComment(attribute.metadata))
      }

  /** `frame` with each raw Delta source of its plan told which of its columns the query reads. */
  def annotate(frame: DataFrame): DataFrame = {
    val plan = frame.queryExecution.analyzed
    if (!StreamingPlanCompatibility.readsRawDelta(plan)) frame
    else {
      val ids = used(plan)
      StreamingDatasetAccess.ofRows(
        frame.sparkSession,
        StreamingPlanCompatibility.withReadColumns(plan, _.filter(attribute => ids(attribute.exprId)).map(_.name).toSet)
      )
    }
  }
}
