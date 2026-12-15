package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, MaxBy}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, ProjectExec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.types.{DataType, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.commands.CdfNetChangeGrouping

/** A watermark emits one max_by buffer per closed group in append mode.
 * Keep Spark's grouping, shuffle and checkpoint writer. The final sort and
 * merge see only one value per key. No parent may rely on the sort order.
 */
private[spark] final class StreamWinnerOutput(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan = plan match {
      case p @ ProjectExec(fields, a: SortAggregateExec)
          if a.isStreaming && fields.forall(_.deterministic) && FeatureGate.enabled(session) =>
        finalizeWinner(a).map(out => p.copy(child = out)).getOrElse(p)
      case _ => plan
    }
  }

  private def exact(dataType: DataType): Boolean = dataType match {
    case t: StructType => t.fields.forall(f => exact(f.dataType))
    case _             => CdfNetChangeGrouping.lossless(dataType)
  }

  private def finalizeWinner(a: SortAggregateExec): Option[ProjectExec] = for {
    sort <- Option(a.child).collect { case s: SortExec if !s.global => s }
    store = sort.child
    keys <- StreamingPlanCompatibility.appendStateKeys(store)
    if keys.nonEmpty && keys == a.groupingExpressions && keys.forall(k => exact(k.dataType))
    if a.initialInputBufferOffset == keys.size && store.output.take(keys.size) == keys
    if a.aggregateExpressions.size == 1 && a.aggregateAttributes.size == 1 && a.resultExpressions.size == 1
    agg = a.aggregateExpressions.head
    if agg.mode == Final && !agg.isDistinct && agg.filter.isEmpty
    m <- Option(agg.aggregateFunction).collect { case fn: MaxBy if !fn.right.nullable => fn }
    buffer = store.output.drop(keys.size)
    if buffer.map(_.dataType) == m.aggBufferAttributes.map(_.dataType)
    value <- m.evaluateExpression match {
      case v: Attribute => buffer.lift(m.aggBufferAttributes.indexOf(v))
      case _            => None
    }
    output <- a.resultExpressions.head match {
      case alias @ Alias(attr: Attribute, _) if attr == a.aggregateAttributes.head =>
        Some(
          Alias(value, alias.name)(
            exprId = alias.exprId,
            qualifier = alias.qualifier,
            explicitMetadata = alias.explicitMetadata
          )
        )
      case _ => None
    }
    result = ProjectExec(Seq(output), store)
    if result.schema == a.schema
  } yield result
}
