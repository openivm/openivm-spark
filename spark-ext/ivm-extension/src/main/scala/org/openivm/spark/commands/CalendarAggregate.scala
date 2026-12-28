package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, EqualNullSafe, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Max, Median, Percentile, Sum}
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, JoinHint, LogicalPlan, Project}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant

/** A change in the filtered input can only affect the groups on its two images.
  * Keep both keys before consolidation. An update within one group can have
  * zero net multiplicity and still change its SUM or MAX.
  */
private[commands] object CalendarAggregate {
  import ClockedCdf.{Inputs, Plan, Update}

  private def unalias(column: NamedExpression): Expression = column match {
    case a: Alias => a.child
    case c        => c
  }

  private def supported(column: NamedExpression, static: Boolean): Boolean = unalias(column) match {
    case a: AggregateExpression if a.mode == Complete && !a.isDistinct && a.filter.isEmpty =>
      CdfNetChangeGrouping.supports(a.dataType) && AppendOnlyProjection.rowLocal(a) &&
      (if (static) a.aggregateFunction.isInstanceOf[Percentile] || a.aggregateFunction.isInstanceOf[Median]
       else a.aggregateFunction.isInstanceOf[Max] || a.aggregateFunction.isInstanceOf[Sum])
    case _ => false
  }

  def plan(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      static: Boolean = false
  ): Option[Plan] = query match {
    case a: Aggregate if sources.size == 1 && a.groupingExpressions.nonEmpty =>
      val groups         = a.groupingExpressions
      val (keys, values) = a.aggregateExpressions.splitAt(groups.size)
      val names          = a.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
      if (
        values.isEmpty || !values
          .forall(supported(_, static)) || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
        !groups.zip(keys).forall { case (group, key) =>
          group.references.nonEmpty && CdfNetChangeGrouping.lossless(group.dataType) && group
            .semanticEquals(unalias(key))
        }
      ) None
      else
        CalendarProjection.plan(spark, Project(keys, a.child), sources, now, static).flatMap { projection =>
          projection.frozen match {
            case Project(_, child) => Some(Grouped(a.copy(child = child), projection))
            case _                 => None
          }
        }
    case _ => None
  }

  private final case class Grouped(frozen: Aggregate, keys: CalendarProjection.Projection) extends Plan {
    val reason          = if (keys.static) "exact_percentile_groups" else "calendar_aggregate_cdf"
    val refreshType     = RefreshTypeCode.GroupRecompute
    val refreshTypeName = "GROUP_RECOMPUTE"
    override def unchanged(previous: Instant): Boolean = keys.unchanged(previous)

    def changes(input: Inputs): Option[Update] = keys.signedChanges(input).map { signed =>
      val affected = signed.drop(DistinctPresence.SignColumn).distinct()
      val current  = input.pinned.bind(input.spark, frozen.child, (_, _) => ())
      def rows(keys: org.apache.spark.sql.DataFrame) = {
        val right = keys.queryExecution.analyzed
        // A projected key may also be a bare attribute of the current input.
        val changed = Project(right.output.map(a => Alias(a, a.name)()), right)
        val matches = frozen.groupingExpressions
          .zip(changed.output)
          .map { case (key, value) => EqualNullSafe(key, value): Expression }
          .reduceLeft(And)
        val restricted = Join(current, changed, LeftSemi, Some(matches), JoinHint.NONE)
        StreamingDatasetAccess.ofRows(input.spark, frozen.copy(child = restricted))
      }
      Update(
        if (keys.static) reason else "calendar_aggregate_groups",
        () =>
          input
            .replaceKeys(affected, _ => StreamingDatasetAccess.ofRows(input.spark, frozen.copy(child = current)))(rows)
      )
    }
  }
}
