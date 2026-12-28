package org.openivm.spark.analyzer

import java.util.UUID

import org.apache.spark.sql.classic.Strategy
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, LogicalPlan, Window}
import org.apache.spark.unsafe.types.CalendarInterval

private[spark] abstract class SparkStrategyCompat extends Strategy

/** Whether a window carries a planning hint, which Spark 4 lets an extension attach for its own strategy. */
private[spark] object WindowHintCompat {
  def hinted(window: Window): Boolean = window.hint.nonEmpty
}

private[analyzer] object EventTimeWatermarkCompat {
  def apply(
      eventTime: Attribute,
      delay: CalendarInterval,
      child: LogicalPlan
  ): EventTimeWatermark =
    EventTimeWatermark(UUID.randomUUID(), eventTime, delay, child)
}
