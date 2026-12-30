package org.openivm.spark.analyzer

import org.apache.spark.sql.Strategy
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, LogicalPlan, Window}
import org.apache.spark.unsafe.types.CalendarInterval

private[spark] abstract class SparkStrategyCompat extends Strategy

/** Spark 3.5 windows carry no planning hint. */
private[spark] object WindowHintCompat {
  def hinted(window: Window): Boolean = false
}

private[analyzer] object EventTimeWatermarkCompat {
  def apply(
      eventTime: Attribute,
      delay: CalendarInterval,
      child: LogicalPlan
  ): EventTimeWatermark =
    EventTimeWatermark(eventTime, delay, child)
}
