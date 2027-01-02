package org.openivm.spark.commands

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions.EvalMode
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum

private[commands] object SparkCommandCompat {
  def errorCondition(error: SparkThrowable): Option[String] =
    Option(error.getCondition)

  def nullableSumOverflow(sum: Sum): Boolean = sum.evalContext.evalMode != EvalMode.ANSI
}
