package org.openivm.spark.commands

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum

private[commands] object SparkCommandCompat {
  def errorCondition(error: SparkThrowable): Option[String] =
    Option(error.getErrorClass)

  def nullableSumOverflow(sum: Sum): Boolean = sum.evalMode != EvalMode.ANSI

  def replayableBuiltin(e: Expression): Boolean = e.isInstanceOf[TimeAdd]
}
