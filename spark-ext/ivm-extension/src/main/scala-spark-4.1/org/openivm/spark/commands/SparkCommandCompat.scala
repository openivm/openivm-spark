package org.openivm.spark.commands

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum

private[commands] object SparkCommandCompat {
  def errorCondition(error: SparkThrowable): Option[String] =
    Option(error.getCondition)

  def nullableSumOverflow(sum: Sum): Boolean = sum.evalContext.evalMode != EvalMode.ANSI

  def replayableBuiltin(e: Expression): Boolean = e match {
    case _: TimestampAddInterval | _: Between | _: With | _: CommonExpressionDef | _: CommonExpressionRef => true
    case _ => false
  }
}
