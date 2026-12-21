package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.analysis.TempResolvedColumn
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Between,
  CommonExpressionDef,
  CommonExpressionRef,
  Expression,
  GreaterThanOrEqual,
  LessThanOrEqual,
  With
}

private[commands] object SparkExpressionCompat {
  // Spark 4 binds the first argument of NULLIF once. Its definition is a child of With.
  def isCommonExpressionBinding(expression: Expression): Boolean = expression match {
    case _: With | _: CommonExpressionDef | _: CommonExpressionRef => true
    case _                                                         => false
  }

  def normalizeHavingCondition(expression: Expression): Expression =
    expression.transformDown {
      case between: Between =>
        And(
          GreaterThanOrEqual(between.input, between.lower),
          LessThanOrEqual(between.input, between.upper)
        )
      case temp: TempResolvedColumn => temp.child
    }
}
