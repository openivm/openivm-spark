package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.Expression

private[commands] object SparkExpressionCompat {
  def isCommonExpressionBinding(expression: Expression): Boolean = false

  def normalizeHavingCondition(expression: Expression): Expression = expression
}
