package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.Expression

private[commands] object SparkExpressionCompat {
  def isCommonExpressionBinding(expression: Expression): Boolean = false

  def commonBinding(expression: Expression): Option[(Expression, Expression => Option[Expression])] = None

  def inlineCommon(expression: Expression): Expression = expression

  def normalizeHavingCondition(expression: Expression): Expression = expression
}
