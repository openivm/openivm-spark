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

  /** A With's body, and the definition that each of its references reads. */
  def commonBinding(expression: Expression): Option[(Expression, Expression => Option[Expression])] =
    expression match {
      case binding: With =>
        val definition: Expression => Option[Expression] = {
          case ref: CommonExpressionRef => binding.defs.find(_.id == ref.id).map(_.child)
          case _                        => None
        }
        Some(binding.child -> definition)
      case _ => None
    }

  /** `expression` with each With's references replaced by the definitions they read, which With numbers apart. */
  def inlineCommon(expression: Expression): Expression =
    expression.transformUp { case binding: With =>
      binding.child.transformUp { case ref: CommonExpressionRef =>
        binding.defs.find(_.id == ref.id).map(_.child).getOrElse(ref)
      }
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
