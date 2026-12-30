package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Window, WindowGroupLimit}
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.analyzer.WindowHintCompat
import org.openivm.spark.common.FeatureGate

/** Within each partition a unique prefix leaves no peers for the remaining sort keys to separate. */
private[spark] final class RedundantWindowOrder(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!FeatureGate.enabled(session) || !FeatureGate.redundantWindowOrderEnabled(session)) return plan
    lazy val keys = new UniqueKeys(session)
    plan.transformUp {
      case w: Window
          if w.orderSpec.size > 1 && !w.isStreaming && w.deterministic &&
            !WindowHintCompat.hinted(w) && !w.child.isInstanceOf[WindowGroupLimit] =>
        shorten(w, keys)
    }
  }

  private def shorten(w: Window, keys: UniqueKeys): Window = {
    val unique = keys.keysOf(w.child).filter(key => key.nonEmpty && key.forall(e => UniqueKeys.comparable(e.dataType)))
    def covers(terms: Seq[Expression]): Boolean = {
      val known = ExpressionSet(terms)
      unique.exists(_.forall(known.contains))
    }
    if (unique.isEmpty || covers(w.partitionSpec)) return w
    val prefix = (1 until w.orderSpec.size).find(n => covers(w.partitionSpec ++ w.orderSpec.take(n).map(_.child)))
    prefix.fold(w) { n =>
      val order = w.orderSpec.take(n)
      // Ranking functions also store the sort expressions as children. Keep those plans intact.
      val aliases = w.windowExpressions.map {
        case a @ Alias(e: WindowExpression, _)
            if e.windowSpec.orderSpec == w.orderSpec &&
              !e.windowFunction.isInstanceOf[RankLike] =>
          a.withNewChildren(Seq(e.copy(windowSpec = e.windowSpec.copy(orderSpec = order)))) match {
            case alias: Alias => alias
            case _            => return w
          }
        case _ => return w
      }
      w.copy(windowExpressions = aliases, orderSpec = order)
    }
  }
}
