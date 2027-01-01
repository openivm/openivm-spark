package org.apache.spark.sql.execution.window

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}
import org.openivm.spark.common.FeatureGate

class WindowRepairPlanning(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan =
      if (!FeatureGate.enabled(session) || session.sparkContext.getLocalProperty(WindowRepairPlanning.Scope) != "true")
        plan
      else
        plan.transformUp {
          case w: WindowExec
              if w.getClass == classOf[WindowExec] && w.partitionSpec.nonEmpty &&
                !w.windowExpression.exists(_.exists {
                  // Spark repeatedly seeks to different offsets of a shrinking frame. Keep its indexed spill runs there.
                  case SpecifiedWindowFrame(_, start, UnboundedFollowing) => start != UnboundedPreceding
                  case _                                                  => false
                }) =>
            RepairWindowExec(w.windowExpression, w.partitionSpec, w.orderSpec, w.child, w.requiredChildDistribution)
        }
  }
}

object WindowRepairPlanning {
  private val Scope = "openivm.window.keyedRepair"
  def scoped[A](session: SparkSession, ranked: Boolean)(body: => A): A =
    if (!ranked) body
    else {
      val sc       = session.sparkContext
      val previous = sc.getLocalProperty(Scope)
      sc.setLocalProperty(Scope, "true")
      try body
      finally sc.setLocalProperty(Scope, previous)
    }
}
