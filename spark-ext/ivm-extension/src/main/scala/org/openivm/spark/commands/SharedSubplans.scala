package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.ColumnPruning
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Deduplicate,
  Distinct,
  Join,
  LogicalPlan,
  Window,
  WithCTE
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess

import scala.collection.mutable

private[commands] object SharedSubplans {
  // Clock-window proofs inline CTEs before pinning inputs and replacing maintained reads. Recover sharing only
  // after those rewrites, so every shared definition still reads the accepted input snapshot and retained state.
  def rows(frame: DataFrame, profile: RefreshProfile = RefreshProfile.NoOp): DataFrame = {
    val start    = System.nanoTime()
    val analyzed = frame.queryExecution.analyzed
    // An unused output can throw under ANSI semantics; it must not be evaluated by an eager shared stage.
    val plan = ColumnPruning(analyzed)
    val safe = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    def independent(p: LogicalPlan): Boolean = {
      val known = safe.get(p)
      if (known != null) known.booleanValue
      else {
        val boundary = p match {
          case _: WithCTE | _: CTERelationRef => true
          case _ =>
            p.expressions.exists(_.exists {
              case _: OuterReference | _: SubqueryExpression => true
              case _                                         => false
            })
        }
        val result = !boundary && p.children.forall(independent)
        safe.put(p, java.lang.Boolean.valueOf(result))
        result
      }
    }

    def costly(p: LogicalPlan): Boolean = p match {
      case _: Aggregate | _: Join | _: Window | _: Distinct | _: Deduplicate => true
      case _                                                                 => false
    }
    val count = mutable.Map.empty[LogicalPlan, Int].withDefaultValue(0)
    var nodes = 0
    plan.foreach { p =>
      nodes += 1
      if (costly(p) && independent(p) && p.deterministic) count(p.canonicalized) += 1
    }
    val repeated = count.collect { case (p, n) if n > 1 => p }.toSet
    if (repeated.isEmpty) return frame

    val definitions = mutable.LinkedHashMap.empty[LogicalPlan, CTERelationDef]
    def visit(p: LogicalPlan): LogicalPlan = {
      val key =
        if (costly(p) && independent(p) && p.deterministic) Some(p.canonicalized).filter(repeated) else None
      key match {
        case Some(k) =>
          val definition = definitions.getOrElseUpdate(k, CTERelationDef(p.mapChildren(visit)))
          CTERelationRef(definition.id, true, p.output, p.isStreaming)
        case None => p.mapChildren(visit)
      }
    }
    val root   = visit(plan)
    val graph  = WithCTE(root, definitions.values.toSeq)
    val shared = StreamingDatasetAccess.ofRows(frame.sparkSession, graph)
    if (profile.isActive)
      profile.appendStep(
        "clock_window_shared_plan",
        s"input_nodes=${analyzed.collect { case _ => 1 }.size};pruned_nodes=$nodes;" +
          s"shared_nodes=${shared.queryExecution.analyzed.collect { case _ => 1 }.size};definitions=${definitions.size}",
        (System.nanoTime() - start) / 1000000L
      )
    shared
  }
}
