package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{And, Expression, Not, Or}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.FileSourceScanExec

import scala.util.Try

private[commands] object ClockDepartureCost {

  /** A dense expired partition may be more expensive to subtract than the entire new window is to read. Use
    * partition-pruned Delta file statistics for cost only, never to infer a row or its value.
    */
  def preferCurrent(
      input: ClockedCdf.Inputs,
      source: LogicalPlan,
      edges: Seq[(Expression, Expression, Int)]
  ): Boolean = {
    if (input.pinned.sources.size != 1 || input.batches.nonEmpty) return false
    def bytes(condition: Expression): Option[Long] = {
      val plan = input.pinned.initialRows(input.spark, Filter(condition, source)).queryExecution.sparkPlan
      plan.collect { case scan: FileSourceScanExec => scan } match {
        case Seq(scan) if scan.partitionFilters.nonEmpty =>
          scan.relation.location match {
            case index: PreparedDeltaFileIndex =>
              Some(index.preparedScan.files.foldLeft(0L)((n, file) => Math.addExact(n, file.size)))
            case _ => None
          }
        case _ => None
      }
    }
    val estimate = Try {
      for {
        outside <- edges.collect { case (_, now, direction) if direction > 0 => Not(now): Expression }.reduceOption(Or)
        leave   <- bytes(And(edges.map(_._1).reduce(And), outside))
        if leave > 16384L
        now <- bytes(edges.map(_._2).reduce(And)) if leave > now
      } yield s"leaving_file_bytes=$leave;current_file_bytes=$now"
    }.toOption.flatten
    estimate.foreach(input.profile.appendStep("clock_window_dense_departure", _, 0L))
    estimate.isDefined
  }
}
