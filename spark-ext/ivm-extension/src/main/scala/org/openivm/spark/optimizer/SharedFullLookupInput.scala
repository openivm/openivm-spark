package org.openivm.spark.optimizer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Max, Min}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.commands.CdfNetChangeGrouping

/** Shares a repeated CTE that joins facts to required and optional lookups for the duration of one full refresh. */
private[spark] object SharedFullLookupInput {
  val Config = "spark.openivm.refresh.sharedFullLookupInput.enabled"

  def apply[A](spark: SparkSession, frame: DataFrame)(write: (DataFrame, Boolean) => A): A = {
    if (!spark.conf.get(Config, "false").toBoolean) return write(frame, false)
    val scope = frame.queryExecution.analyzed match {
      case withCte: WithCTE => withCte
      case _                => return write(frame, false)
    }
    val uses = scope.collect { case ref: CTERelationRef => ref.cteId }.groupBy(identity).map { case (id, references) =>
      id -> references.size
    }
    val candidates = scope.cteDefs.iterator.zipWithIndex.flatMap { case (definition, index) =>
      val count = uses.getOrElse(definition.id, 0)
      if (count < 3 || !optionalLookup(definition.child)) None
      else
        dependencies(definition.child, scope.cteDefs.take(index))
          .filter(ds => safe(definition.child) && ds.forall(d => safe(d.child)))
          .map { ds =>
            val work = count * joinWork(definition.child, ds)
            (work, definition, ds)
          }
    }
    val (_, definition, dependencyDefs) =
      candidates.toSeq.sortBy(_._1).lastOption.getOrElse(return write(frame, false))
    val inputQuery = StreamingDatasetAccess.ofRows(spark, WithCTE(definition.child, dependencyDefs))
    // Build a private cache, independent of Spark's session-wide CacheManager.
    val cached = InMemoryRelation(StorageLevel.MEMORY_AND_DISK, inputQuery.queryExecution, None)
    try {
      val child = cached.withOutput(definition.output)
      val defs  = scope.cteDefs.map(d => if (d.id == definition.id) d.copy(child = child) else d)
      write(StreamingDatasetAccess.ofRows(spark, scope.copy(cteDefs = defs)), true)
    } finally cached.cacheBuilder.clearCache(blocking = true)
  }

  private def optionalLookup(plan: LogicalPlan): Boolean = plan match {
    case Join(left, _, LeftOuter, _, _) =>
      left.exists {
        case Join(_, _, Inner, _, _) => true
        case _                       => false
      }
    case p: Project       => optionalLookup(p.child)
    case f: Filter        => optionalLookup(f.child)
    case a: SubqueryAlias => optionalLookup(a.child)
    case _                => false
  }

  private def joinWork(input: LogicalPlan, definitions: Seq[CTERelationDef]): Long = {
    def work(plan: LogicalPlan, known: Map[Long, Long]): Long = plan.collect {
      case _: Join             => 1L
      case ref: CTERelationRef => known.getOrElse(ref.cteId, 0L)
    }.sum
    val costs = definitions.foldLeft(Map.empty[Long, Long]) { (known, d) =>
      known.updated(d.id, work(d.child, known))
    }
    work(input, costs)
  }

  private def dependencies(
      input: LogicalPlan,
      preceding: Seq[CTERelationDef]
  ): Option[Seq[CTERelationDef]] = {
    def references(plan: LogicalPlan): Set[Long] = plan.collect { case ref: CTERelationRef => ref.cteId }.toSet
    var needed                                   = references(input)
    val selected = preceding.reverseIterator
      .filter { definition =>
        if (!needed(definition.id)) false
        else {
          needed = (needed - definition.id) ++ references(definition.child)
          true
        }
      }
      .toList
      .reverse
    if (needed.isEmpty) Some(selected) else None
  }

  private def safe(plan: LogicalPlan): Boolean = !plan.isStreaming && !plan.exists { node =>
    val unstableOperators = node match {
      case w: Window    => w.orderSpec.nonEmpty
      case a: Aggregate => !a.groupingExpressions.forall(e => CdfNetChangeGrouping.lossless(e.dataType))
      case d: Distinct  => !d.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
      case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sample | _: Deduplicate => true
      case _                                                                       => false
    }
    unstableOperators || node.expressions.exists { expression =>
      !expression.deterministic || expression.exists {
        case _: OuterReference | _: SubqueryExpression => true
        case a: AggregateExpression =>
          a.aggregateFunction match {
            case _: Min | _: Max => !CdfNetChangeGrouping.lossless(a.dataType)
            case _               => true
          }
        case _ => false
      }
    }
  }
}
