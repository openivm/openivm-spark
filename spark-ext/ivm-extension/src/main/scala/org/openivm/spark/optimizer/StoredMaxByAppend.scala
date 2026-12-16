package org.openivm.spark.optimizer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.plans.{FullOuter, LeftAnti, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.CdfNetChangeGrouping

/** Compare each incoming winner with the saved winner of the same aggregate.
  * Only groups with ambiguous winners need to read the current source.
  */
private[optimizer] object StoredMaxByAppend {
  final case class Winner(
      rank: Expression,
      outputs: Seq[Attribute],
      directOutputs: Seq[Attribute],
      incomingKey: Expression,
      incomingRank: Expression,
      incomingFilters: Seq[Expression],
      present: Attribute
  ) {
    def covers(other: Winner): Boolean =
      incomingKey.semanticEquals(other.incomingKey) &&
        incomingFilters.forall(p => other.incomingFilters.exists(_.semanticEquals(p)))
  }

  private def bind(expression: Expression, columns: AttributeMap[Attribute]): Expression =
    expression.transform { case attribute: Attribute => columns(attribute) }

  def repair(
      spark: SparkSession,
      incoming: DataFrame,
      originalOutput: Seq[Attribute],
      groupKey: Attribute,
      saved: DataFrame,
      affected: LogicalPlan,
      delta: LogicalPlan,
      winners: Seq[Winner],
      verifyMissing: Boolean,
      recompute: LogicalPlan => LogicalPlan
  ): Option[SharedMaxByAggregateRule.Repair] = {
    if (!originalOutput.forall(a => CdfNetChangeGrouping.lossless(a.dataType))) return None
    val additions = incoming.queryExecution.analyzed
    val current   = saved.select(originalOutput.map(a => saved.col(s"`${a.name.replace("`", "``")}`")): _*)
    val before    = current.queryExecution.analyzed
    if (before.output.map(a => a.name -> a.dataType) != originalOutput.map(a => a.name -> a.dataType)) return None
    val savedMarker = Alias(Literal.TrueLiteral, "__openivm_saved_max_by_row")()
    val savedKey    = AttributeMap(originalOutput.zip(before.output))(groupKey)
    val joined = Join(
      additions,
      Project(before.output :+ savedMarker, before),
      LeftOuter,
      Some(EqualNullSafe(groupKey, savedKey)),
      JoinHint.NONE
    )
    val previous = AttributeMap(originalOutput.zip(joined.output.slice(additions.output.size, joined.output.size - 1)))
    val savedExists = IsNotNull(joined.output.last)
    val rows        = Filter(Or(savedExists, winners.head.present), joined)

    val decision = winners.map { winner =>
      val previousRank = bind(winner.rank, previous)
      val newWins = And(
        IsNotNull(winner.rank),
        Or(IsNull(previousRank), GreaterThan(winner.rank, previousRank))
      )
      val equalRank          = EqualNullSafe(winner.rank, previousRank)
      val different          = winner.outputs.map(a => Not(EqualNullSafe(a, previous(a)))).reduceLeft(Or)
      val savedMightBeAbsent = winner.directOutputs.map(a => IsNull(previous(a))).reduceLeft(And)
      val needsRepair = And(
        And(winner.present, different),
        Or(equalRank, And(savedMightBeAbsent, Not(newWins)))
      )
      (winner.outputs, And(winner.present, newWins), needsRepair)
    }

    val conflict = And(savedExists, decision.map(_._3).reduceLeft(Or))
    // A group with only NULL order values can have a NULL MAX_BY result
    // even though it has a base row. Check before filtering by presence.
    val ambiguous           = if (verifyMissing) Or(Not(savedExists), conflict) else conflict
    val conflictingExisting = Project(Seq(groupKey), Filter(ambiguous, joined))
    // A tie in a filtered subset is also a tie in the covering input
    // when the grouping key and ordering expression are identical.
    val base   = winners.head
    val checks = base +: winners.tail.filterNot(w => base.incomingRank.semanticEquals(w.incomingRank) && base.covers(w))
    val duplicateIncomingRanks = checks.map { winner =>
      val eligible = winner.incomingFilters.reduceLeftOption(And).fold(delta)(Filter(_, delta))
      val key      = Alias(winner.incomingKey, groupKey.name)()
      val size     = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "__openivm_max_by_rank_count")()
      val ranked   = Aggregate(Seq(winner.incomingKey, winner.incomingRank), Seq(key, size), eligible)
      Project(Seq(key.toAttribute), Filter(GreaterThan(size.toAttribute, Literal(1L)), ranked))
    }
    // Only existence and semi/anti joins consume these keys. A key that
    // needs repair for multiple reasons must not cause another shuffle.
    val uncertain = StreamingDatasetAccess.ofRows(spark, Union(conflictingExisting +: duplicateIncomingRanks))
    val replacement = originalOutput.map { a =>
      decision.find(_._1.contains(a)) match {
        case Some((_, newWins, _)) =>
          Alias(If(Or(Not(savedExists), newWins), a, previous(a)), a.name)()
        case None => a
      }
    }
    val needsRepair = !uncertain.isEmpty
    val updated =
      if (!needsRepair) StreamingDatasetAccess.ofRows(spark, Project(replacement, rows))
      else {
        // Rebind the incoming key before joining it back to the same input.
        val ties   = uncertain.queryExecution.analyzed
        val unsafe = Project(Seq(Alias(ties.output.head, groupKey.name)()), ties)
        val safe   = Join(rows, unsafe, LeftAnti, Some(EqualNullSafe(groupKey, unsafe.output.head)), JoinHint.NONE)
        StreamingDatasetAccess
          .ofRows(spark, Project(replacement, safe))
          .unionByName(StreamingDatasetAccess.ofRows(spark, recompute(unsafe)))
      }
    // If all comparisons were decisive, a full outer join of the two
    // winner sets can also carry untouched groups into a single write.
    // Use a marker since even a NULL group key can have incoming rows.
    def snapshot(): DataFrame = {
      val marker   = Alias(Literal.TrueLiteral, "__openivm_added_max_by_row")()
      val outer    = joined.copy(left = Project(additions.output :+ marker, additions), joinType = FullOuter)
      val nullable = AttributeMap(outer.output.map(a => a -> a))
      val keep     = Filter(bind(Or(savedExists, winners.head.present), nullable), outer)
      val result = originalOutput.zip(replacement).map { case (a, change) =>
        val value = change match {
          case alias: Alias => alias.child
          case other        => other
        }
        Alias(bind(If(IsNull(marker.toAttribute), previous(a), value), nullable), a.name)()
      }
      StreamingDatasetAccess.ofRows(spark, Project(result, keep))
    }
    val complete = if (needsRepair) None else Some(() => snapshot())
    Some(SharedMaxByAggregateRule.Repair(StreamingDatasetAccess.ofRows(spark, affected), updated, complete))
  }
}
