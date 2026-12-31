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
      recompute: LogicalPlan => LogicalPlan,
      checkWinners: Option[SharedMaxByAggregateRule.WinnerCheck]
  ): Option[(DataFrame, DataFrame, Boolean)] = {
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
    val uncertain = StreamingDatasetAccess.ofRows(spark, Distinct(Union(conflictingExisting +: duplicateIncomingRanks)))
    val replacement = originalOutput.map { a =>
      decision.find(_._1.contains(a)) match {
        case Some((_, newWins, _)) =>
          Alias(If(Or(Not(savedExists), newWins), a, previous(a)), a.name)()
        case None => a
      }
    }
    // Compare the changed keys once. Only a bounded snapshot can carry
    // untouched keys too. Never publish a partial comparison as a snapshot.
    def checkedWrite(check: SharedMaxByAggregateRule.WinnerCheck): Boolean = {
      val marker       = Alias(Literal.TrueLiteral, "__openivm_incoming_row")()
      val incomingRows = Project(additions.output :+ marker, additions)
      val outer = check.replacement match {
        case Some(layout) if layout.writers == 1 =>
          joined.copy(
            left = Repartition(1, shuffle = false, incomingRows),
            right = Repartition(1, shuffle = false, joined.right),
            joinType = FullOuter
          )
        case Some(_) => joined.copy(left = incomingRows, joinType = FullOuter)
        case None    => joined.copy(left = incomingRows)
      }
      val nullable = AttributeMap(outer.output.map(a => a -> a))
      val row = originalOutput.zip(replacement).map { case (a, change) =>
        val value = change match {
          case alias: Alias => alias.child
          case other        => other
        }
        Alias(bind(If(IsNull(marker.toAttribute), previous(a), value), nullable), a.name)()
      }
      val include = Alias(bind(Or(savedExists, winners.head.present), nullable), "__openivm_keep")()
      // A filtered aggregate can win even if the primary winner does not.
      // Keep every matching row if any other projected value is unaccounted for.
      val covered = originalOutput.forall(a => a == groupKey || winners.exists(_.outputs.contains(a)))
      val changed = if (covered) decision.map(_._2).reduceLeft(Or) else Literal.TrueLiteral
      // Reduce one priority per row. An ambiguous key always wins over a
      // write, and any replacement rules out an insert-only commit.
      val Unchanged = 0
      val Inserted  = 1
      val Replaced  = 2
      val Repair    = 3
      val action = CaseWhen(
        Seq(
          IsNull(marker.toAttribute) -> Literal(Unchanged),
          ambiguous                  -> Literal(Repair),
          savedExists                -> If(changed, Literal(Replaced), Literal(Unchanged)),
          winners.head.present       -> Literal(Inserted)
        ),
        Some(Literal(Unchanged))
      )
      val tag     = Alias(bind(action, nullable), "__openivm_action")()
      val checked = StreamingDatasetAccess.ofRows(spark, Project(row ++ Seq(include, tag), outer))
      val cache = org.apache.spark.sql.openivm.SparkSessionAccess
        .internalRows(checked)
        .map(_.copy())
        .setName("openivm_checked_winners")
        .persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK)
      var retained = false
      try {
        val staged = StreamingDatasetAccess.fromInternalRows(spark, cache, checked.schema).queryExecution.analyzed
        // Include groups without a visible base in the ambiguity check.
        val flags = Union(
          Project(Seq(staged.output.last), staged) +:
            duplicateIncomingRanks.map(p => Project(Seq(Alias(Literal(Repair), "conflict")()), p))
        )
        // Count replacements in the existing ambiguity check. For a distributed
        // target, a sparse batch cannot touch more files than keys it replaces.
        val (max, changedKeys) = StreamingDatasetAccess
          .ofRows(spark, flags)
          .queryExecution
          .toRdd
          .mapPartitions { rows =>
            var priority = Unchanged
            var count    = 0L
            rows.foreach { r =>
              val action = r.getInt(0)
              priority = math.max(priority, action)
              if (action == Replaced) count += 1
            }
            Iterator.single(priority -> count)
          }
          .fold(Unchanged -> 0L) { case ((a, n), (b, m)) => math.max(a, b) -> (n + m) }
        if (max < Repair) {
          val mode = max match {
            case Unchanged => SharedMaxByAggregateRule.Unchanged
            case Inserted  => SharedMaxByAggregateRule.Append
            case _ =>
              check.replacement
                .filter(r => r.writers == 1 || changedKeys >= r.files)
                .getOrElse(SharedMaxByAggregateRule.Merge)
          }
          val keep = mode match {
            case _: SharedMaxByAggregateRule.Replace => staged.output(row.size)
            case _                                   => GreaterThan(staged.output.last, Literal(Unchanged))
          }
          val result = Project(staged.output.take(row.size), Filter(keep, staged))
          check.keep(
            SharedMaxByAggregateRule.CheckedWinners(
              StreamingDatasetAccess.ofRows(spark, result),
              mode,
              () => cache.unpersist()
            )
          )
          retained = true
        }
        retained
      } finally if (!retained) cache.unpersist()
    }

    val needsRepair = !checkWinners.fold(uncertain.isEmpty)(checkedWrite)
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
    Some((StreamingDatasetAccess.ofRows(spark, affected), updated, needsRepair))
  }
}
