package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, PushProjectionThroughUnion}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  OneRowRelation,
  Union,
  Window
}
import org.apache.spark.sql.expressions.{Window => Ordered}
import org.apache.spark.sql.functions.{col, lit, row_number}
import org.apache.spark.sql.types.{BinaryType, DateType, IntegerType, LongType, NullType, StringType, TimestampType}
import org.openivm.spark.common.DeltaCommitClassifier

/** A projected global ROW_NUMBER can shift following rows, even when the
  * groups that produced those rows are unchanged. Recompute just the changed
  * groups, then number them together with retained rows in visible key order.
  */
private[commands] final case class OrdinalSuffix(
    order: Seq[String],
    rank: String,
    unnumbered: LogicalPlan,
    clock: Option[RetainedClock],
    hasConstant: Boolean
) {
  import DistinctPresence.quote

  private def publish(rows: DataFrame, input: ClockedCdf.Inputs, filter: String): Unit =
    rows.write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", filter)
      .option("userMetadata", DeltaCommitClassifier.tagged(rows.sparkSession, DeltaCommitClassifier.WindowCdfCommit))
      .save(input.meta.location)

  def tick(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = clock.map { labels =>
    ClockedCdf.Update(
      "ordinal_clock_only",
      () => publish(labels.update(StatementClockProjection.previousRows(input.spark, input.meta)), input, "true")
    )
  }

  private def numbered(saved: DataFrame, changed: DataFrame, offset: Long): DataFrame = {
    val sort     = order.map(k => col(quote(k)).asc_nulls_first)
    val combined = clock.fold(saved)(_.update(saved)).unionByName(changed)
    val suffix   = if (clock.isEmpty) CompactCdfWrite.forRankedSuffix(combined) else combined
    suffix.withColumn(
      rank,
      (row_number()
        .over(Ordered.orderBy(sort: _*)) + lit(offset)).cast(IntegerType).cast(changed.schema(rank).dataType)
    )
  }

  def suffix(
      keys: DataFrame,
      rows: DataFrame,
      previous: => DataFrame,
      scope: => Option[String] = None,
      repairGroups: Option[String => DataFrame] = None
  ): Option[(DataFrame, DataFrame, Long)] = {
    require(keys.columns.nonEmpty && keys.columns.forall(order.contains))
    // The earliest changed leading key bounds the untouched prefix,
    // including when the affected cells have a composite key. A clock
    // tick may also change the labels in the prefix.
    // Keep binary-collated strings byte-exact on both sides of the comparison.
    // A JVM String round-trip can change invalid UTF-8 bytes and move the boundary.
    val key     = col(quote(order.head))
    val leading = if (rows.schema(order.head).dataType == StringType) key.cast(BinaryType) else key
    val prefix = if (clock.isEmpty && keys.columns.contains(order.head)) {
      keys.orderBy(key.asc_nulls_first).select(leading).take(1).headOption.map(first => Option(first.get(0)))
    } else Some(None)
    prefix.map { first =>
      val old    = if (hasConstant) previous.where(col(quote(rank)) > 0) else previous
      val before = first.fold(lit(false))(v => key.isNull || leading < lit(v))
      val offset = if (first.isEmpty) 0L else old.where(before).count()
      val tail   = old.where(!before)
      // A hash collision can widen the suffix repair, but cannot pull a row
      // out of the untouched prefix. A scoped aggregate must be widened too.
      val updated = scope match {
        case Some(filter) =>
          val saved   = tail.where(s"NOT coalesce(($filter), false)")
          val current = repairGroups.fold(rows)(_(filter))
          numbered(saved, current.where(!before).where(filter), offset)
        case None =>
          val saved = UnionRepairKeys.restrict(tail, keys, exclude = true)
          numbered(saved, UnionRepairKeys.restrict(rows, keys), offset)
      }
      (tail, updated, offset)
    }
  }

  def write(
      input: ClockedCdf.Inputs,
      keys: DataFrame,
      rows: DataFrame,
      repairGroups: Option[String => DataFrame] = None
  ): Unit = {
    require(keys.columns.nonEmpty && keys.columns.forall(order.contains))
    // Clock labels can change even in the prefix. Use the same filter to
    // remove and recompute whole groups, so hash collisions only add work.
    // Avoid joining both the old rows and the new query to the key relation.
    if (clock.isDefined && input.spark.sparkContext.isLocal) {
      val probe = CompactCdfWrite.forLookupKeys(keys).getOrElse(keys)
      input.keyPredicate(probe) match {
        case Some(filter) =>
          val old   = StatementClockProjection.previousRows(input.spark, input.meta)
          val saved = LockedDeltaScan.wholeTarget(old, input.meta.lastVersion).where(s"NOT coalesce(($filter), false)")
          CompactCdfWrite.publishClock(numbered(saved, rows.where(filter), 0L), input.meta)
          return
        case None => ()
      }
    }
    // A changed dimension may feed many owners. Only compact the key
    // lookup when all its inputs fit. Keep payload joins distributed.
    val probe =
      if (clock.isEmpty && repairGroups.isEmpty) CompactCdfWrite.forLookupKeys(keys).getOrElse(keys)
      else keys
    probe.persist()
    try {
      val local = input.spark.sparkContext.isLocal && (clock.isEmpty || repairGroups.nonEmpty)
      def target = {
        val prior = StatementClockProjection.previousRows(input.spark, input.meta)
        if (local) LockedDeltaScan.pinned(prior, input.meta.lastVersion) else prior
      }
      // Project the cached distinct result so predicate generation does not
      // re-read the lookup join.
      def scope =
        if (local) input.keyPredicate(probe.select(probe.columns.toSeq.map(k => col(quote(k))): _*)) else None
      suffix(probe, rows, target, scope, repairGroups).foreach { case (_, updated, offset) =>
        // A global ROW_NUMBER already has a single writer. For a small
        // pinned target, carry the prefix without publishing it as changes.
        val filter = s"${quote(rank)} > $offset"
        if (!CompactCdfWrite.trySlice(updated, input.meta, filter, singleWriter = true))
          publish(updated, input, filter)
      }
    } finally probe.unpersist()
  }
}

private[commands] object OrdinalSuffix {
  // Above the window the rank must only be copied, never used to select
  // rows or calculate another column. The ordering key must survive too.
  def analyze(
      root: LogicalPlan,
      clock: Option[RetainedClock] = None,
      composite: Boolean = false,
      scopedInputs: Boolean = false
  ): Option[OrdinalSuffix] = scala.util.Try {
    // A UNION ALL may append a fixed dimension member. Its rank must be
    // disjoint from ROW_NUMBER, even if its order key also occurs in the data.
    @scala.annotation.tailrec
    def fixed(e: Expression): Boolean = e match {
      case a: Alias => fixed(a.child)
      case c: Cast
          if c.child.dataType == NullType || c.child.dataType == c.dataType ||
            (c.child.dataType == IntegerType && c.dataType == LongType) =>
        fixed(c.child)
      case _: Literal => true
      case _          => false
    }
    // The physical CREATE query can rename the UNION and widen its rank.
    // Expose the member without folding any clock or session expression.
    val projected =
      if (
        scopedInputs && root.exists(_.isInstanceOf[Union]) && root.exists {
          case w: Window => w.partitionSpec.isEmpty
          case _         => false
        }
      ) {
        val flat = CollapseProject(EliminateSubqueryAliases(root))
        CollapseProject(PushProjectionThroughUnion(flat))
      } else root
    val (branch, extra) = projected match {
      case Union(Seq(q, Project(cols, _: OneRowRelation)), false, false)
          if clock.isEmpty && composite && cols.forall(fixed) =>
        q -> Some(cols)
      case _ => root -> None
    }
    val win = branch.collect { case w: Window if w.partitionSpec.isEmpty => w } match {
      case Seq(w) => w
      case _      => return None
    }
    require(win.child.exists(_.isInstanceOf[Aggregate]) || composite)
    val keys = win.orderSpec.collect { case SortOrder(a: Attribute, Ascending, NullsFirst, _) =>
      a
    }
    require(keys.nonEmpty && keys.size == win.orderSpec.size && (composite || clock.nonEmpty || keys.size == 1))
    require(keys.forall { key =>
      key.dataType == StringType || key.dataType == IntegerType || key.dataType == LongType || key.dataType == DateType || (composite && key.dataType == TimestampType)
    })
    val rank = win.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => a.toAttribute
      case _                                                    => return None
    }
    @scala.annotation.tailrec
    def original(e: Expression): Expression = e match {
      case a: Alias                                  => original(a.child)
      case c: Cast if c.child.dataType == c.dataType => original(c.child)
      case _                                         => e
    }
    def exposed(p: LogicalPlan): (Seq[AttributeSet], AttributeSet) = p match {
      case w if w eq win =>
        // A rename in the SELECT list can live below the window. Spark
        // keeps the original too for ORDER BY, then projects it away.
        val aliases = win.child match {
          case p: Project =>
            p.projectList.flatMap { out =>
              original(out) match {
                case a: Attribute => Some(out.exprId -> a.exprId)
                case _            => None
              }
            }.toMap
          case _ => Map.empty[ExprId, ExprId]
        }
        def origin(a: Attribute) = aliases.getOrElse(a.exprId, a.exprId)
        keys.map(k => AttributeSet(win.child.output.filter(a => origin(a) == origin(k)))) -> AttributeSet(Seq(rank))
      case a: SubqueryAlias => exposed(a.child)
      // Independent rolling totals are repaired by complete partition.
      // UnionRepairKeys proves the repair key is constant in each partition.
      case w: Window if composite && w.partitionSpec.nonEmpty && w.windowExpressions.forall {
            case Alias(WindowExpression(a: AggregateExpression, _), _) =>
              a.aggregateFunction.isInstanceOf[Sum] && a.dataType == LongType && !a.isDistinct
            case _ => false
          } =>
        val prior = exposed(w.child)
        require(w.references.intersect(prior._2).isEmpty)
        prior
      case p: Project =>
        val (k, r) = exposed(p.child)
        def direct(e: Expression, a: Attribute): Boolean = original(e) match {
          case x: Attribute => x.exprId == a.exprId
          case c: Cast if composite && r.contains(a) && a.dataType == IntegerType && c.dataType == LongType =>
            direct(c.child, a)
          case _ => false
        }
        val outputs = p.projectList.filter(_.references.intersect(r).nonEmpty)
        require(outputs.nonEmpty && outputs.forall(e => r.exists(direct(e, _))))
        k.map(attrs =>
          AttributeSet(p.projectList.filter(e => attrs.exists(direct(e, _))).map(_.toAttribute))
        ) -> AttributeSet(outputs.map(_.toAttribute))
      case _ => throw new IllegalArgumentException("rank is consumed")
    }
    val (visibleKey, visibleRank) = exposed(branch)
    extra.foreach { cols =>
      val index = branch.output.indexWhere(visibleRank.contains)
      require(index >= 0 && (cols(index).eval() match {
        case n: Int  => n <= 0
        case n: Long => n <= 0L
        case _       => false
      }))
    }
    require(visibleKey.forall(_.nonEmpty) && root.output.count(visibleRank.contains) == 1)
    require(root.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == root.output.size)
    // Retain the output schema and Catalyst attribute identities for key tracing.
    // The placeholder is replaced by the suffix rank before anything is written.
    val unnumbered = branch.transformDown {
      case w if w eq win => Project(win.child.output :+ Alias(Literal(0), rank.name)(exprId = rank.exprId), win.child)
    }
    val plainProjection = composite && !unnumbered.exists {
      case _: Join | _: Aggregate => true
      case _                      => false
    }
    // A streak may be formed by a partitioned ROW_NUMBER followed by a
    // count. The repair key must cover whole partitions at both stages.
    val nested = win.child.collect { case w: Window => w }
    require(scopedInputs || clock.nonEmpty || plainProjection || nested.isEmpty || (composite && nested.forall { w =>
      w.partitionSpec.nonEmpty && w.windowExpressions.forall {
        case Alias(WindowExpression(_: RowNumber, _), _) => true
        case Alias(WindowExpression(a: AggregateExpression, _), _) =>
          a.aggregateFunction.isInstanceOf[Count] && !a.isDistinct
        case _ => false
      }
    }))
    OrdinalSuffix(
      visibleKey.map(attrs => root.output.find(attrs.contains).get.name),
      visibleRank.head.name,
      unnumbered,
      clock,
      extra.isDefined
    )
  }.toOption
}
