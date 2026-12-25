package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, PushProjectionThroughUnion}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  Sort,
  SubqueryAlias,
  OneRowRelation,
  Union,
  Window
}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.expressions.{Window => Ordered}
import org.apache.spark.sql.functions.{col, lit, max, min, row_number, sum}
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
    hasConstant: Boolean,
    fixedRanks: Long = 0L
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
      val old    = if (hasConstant) previous.where(col(quote(rank)) > fixedRanks) else previous
      val before = first.fold(lit(false))(v => key.isNull || leading < lit(v))
      val offset = fixedRanks + (if (first.isEmpty) 0L else old.where(before).count())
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
      lazy val target = {
        val prior = StatementClockProjection.previousRows(input.spark, input.meta)
        if (local) LockedDeltaScan.pinned(prior, input.meta.lastVersion) else prior
      }
      // Project the cached distinct result so predicate generation does not
      // re-read the lookup join.
      val scope =
        if (local) input.keyPredicate(probe.select(probe.columns.toSeq.map(k => col(quote(k))): _*)) else None
      lazy val old = if (hasConstant) target.where(col(quote(rank)) > fixedRanks) else target
      // A predicate can only name a bounded number of keys. Beyond that, replacing rows
      // key by key costs more than one rewrite once a quarter of the keys changed.
      if (
        clock.isEmpty && probe.columns.contains(order.head) &&
        (scope.nonEmpty || probe.count() <= old.count() / OrdinalSuffix.RewriteShare)
      ) replaceChanged(input, probe, rows, old, scope, repairGroups)
      else
        suffix(probe, rows, target, scope, repairGroups).foreach { case (_, updated, offset) =>
          replaceSlice(input, updated, s"${quote(rank)} > $offset")
        }
    } finally probe.unpersist()
  }

  // A global ROW_NUMBER already has a single writer. For a small
  // pinned target, carry the other rows without publishing them as changes.
  private def replaceSlice(input: ClockedCdf.Inputs, updated: DataFrame, filter: String): Unit =
    if (!CompactCdfWrite.trySlice(updated, input.meta, filter, singleWriter = true)) publish(updated, input, filter)

  /** Ranks are positions in the sorted bag of order keys, so none moves before the
    * first key that gains or loses a row. Changed keys before it keep their stored
    * ranks and only their rows are replaced. Every one of them is, because SQL
    * equality cannot tell a changed row from a stored one ('n1' and 'N1' in a
    * case-insensitive column, 0.0 and -0.0).
    */
  private def replaceChanged(
      input: ClockedCdf.Inputs,
      keys: DataFrame,
      rows: DataFrame,
      old: DataFrame,
      scope: Option[String],
      repairGroups: Option[String => DataFrame]
  ): Unit = {
    val cells   = order.distinct.map(k => col(quote(k)))
    val ordinal = col(quote(rank))
    val key     = cells.head
    val leading = if (rows.schema(order.head).dataType == StringType) key.cast(BinaryType) else key
    // Use the same test to remove and recompute whole keys, so a hash collision only adds work.
    def changed(of: DataFrame) = scope.fold(UnionRepairKeys.restrict(of, keys))(f => of.where(f))
    def retained(of: DataFrame) =
      scope.fold(UnionRepairKeys.restrict(of, keys, exclude = true))(f => of.where(s"NOT coalesce(($f), false)"))
    val current = scope.fold(UnionRepairKeys.restrict(rows, keys))(f => repairGroups.fold(rows)(_(f)).where(f))
    val taken   = rows.columns.map(_.toLowerCase(java.util.Locale.ROOT))
    val Seq(was, now, low, high, slot, cell) = Seq("stored", "fresh", "low", "high", "slot", "cell").map { name =>
      Iterator.iterate(s"openivm_ordinal_$name")(_ + "_").find(n => !taken.exists(_.startsWith(n))).get
    }
    // The comparison, the stored ranks and the write must all see one evaluation of the changed keys.
    WindowRankOne.withStagedChanges(current) { fresh =>
      def side(of: DataFrame, stored: Long, value: Column) =
        of.select(cells ++ Seq(lit(stored).as(was), lit(1L - stored).as(now), value.cast(LongType).as(low)): _*)
      val blocks = side(changed(old), 1L, ordinal)
        .union(side(fresh, 0L, lit(null)))
        .groupBy(cells: _*)
        .agg(sum(was).as(was), sum(now).as(now), max(low).as(high), min(low).as(low))
      WindowRankOne.withStagedChanges(blocks) { counted =>
        def first(of: DataFrame) =
          of.orderBy(key.asc_nulls_first).select(leading).take(1).headOption.map(row => Option(row.get(0)))
        // The rows of a key hold one dense run of ranks. New rows fill the run their key already has.
        def placed(of: DataFrame): DataFrame = {
          val run   = counted.select(cells.zipWithIndex.map { case (c, i) => c.as(s"$cell$i") } :+ col(low): _*)
          val slots = of.withColumn(slot, row_number().over(Ordered.partitionBy(cells: _*).orderBy(cells: _*)))
          val same  = order.distinct.zipWithIndex.map { case (k, i) => slots(quote(k)) <=> run(s"$cell$i") }
          val place = (col(low) + col(slot) - 1L).cast(IntegerType).cast(of.schema(rank).dataType)
          slots
            .join(run, same.reduce(_ && _))
            .withColumn(rank, place)
            .select(old.columns.toSeq.map(c => col(quote(c))): _*)
        }
        val moved = counted.where(col(was) =!= col(now) || col(high) - col(low) + 1L =!= col(was))
        first(moved) match {
          case None if counted.isEmpty => ()
          case None =>
            val replaced = placed(fresh)
            val slice    = scope.map(f => s"${quote(rank)} > $fixedRanks AND ($f)")
            RefreshProfile.timeActiveStep("ordinal_held_ranks") {
              if (!slice.exists(CompactCdfWrite.trySlice(replaced, input.meta, _, singleWriter = true)))
                WindowRankOne.withStagedChanges(replaced) { staged =>
                  // A fixed UNION member may share the key, but never the positive rank.
                  WindowActiveKeys.replaceKeys(input.target, staged.select(cells :+ ordinal: _*), staged)
                }
            }
          case Some(shift) =>
            // One commit cannot both replace rows by key and renumber a suffix
            // without a predicate for the keys. Renumber from the first of them.
            val start  = if (scope.nonEmpty) shift else first(counted).get
            val before = start.fold(lit(false))(v => key.isNull || leading < lit(v))
            val offset = fixedRanks + (if (start.isEmpty) 0L else old.where(before).count())
            val suffix = numbered(retained(old.where(!before)), fresh.where(!before), offset)
            scope match {
              case Some(f) =>
                val filter = s"(${quote(rank)} > $fixedRanks AND ($f)) OR ${quote(rank)} > $offset"
                replaceSlice(input, suffix.unionByName(placed(fresh.where(before))), filter)
              case None => replaceSlice(input, suffix, s"${quote(rank)} > $offset")
            }
        }
      }
    }
  }
}

private[commands] object OrdinalSuffix extends PredicateHelper {
  private val RewriteShare = 4L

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
    // The default member of a dimension can lead the order through a key that is a
    // literal in every UNION branch. Number only the data branch after it.
    val defaultMember =
      if (scopedInputs && extra.isEmpty) win.orderSpec.headOption.flatMap(leadingMember(win, _)) else None
    val ordering = if (defaultMember.isDefined) win.orderSpec.tail else win.orderSpec
    val keys = ordering.collect { case SortOrder(a: Attribute, Ascending, NullsFirst, _) =>
      a
    }
    require(keys.nonEmpty && keys.size == ordering.size && (composite || clock.nonEmpty || keys.size == 1))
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
      // A presentation sort only permutes the published rows. It cannot change rank membership.
      case s: Sort if scopedInputs && s.order.forall(_.child.isInstanceOf[Attribute]) => exposed(s.child)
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
      case w if w eq win =>
        val input = defaultMember.fold(win.child)(Filter(_, win.child))
        Project(win.child.output :+ Alias(Literal(0), rank.name)(exprId = rank.exprId), input)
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
      extra.isDefined || defaultMember.isDefined,
      if (defaultMember.isDefined) 1L else 0L
    )
  }.toOption

  // Proves that `order` sorts exactly one constant UNION row before every data row
  // and that the row survives each rank-one dedupe on the way up, so it always
  // holds rank 1. Returns the predicate that keeps only the data rows.
  private def leadingMember(win: Window, order: SortOrder): Option[Expression] = {
    val attr = order.child match {
      case a: Attribute => a
      case _            => return None
    }
    def value(e: Expression): Option[Any] = e match {
      case a: Alias => value(a.child)
      case _ if e.foldable && e.deterministic && e.references.isEmpty =>
        Option(e.eval()).filter(_ => e.dataType == attr.dataType)
      case _ => None
    }
    def literalAt(p: LogicalPlan, id: ExprId): Option[Any] = p match {
      case s: SubqueryAlias => literalAt(s.child, id)
      case Project(list, child) =>
        list.find(_.exprId == id).flatMap {
          case a: Alias =>
            value(a.child).orElse(a.child match {
              case b: Attribute => literalAt(child, b.exprId)
              case _            => None
            })
          case b: Attribute => literalAt(child, b.exprId)
          case _            => None
        }
      case _ => None
    }
    def constantRow(p: LogicalPlan): Boolean = p match {
      case s: SubqueryAlias  => constantRow(s.child)
      case p: Project        => constantRow(p.child)
      case _: OneRowRelation => true
      case _                 => false
    }
    val ranks = scala.collection.mutable.ArrayBuffer.empty[ExprId]
    val kept  = scala.collection.mutable.ArrayBuffer.empty[ExprId]
    @scala.annotation.tailrec
    def union(p: LogicalPlan, id: ExprId): Option[(Union, Int)] = p match {
      case s: SubqueryAlias     => union(s.child, id)
      case Project(list, child) =>
        // A CTE reference can re-alias the dedupe rank between its filter and window.
        val renames = list.collect { case a @ Alias(b: Attribute, _) => a.exprId -> b.exprId }.toMap
        val mapped  = kept.map(k => renames.getOrElse(k, k))
        kept.clear()
        kept ++= mapped
        list.find(_.exprId == id) match {
          case Some(Alias(b: Attribute, _)) => union(child, b.exprId)
          case Some(b: Attribute)           => union(child, b.exprId)
          case _                            => None
        }
      case f: Filter =>
        val ones = splitConjunctivePredicates(f.condition).map(WindowRankOne.oneRankAttribute)
        if (ones.isEmpty || ones.exists(_.isEmpty)) None
        else {
          kept ++= ones.flatten.map(_.exprId)
          union(f.child, id)
        }
      case w: Window if w.partitionSpec.nonEmpty =>
        (w.windowExpressions, w.orderSpec.headOption) match {
          case (Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)), Some(SortOrder(b: Attribute, dir, _, _)))
              if b.exprId == id && dir == order.direction =>
            ranks += a.exprId
            union(w.child, id)
          case _ => None
        }
      case u: Union if !u.byName && !u.allowMissingCol =>
        val index = u.output.indexWhere(_.exprId == id)
        if (index < 0) None else Some(u -> index)
      case _ => None
    }
    union(win.child, attr.exprId).filter(_ => kept.forall(ranks.contains)).flatMap { case (u, index) =>
      val (members, data)    = u.children.partition(constantRow)
      val ordering           = TypeUtils.getInterpretedOrdering(attr.dataType)
      def at(c: LogicalPlan) = literalAt(c, c.output(index).exprId)
      (members, members.flatMap(at), data.map(at).distinct) match {
        case (Seq(_), Seq(first), Seq(Some(rest))) if data.nonEmpty =>
          val sign = if (order.direction == Ascending) 1 else -1
          if (sign * ordering.compare(first, rest) < 0) Some(EqualNullSafe(attr, Literal(rest, attr.dataType)))
          else None
        case _ => None
      }
    }
  }
}
