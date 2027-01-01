package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, PushProjectionThroughUnion}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  RebalancePartitions,
  RepartitionOperation,
  Sort,
  SubqueryAlias,
  OneRowRelation,
  Union,
  Window
}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.expressions.{Window => Ordered}
import org.apache.spark.sql.functions.{
  col,
  dense_rank,
  lag,
  lit,
  max,
  min,
  rank => sparkRank,
  row_number,
  struct,
  sum,
  when
}
import org.apache.spark.sql.types.{
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  NullType,
  ShortType,
  StringType,
  TimestampNTZType,
  TimestampType
}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.DeltaCommitClassifier
import org.openivm.spark.compiler.RedundantSortKeys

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
    fixedRanks: Long = 0L,
    descending: Seq[Boolean] = Nil,
    nullsLast: Seq[Boolean] = Nil,
    uniquePrefix: Option[Int] = None,
    function: OrdinalSuffix.Function = OrdinalSuffix.Number,
    rankWithinPeers: Boolean = false
) {
  import DistinctPresence.quote
  import OrdinalSuffix.{Dense, Neighbor, Number, Ranked}

  private def ascending(i: Int): Boolean  = !descending.lift(i).getOrElse(false)
  private def nullsFirst(i: Int): Boolean = !nullsLast.lift(i).getOrElse(false)

  private def sorted(key: Column, i: Int, reverse: Boolean = false): Column =
    (ascending(i) != reverse, nullsFirst(i) != reverse) match {
      case (true, true)   => key.asc_nulls_first
      case (true, false)  => key.asc_nulls_last
      case (false, true)  => key.desc_nulls_first
      case (false, false) => key.desc_nulls_last
    }

  private def publish(rows: DataFrame, input: ClockedCdf.Inputs, filter: String): Unit = {
    // Without data-column CDF, Delta can publish only the deletes of a keyed overwrite.
    val cdf = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
    MvCommandHelper.withSessionConf(rows.sparkSession, if (filter == "true") Map.empty else Map(cdf -> "true")) {
      rows.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", filter)
        .option("userMetadata", DeltaCommitClassifier.tagged(rows.sparkSession, DeltaCommitClassifier.WindowCdfCommit))
        .save(input.meta.location)
    }
  }

  def tick(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = clock.map { labels =>
    ClockedCdf.Update(
      "ordinal_clock_only",
      () => publish(labels.update(StatementClockProjection.previousRows(input.spark, input.meta)), input, "true")
    )
  }

  private def numbered(saved: DataFrame, changed: DataFrame, offset: Long): DataFrame = {
    val sort = order.zipWithIndex.map { case (k, i) =>
      sorted(col(quote(k)), i)
    } ++
      (if (rankWithinPeers) Seq(col(quote(rank)).asc) else Nil)
    val combined = clock.fold(saved)(_.update(saved)).unionByName(changed)
    val suffix   = if (clock.isEmpty) CompactCdfWrite.forRankedSuffix(combined) else combined
    val window   = Ordered.orderBy(sort: _*)
    val label = function match {
      case Neighbor(value) => lag(col(quote(value)), 1).over(window)
      case f =>
        val local = f match {
          case Dense  => dense_rank()
          case Ranked => sparkRank()
          case _      => row_number()
        }
        (local.over(window) + lit(offset)).cast(IntegerType)
    }
    suffix.withColumn(rank, label.cast(changed.schema(rank).dataType))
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
      keys.orderBy(sorted(key, 0)).select(leading).take(1).headOption.map(first => Option(first.get(0)))
    } else Some(None)
    prefix.map { first =>
      val old = if (hasConstant) previous.where(col(quote(rank)) > fixedRanks) else previous
      // The rows that sort strictly before the earliest changed leading key, in the window's own direction. An
      // unknown or NULL boundary renumbers every row.
      val before = first.fold(lit(false)) { v =>
        val earlier = if (ascending(0)) leading < lit(v) else leading > lit(v)
        if (nullsFirst(0)) key.isNull || earlier else key.isNotNull && earlier
      }
      val offset = fixedRanks + (if (first.isEmpty || function.isInstanceOf[Neighbor]) 0L
                                 else if (function == Dense)
                                   old.where(before).select(order.map(k => col(quote(k))): _*).distinct().count()
                                 else old.where(before).count())
      val tail = old.where(!before)
      if (function.isInstanceOf[Neighbor]) {
        // LEAD is LAG in reverse order. Keep the complete first owner beyond the changed range
        // (its first row lost or gained a predecessor), and seed the calculation with one prior row.
        val last =
          if (keys.columns.contains(order.head))
            keys.orderBy(sorted(key, 0, reverse = true)).select(leading).take(1).headOption
          else None
        def after(value: Any): Column =
          if (value == null) { if (nullsFirst(0)) key.isNotNull else lit(false) }
          else {
            val later = if (ascending(0)) leading > lit(value) else leading < lit(value)
            if (nullsFirst(0)) key.isNotNull && later else key.isNull || later
          }
        val next =
          last.flatMap(v => old.where(after(v.get(0))).orderBy(sorted(key, 0)).select(leading).take(1).headOption)
        val region  = next.fold(tail)(v => old.where(!before && !after(v.get(0))))
        val reverse = order.zipWithIndex.map { case (k, i) => sorted(col(quote(k)), i, reverse = true) }
        val seed    = old.where(before).orderBy(reverse: _*).limit(1)
        val saved   = UnionRepairKeys.restrict(region, keys, exclude = true).unionByName(seed)
        (region, numbered(saved, UnionRepairKeys.restrict(rows, keys), 0L).where(!before), 0L)
      } else {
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
  }

  def write(
      input: ClockedCdf.Inputs,
      keys: DataFrame,
      rows: DataFrame,
      repairGroups: Option[String => DataFrame] = None
  ): Unit = {
    require(function == Number)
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
    val selected = scope.fold(UnionRepairKeys.restrict(rows, keys))(f => repairGroups.fold(rows)(_(f)).where(f))
    val current = NestedCountRank(selected).fold(selected) { counted =>
      RefreshProfile.timeActiveStep("ordinal_nested_counts")(counted)
    }
    val taken = rows.columns.map(_.toLowerCase(java.util.Locale.ROOT))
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
        // The rows of a key hold one dense run of ranks. New rows fill the run their key already has.
        def placed(of: DataFrame): DataFrame = {
          val run = counted.select(cells.zipWithIndex.map { case (c, i) => c.as(s"$cell$i") } :+ col(low): _*)
          // A hidden sort suffix distinguishes peers of this key. The recomputed rank already carries
          // their exact one-based position, including opposite-direction and nullable fields.
          val positions =
            if (rankWithinPeers) ordinal
            else row_number().over(Ordered.partitionBy(cells: _*).orderBy(cells: _*))
          val slots = of.withColumn(slot, positions)
          val same  = order.distinct.zipWithIndex.map { case (k, i) => slots(quote(k)) <=> run(s"$cell$i") }
          val place = (col(low) + col(slot) - 1L).cast(IntegerType).cast(of.schema(rank).dataType)
          slots
            .join(run, same.reduce(_ && _))
            .withColumn(rank, place)
            .select(old.columns.toSeq.map(c => col(quote(c))): _*)
        }
        // Find both boundaries in one pass. A non-null struct distinguishes a NULL order key
        // from an empty group, and keeps malformed text as the same binary value as the sort.
        val moved                        = col(was) =!= col(now) || col(high) - col(low) + 1L =!= col(was)
        val sortNull                     = if (ascending(0) == nullsFirst(0)) leading.isNotNull else leading.isNull
        val edge                         = struct(sortNull.as("position"), leading.as("value"))
        def first(value: Column): Column = if (ascending(0)) min(value) else max(value)
        val bounds = counted
          .agg(first(edge).as(was), first(when(moved, edge)).as(now))
          .select(col(was), col(now), col(was) <=> col(now))
          .head()
        if (!bounds.isNullAt(0)) {
          if (bounds.isNullAt(1)) {
            val replaced = placed(fresh)
            RefreshProfile.timeActiveStep("ordinal_held_ranks") {
              scope match {
                // The predicate names every stored row of the changed keys, so one scan removes them. A MERGE
                // shuffles the whole target to find them.
                case Some(f) => replaceSlice(input, replaced, s"${quote(rank)} > $fixedRanks AND ($f)")
                case None =>
                  WindowRankOne.withStagedChanges(replaced) { staged =>
                    // A fixed UNION member may share the key, but never the positive rank. The held ranks are the
                    // stored ones, so they alone keep every other stored row out of the MERGE's joins.
                    val among = input.keyPruning(staged.select(ordinal))
                    WindowActiveKeys.replaceKeys(
                      input.target,
                      staged.select(cells :+ ordinal: _*),
                      staged,
                      among = among
                    )
                  }
              }
            }
          } else {
            // Without a predicate we must renumber from the earliest affected key.
            val start = Option(bounds.getStruct(if (scope.nonEmpty) 1 else 0).get(1))
            // In the window's own direction, as in `suffix`. A NULL boundary renumbers every row.
            val before = start.fold(lit(false)) { v =>
              val earlier = if (ascending(0)) leading < lit(v) else leading > lit(v)
              if (nullsFirst(0)) key.isNull || earlier else key.isNotNull && earlier
            }
            val offset = fixedRanks + (if (start.isEmpty) 0L else old.where(before).count())
            val suffix = numbered(retained(old.where(!before)), fresh.where(!before), offset)
            scope match {
              case Some(f) if !bounds.getBoolean(2) && start.isDefined =>
                val filter = s"(${quote(rank)} > $fixedRanks AND ($f)) OR ${quote(rank)} > $offset"
                replaceSlice(input, suffix.unionByName(placed(fresh.where(before))), filter)
              case _ =>
                // No affected row precedes the shift. Skip the empty prefix window and join.
                RefreshProfile.timeActiveStep("ordinal_suffix_only") {
                  replaceSlice(input, suffix, s"${quote(rank)} > $offset")
                }
            }
          }
        }
      }
    }
  }
}

private[commands] object OrdinalSuffix extends PredicateHelper {
  private val RewriteShare = 4L

  sealed trait Function
  case object Number                       extends Function
  case object Ranked                       extends Function
  case object Dense                        extends Function
  final case class Neighbor(value: String) extends Function
  // Above the window the rank must only be copied, never used to select
  // rows or calculate another column. The ordering key must survive too.
  // With `prefix`, an ordering that isn't plain ascending columns the view outputs can still qualify: keys after a
  // unique prefix are left out, a struct key is spelled as its fields, and keys may sort in either direction with
  // NULLs at either end.
  def analyze(
      definition: LogicalPlan,
      clock: Option[RetainedClock] = None,
      composite: Boolean = false,
      scopedInputs: Boolean = false,
      prefix: Option[Prefix] = None
  ): Option[OrdinalSuffix] = inspect(definition, clock, composite, scopedInputs, prefix).flatMap(_.toOption)

  /** The sort keys of the ordering the view doesn't output, when they alone keep [[analyze]] from taking the ordinal
    * out. The view can keep them as hidden columns of its backing table ([[HiddenOrdinalKeys]], #374).
    */
  def hiddenKeys(root: LogicalPlan, composite: Boolean, scopedInputs: Boolean, prefix: Option[Prefix]): Seq[Attribute] =
    inspect(root, None, composite, scopedInputs, prefix).flatMap(_.left.toOption).getOrElse(Nil)

  /** A static joined rank can use the order of its retained rows within a visible prefix. */
  def keyedRank(definition: LogicalPlan): Option[OrdinalSuffix] =
    inspect(definition, None, composite = true, scopedInputs = false, prefix = Some(Recorded(Nil)), peers = true)
      .flatMap(_.toOption)

  private def inspect(
      definition: LogicalPlan,
      clock: Option[RetainedClock],
      composite: Boolean,
      scopedInputs: Boolean,
      prefix: Option[Prefix],
      peers: Boolean = false
  ): Option[Either[Seq[Attribute], OrdinalSuffix]] = scala.util.Try {
    // A REPARTITION, COALESCE or REBALANCE hint only redistributes the rows below it: number the plan without it, as
    // the refresh reads it.
    val root = definition.transformUp {
      case r: RepartitionOperation => r.child
      case r: RebalancePartitions  => r.child
    } // A UNION ALL may append a fixed dimension member. Its rank must be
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
    // A struct sort key after a unique prefix, such as an appended struct(*), never changes the order: leave it out.
    val redundant = RedundantSortKeys.positions(win)
    val effective = win.orderSpec.zipWithIndex.collect { case (order, i) if !redundant(i) => order }
    // The default member of a dimension can lead the order through a key that is a
    // literal in every UNION branch, or that each branch's filters fold to one value.
    // Number only the data branch after it.
    val defaultMember =
      if (scopedInputs && extra.isEmpty) effective.headOption.flatMap(leadingMember(win, _)) else None
    val written = if (defaultMember.isDefined) effective.tail else effective
    val (rank, call) = win.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(f, _), _)) => a.toAttribute -> f
      case _                                         => return None
    }
    val neighbor = call match {
      case f: FrameLessOffsetWindowFunction =>
        require(!f.ignoreNulls && f.default.foldable && f.default.eval() == null)
        require((f.isInstanceOf[Lag] && f.offset.eval() == -1) || (f.isInstanceOf[Lead] && f.offset.eval() == 1))
        f.input match {
          case a: Attribute => Some(a)
          case _            => return None
        }
      case _ => None
    }
    require(
      call.isInstanceOf[RowNumber] ||
        (scopedInputs && prefix.nonEmpty && clock.isEmpty && extra.isEmpty && defaultMember.isEmpty &&
          root.output.forall(a =>
            CdfNetChangeGrouping.supports(a.dataType) &&
              !a.name.equalsIgnoreCase(DistinctPresence.SignColumn) &&
              !a.name.toLowerCase(java.util.Locale.ROOT).startsWith("openivm_float_bits_")
          ) &&
          win.child.exists {
            case w: Window => w.partitionSpec.nonEmpty; case _ => false
          } &&
          (call.isInstanceOf[Rank] || call.isInstanceOf[DenseRank] || neighbor.nonEmpty))
    )
    @scala.annotation.tailrec
    def original(e: Expression): Expression = e match {
      case a: Alias                                  => original(a.child)
      case c: Cast if c.child.dataType == c.dataType => original(c.child)
      case _                                         => e
    }
    def exposed(p: LogicalPlan, keys: Seq[Attribute]): (Seq[AttributeSet], AttributeSet) = p match {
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
      case a: SubqueryAlias => exposed(a.child, keys)
      // A presentation sort only permutes the published rows. It cannot change rank membership.
      case s: Sort if scopedInputs && s.order.forall(_.child.isInstanceOf[Attribute]) => exposed(s.child, keys)
      // Independent rolling totals are repaired by complete partition.
      // UnionRepairKeys proves the repair key is constant in each partition.
      case w: Window if composite && w.partitionSpec.nonEmpty && w.windowExpressions.forall {
            case Alias(WindowExpression(a: AggregateExpression, _), _) =>
              a.aggregateFunction.isInstanceOf[Sum] && a.dataType == LongType && !a.isDistinct
            case _ => false
          } =>
        val prior = exposed(w.child, keys)
        require(w.references.intersect(prior._2).isEmpty)
        prior
      case p: Project =>
        val (k, r) = exposed(p.child, keys)
        def direct(e: Expression, a: Attribute): Boolean = original(e) match {
          case x: Attribute => x.exprId == a.exprId
          case c: Cast
              if neighbor.isEmpty && composite && r.contains(
                a
              ) && a.dataType == IntegerType && c.dataType == LongType =>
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
    // Each sort key's column in the view's output, when the view outputs it. An analyzer may keep a computed key,
    // such as struct(*), in the window rather than below it (Fabric's Spark does): that key names no column, and
    // the columns before it still do.
    def names(ordering: Seq[SortOrder]): Seq[Option[String]] = {
      val attributes = ordering.collect { case SortOrder(a: Attribute, _, _, _) => a }
      val shown = exposed(branch, attributes)._1.map(columns => root.output.find(columns.contains).map(_.name)).iterator
      ordering.map {
        case SortOrder(_: Attribute, _, _, _) => shown.next()
        case _                                => None
      }
    }
    // A program can spell the same ordering differently, such as struct(*) as its fields, so a recorded prefix
    // is found by the columns it names.
    val (ordering, unique) = prefix match {
      case Some(how) if !plain(written, composite, widened = false) || names(written).exists(_.isEmpty) =>
        // Spark compares a struct key field by field, so a unique field inside it, such as the key an appended
        // struct(*) carries, ends the prefix too, and the struct's later fields, which a view needn't output, are
        // left out (#374).
        val spelled = fields(win, written)
        val length = how match {
          // A unique key the view declares holds on every row it publishes, since CREATE and each refresh check it,
          // and each of the window's rows is one of them, so a prefix the view outputs as that key is unique too.
          case Proven(lengthOf, declared) =>
            def search(ordering: Seq[SortOrder]): Option[Int] =
              lengthOf(win, ordering).orElse {
                lazy val shown = names(ordering)
                if (declared.isEmpty) None
                else
                  (1 to ordering.size).find(n =>
                    shown.take(n).forall(_.isDefined) && declared.forall(shown.take(n).flatten.contains)
                  )
              }
            // A prefix that ends inside the struct is searched only over an input without joins: a refresh can't
            // yet trace every join that such a prefix proves unique, such as a cross join to several rows.
            search(written)
              .filter(n => n > 0 && n < written.size)
              .map(n => fields(win, written.take(n)).size)
              .orElse(if (win.child.exists(_.isInstanceOf[Join])) None else search(spelled))
          case Recorded(columns) if columns.nonEmpty =>
            val shown = names(spelled)
            (1 to spelled.size).find(n =>
              shown.take(n).forall(_.isDefined) && shown.take(n).flatten.distinct == columns
            )
          case _ => None
        }
        val proven = length.filter(n => n > 0 && n < spelled.size)
        proven.fold(spelled)(spelled.take) -> proven
      case _ => written -> None
    }
    val keys = ordering.collect { case SortOrder(a: Attribute, _, _, _) => a }
    require(
      plain(ordering, composite, widened = prefix.isDefined) &&
        (composite || clock.nonEmpty || keys.size == 1)
    )
    val (visibleKey, visibleRank) = exposed(branch, keys)
    val keyNames                  = visibleKey.map(attrs => root.output.find(attrs.contains).map(_.name))
    val function: Function = call match {
      case _: Rank      => Ranked
      case _: DenseRank => Dense
      case _: RowNumber => Number
      case _ =>
        require(keyNames.forall(_.isDefined))
        val shown = keyNames.flatten.distinct
        require(prefix.exists {
          case Proven(length, declared) =>
            length(win, ordering :+ ordering.last).nonEmpty || (declared.nonEmpty && declared.forall(shown.contains))
          case Recorded(columns) => columns.nonEmpty && columns == shown
        })
        val payload = exposed(branch, neighbor.toSeq)._1.head
        Neighbor(root.output.find(payload.contains).get.name)
    }
    extra.foreach { cols =>
      val index = branch.output.indexWhere(visibleRank.contains)
      require(index >= 0 && (cols(index).eval() match {
        case n: Int  => n <= 0
        case n: Long => n <= 0L
        case _       => false
      }))
    }
    require(root.output.count(visibleRank.contains) == 1)
    require(root.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == root.output.size)
    // Retain the output schema and Catalyst attribute identities for key tracing.
    // The placeholder is replaced by the suffix rank before anything is written.
    val unnumbered = branch.transformDown {
      case w if w eq win =>
        val input       = defaultMember.fold(win.child)(Filter(_, win.child))
        val placeholder = if (neighbor.nonEmpty) Literal.create(null, rank.dataType) else Literal(0)
        Project(win.child.output :+ Alias(placeholder, rank.name)(exprId = rank.exprId), input)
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
    val hidden = keys.zip(visibleKey).collect { case (key, shown) if shown.isEmpty => key }
    val visible =
      if (hidden.isEmpty) visibleKey
      else
        visibleKey
          .zip(keys)
          .takeWhile { case (attrs, key) =>
            attrs.nonEmpty && supported(key.dataType, composite = true)
          }
          .map(_._1)
    // A grouped union can supply peer keys. UnionRepairKeys traces the visible prefix through
    // the grouping expressions and every arm. Keep ungrouped unions on their existing path.
    def groupedUnions(plan: LogicalPlan): Boolean = plan match {
      case _: Distinct                                    => true
      case a: Aggregate if a.groupingExpressions.nonEmpty => true
      case _: Union                                       => false
      case other                                          => other.children.forall(groupedUnions)
    }
    val localRank = function == Number && hidden.nonEmpty && peers && visible.nonEmpty && nested.isEmpty &&
      extra.isEmpty && defaultMember.isEmpty && unique.isEmpty &&
      win.child.exists(_.isInstanceOf[Join]) && groupedUnions(win.child)
    if (hidden.nonEmpty && !localRank) scala.util.Left(hidden)
    else {
      // The repair keys lie in this visible ORDER BY prefix. Each group of rows tied on the
      // prefix is therefore either wholly retained or wholly reread. The stored global rank
      // orders the former; the original sort (including hidden fields) orders the latter.
      val plan =
        if (!localRank) unnumbered
        else {
          // A struct sort can expose a field from below a projection.
          // Bind peer groups to its lossless alias on the window input.
          val groups = exposed(win, keys.take(visible.size))._1.map { fields =>
            win.child.output.find(fields.contains).get
          }.distinct
          val ranked = win.windowExpressions.map { expr =>
            expr
              .transform { case spec: WindowSpecDefinition =>
                spec.copy(partitionSpec = groups)
              }
              .asInstanceOf[NamedExpression]
          }
          branch.transformDown { case n if n eq win => win.copy(windowExpressions = ranked, partitionSpec = groups) }
        }
      scala.util.Right(
        OrdinalSuffix(
          visible.map(attrs => root.output.find(attrs.contains).get.name),
          visibleRank.head.name,
          plan,
          clock,
          extra.isDefined || defaultMember.isDefined,
          if (defaultMember.isDefined) 1L else 0L,
          ordering.map(o => (o.direction == Descending) != call.isInstanceOf[Lead]),
          ordering.map(o => (o.nullOrdering == NullsLast) != call.isInstanceOf[Lead]),
          if (neighbor.nonEmpty) Some(ordering.size) else unique,
          function,
          localRank
        )
      )
    }
  }.toOption

  /** The output columns of a widened ordering's unique prefix, as a JSON array, that CREATE proved and recorded for
    * every refresh.
    */
  val UniquePrefixKey = "_ivm_ordinal_unique_prefix"

  /** How a widened ordering finds its unique prefix: proved from the plan's keys, or from the unique key the view
    * declares (`declared`, by output name), at CREATE and EXPLAIN, or by the columns CREATE recorded
    * ([[UniquePrefixKey]]).
    */
  sealed trait Prefix
  final case class Proven(length: (Window, Seq[SortOrder]) => Option[Int], declared: Seq[String] = Nil) extends Prefix
  final case class Recorded(columns: Seq[String])                                                       extends Prefix

  private val json = new com.fasterxml.jackson.databind.ObjectMapper()

  def encodePrefix(columns: Seq[String]): String = json.writeValueAsString(columns.toArray)

  def decodePrefix(value: String): Seq[String] =
    scala.util.Try(json.readValue(value, classOf[Array[String]]).toSeq).getOrElse(Nil)

  private def supported(dataType: DataType, composite: Boolean): Boolean =
    dataType == StringType || dataType == IntegerType || dataType == LongType || dataType == DateType ||
      (composite && dataType == TimestampType)

  // The suffix compares only the leading key against the earliest changed one. Later keys order rows in Spark's own
  // sort, as the view's ROW_NUMBER does, so any atomic type works there.
  private def orderable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
    case DateType | TimestampType | TimestampNTZType | BinaryType                             => true
    case _: DecimalType | _: StringType                                                       => true
    case _                                                                                    => false
  }

  // Plain sort keys are columns of a type the suffix compares exactly. Only a widened ordering may sort
  // descending or put NULLs last.
  private def plain(ordering: Seq[SortOrder], composite: Boolean, widened: Boolean): Boolean =
    ordering.nonEmpty && ordering.zipWithIndex.forall {
      case (SortOrder(a: Attribute, direction, nulls, _), i) =>
        (widened || (direction == Ascending && nulls == NullsFirst)) &&
        (if (i == 0) supported(a.dataType, composite) else orderable(a.dataType))
      case _ => false
    }

  /** The length of the shortest proper prefix of `ordering` that covers one of `keys`. Sort keys after it never
    * change the order.
    */
  def uniquePrefix(keys: => Set[ExpressionSet], ordering: Seq[SortOrder]): Option[Int] = {
    lazy val known = keys.filter(_.nonEmpty)
    (1 until ordering.size).find { n =>
      val fixed = ExpressionSet(ordering.take(n).map(_.child))
      known.exists(_.forall(fixed.contains))
    }
  }

  // Spark orders a struct field by field, each ascending with NULLs first, or each reversed when the struct sorts
  // descending. A repeated key never changes the order.
  private def fields(win: Window, ordering: Seq[SortOrder]): Seq[SortOrder] = {
    val extracted = computed(win.child)
    def expand(e: Expression, direction: SortDirection): Seq[SortOrder] = e match {
      case a: Attribute if extracted.contains(a.exprId) => expand(extracted(a.exprId), direction)
      case struct: CreateNamedStruct                    => struct.valExprs.flatMap(expand(_, direction))
      case other => Seq(SortOrder(other, direction, direction.defaultNullOrdering, Seq.empty))
    }
    ordering
      .flatMap { order =>
        order.child match {
          case a: Attribute if extracted.get(a.exprId).exists(_.isInstanceOf[CreateNamedStruct]) =>
            expand(a, order.direction)
          case struct: CreateNamedStruct => expand(struct, order.direction)
          case _                         => Seq(order)
        }
      }
      .foldLeft(Seq.empty[SortOrder]) { (kept, order) =>
        if (kept.exists(_.child.semanticEquals(order.child))) kept else kept :+ order
      }
  }

  // Spark computes a sort key that isn't a column, such as struct(*), in a projection below the window.
  private def computed(plan: LogicalPlan): Map[ExprId, Expression] = plan match {
    case project: Project => project.projectList.collect { case alias: Alias => alias.exprId -> alias.child }.toMap
    case window: Window   => computed(window.child)
    case _                => Map.empty
  }

  // Proves that `order` sorts exactly one constant UNION row before every data row
  // and that the row survives each rank-one dedupe on the way up, so it always
  // holds rank 1. Returns the predicate that keeps only the data rows.
  private def leadingMember(win: Window, order: SortOrder): Option[Expression] = {
    val attr = order.child match {
      case a: Attribute => a
      case _            => return derivedMember(win, order)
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
    union(win.child, attr.exprId)
      .filter(_ => kept.forall(ranks.contains))
      .flatMap { case (u, index) =>
        val (members, data)    = u.children.partition(constantRow)
        val ordering           = TypeUtils.getInterpretedOrdering(attr.dataType)
        def at(c: LogicalPlan) = literalAt(c, c.output(index).exprId, attr.dataType)
        (members, members.flatMap(at), data.map(at).distinct) match {
          case (Seq(_), Seq(first), Seq(Some(rest))) if data.nonEmpty =>
            val sign = if (order.direction == Ascending) 1 else -1
            if (sign * ordering.compare(first, rest) < 0) Some(EqualNullSafe(attr, Literal(rest, attr.dataType)))
            else None
          case _ => None
        }
      }
      .orElse(derivedMember(win, order))
  }

  // A leading key computed from UNION columns, such as CASE WHEN id = -1 THEN 0 ELSE 1 END, ranks the constant member
  // first when it takes one value on the member's row and a later one on every data row, as each data branch's
  // filters prove. Only projections may sit between the UNION and the window, so the member row always reaches it.
  private def derivedMember(win: Window, order: SortOrder): Option[Expression] = {
    // Spark computes such a key in a projection below the window; an analyzer may also keep it in the window.
    val (key, below) = order.child match {
      case a: Attribute =>
        win.child match {
          case Project(list, child) =>
            list.collectFirst { case alias: Alias if alias.exprId == a.exprId => alias.child } match {
              case Some(e) if !e.isInstanceOf[Attribute] => e -> child
              case _                                     => return None
            }
          case _ => return None
        }
      case e => e -> win.child
    }
    if (!key.deterministic || key.references.isEmpty || SubqueryExpression.hasSubquery(key)) return None
    @scala.annotation.tailrec
    def column(p: LogicalPlan, id: ExprId): Option[(Union, Int)] = p match {
      case s: SubqueryAlias => column(s.child, id)
      case Project(list, child) =>
        list.find(_.exprId == id) match {
          case Some(Alias(b: Attribute, _)) => column(child, b.exprId)
          case Some(b: Attribute)           => column(child, b.exprId)
          case _                            => None
        }
      case u: Union if !u.byName && !u.allowMissingCol =>
        val index = u.output.indexWhere(_.exprId == id)
        if (index < 0) None else Some(u -> index)
      case _ => None
    }
    val traced = key.references.toSeq.map(r => r.exprId -> column(below, r.exprId))
    val union  = traced.head._2.map(_._1).getOrElse(return None)
    if (!traced.forall(_._2.exists(_._1 eq union))) return None
    val index           = traced.map { case (id, found) => id -> found.get._2 }.toMap
    val (members, data) = union.children.partition(constantRow)
    val member = members match {
      case Seq(m) if data.nonEmpty => m
      case _                       => return None
    }
    val literals = index.map { case (id, i) =>
      id -> literalAt(member, member.output(i).exprId, union.output(i).dataType)
    }
    if (literals.values.exists(_.isEmpty)) return None
    val first = scala.util
      .Try(
        key
          .transform {
            case r: Attribute if literals.contains(r.exprId) => Literal(literals(r.exprId).get, r.dataType)
          }
          .eval()
      )
      .toOption
      .flatMap(Option(_))
    def on(branch: LogicalPlan): Expression =
      key.transform { case r: Attribute if index.contains(r.exprId) => branch.output(index(r.exprId)) }
    (first, data.map(branch => foldedOn(on(branch), branch)).distinct) match {
      case (Some(head), Seq(Some(rest))) if rest != null =>
        val sign     = if (order.direction == Ascending) 1 else -1
        val ordering = TypeUtils.getInterpretedOrdering(key.dataType)
        if (sign * ordering.compare(head, rest) < 0) Some(EqualNullSafe(order.child, Literal(rest, key.dataType)))
        else None
      case _ => None
    }
  }

  // The one value `e` takes on every row of `branch`, when each CASE or IF condition it reads holds on every row or on
  // none. A condition comparing a column with constants holds on none when the branch's filters reject each constant,
  // as WHERE id > 0 rejects id = -1.
  private def foldedOn(e: Expression, branch: LogicalPlan): Option[Any] = {
    // What Spark proves about every row of the branch, leaving out anything that depends on when the query runs.
    lazy val held = scala.util
      .Try(branch.constraints.toSeq)
      .getOrElse(Nil)
      .filter(c => c.deterministic && !c.exists(MvDeterminism.isTimeDependent))
    // Whether no row of the branch holds `value` in `column`: a fact about that column alone fails at the value.
    def rejected(column: Attribute, value: Any): Boolean =
      UniqueKeys.comparable(column.dataType) && held.exists { c =>
        c.references.size == 1 && c.references.contains(column) && {
          val bound = c.transform { case a: Attribute if a.exprId == column.exprId => Literal(value, column.dataType) }
          bound.references.isEmpty && scala.util.Try(bound.eval()).toOption.exists(r => r == null || r == false)
        }
      }
    def nonNull(column: Attribute): Boolean = !column.nullable || rejected(column, null)
    def matches(column: Attribute, constant: Expression, nullSafe: Boolean): Option[Boolean] =
      if (!constant.foldable) None
      else
        constant.eval() match {
          case null if nullSafe => if (nonNull(column)) Some(false) else None
          case null             => Some(false)
          case v                => if (rejected(column, v)) Some(false) else None
        }
    // Some(true) when `c` holds on every row of the branch, Some(false) when it holds on none.
    def holds(c: Expression): Option[Boolean] = c match {
      case _ if c.foldable                => Some(c.eval() == true)
      case EqualTo(a: Attribute, v)       => matches(a, v, nullSafe = false)
      case EqualTo(v, a: Attribute)       => matches(a, v, nullSafe = false)
      case EqualNullSafe(a: Attribute, v) => matches(a, v, nullSafe = true)
      case EqualNullSafe(v, a: Attribute) => matches(a, v, nullSafe = true)
      case In(a: Attribute, list) =>
        if (list.forall(matches(a, _, nullSafe = false).contains(false))) Some(false) else None
      case IsNull(a: Attribute)    => if (nonNull(a)) Some(false) else None
      case IsNotNull(a: Attribute) => if (nonNull(a)) Some(true) else None
      case Not(EqualTo(a: Attribute, v)) if v.foldable =>
        val excluded = v.eval()
        if (excluded != null && nonNull(a) && rejected(a, excluded)) Some(true) else None
      case And(l, r) =>
        (holds(l), holds(r)) match {
          case (Some(false), _) | (_, Some(false)) => Some(false)
          case (Some(true), Some(true))            => Some(true)
          case _                                   => None
        }
      case Or(l, r) =>
        (holds(l), holds(r)) match {
          case (Some(true), _) | (_, Some(true)) => Some(true)
          case (Some(false), Some(false))        => Some(false)
          case _                                 => None
        }
      case _ => None
    }
    def value(e: Expression): Option[Any] = e match {
      case _ if e.foldable => Some(e.eval())
      case CaseWhen(branches, otherwise) =>
        branches.map { case (c, v) => holds(c) -> v }.dropWhile(_._1.contains(false)).headOption match {
          case None                  => otherwise.fold[Option[Any]](Some(null))(value)
          case Some((Some(true), v)) => value(v)
          case _                     => None
        }
      case If(c, t, f) => holds(c).flatMap(h => value(if (h) t else f))
      case _           => None
    }
    scala.util.Try(value(e)).toOption.flatten
  }

  // A constant's value as the projections above `p` write it, when it is a literal of `dataType`.
  private def literalAt(p: LogicalPlan, id: ExprId, dataType: DataType): Option[Any] = {
    def value(e: Expression): Option[Any] = e match {
      case a: Alias => value(a.child)
      case _ if e.foldable && e.deterministic && e.references.isEmpty =>
        Option(e.eval()).filter(_ => e.dataType == dataType)
      case _ => None
    }
    p match {
      case s: SubqueryAlias => literalAt(s.child, id, dataType)
      case Project(list, child) =>
        list.find(_.exprId == id).flatMap {
          case a: Alias =>
            value(a.child).orElse(a.child match {
              case b: Attribute => literalAt(child, b.exprId, dataType)
              case _            => None
            })
          case b: Attribute => literalAt(child, b.exprId, dataType)
          case _            => None
        }
      case _ => None
    }
  }

  @scala.annotation.tailrec
  private def constantRow(p: LogicalPlan): Boolean = p match {
    case s: SubqueryAlias  => constantRow(s.child)
    case p: Project        => constantRow(p.child)
    case _: OneRowRelation => true
    case _                 => false
  }
}
