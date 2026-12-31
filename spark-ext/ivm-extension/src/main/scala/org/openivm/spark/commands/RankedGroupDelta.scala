package org.openivm.spark.commands

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.expressions.{Window => Ordered}
import org.apache.spark.sql.functions.{coalesce, col, instr, lit, raise_error, sum, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.optimizer.BroadcastBoundedSides

import scala.util.Try

/** Counts and sums over the first row of each partition of one input, such as the latest event of every customer and
  * month grouped by its attributes. A changed row can only replace the first row of its own partition, so a refresh
  * moves those first rows from their old group to their new one and adds the difference to the stored totals. It never
  * reads the changed groups again: a coarse group key, such as a month, names most of the input.
  *
  * @param plan     the view without its global rank
  * @param group    the only aggregate of `plan`
  * @param window   the ROW_NUMBER whose first rows it groups
  * @param cells    the partition and sort columns of `window`, which determine every value `group` reads
  * @param keys     each grouping column of `group`, as an expression over the input of `window`, with its view column
  * @param totals   each count and sum of `group`
  * @param required the values that must not be NULL in any input row for the stored totals to determine the new ones
  */
private[commands] final case class RankedGroupDelta(
    plan: LogicalPlan,
    group: Aggregate,
    window: Window,
    cells: Seq[Attribute],
    keys: Seq[(Attribute, Expression, String)],
    totals: Seq[RankedGroupDelta.Total],
    required: Seq[Expression]
) {
  import DistinctPresence.quote

  /** Passes the changed group keys and the whole current view, still without ranks, to `publish`. Returns false, before
    * any write, when the stored rows and the change feed do not determine them.
    */
  def write(
      input: ClockedCdf.Inputs,
      images: => DataFrame,
      sourceOf: LogicalPlan => Option[String],
      bind: LogicalPlan => LogicalPlan
  )(publish: (DataFrame, DataFrame) => Unit): Boolean = {
    val spark  = input.spark
    val budget = BroadcastBoundedSides.budget(spark.sessionState.conf)
    val start  = System.nanoTime()
    def declined(reason: String): Boolean = {
      input.profile.appendStep("ordinal_group_delta_declined", reason, (System.nanoTime() - start) / 1000000L)
      false
    }
    // The changed partitions restrict the input through a broadcast. Without one all its rows would be shuffled.
    if (budget <= 0L) return declined("no_broadcast")
    val staged                   = scala.collection.mutable.ArrayBuffer.empty[RDD[InternalRow]]
    def frame(node: LogicalPlan) = StreamingDatasetAccess.ofRows(spark, node)
    def stage(rows: DataFrame): (DataFrame, Long, Long) = {
      val data = org.apache.spark.sql.openivm.SparkSessionAccess
        .internalRows(rows)
        .map(_.copy())
        .persist(StorageLevel.MEMORY_AND_DISK)
      staged += data
      val (count, bytes) = data
        .mapPartitions { part =>
          var n     = 0L
          var total = 0L
          part.foreach { row =>
            n += 1
            if (total < budget) row match {
              case r: UnsafeRow => total += r.getSizeInBytes
              case _            => total = budget
            }
          }
          Iterator.single(n -> total)
        }
        .fold(0L -> 0L)((a, b) => (a._1 + b._1) -> math.min(budget, a._2 + b._2))
      val held = StreamingDatasetAccess.fromInternalRows(spark, data, rows.schema)
      (WindowPartitionKeys.measuredKeys(held, count, bytes, budget), count, bytes)
    }
    def matched(left: Seq[Column], right: Seq[Column]): Column =
      left.zip(right).map { case (a, b) => a <=> b }.reduce(_ && _)
    try {
      val names                      = cells.indices.map(i => s"c$i")
      val columns                    = names.map(col)
      val at                         = AttributeMap(cells.zip(names))
      def key(a: Expression): Column = col(at(a.asInstanceOf[Attribute]))
      // An expression over the input of the window, over the staged rows that hold its columns instead.
      def held(e: Expression, rows: LogicalPlan): Expression =
        e.transform { case a: Attribute => rows.output.find(_.name == at(a)).get }

      // The two images of an update to other columns cancel out.
      val (changes, _, bytes) =
        stage(signed(images, sourceOf).groupBy(columns: _*).agg(sum("was").as("was")).where("was <> 0"))
      if (bytes >= budget) return declined("changes_exceed_broadcast")
      // Delta reads a change feed through JVM strings, which replace malformed bytes: that image names no stored row.
      val malformed = cells.filter(_.dataType == StringType).map(a => instr(key(a), "\uFFFD") > 0)
      if (malformed.reduceOption(_ || _).exists(bad => !changes.where(bad).isEmpty))
        return declined("malformed_text")
      def unknown(rows: LogicalPlan, value: Expression => Expression): Boolean =
        required.nonEmpty && !frame(
          Project(
            Seq(Alias(Literal(1), "one")()),
            Filter(required.map(e => IsNull(value(e)): Expression).reduce(Or), rows)
          )
        ).isEmpty
      val present = bind(window.child)
      val change  = changes.queryExecution.analyzed
      if (unknown(change, held(_, change)) || unknown(present, identity)) return declined("null_input")
      val target =
        LockedDeltaScan.pinned(StatementClockProjection.previousRows(spark, input.meta), input.meta.lastVersion)
      def shape(rows: DataFrame) = rows.schema.map(f => f.name.toLowerCase(java.util.Locale.ROOT) -> f.dataType).toMap
      if (shape(target) != shape(frame(plan))) return declined("stored_columns")
      // A total that does not fit its column is stored as NULL.
      if (!target.where(totals.map(t => col(quote(t.column)).isNull).reduce(_ || _)).isEmpty)
        return declined("null_total")

      // The rows of the changed partitions now, and before: without the added images and with the removed ones.
      val partition = window.partitionSpec.map(key)
      val sorted = window.orderSpec.map { o =>
        (o.direction, o.nullOrdering) match {
          case (Ascending, NullsFirst) => key(o.child).asc_nulls_first
          case (Ascending, _)          => key(o.child).asc_nulls_last
          case (_, NullsFirst)         => key(o.child).desc_nulls_first
          case _                       => key(o.child).desc_nulls_last
        }
      }
      val current = frame(Project(cells.zip(names).map { case (a, n) => Alias(a, n)() }, present))
      val owners  = changes.select(partition.zipWithIndex.map { case (k, i) => k.as(s"p$i") }: _*).distinct()
      val sides = current
        .join(owners, matched(partition, partition.indices.map(i => col(s"p$i"))), "left_semi")
        .select(columns ++ Seq(lit(1L).as("now"), lit(1L).as("was")): _*)
        .unionAll(changes.select(columns ++ Seq(lit(0L).as("now"), col("was")): _*))
        .repartition(partition: _*)
        .groupBy(columns: _*)
        .agg(sum("now").as("now"), sum("was").as("was"))
      val upTo = Ordered.partitionBy(partition: _*).orderBy(sorted: _*).rowsBetween(Ordered.unboundedPreceding, 0)
      def first(side: String): Column = {
        val exists = when(col(side) > 0L, 1L).otherwise(0L)
        when(col(side) > 0L && sum(exists).over(upTo) === 1L, 1L).otherwise(0L)
      }
      val (moved, _, _) = stage(
        sides
          .select(columns ++ Seq(col("was"), first("now").as("wins"), first("was").as("won")): _*)
          .where("wins <> won OR was < 0")
          .select(columns ++ Seq(col("was"), (col("wins") - col("won")).as("moved")): _*)
      )
      // The feed adds a row the input does not have: the two do not describe the same versions.
      if (!moved.where("was < 0").isEmpty) return declined("unknown_change")

      val groups = keys.indices.map(i => s"openivm_group_$i")
      val parts  = totals.indices.map(i => s"t$i")
      val won    = moved.queryExecution.analyzed
      val values = frame(
        Project(
          keys.zip(groups).map { case ((_, e, _), k) => Alias(held(e, won), k)() } ++
            totals.zip(parts).map { case (t, p) =>
              Alias(t.value.fold[Expression](Literal(1L))(v => Cast(held(v, won), LongType)), p)()
            } :+ won.output.last,
          won
        )
      )
      val sums = parts.map(p => sum(col(p) * col("moved")).as(p))
      val (deltas, count, _) = stage(
        values
          .groupBy(groups.map(col): _*)
          .agg(sums.head, sums.tail: _*)
          .where(parts.map(p => col(p) =!= 0L).reduce(_ || _))
      )
      val stored = target.join(
        deltas.select(groups.map(k => col(k)): _*),
        matched(keys.map(k => col(quote(k._3))), groups.map(col)),
        "left_semi"
      )
      val before = stored.select(
        keys.zipWithIndex.map { case ((_, _, name), i) => col(quote(name)).as(s"b$i") } ++
          totals.zipWithIndex.map { case (t, i) => col(quote(t.column)).cast(LongType).as(s"u$i") }: _*
      )
      val (updated, _, _) = stage(
        deltas
          .join(before, matched(groups.map(col), keys.indices.map(i => col(s"b$i"))), "left_outer")
          .select(
            groups.map(col) ++
              parts.zipWithIndex.map { case (p, i) => (col(p) + coalesce(col(s"u$i"), lit(0L))).as(p) }: _*
          )
      )
      // Every count is the number of rows in the group. A group without rows has no totals left.
      val counts = totals.zip(parts).collect { case (t, p) if t.value.isEmpty => col(p) }
      val empty  = counts.head === 0L
      val torn = counts.map(c => c < 0L || c =!= counts.head).reduce(_ || _) ||
        (empty && parts.map(p => col(p) =!= 0L).reduce(_ || _))
      if (!updated.where(torn).isEmpty) return declined("inconsistent_totals")

      val live                = updated.where(!empty).queryExecution.analyzed
      def total(name: String) = live.output.find(_.name == name).get
      val regrouped = Project(
        keys.zip(groups).map { case ((a, _, _), k) => Alias(total(k), a.name)(exprId = a.exprId) } ++
          totals.zip(parts).map { case (t, p) => Alias(total(p), t.output.name)(exprId = t.output.exprId) },
        live
      )
      val fresh   = frame(plan.transformDown { case a if a eq group => regrouped })
      val visible = plan.output.map(a => col(quote(a.name)))
      val kept = target
        .join(
          deltas.select(groups.map(k => col(k)): _*),
          matched(keys.map(k => col(quote(k._3))), groups.map(col)),
          "left_anti"
        )
        .select(visible: _*)
      input.profile.appendStep("ordinal_group_delta", s"groups=$count", (System.nanoTime() - start) / 1000000L)
      publish(
        deltas.select(keys.zip(groups).map { case ((_, _, name), k) => col(k).as(name) }: _*),
        kept.unionAll(fresh)
      )
      true
    } finally staged.reverseIterator.foreach(_.unpersist())
  }

  /** The rows the window reads of the change images: `was` is 1 for a removed row and -1 for an added one. */
  private def signed(images: DataFrame, sourceOf: LogicalPlan => Option[String]): DataFrame = {
    val kind = col("_change_type")
    val sign = when(kind.isin("insert", "update_postimage"), lit(-1L))
      .when(kind.isin("delete", "update_preimage"), lit(1L))
      .otherwise(raise_error(lit("Unexpected CDF kind")))
    val feed = images.select(images.columns.toSeq.map(c => col(quote(c))) :+ sign.as("was"): _*).queryExecution.analyzed
    val was  = feed.output.last
    def carried(node: LogicalPlan): LogicalPlan = node match {
      case leaf if sourceOf(leaf).nonEmpty =>
        val columns = leaf.output.map { a =>
          val image = feed.output.init.find(b => b.name == a.name && b.dataType == a.dataType).get
          Alias(image, a.name)(exprId = a.exprId)
        }
        Project(columns :+ was, feed)
      case a: SubqueryAlias => carried(a.child)
      case p: Project       => Project(p.projectList :+ was, carried(p.child))
      case f: Filter        => f.copy(child = carried(f.child))
    }
    StreamingDatasetAccess.ofRows(
      images.sparkSession,
      Project(cells.zipWithIndex.map { case (a, i) => Alias(a, s"c$i")() } :+ was, carried(window.child))
    )
  }
}

private[commands] object RankedGroupDelta extends PredicateHelper {

  /** A total of the aggregate: the sum of `value` over the input of the window, or without one the number of rows of
    * the group. `column` of the view stores it.
    */
  final case class Total(output: Attribute, value: Option[Expression], column: String)

  /** `plan` is the view without its global rank and `order` the columns that rank sorts by. */
  def analyze(
      plan: LogicalPlan,
      order: Seq[String],
      sourceOf: LogicalPlan => Option[String]
  ): Option[RankedGroupDelta] = Try {
    val Seq(group) = plan.collect { case a: Aggregate => a }
    val Seq(first) = plan.collect { case w: Window => w }
    require(group.groupingExpressions.nonEmpty && plan.collectLeaves().size == 1)
    require(inputRows(first.child, sourceOf))
    val rank = first.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => a.toAttribute
    }
    val sorted     = first.orderSpec.map(_.child).collect { case a: Attribute => a }
    val partition  = first.partitionSpec.collect { case a: Attribute => a }
    val cells      = (partition ++ sorted).groupBy(_.exprId).values.map(_.head).toSeq.sortBy(_.exprId.id)
    val determined = AttributeSet(cells)
    def plain(a: Attribute) = CdfNetChangeGrouping.lossless(a.dataType) &&
      org.apache.spark.sql.catalyst.util.CharVarcharUtils.getRawType(a.metadata).isEmpty
    require(partition.nonEmpty && partition.size == first.partitionSpec.size && sorted.size == first.orderSpec.size)
    // Rows that tie in the ranking are equal in every column it groups or sums, so any of them is the same winner.
    require(cells.forall(a => plain(a) && first.child.outputSet.contains(a)))

    val (ranked, winners) = over(group.child, first)
    winners match {
      case Seq(condition) => require(WindowRankOne.oneRankAttribute(condition).exists(_.exprId == rank.exprId))
    }
    def below(e: Expression): Expression = {
      val value = e.transform { case a: Attribute => ranked(a) }
      require(value.references.subsetOf(determined) && AppendOnlyProjection.rowLocal(value))
      value
    }
    val (shown, filters) = over(plan, group)
    def column(accept: Expression => Boolean): String =
      plan.output.find(a => accept(shown(a))).map(_.name).get

    val grouping          = group.groupingExpressions.map(below)
    val (computed, keyed) = group.aggregateExpressions.partition(_.exists(_.isInstanceOf[AggregateExpression]))
    val keys = keyed.map { e =>
      val a     = e.toAttribute
      val value = below(e match { case named: Alias => named.child; case other => other })
      require(grouping.exists(_.semanticEquals(value)) && CdfNetChangeGrouping.lossless(value.dataType))
      (a, value, column { case b: Attribute => b.exprId == a.exprId; case _ => false })
    }
    require(grouping.forall(g => keys.exists(_._2.semanticEquals(g))))
    require(keys.map(_._3).distinct.size == keys.size && keys.forall(k => order.contains(k._3)))

    // The partition columns other than `value` are constant in a group, so its winners all have different values.
    def unique(value: Expression) = value.isInstanceOf[Attribute] && partition.forall { p =>
      p.semanticEquals(value) || grouping.exists(_.semanticEquals(p))
    }
    val required = scala.collection.mutable.ArrayBuffer.empty[Expression]
    val totals = computed.map { case e @ Alias(AggregateExpression(function, Complete, distinct, None, _), _) =>
      val a = e.toAttribute
      val value = function match {
        case s: Sum if !distinct && integral(s.child.dataType) && s.dataType == LongType => Some(below(s.child))
        case Count(Seq(e)) if e.foldable && !distinct && e.eval() != null                => None
        case Count(Seq(e)) =>
          val counted = below(e)
          require(!distinct || unique(counted))
          if (counted.nullable) required += counted
          None
      }
      value.filter(_.nullable).foreach(required += _)
      Total(a, value, column(stores(_, a)))
    }
    require(totals.exists(_.value.isEmpty))
    // Every group has a row, so a filter on a positive count keeps them all.
    val counts = AttributeSet(totals.filter(_.value.isEmpty).map(_.output))
    require(filters.flatMap(splitConjunctivePredicates).forall {
      case GreaterThan(a: Attribute, bound) if counts.contains(a) && bound.foldable => bound.eval() == 0L
      case _                                                                        => false
    })
    RankedGroupDelta(plan, group, first, cells, keys, totals, required.toSeq)
  }.toOption

  private def integral(t: DataType): Boolean =
    t == ByteType || t == ShortType || t == IntegerType || t == LongType

  /** Whether a non-NULL `shown` is the exact value of `total`. */
  @scala.annotation.tailrec
  private def stores(shown: Expression, total: Attribute): Boolean = shown match {
    case a: Attribute => a.exprId == total.exprId
    // Only the legacy cast wraps a value that does not fit. The others return NULL or fail.
    case c: Cast =>
      integral(c.dataType) && integral(c.child.dataType) &&
      (c.evalMode != EvalMode.LEGACY || c.dataType.defaultSize >= c.child.dataType.defaultSize) &&
      stores(c.child, total)
    case _ => false
  }

  // Row-local projections and filters of the one input.
  private def inputRows(node: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Boolean =
    sourceOf(node).nonEmpty || (node match {
      case a: SubqueryAlias => inputRows(a.child, sourceOf)
      case p: Project       => p.projectList.forall(AppendOnlyProjection.rowLocal) && inputRows(p.child, sourceOf)
      case f: Filter        => AppendOnlyProjection.rowLocal(f.condition) && inputRows(f.child, sourceOf)
      case _                => false
    })

  /** The columns of `node` as expressions over the output of `base`, with the filters between the two. */
  private def over(node: LogicalPlan, base: LogicalPlan): (AttributeMap[Expression], Seq[Expression]) = node match {
    case n if n eq base   => AttributeMap(base.output.map(a => a -> (a: Expression))) -> Nil
    case a: SubqueryAlias => over(a.child, base)
    case p: Project =>
      require(p.projectList.forall(AppendOnlyProjection.rowLocal))
      val (columns, filters) = over(p.child, base)
      AttributeMap(p.projectList.map {
        case a: Alias => a.toAttribute     -> a.child.transform { case b: Attribute => columns(b) }
        case other    => other.toAttribute -> columns(other.toAttribute)
      }) -> filters
    case f: Filter =>
      require(AppendOnlyProjection.rowLocal(f.condition))
      val (columns, filters) = over(f.child, base)
      columns -> (filters :+ f.condition.transform { case b: Attribute => columns(b) })
    case _ => throw new IllegalArgumentException(node.nodeName)
  }
}
