package org.openivm.spark.commands

import scala.annotation.tailrec

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Min, Sum}
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._

/** Finds the first row of each partition ranked by how often its values occur, with aggregates instead of windows.
  *
  * `ROW_NUMBER() OVER (PARTITION BY p ORDER BY COUNT(*) OVER (PARTITION BY p, a) DESC, ..) = 1` sends every row of one
  * `(p, a)` to one task, which a frequent default value can make most of the input. Where the counted groups nest, the
  * first row of a partition is the first among the first rows of its groups, at every level. Partial aggregates find
  * those without collecting a group.
  */
private[commands] object NestedCountRank {
  private val Prefix = "openivm_rank_"

  def apply(input: DataFrame): Option[DataFrame] = {
    val analyzed = input.queryExecution.analyzed
    if (analyzed.isStreaming) return None
    var found = false
    val updated = restricted(analyzed).transformUp { case p @ Project(fields, FirstRow(f)) =>
      val used = AttributeSet(fields.flatMap(_.references))
      rewrite(f, f.output.filter(used.contains)).fold[LogicalPlan](p) { plan =>
        found = true
        // The columns keep their ids, so the projection needs no alias between them.
        p.copy(child = plan)
      }
    }
    // The aggregates would read every partition, where the windows read the changed ones.
    val unrestricted = updated.exists {
      case Join(left, _, LeftSemi, _, _) => left.exists(_.output.exists(_.name.startsWith(Prefix)))
      case _                             => false
    }
    if (!found || unrestricted) None
    else {
      val result                   = StreamingDatasetAccess.ofRows(input.sparkSession, updated)
      def fields(frame: DataFrame) = frame.schema.map(f => f.name -> f.dataType)
      if (fields(result) == fields(input)) Some(result) else None
    }
  }

  /** Moves a semijoin with the changed keys to the rows below the windows. Spark does not move one below a filter on a
    * rank, and moves it below an aggregate only if it can broadcast the keys.
    */
  private def restricted(plan: LogicalPlan): LogicalPlan = plan match {
    case Join(left, keys, LeftSemi, Some(condition), hint) if condition.deterministic =>
      def push(node: LogicalPlan, condition: Expression): LogicalPlan = {
        val used = condition.references.filter(node.outputSet.contains)
        def onto(from: Seq[Attribute], to: Seq[Expression], child: LogicalPlan): Option[LogicalPlan] = {
          val below = AttributeMap(from.zip(to).collect { case (a, b: Attribute) => a -> b })
          if (used.forall(below.contains))
            Some(push(child, condition.transform { case a: Attribute => below.getOrElse(a, a) }))
          else None
        }
        val moved = node match {
          case a: SubqueryAlias                       => Some(a.copy(child = push(a.child, condition)))
          case f: Filter if f.condition.deterministic => Some(f.copy(child = push(f.child, condition)))
          case p: Project if p.projectList.forall(_.deterministic) =>
            val values = p.projectList.map { case a: Alias => a.child; case other => other }
            onto(p.output, values, p.child).map(child => p.copy(child = child))
          case w: Window if used.subsetOf(AttributeSet(w.partitionSpec.filter(_.isInstanceOf[Attribute]))) =>
            Some(w.copy(child = push(w.child, condition)))
          case u: Union if !u.byName && !u.allowMissingCol =>
            val children = u.children.map(c => onto(u.output, c.output, c))
            if (children.forall(_.isDefined)) Some(u.copy(children = children.flatten)) else None
          case _ => None
        }
        moved.getOrElse(Join(node, keys, LeftSemi, Some(condition), hint))
      }
      push(left, condition)
    case other => other
  }

  private object FirstRow {
    @tailrec
    def unapply(plan: LogicalPlan): Option[Filter] = plan match {
      case a: SubqueryAlias                                                   => unapply(a.child)
      case f: Filter if WindowRankOne.oneRankAttribute(f.condition).isDefined => Some(f)
      case _                                                                  => None
    }
  }

  /** The rank's inputs in terms of the plan reached so far: what is read above it, its partition and order, and the
    * partition of each count.
    */
  private final case class Ranked(
      out: Seq[Expression],
      by: Seq[Expression],
      order: Seq[SortOrder],
      counts: Seq[(Attribute, Seq[Expression])]
  ) {
    def through(fields: Seq[NamedExpression]): Ranked = {
      val defined                          = AttributeMap(fields.collect { case a: Alias => a.toAttribute -> a.child })
      def bound(e: Expression): Expression = e.transformUp { case a: Attribute => defined.getOrElse(a, a) }
      Ranked(
        out.map(bound),
        by.map(bound),
        order.map(o => bound(o).asInstanceOf[SortOrder]),
        counts.map { case (count, keys) => count -> keys.map(bound) }
      )
    }
  }

  private def isCount(e: NamedExpression): Boolean = e match {
    case Alias(
          WindowExpression(
            AggregateExpression(Count(Seq(l: Literal)), Complete, false, None, _),
            WindowSpecDefinition(_, Nil, SpecifiedWindowFrame(_, UnboundedPreceding, UnboundedFollowing))
          ),
          _
        ) =>
      l.value != null
    case _ => false
  }

  @tailrec
  private def rankOf(plan: LogicalPlan, out: Seq[Expression]): Option[(Window, Seq[Expression])] = plan match {
    case a: SubqueryAlias => rankOf(a.child, out)
    case p: Project       => rankOf(p.child, Ranked(out, Nil, Nil, Nil).through(p.projectList).out)
    case w: Window        => Some(w -> out)
    case _                => None
  }

  @tailrec
  private def countsOf(plan: LogicalPlan, ranked: Ranked): (LogicalPlan, Ranked) = plan match {
    case a: SubqueryAlias => countsOf(a.child, ranked)
    case p: Project       => countsOf(p.child, ranked.through(p.projectList))
    case w: Window if w.orderSpec.isEmpty && w.windowExpressions.forall(isCount) =>
      countsOf(
        w.child,
        ranked.copy(counts = ranked.counts ++ w.windowExpressions.map(_.toAttribute -> w.partitionSpec))
      )
    case other => other -> ranked
  }

  /** Values whose ascending order, NULL first, is the order of `o`. */
  private def ascending(o: SortOrder): Option[Seq[Expression]] = {
    val e = o.child
    val value =
      if (o.direction == Ascending) Some(e).filter(v => CdfNetChangeGrouping.lossless(v.dataType))
      else
        e.dataType match {
          case BooleanType                                   => Some(Not(e))
          case ByteType | ShortType | IntegerType | LongType => Some(BitwiseNot(e))
          case DateType                                      => Some(BitwiseNot(UnixDate(e)))
          case t @ (TimestampType | TimestampNTZType) => Some(BitwiseNot(PreciseTimestampConversion(e, t, LongType)))
          case _                                      => None
        }
    value.map(v => if (e.nullable && o.nullOrdering == NullsLast) Seq(IsNull(e), v) else Seq(v))
  }

  private def named(e: Expression, name: String): Alias = Alias(e, s"$Prefix$name")()

  private def rewrite(f: Filter, read: Seq[Attribute]): Option[LogicalPlan] = {
    val rank = WindowRankOne.oneRankAttribute(f.condition).get
    for {
      (window, bound) <- rankOf(f.child, read :+ rank)
      number <- window.windowExpressions match {
        case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) if bound.last.semanticEquals(a.toAttribute) =>
          Some(a.toAttribute)
        case _ => None
      }
      one = bound.init.map(_.transform {
        case a: Attribute if a.exprId == number.exprId => Literal.create(1, a.dataType)
      })
      (base, ranked) = countsOf(window.child, Ranked(one, window.partitionSpec, window.orderSpec, Nil))
      plan <- nested(read, base, ranked)
    } yield plan
  }

  private def nested(output: Seq[Attribute], base: LogicalPlan, ranked: Ranked): Option[LogicalPlan] = {
    val Ranked(out, by, order, counts) = ranked
    def attributes(keys: Seq[Expression]): Option[Seq[Attribute]] = {
      val found = keys.collect { case a: Attribute if CdfNetChangeGrouping.lossless(a.dataType) => a }
      if (found.nonEmpty && found.size == keys.size) Some(AttributeSet(found).toSeq) else None
    }
    val counted = counts.flatMap { case (count, keys) => attributes(keys).map(count -> _) }
    val owner   = attributes(by).getOrElse(return None)
    if (counted.isEmpty || counted.size != counts.size) return None
    // Every group of a level lies within one group of the next, and the last lies within the ranked partition.
    val levels = counted
      .map(_._2)
      .sortBy(-_.size)
      .foldLeft(Seq.empty[Seq[Attribute]])((seen, keys) =>
        if (seen.exists(s => AttributeSet(s) == AttributeSet(keys))) seen else seen :+ keys
      )
    val steps = if (AttributeSet(levels.last) == AttributeSet(owner)) levels else levels :+ owner
    if (!steps.zip(steps.tail).forall { case (fine, coarse) => AttributeSet(coarse).subsetOf(AttributeSet(fine)) })
      return None
    val finest = steps.head
    // A count can itself be a key of another count.
    if (!AttributeSet(finest).subsetOf(base.outputSet)) return None
    val totals = AttributeSet(counts.map(_._1))
    val known  = AttributeSet(finest) ++ totals
    if (
      !(out ++ order).forall(_.deterministic) || !out.forall(_.references.subsetOf(known)) ||
      !order.forall(o => o.references.subsetOf(known) || o.references.subsetOf(base.outputSet))
    ) return None
    // Order keys over other columns only decide between the rows of one finest group.
    val inner       = order.filterNot(_.references.subsetOf(known))
    val innerValues = inner.map(ascending)
    if (innerValues.exists(_.isEmpty)) return None
    val local   = innerValues.flatten.flatten.zipWithIndex.map { case (e, i) => named(e, s"key_$i") }
    val rows    = named(Count(Seq(Literal(1))).toAggregateExpression(), "rows")
    val first   = if (local.isEmpty) None else Some(named(least(local.map(_.toAttribute)), "first"))
    val grouped = Aggregate(finest, finest ++ (rows +: first.toSeq), Project(finest ++ local, base))

    // The count of each level that is known so far, by the attribute that names it above.
    def totalsOf(keys: Seq[Attribute], value: Attribute): Seq[(Attribute, Attribute)] =
      counted.collect { case (count, by) if AttributeSet(by) == AttributeSet(keys) => count -> value }

    var plan: LogicalPlan = grouped
    var total             = rows.toAttribute
    var best              = first.map(_.toAttribute)
    var values            = totalsOf(finest, total)
    for (keys <- steps.tail) {
      val held     = AttributeSet(keys)
      val bound    = AttributeMap(values)
      val constant = held ++ AttributeSet(totals.toSeq.filterNot(bound.contains))
      val fields = order.filterNot(_.references.subsetOf(constant)).flatMap { o =>
        inner.indexWhere(_ eq o) match {
          case -1 =>
            val current = o.transform { case a: Attribute => bound.getOrElse(a, a) }.asInstanceOf[SortOrder]
            if (current.references.subsetOf(plan.outputSet)) ascending(current).getOrElse(return None) else return None
          case i =>
            val from = innerValues.take(i).flatten.flatten.size
            innerValues(i).get.indices.map(j => GetStructField(best.get, from + j))
        }
      }
      // A column that is itself an order key is read back from there.
      val carried = finest.filterNot(held.contains) ++ values.map(_._2).distinct ++ best
      val extra   = carried.filterNot(a => fields.exists(_.semanticEquals(a)))
      val packed  = fields ++ extra
      val winner  = named(least(packed), "winner")
      val sum     = named(Sum(total).toAggregateExpression(), "rows")
      val fresh = carried.map { a =>
        val value = GetStructField(winner.toAttribute, packed.indexWhere(_.semanticEquals(a)))
        a -> (if (finest.exists(_.exprId == a.exprId)) Alias(value, a.name)(exprId = a.exprId)
              else named(value, "held"))
      }
      val renamed = AttributeMap(fresh.map { case (a, alias) => a -> alias.toAttribute })
      plan = Project(
        keys ++ (sum.toAttribute +: fresh.map(_._2)),
        Aggregate(keys, keys ++ Seq(sum, winner), plan)
      )
      values = values.map { case (count, value) => count -> renamed(value) } ++ totalsOf(keys, sum.toAttribute)
      best = best.map(renamed(_))
      total = sum.toAttribute
    }
    val bound = AttributeMap(values)
    val fields = output.zip(out).map { case (a, e) =>
      Alias(e.transform { case c: Attribute => bound.getOrElse(c, c) }, a.name)(
        exprId = a.exprId,
        qualifier = a.qualifier,
        explicitMetadata = Some(a.metadata)
      )
    }
    if (fields.zip(output).forall { case (e, a) => e.dataType == a.dataType }) Some(Project(fields, plan)) else None
  }

  private def least(values: Seq[Expression]): Expression =
    Min(CreateNamedStruct(values.zipWithIndex.flatMap { case (e, i) => Seq(Literal(s"c$i"), e) }))
      .toAggregateExpression()
}
