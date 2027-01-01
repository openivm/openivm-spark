package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan}
import org.apache.spark.sql.types.{ByteType, DateType, IntegerType, LongType, ShortType, TimestampType}

import java.util.Collections
import scala.util.Try

/** Counts and bounded integral sums are additive over bags. For an unchanged source, the old count minus the count of the leaving
  * band plus the count of the entering band is the new result, including on an empty window. Only a bound that
  * tightens can remove a row; only one that loosens can admit it. Keep the opposite edge out of each scan.
  */
private[commands] object SlidingClockAggregate extends PredicateHelper {
  final case class Shape(
      aggregate: Aggregate,
      source: LogicalPlan,
      bounds: Seq[BinaryComparison],
      sumCounts: Map[Int, Int],
      sourceNames: Set[String]
  )

  private def measures(a: Aggregate): Option[Map[Int, Int]] = {
    val functions = a.aggregateExpressions.collect {
      case Alias(e: AggregateExpression, _) if e.mode == Complete && !e.isDistinct && e.filter.isEmpty =>
        e.aggregateFunction
    }
    val counts = functions.zipWithIndex.collect {
      case (Count(Seq(arg)), i) if arg.isInstanceOf[Attribute] || arg.isInstanceOf[Literal] => arg -> i
    }
    val sums = functions.zipWithIndex
      .collect {
        case (s: Sum, i) if s.child.isInstanceOf[Attribute] && (s.child.dataType match {
              case ByteType | ShortType | IntegerType => true
              case _                                  => false
            }) =>
          counts.collectFirst { case (arg, c) if arg.semanticEquals(s.child) => i -> c }
      }
      .flatten
      .toMap
    Some(sums).filter(_ =>
      counts.size + sums.size == a.aggregateExpressions.size && counts.nonEmpty && functions.size == a.aggregateExpressions.size
    )
  }

  private def stableInputs(source: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Option[Set[String]] =
    sourceOf(source).map(Set(_)).orElse {
      source match {
        case Join(left, right, Inner, Some(condition), _) =>
          val keys = splitConjunctivePredicates(condition).forall {
            case EqualTo(a: Attribute, b: Attribute) =>
              (left.outputSet.contains(a) && right.outputSet.contains(b)) ||
              (left.outputSet.contains(b) && right.outputSet.contains(a))
            case _ => false
          }
          for {
            l <- sourceOf(left) if keys
            r <- sourceOf(right) if l != r
          } yield Set(l, r)
        case _ => None
      }
    }

  def analyze(plan: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Option[Shape] = plan match {
    case a: Aggregate if a.groupingExpressions.isEmpty =>
      a.child match {
        case Filter(predicate, source) =>
          def fixedFilter(e: Expression): Boolean = e match {
            case _: Attribute | _: Literal => true
            case _: And | _: Or | _: Not | _: IsNull | _: IsNotNull | _: BinaryComparison =>
              e.children.forall(fixedFilter)
            case _ => false
          }
          val (fixed, moving) = splitConjunctivePredicates(predicate).partition(fixedFilter)
          val rowFirst = moving.map {
            case LessThan(left, row: Attribute)           => GreaterThan(row, left)
            case LessThanOrEqual(left, row: Attribute)    => GreaterThanOrEqual(row, left)
            case GreaterThan(left, row: Attribute)        => LessThan(row, left)
            case GreaterThanOrEqual(left, row: Attribute) => LessThanOrEqual(row, left)
            case other                                    => other
          }
          val bounds = rowFirst.collect {
            case b: BinaryComparison
                if (b.isInstanceOf[GreaterThan] || b.isInstanceOf[GreaterThanOrEqual] ||
                  b.isInstanceOf[LessThan] || b.isInstanceOf[LessThanOrEqual]) && b.left.isInstanceOf[Attribute] &&
                  (b.left.dataType == DateType || b.left.dataType == TimestampType) && b.right.dataType == b.left.dataType &&
                  b.right.references.isEmpty && !SubqueryExpression
                    .hasSubquery(b.right) && MaintainedReads.clocked(b.right) =>
              b
          }
          for {
            names <- stableInputs(source, sourceOf) if bounds.nonEmpty && bounds.size == moving.size
            sums  <- measures(a)
          } yield Shape(a, fixed.reduceOption(And).fold(source)(Filter(_, source)), bounds, sums, names)
        case _ => None
      }
    case _ => None
  }

  def rows(shape: Shape, input: ClockedCdf.Inputs, from: Long, to: Long): Option[DataFrame] = {
    val spark = input.spark
    if (!ClockAggregateCuts.eligible(shape, input, allowJoinedImages = true)) return None
    Try {
      val prior = StatementClockProjection.previousRows(spark, input.meta)
      require(
        prior.schema.fieldNames.toSeq == shape.aggregate.output.map(_.name) && prior.schema.fields.forall(
          _.dataType == LongType
        )
      )
      val old = prior.take(2)
      require(old.length == 1)
      val cuts = ClockAggregateCuts.parts(shape, input, from, to).getOrElse(return None)
      def aggregate(read: Option[ClockAggregateCuts.Read]): Seq[Long] =
        read.fold(Seq.fill(shape.aggregate.output.size)(0L)) { r =>
          val result = r.rows(spark, shape.aggregate, shape.source).head()
          shape.aggregate.output.indices.map(i => if (result.isNullAt(i)) 0L else result.getLong(i))
        }
      val removed  = aggregate(cuts.removed)
      val added    = aggregate(cuts.added)
      val leaving  = aggregate(cuts.leaving)
      val entering = aggregate(cuts.entering)
      def beforeSlide(i: Int): Long = {
        val priorValue = if (old.head.isNullAt(i)) 0L else old.head.getLong(i)
        Math.addExact(Math.subtractExact(priorValue, removed(i)), added(i))
      }
      def nextCount(i: Int): Long = {
        val kept = Math.subtractExact(beforeSlide(i), leaving(i))
        require(kept >= 0L)
        Math.addExact(kept, entering(i))
      }
      val values: Seq[Any] = leaving.indices.map { i =>
        shape.sumCounts.get(i) match {
          case None    => nextCount(i)
          case Some(c) =>
            // With at most this many Int values no partial sum in either window or band can overflow a Long,
            // regardless of Spark's aggregation order or ANSI mode. The companion COUNT also distinguishes NULL from 0.
            val limit = Long.MaxValue / (1L << 31)
            require(
              Seq(old.head.getLong(c), removed(c), added(c), beforeSlide(c), leaving(c), entering(c), nextCount(c))
                .forall(n => n >= 0 && n <= limit)
            )
            if (nextCount(c) == 0L) null
            else Math.addExact(Math.subtractExact(beforeSlide(i), leaving(i)), entering(i))
        }
      }
      spark.createDataFrame(Collections.singletonList(Row.fromSeq(values)), prior.schema)
    }.toOption
  }
}
