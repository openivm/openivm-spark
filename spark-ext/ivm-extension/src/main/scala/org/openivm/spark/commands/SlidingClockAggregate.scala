package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan}
import org.apache.spark.sql.types.{ByteType, DateType, IntegerType, LongType, ShortType, TimestampType}
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion}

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
          val terms = splitConjunctivePredicates(predicate)
          val bounds = terms.collect {
            case b: BinaryComparison
                if (b.isInstanceOf[GreaterThan] || b.isInstanceOf[GreaterThanOrEqual] ||
                  b.isInstanceOf[LessThan] || b.isInstanceOf[LessThanOrEqual]) && b.left.isInstanceOf[Attribute] &&
                  (b.left.dataType == DateType || b.left.dataType == TimestampType) && b.right.dataType == b.left.dataType &&
                  b.right.references.isEmpty && !SubqueryExpression
                    .hasSubquery(b.right) && MaintainedReads.clocked(b.right) =>
              b
          }
          for {
            names <- stableInputs(source, sourceOf) if bounds.nonEmpty && bounds.size == terms.size
            sums  <- measures(a)
          } yield Shape(a, source, bounds, sums, names)
        case _ => None
      }
    case _ => None
  }

  def rows(shape: Shape, input: ClockedCdf.Inputs, from: Long, to: Long): Option[DataFrame] = {
    val spark = input.spark
    val zone  = spark.sessionState.conf.sessionLocalTimeZone
    if (
      !input.rowsProven || !input.regional || input.originalTables.nonEmpty || input.reconcileOwners ||
      input.agedPrior.nonEmpty || input.batches.nonEmpty || input.policies.values.exists(_.skip) ||
      input.pinned.sources.map(_.name).toSet != shape.sourceNames || !input.pinned.sources.forall(s =>
        s.tracked &&
          input.meta.changeWatermarks.get(s.name).contains(ChangeWatermark.DeltaVersion(s.version))
      ) ||
      DeltaTableVersion.requireLatest(spark, input.meta.location) != input.meta.lastVersion
    ) return None

    Try {
      val edges = shape.bounds.map { b =>
        def bound(at: Long): Literal = Literal(ClockDelta.valueAt(spark, b.right, zone, at).get, b.right.dataType)
        val old                      = bound(from)
        val now                      = bound(to)
        val cmp =
          java.lang.Long.compare(now.value.asInstanceOf[Number].longValue, old.value.asInstanceOf[Number].longValue)
        val floor = b.isInstanceOf[GreaterThan] || b.isInstanceOf[GreaterThanOrEqual]
        (b.withNewChildren(Seq(b.left, old)), b.withNewChildren(Seq(b.left, now)), if (floor) cmp else -cmp)
      }
      def band(entering: Boolean): Seq[Long] = {
        val other = edges.collect {
          case (old, _, direction) if entering && direction < 0  => Not(old): Expression
          case (_, now, direction) if !entering && direction > 0 => Not(now): Expression
        }
        other.reduceOption(Or).fold(Seq.fill(shape.aggregate.output.size)(0L)) { outside =>
          val inside = edges.map(e => if (entering) e._2 else e._1).reduce(And)
          val plan   = shape.aggregate.copy(child = Filter(And(inside, outside), shape.source))
          val counts = input.pinned.initialRows(spark, plan).head()
          shape.aggregate.output.indices.map(i => if (counts.isNullAt(i)) 0L else counts.getLong(i))
        }
      }
      val prior = StatementClockProjection.previousRows(spark, input.meta)
      require(
        prior.schema.fieldNames.toSeq == shape.aggregate.output.map(_.name) && prior.schema.fields.forall(
          _.dataType == LongType
        )
      )
      val old = prior.take(2)
      require(old.length == 1)
      val leaving  = band(entering = false)
      val entering = band(entering = true)
      def nextCount(i: Int): Long = {
        val kept = Math.subtractExact(old.head.getLong(i), leaving(i))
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
            require(old.head.getLong(c) <= limit && entering(c) <= limit && nextCount(c) <= limit)
            if (nextCount(c) == 0L) null
            else {
              val priorSum = if (old.head.isNullAt(i)) 0L else old.head.getLong(i)
              Math.addExact(Math.subtractExact(priorSum, leaving(i)), entering(i))
            }
        }
      }
      spark.createDataFrame(Collections.singletonList(Row.fromSeq(values)), prior.schema)
    }.toOption
  }
}
