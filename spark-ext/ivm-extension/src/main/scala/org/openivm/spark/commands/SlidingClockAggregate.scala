package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan}
import org.apache.spark.sql.functions.col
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
    val batch = input.batches.headOption
    if (
      batch.exists(b =>
        !b.hasBaseline || b.endVersionInclusive <= b.startVersionExclusive ||
          !shape.sourceNames(b.baseTable) || input.batches.size != 1
      ) ||
      !input.rowsProven || !input.regional || input.originalTables.nonEmpty || input.reconcileOwners ||
      input.agedPrior.nonEmpty || input.policies.values.exists(_.skip) ||
      input.pinned.sources.map(_.name).toSet != shape.sourceNames || !input.pinned.sources.forall { s =>
        val change = batch.filter(_.baseTable == s.name)
        s.tracked && change.forall(_.endVersionInclusive == s.version) &&
          input.meta.changeWatermarks
            .get(s.name)
            .contains(ChangeWatermark.DeltaVersion(change.fold(s.version)(_.startVersionExclusive)))
      } ||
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
      val zero = Seq.fill(shape.aggregate.output.size)(0L)
      def aggregate(cut: CdfCreateSnapshots.Captured, condition: Expression): Seq[Long] = {
        val plan   = shape.aggregate.copy(child = Filter(condition, shape.source))
        val result = cut.initialRows(spark, plan).head()
        shape.aggregate.output.indices.map(i => if (result.isNullAt(i)) 0L else result.getLong(i))
      }
      def band(entering: Boolean): Seq[Long] = {
        val other = edges.collect {
          case (old, _, direction) if entering && direction < 0  => Not(old): Expression
          case (_, now, direction) if !entering && direction > 0 => Not(now): Expression
        }
        other.reduceOption(Or).fold(zero) { outside =>
          val inside = edges.map(e => if (entering) e._2 else e._1).reduce(And)
          aggregate(input.pinned, And(inside, outside))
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
      // First update the stored result at the old clock, then slide the *new* input. An inserted row
      // that the clock immediately removes is counted in both steps with opposite signs.
      val (removed, added) = batch.fold(zero -> zero) { b =>
        ClockDelta
          .changeRows(input, b)
          .fold(reason => throw new IllegalStateException(reason), identity)
          .fold(zero -> zero) { images =>
            val atPriorClock = edges.map(_._1).reduce(And)
            def imageRows(first: String, second: String): Seq[Long] = {
              val cut = input.pinned.withInput(b.baseTable, () => images.where(col("_change_type").isin(first, second)))
              aggregate(cut, atPriorClock)
            }
            imageRows("delete", "update_preimage") -> imageRows("insert", "update_postimage")
          }
      }
      val leaving  = band(entering = false)
      val entering = band(entering = true)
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
