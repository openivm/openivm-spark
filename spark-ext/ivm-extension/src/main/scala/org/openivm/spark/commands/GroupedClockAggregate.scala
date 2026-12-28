package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.functions.{coalesce, col, lit, sum, when}
import org.apache.spark.sql.types._

import scala.util.Try

/** The prior output and each window edge or change-image bag contain at most one partial per group. Regrouping them in Spark
  * gives the same NULL-key semantics as the defining GROUP BY. COUNT(*) is the group's support, independently of the
  * non-null counts that control SUM. No group keys or aggregate rows are collected on the driver.
  */
private[commands] object GroupedClockAggregate {
  final case class Shape(
      aggregate: Aggregate,
      scalar: SlidingClockAggregate.Shape,
      keys: Seq[Int],
      measures: Seq[Int],
      support: Int,
      sumCounts: Map[Int, Int]
  )

  private def keyType(t: DataType): Boolean = t match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | StringType => true
    case _                                                                                                   => false
  }

  private def unalias(e: Expression): Expression = e match { case a: Alias => a.child; case other => other }

  private def countsRows(e: Expression): Boolean = unalias(e) match {
    case a: AggregateExpression =>
      a.aggregateFunction match {
        case Count(Seq(l: Literal)) => l.value != null
        case _                      => false
      }
    case _ => false
  }

  def analyze(plan: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Option[Shape] = plan match {
    case a: Aggregate if a.groupingExpressions.nonEmpty =>
      val outputs   = a.aggregateExpressions
      val keys      = a.groupingExpressions.collect { case k: Attribute if keyType(k.dataType) => k }
      val projected = outputs.indices.filter(i => keys.exists(_.semanticEquals(unalias(outputs(i)))))
      val values    = outputs.indices.filterNot(projected.contains)
      for {
        support <- values.find(i => countsRows(outputs(i)))
        if keys.size == a.groupingExpressions.size && keys.forall(k =>
          projected.exists(i => k.semanticEquals(unalias(outputs(i))))
        )
        scalar <- SlidingClockAggregate.analyze(
          a.copy(groupingExpressions = Nil, aggregateExpressions = values.map(outputs)),
          sourceOf
        )
      } yield Shape(
        a,
        scalar,
        projected,
        values,
        support,
        scalar.sumCounts.map { case (s, c) => values(s) -> values(c) }
      )
    case _ => None
  }

  def rows(shape: Shape, input: ClockedCdf.Inputs, from: Long, to: Long): Option[DataFrame] = {
    val spark = input.spark
    if (!ClockAggregateCuts.eligible(shape.scalar, input, allowJoinedImages = false)) return None
    Try {
      val cuts   = ClockAggregateCuts.parts(shape.scalar, input, from, to).getOrElse(return None)
      val prior  = StatementClockProjection.previousRows(spark, input.meta)
      val output = shape.aggregate.output
      require(prior.schema.fields.map(f => f.name -> f.dataType).toSeq == output.map(a => a.name -> a.dataType))
      val names                                    = output.indices.map(i => s"v$i")
      def partial(frame: DataFrame, side: Int)     = frame.toDF(names: _*).withColumn("side", lit(side))
      val (old, removed, added, leaving, entering) = (0, 1, 2, 3, 4)
      val reads = Seq(removed -> cuts.removed, added -> cuts.added, leaving -> cuts.leaving, entering -> cuts.entering)
      val frames = Seq(old -> prior) ++ reads.collect { case (slot, Some(read)) =>
        slot -> read.rows(spark, shape.aggregate, shape.scalar.source)
      }
      val sides    = frames.map(_._1)
      val partials = frames.map { case (slot, frame) => partial(frame, slot) }.reduce(_.unionByName(_))
      val wide     = DecimalType(38, 0)
      val cells = for { i <- shape.measures; side <- sides } yield {
        sum(when(col("side") === side, coalesce(col(names(i)).cast(wide), lit(0))).otherwise(lit(0))).as(s"m${i}_$side")
      }
      val grouped = partials.groupBy(shape.keys.map(i => col(names(i))): _*).agg(cells.head, cells.tail: _*)
      def cell(i: Int, side: Int): Column = if (sides.contains(side)) col(s"m${i}_$side") else lit(0).cast(wide)
      def before(i: Int): Column          = cell(i, old) - cell(i, removed) + cell(i, added)
      def kept(i: Int): Column            = before(i) - cell(i, leaving)
      def next(i: Int): Column            = kept(i) + cell(i, entering)
      val counts                          = shape.measures.filterNot(shape.sumCounts.contains)
      // A row may be inserted and deleted within one CDF interval: removals alone need not be a subset of old rows.
      val invalidCount =
        counts.map(i => kept(i) < 0 || before(i) > lit(Long.MaxValue) || next(i) > lit(Long.MaxValue)).reduce(_ || _)
      val limit = Long.MaxValue / (1L << 31)
      val invalid = shape.sumCounts.values.foldLeft(invalidCount) { (bad, c) =>
        (sides.map(cell(c, _)) ++ Seq(before(c), next(c))).foldLeft(bad)((badCount, n) => badCount || n > limit)
      }
      require(grouped.filter(invalid).isEmpty)
      grouped
        .filter(next(shape.support) > 0)
        .select(output.indices.map { i =>
          val value =
            if (shape.keys.contains(i)) col(names(i))
            else
              shape.sumCounts.get(i) match {
                case Some(c) => when(next(c) > 0, next(i).cast(LongType))
                case None    => next(i).cast(LongType)
              }
          value.as(output(i).name)
        }: _*)
    }.toOption
  }
}
