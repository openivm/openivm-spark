package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan}
import org.apache.spark.sql.functions.{coalesce, col, lit, sum, when}
import org.apache.spark.sql.types._
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion}

import scala.util.Try

/** The prior output and each window edge contain at most one partial per group. Regrouping those three bags in Spark
  * gives the same NULL-key semantics as the defining GROUP BY. COUNT(*) is the group's support, independently of the
  * non-null counts that control SUM. No group keys or aggregate rows are collected on the driver.
  */
private[commands] object GroupedClockAggregate {
  final case class Shape(
      aggregate: Aggregate,
      sourceName: String,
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
      a.child match {
        case Filter(_, source) =>
          val outputs   = a.aggregateExpressions
          val keys      = a.groupingExpressions.collect { case k: Attribute if keyType(k.dataType) => k }
          val projected = outputs.indices.filter(i => keys.exists(_.semanticEquals(unalias(outputs(i)))))
          val values    = outputs.indices.filterNot(projected.contains)
          for {
            name <- sourceOf(source)
            if keys.size == a.groupingExpressions.size && keys.forall(k =>
              projected.exists(i => k.semanticEquals(unalias(outputs(i))))
            )
            support <- values.find(i => countsRows(outputs(i)))
            scalar <- SlidingClockAggregate.analyze(
              a.copy(groupingExpressions = Nil, aggregateExpressions = values.map(outputs)),
              sourceOf
            )
          } yield Shape(
            a,
            name,
            scalar,
            projected,
            values,
            support,
            scalar.sumCounts.map { case (s, c) => values(s) -> values(c) }
          )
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
      input.pinned.sources.size != 1 || !input.pinned.sources.forall(s =>
        s.tracked && s.name == shape.sourceName &&
          input.meta.changeWatermarks.get(s.name).contains(ChangeWatermark.DeltaVersion(s.version))
      ) ||
      DeltaTableVersion.requireLatest(spark, input.meta.location) != input.meta.lastVersion
    ) return None

    Try {
      val edges = shape.scalar.bounds.map { b =>
        def bound(at: Long) = Literal(ClockDelta.valueAt(spark, b.right, zone, at).get, b.right.dataType)
        val old             = bound(from)
        val now             = bound(to)
        val cmp =
          java.lang.Long.compare(now.value.asInstanceOf[Number].longValue, old.value.asInstanceOf[Number].longValue)
        val floor = b.isInstanceOf[GreaterThan] || b.isInstanceOf[GreaterThanOrEqual]
        (b.withNewChildren(Seq(b.left, old)), b.withNewChildren(Seq(b.left, now)), if (floor) cmp else -cmp)
      }
      def band(entering: Boolean): Option[DataFrame] = {
        val outside = edges
          .collect {
            case (old, _, direction) if entering && direction < 0  => Not(old): Expression
            case (_, now, direction) if !entering && direction > 0 => Not(now): Expression
          }
          .reduceOption(Or)
        outside.map { flips =>
          val inside = edges.map(e => if (entering) e._2 else e._1).reduce(And)
          input.pinned.initialRows(spark, shape.aggregate.copy(child = Filter(And(inside, flips), shape.scalar.source)))
        }
      }
      val prior  = StatementClockProjection.previousRows(spark, input.meta)
      val output = shape.aggregate.output
      require(prior.schema.fields.map(f => f.name -> f.dataType).toSeq == output.map(a => a.name -> a.dataType))
      val names                                = output.indices.map(i => s"v$i")
      def partial(frame: DataFrame, side: Int) = frame.toDF(names: _*).withColumn("side", lit(side))
      val partials = (Seq(partial(prior, 0)) ++ band(false).map(partial(_, 1)) ++ band(true).map(partial(_, 2)))
        .reduce(_.unionByName(_))
      val wide = DecimalType(38, 0)
      val cells = for { i <- shape.measures; side <- 0 to 2 } yield {
        sum(when(col("side") === side, coalesce(col(names(i)).cast(wide), lit(0))).otherwise(lit(0))).as(s"m${i}_$side")
      }
      val grouped = partials.groupBy(shape.keys.map(i => col(names(i))): _*).agg(cells.head, cells.tail: _*)
      def cell(i: Int, side: Int): Column = col(s"m${i}_$side")
      def next(i: Int): Column            = cell(i, 0) - cell(i, 1) + cell(i, 2)
      val counts                          = shape.measures.filterNot(shape.sumCounts.contains)
      val invalidCount = counts.map(i => cell(i, 1) > cell(i, 0) || next(i) > lit(Long.MaxValue)).reduce(_ || _)
      // Reject any SUM for which even one possible partial sum in the old window, new window or either band could
      // overflow a Long. Decimal arithmetic keeps the validation itself exact, regardless of ANSI mode.
      val limit = Long.MaxValue / (1L << 31)
      val invalid = shape.sumCounts.values.foldLeft(invalidCount) { (bad, c) =>
        bad || cell(c, 0) > limit || cell(c, 2) > limit || next(c) > limit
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
