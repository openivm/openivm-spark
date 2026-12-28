package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, Attribute, Cast, Expression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  Average,
  Complete,
  Count,
  Sum
}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.functions.{col, count, first, lit, udf}
import org.apache.spark.sql.types.{DoubleType, StructField}
import org.openivm.spark.common.FloatingPointBits

import java.util.Locale

/** A `SUM` or `AVG` of FLOAT or DOUBLE values adds them in an order that neither the definition nor Spark fixes. CREATE,
  * a refresh that sums a changed group again and a later derivation of the definition each add a group's values in
  * their own order, so their results can differ in the last digits (#563). Every order of adding n values whose
  * magnitudes sum to S lies within g(n - 1) * S of their exact sum, where g(k) = k * u / (1 - k * u) and u = 2^-53
  * (Higham, Accuracy and Stability of Numerical Algorithms, 2nd ed., section 4.2), so two of them differ by at most
  * twice that. A value further apart is no order's sum of the group's values.
  */
private[commands] object FloatingSums {

  /** An output whose value depends on the order its group's values were added in, and the outputs that hold their
    * number and the sum of their magnitudes.
    */
  final case class Bounded(column: String, average: Boolean, count: String, magnitude: String)

  /** A derivation of an aggregate with one row per group that also outputs what bounds each such value. */
  final case class Derivation(plan: LogicalPlan, keys: Seq[String], bounded: Seq[Bounded])

  /** The argument of a `SUM` or of an `AVG`, and which of the two it is. */
  private object Added {
    def unapply(function: AggregateFunction): Option[(Boolean, Expression)] = function match {
      case sum: Sum         => Some(false -> sum.child)
      case average: Average => Some(true -> average.child)
      case _                => None
    }
  }

  /** `query`, an aggregate that outputs each of its grouping expressions and a DOUBLE `SUM` or `AVG`, with the number
    * of each such aggregate's values and the sum of their magnitudes appended to its outputs. `None` for any other
    * query, whose rows a proof compares exactly.
    */
  def derivation(query: LogicalPlan): Option[Derivation] = query match {
    case a: Aggregate if a.groupingExpressions.nonEmpty =>
      val outputs = a.aggregateExpressions
      val keys = a.groupingExpressions.map(group =>
        outputs.collectFirst {
          case attribute: Attribute if attribute.semanticEquals(group) => attribute.name
          case alias @ Alias(child, _) if child.semanticEquals(group)  => alias.name
        }
      )
      val sums = outputs.collect {
        case Alias(sum @ AggregateExpression(Added(average, value), Complete, false, None, _), name)
            if sum.dataType == DoubleType =>
          (name, average, value)
      }
      val names = outputs.map(_.name.toLowerCase(Locale.ROOT))
      if (sums.isEmpty || keys.exists(_.isEmpty) || names.distinct.size != names.size) None
      else {
        val prefix = Iterator.iterate("_ivm_floating_")("_" + _).find(p => !names.exists(_.startsWith(p))).get
        val bounded = sums.zipWithIndex.map { case ((name, average, _), i) =>
          Bounded(name, average, s"${prefix}count_$i", s"${prefix}magnitude_$i")
        }
        val bounds = sums.zip(bounded).flatMap { case ((_, _, value), b) =>
          val number = if (value.dataType == DoubleType) value else Cast(value, DoubleType)
          Seq(
            Alias(Count(value).toAggregateExpression(), b.count)(),
            Alias(Sum(Abs(number)).toAggregateExpression(), b.magnitude)()
          )
        }
        Some(Derivation(a.copy(aggregateExpressions = outputs ++ bounds), keys.flatten, bounded))
      }
    case _ => None
  }

  // The unit roundoff of a DOUBLE: Spark rounds each sum or quotient to within this relative distance of the exact one.
  private val u = math.ulp(1.0) / 2

  /** Whether `stored` and `derived` can both be Spark's sum, or both its average, of the same `count` values whose
    * magnitudes sum to `magnitude`, each adding them in its own order. NULL, NaN, infinite and zero values, and the
    * sum or average of a single value, only match themselves.
    */
  private[commands] def within(
      average: Boolean,
      stored: java.lang.Double,
      derived: java.lang.Double,
      count: java.lang.Long,
      magnitude: java.lang.Double
  ): Boolean =
    if (stored == null || derived == null) stored == null && derived == null
    else {
      val (s, e) = (stored.doubleValue, derived.doubleValue)
      java.lang.Double.doubleToRawLongBits(s) == java.lang.Double.doubleToRawLongBits(e) ||
      count != null && magnitude != null && count.longValue > 1L && !(s == 0.0 && e == 0.0) && {
        val n = count.longValue
        val k = (n - 1L).toDouble * u
        // The derived sum of the magnitudes, which share one sign, is itself within g(n - 1) of theirs.
        val gamma = k / (1 - k)
        val sums  = 2 * gamma * magnitude.doubleValue / (1 - gamma)
        // An average divides each sum by the exact count, which rounds once more.
        val bound = if (average) sums / n.toDouble + u / (1 - u) * (math.abs(s) + math.abs(e)) else sums
        k < 0.5 && Seq(s, e, magnitude.doubleValue, bound).forall(v => java.lang.Double.isFinite(v)) &&
        // The slack covers the rounding of this test, and a quotient's absolute error below the normal range.
        math.abs(s - e) <= bound * (1 + 16 * u) + 8 * java.lang.Double.MIN_VALUE
      }
    }

  private val sumWithin =
    udf((stored: java.lang.Double, derived: java.lang.Double, count: java.lang.Long, magnitude: java.lang.Double) =>
      within(false, stored, derived, count, magnitude)
    )
  private val averageWithin =
    udf((stored: java.lang.Double, derived: java.lang.Double, count: java.lang.Long, magnitude: java.lang.Double) =>
      within(true, stored, derived, count, magnitude)
    )

  /** Whether `stored`, rows of the definition's outputs, differ from `derived`, the rows of `derivation.plan`: by a
    * group, the number of rows a group has, any value of an output that is not bounded, or a bounded value farther from
    * the derived one than two orders of adding its group's values can be. Values compare as [[ClockedCdf.differs]]
    * compares them.
    */
  def differs(stored: DataFrame, derived: DataFrame, derivation: Derivation): Boolean = {
    val extra                             = derivation.bounded.flatMap(b => Seq(b.count, b.magnitude)).toSet
    val public                            = derived.schema.fields.toSeq.filterNot(f => extra(f.name))
    def columns(fields: Seq[StructField]) = fields.map(f => f.name -> f.dataType)
    require(
      ClockedCdf.sameColumns(columns(stored.schema.fields.toSeq), columns(public)),
      "Cannot verify a changed clocked baseline schema"
    )
    val bounded = derivation.bounded.zipWithIndex
    val exact   = public.filterNot(f => derivation.bounded.exists(_.column == f.name)).zipWithIndex
    val keys    = derivation.keys.map(key => exact.indexWhere(_._1.name == key))
    require(keys.forall(_ >= 0), "Cannot verify a group without its keys")
    val values               = exact.map(_._2).filterNot(keys.contains)
    def quoted(name: String) = s"`${name.replace("`", "``")}`"
    def exactColumns(rows: DataFrame, side: String) = exact.map { case (field, i) =>
      FloatingPointBits.comparable(rows.col(quoted(field.name)), field.dataType).as(s"$side$i")
    }
    val expected = derived.select(
      exactColumns(derived, "e") ++ bounded.flatMap { case (b, j) =>
        Seq(
          derived.col(quoted(b.column)).as(s"ev$j"),
          derived.col(quoted(b.count)).as(s"en$j"),
          derived.col(quoted(b.magnitude)).as(s"ea$j")
        )
      } :+ lit(true).as("e"): _*
    )
    // A group the stored rows repeat differs even where each copy matches.
    val held = stored
      .select(exactColumns(stored, "s") ++ bounded.map { case (b, j) => stored.col(quoted(b.column)).as(s"sv$j") }: _*)
      .groupBy(keys.map(i => col(s"s$i")): _*)
      .agg(
        count(lit(1)).as("s"),
        values.map(i => first(col(s"s$i")).as(s"s$i")) ++ bounded.map { case (_, j) =>
          first(col(s"sv$j")).as(s"sv$j")
        }: _*
      )
    val pairs = expected.join(held, keys.map(i => col(s"e$i") <=> col(s"s$i")).reduce(_ && _), "full_outer")
    val mismatch = Seq(col("e").isNull, col("s").isNull, col("s") =!= 1L) ++
      values.map(i => !(col(s"e$i") <=> col(s"s$i"))) ++
      bounded.map { case (b, j) =>
        val close = if (b.average) averageWithin else sumWithin
        !close(col(s"sv$j"), col(s"ev$j"), col(s"en$j"), col(s"ea$j"))
      }
    ClockedCdf.nonEmpty(pairs.filter(mismatch.reduce(_ || _)))
  }
}
