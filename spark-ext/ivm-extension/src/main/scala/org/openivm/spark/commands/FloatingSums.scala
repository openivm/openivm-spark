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
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Window
}
import org.apache.spark.sql.functions.{col, count, lit, udf, when}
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
  final case class Bounded(column: Attribute, average: Boolean, count: String, magnitude: String)

  /** A derivation of an aggregate with one row per group that also outputs what bounds each such value. */
  final case class Derivation(
      plan: LogicalPlan,
      keys: Seq[Attribute],
      bounded: Seq[Bounded],
      partialKey: Boolean = false
  )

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
  def derivation(query: LogicalPlan): Option[Derivation] = {
    val inlined = InlineCTE(alwaysInline = true)(query)
    val names   = inlined.collect { case n => n.output.map(_.name.toLowerCase(Locale.ROOT)) }.flatten
    val prefix  = Iterator.iterate("_ivm_floating_")("_" + _).find(p => !names.exists(_.startsWith(p))).get

    // Carry the evidence beside the original attributes, never through a computed expression.
    // A left lookup can repeat a group, but cannot change the sum or its bound.
    def through(node: LogicalPlan, child: LogicalPlan): Option[Derivation] =
      visit(child).flatMap { d =>
        val extra = d.plan.output.filter(_.name.startsWith(prefix))
        val next = node match {
          case p: Project => p.copy(projectList = p.projectList ++ extra, child = d.plan)
          case j: Join    => if (j.left eq child) j.copy(left = d.plan) else j.copy(right = d.plan)
          case other      => other.withNewChildren(Seq(d.plan))
        }
        val passthrough = node match {
          case p: Project =>
            p.projectList.collect {
              case a: Attribute                   => a.exprId     -> a
              case a @ Alias(input: Attribute, _) => input.exprId -> a.toAttribute
            }
          case other => other.output.map(a => a.exprId -> a)
        }
        val output   = passthrough.toMap
        val retained = d.keys.flatMap(a => output.get(a.exprId))
        val nullExtended = node match {
          case j: Join => j.joinType == LeftOuter && (j.right eq child)
          case _       => false
        }
        val partial = d.partialKey || retained.size != d.keys.size || nullExtended
        val keys =
          if (!partial || retained.nonEmpty) retained
          else
            node match {
              case p: Project =>
                // A dimension or spine may supply every visible key. These exact outputs are
                // correspondence candidates, never assumed unique until checked on the pinned replay.
                p.projectList
                  .filter(e =>
                    e.deterministic && e.references.nonEmpty &&
                      !e.references.exists(r => d.bounded.exists(_.column.exprId == r.exprId))
                  )
                  .map(_.toAttribute)
              case _ => Nil
            }
        if (keys.isEmpty || !d.bounded.forall(b => output.contains(b.column.exprId))) None
        else {
          def renamed(a: Attribute) = output(a.exprId)
          Some(Derivation(next, keys, d.bounded.map(b => b.copy(column = renamed(b.column))), partial))
        }
      }
    def visit(plan: LogicalPlan): Option[Derivation] = plan match {
      case a: Aggregate                                   => grouped(a, prefix)
      case p: Project                                     => through(p, p.child)
      case w: Window                                      => through(w, w.child)
      case s: SubqueryAlias                               => through(s, s.child)
      case f: Filter                                      => through(f, f.child)
      case j @ Join(left, right, Inner | LeftOuter, _, _) => through(j, left).orElse(through(j, right))
      case _                                              => None
    }
    val output = inlined.output.map(_.name.toLowerCase(Locale.ROOT))
    if (output.distinct.size != output.size) None
    else
      visit(inlined).map { d =>
        val evidence = d.bounded.flatMap(b => Seq(b.count, b.magnitude))
        val extra    = evidence.map(name => d.plan.output.find(_.name == name).get)
        d.copy(plan = Project(inlined.output ++ extra, d.plan))
      }
  }

  private def grouped(query: LogicalPlan, prefix: String): Option[Derivation] = query match {
    case a: Aggregate if a.groupingExpressions.nonEmpty =>
      val outputs = a.aggregateExpressions
      val keys = a.groupingExpressions.map(group =>
        outputs.collectFirst {
          case attribute: Attribute if attribute.semanticEquals(group) => attribute
          case alias @ Alias(child, _) if child.semanticEquals(group)  => alias.toAttribute
        }
      )
      val sums = outputs.collect {
        case alias @ Alias(sum @ AggregateExpression(Added(average, value), Complete, false, None, _), _)
            if sum.dataType == DoubleType =>
          (alias.toAttribute, average, value)
      }
      val names = outputs.map(_.name.toLowerCase(Locale.ROOT))
      if (sums.isEmpty || keys.exists(_.isEmpty) || names.distinct.size != names.size) None
      else {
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
    // A lookup may duplicate a group. Match the evidence by the complete grouping key,
    // then compare the original bags, including duplicate rows and every unbounded output.
    def quoted(name: String) = s"`${name.replace("`", "``")}`"
    val sums                 = derivation.bounded
    val keys                 = derivation.keys
    def key(rows: DataFrame, a: Attribute) =
      FloatingPointBits.comparable(rows.col(quoted(a.name)), a.dataType)
    val candidates = derived
      .select(
        keys.zipWithIndex.map { case (a, i) => key(derived, a).as(s"k$i") } ++
          sums.zipWithIndex.flatMap { case (b, i) =>
            Seq(
              derived.col(quoted(b.column.name)).as(s"v$i"),
              derived.col(quoted(b.count)).as(s"n$i"),
              derived.col(quoted(b.magnitude)).as(s"m$i")
            )
          }: _*
      )
    // A projected subset or expression of the original grouping key need not be unique. Use a rounding
    // witness only for a singleton in this pinned replay; all ambiguous keys retain exact bag comparison.
    val evidence = (if (!derivation.partialKey) candidates.distinct()
                    else {
                      val partition =
                        org.apache.spark.sql.expressions.Window.partitionBy(keys.indices.map(i => col(s"k$i")): _*)
                      candidates
                        .withColumn("copies", count(lit(1)).over(partition))
                        .where(col("copies") === 1)
                        .drop("copies")
                    }).alias("e")
    val held = stored.alias("s")
    val pairs = held.join(
      evidence,
      keys.zipWithIndex
        .map { case (a, i) =>
          key(held, a) <=> evidence.col(s"k$i")
        }
        .reduce(_ && _),
      "left_outer"
    )
    val normalized = pairs.select(public.map { field =>
      val value = held.col(quoted(field.name))
      val i     = sums.indexWhere(_.column.name == field.name)
      if (i < 0) value
      else {
        val close = if (sums(i).average) averageWithin else sumWithin
        val total = evidence.col(s"v$i")
        when(close(value, total, evidence.col(s"n$i"), evidence.col(s"m$i")), total).otherwise(value).as(field.name)
      }
    }: _*)
    ClockedCdf.differs(normalized, derived.select(public.map(f => derived.col(quoted(f.name))): _*))
  }
}
