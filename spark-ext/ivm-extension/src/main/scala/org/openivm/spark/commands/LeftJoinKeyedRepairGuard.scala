package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{coalesce, col, count, lit, max, sum}

/** Decides from measured sizes whether the keyed LEFT JOIN replacement may run.
  *
  * The replacement is one MERGE whose source holds a delete marker per affected
  * key plus the recomputed rows of those keys, joined to the view on the repair
  * key alone. Inside a key group the join therefore compares every stored row
  * with every replacement row: its work is the sum of the squared group sizes,
  * not the number of rows. That is harmless while the key is (nearly) unique in
  * the view, and unbounded when it is not: a key owned by the lookup of an
  * INNER JOIN base (an account with millions of events) made one refresh of a
  * 638M-row view run for hours on 294 MiB of shuffled input, where the
  * compiled program needs about two minutes.
  *
  * Nothing in the query's lineage bounds the group sizes, so measure them: one
  * scan of the view's key column, semi-joined with the affected keys. The
  * compiled refresh program handles every case, so any doubt falls back to it.
  */
private[commands] object LeftJoinKeyedRepairGuard {
  val StepName = "left_join_keyed_repair_guard"

  /** Row comparisons that cost less than planning the measurement itself
    * (about a million, a few milliseconds in one task). A view whose square
    * fits cannot exceed it whatever its keys are, so it is not measured.
    */
  val MinPairBudget: Long = 1L << 20

  /** A replacement that rewrites most of the view through a full outer join
    * cannot beat the compiled program. Same bound as the window key repair.
    */
  val MaxAffectedFraction = 0.5

  /** @param base stored rows of the view
    * @param affected stored rows of the affected keys
    * @param groups affected keys present in the view
    * @param largest stored rows of the largest affected key
    * @param pairs sum of the squared stored group sizes of the affected keys
    */
  final case class Decision(
      keyed: Boolean,
      reason: String,
      base: Long,
      affected: Long = -1L,
      groups: Long = -1L,
      largest: Long = -1L,
      pairs: Double = -1d
  ) {
    def detail: String = {
      val outcome  = if (keyed) "keyed" else "fallback"
      val measured = if (affected < 0L) "" else f";affected=$affected;groups=$groups;largest=$largest;pairs=$pairs%.0f"
      s"outcome=$outcome;reason=$reason$measured;base=$base"
    }
  }

  /** The join may compare one pair per stored row of the view: then it stays
    * linear in what a recomputation would read, however skewed the keys are.
    */
  def pairBudget(base: Long): Double = math.max(MinPairBudget, base).toDouble

  def small(base: Long): Boolean = base.toDouble * base.toDouble <= MinPairBudget

  def decide(base: Long, affected: Long, groups: Long, largest: Long, pairs: Double): Decision = {
    val reason =
      if (pairs > pairBudget(base)) "pair_work"
      else if (affected > MaxAffectedFraction * base) "affected_fraction"
      else "bounded"
    Decision(reason == "bounded", reason, base, affected, groups, largest, pairs)
  }

  /** @param target the stored view
    * @param keys the affected keys in their single column
    * @param cacheKeys called before the keys are read for the measurement
    */
  def evaluate(target: DataFrame, targetKey: String, keys: DataFrame)(cacheKeys: => Unit): Decision = {
    // Delta answers an unfiltered count from its file statistics.
    val base = target.count()
    if (small(base)) return Decision(keyed = true, "small_view", base)
    cacheKeys
    val key  = target.col("`" + targetKey.replace("`", "``") + "`")
    val size = col("openivm_group_rows")
    val row = target
      .join(keys, key <=> keys.col(keys.columns.head), "left_semi")
      .groupBy(key)
      .agg(count(lit(1)).as("openivm_group_rows"))
      .agg(
        coalesce(sum(size), lit(0L)),
        count(lit(1)),
        coalesce(max(size), lit(0L)),
        coalesce(sum(size.cast("double") * size.cast("double")), lit(0d))
      )
      .head()
    decide(base, row.getLong(0), row.getLong(1), row.getLong(2), row.getDouble(3))
  }
}
