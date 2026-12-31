package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.FloatingPointBits

/** Maintains a bounded sub-bag of a single pinned, row-wise input. All frames contain projected output occurrences,
  * without signs or bookkeeping columns. No row crosses the driver as a JVM String (which could change its bytes).
  */
private[spark] object AnyRowsSample {
  final case class Result(
      candidate: DataFrame,
      heldRows: Long,
      preRefillDeficit: Long,
      refillRowsAdded: Long,
      refillRowsRead: Option[Long]
  )

  /** Restrict grouping to exact scalar keys, including only binary-collated strings. FloatingPointBits compares the
    * bits of floating values instead of merging the two zeros or distinct NaN payloads.
    */
  def supports(schema: StructType): Boolean =
    schema.nonEmpty && schema.fields.forall(f => CdfNetChangeGrouping.supports(f.dataType)) &&
      schema.fieldNames.map(_.toLowerCase(Locale.ROOT)).distinct.length == schema.length

  /** One narrow task pulls from the scan partitions in turn. In contrast, a local limit per partition followed by a
    * shuffle to the global limit can open every partition for a single qualifying occurrence. Never collect n rows.
    */
  def prefix(rows: DataFrame, n: Int): DataFrame = {
    require(n >= 0, "A sample limit must be nonnegative")
    require(supports(rows.schema), s"Unsupported any-rows sample schema: ${rows.schema.sql}")
    if (n == 0) rows.limit(0) else rows.coalesce(1).limit(n)
  }

  /** `old` must be the published bag at the pinned old frontier; a supplied `oldCount` must be exact for that backing
    * version. `removed` and `added` are complete negative and positive occurrence bags for the same interval. `refill`
    * must read the pinned end input, never today's physical snapshot for a retained subscription. A proved append-only
    * interval needs neither deletions nor refill: a short old sample already contained the entire old input.
    *
    * `stage` writes its bounded argument once to a fresh, command-owned location and returns a read pinned to those
    * exact rows. The result can also refer to the already pinned old sample. Callers own stage lifetime, atomic
    * publication and downstream differences. A refill's output count is not a physical scan metric: the latter is
    * unknown unless `measuredRefillReads` supplies a source-only measurement for that refill.
    */
  def transition(
      n: Int,
      old: DataFrame,
      appendOnly: Boolean,
      oldCount: Option[Long] = None,
      measuredRefillReads: () => Option[Long] = () => None
  )(removed: => DataFrame, added: => DataFrame, refill: => DataFrame)(
      stage: (String, DataFrame) => DataFrame
  ): Result = {
    val schema = old.schema
    require(n >= 0, "A sample limit must be nonnegative")
    require(supports(schema), s"Unsupported any-rows sample schema: ${schema.sql}")

    def checked(rows: DataFrame): DataFrame = {
      val fields = rows.schema.fields
      require(
        fields.length == schema.length && fields.zip(schema.fields).forall { case (a, b) =>
          a.name == b.name && a.dataType == b.dataType
        },
        s"Any-rows sample expected ${schema.sql}, got ${rows.schema.sql}"
      )
      rows
    }
    def withoutRefill(rows: DataFrame, count: Long): Result = Result(rows, count, n - count, 0L, Some(0L))

    if (n == 0) return withoutRefill(old.limit(0), 0L)
    val before = oldCount.getOrElse(old.count())
    require(before >= 0 && before <= n, s"Pinned sample has $before rows for LIMIT $n")
    if (appendOnly && before == n) return withoutRefill(old, before)

    lazy val deletions = checked(removed)
    val unchanged      = appendOnly || before == 0
    val survivors      = if (unchanged) old else FloatingPointBits.exceptAll(old, deletions)
    val surviving      = if (unchanged) before else survivors.count()
    if (surviving == n) return withoutRefill(old, surviving)

    // An insertion followed by a deletion in this interval need not exist at its end. Admit only unmatched positives;
    // conservative removal of a matched old occurrence can leave a vacancy, but cannot retain a nonexistent row.
    val positives = if (appendOnly) checked(added) else FloatingPointBits.exceptAll(checked(added), deletions)
    val admitted  = prefix(positives, n - surviving.toInt)
    val held      = checked(stage("held", survivors.union(admitted)))
    val count     = held.count()
    val deficit   = n - count
    if (appendOnly || deficit == 0) return withoutRefill(held, count)

    // At most `count` occurrences can be subtracted from any n-row prefix. If the prefix is shorter than n, it is
    // the entire input. Use the SAME staged held bag for subtraction and publication, not two evaluations of LIMIT.
    val available = FloatingPointBits.exceptAll(prefix(checked(refill), n), held)
    val candidate = checked(stage("candidate", held.union(available.limit(deficit.toInt))))
    val finalSize = candidate.count()
    Result(candidate, finalSize, deficit, finalSize - count, measuredRefillReads())
  }
}
