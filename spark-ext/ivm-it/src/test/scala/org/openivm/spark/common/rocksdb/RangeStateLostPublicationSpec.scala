package org.openivm.spark.common.rocksdb

import java.time.Instant

import org.openivm.spark.commands.EvaluationClock

/** A STRICT view over a range sweep keeps its additive range groups in generations under the work root. A refresh
  * retires the previous generation before its state is published; a lost publication then leaves the restored state
  * naming the retired generation.
  */
class RangeStateLostPublicationSpec extends StrictRefreshLagSpecBase("range-state-lost-publication") {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf - unmarkedRefreshes

  private val Clock = Instant.parse("2027-01-10T02:00:00Z")

  private def ranges(segments: String, entries: String): String =
    s"""WITH marks AS (
       |  SELECT k, a AS pos, 1 AS sign FROM $segments
       |  UNION ALL SELECT k, b + 1 AS pos, -1 AS sign FROM $segments
       |), totals AS (
       |  SELECT k, pos, SUM(sign) AS change FROM marks GROUP BY k, pos
       |), population AS (
       |  SELECT k, COUNT(*) AS n FROM $entries GROUP BY k
       |)
       |SELECT t.k, t.pos, p.n, SUM(change) OVER (
       |  PARTITION BY t.k ORDER BY t.pos, p.n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       |) AS active
       |FROM totals t LEFT JOIN population p ON t.k <=> p.k""".stripMargin

  it("refreshes a STRICT range-sweep view whose refresh lost its publication, in the next application") {
    sql("CREATE TABLE rslp_segments (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE rslp_entries (k STRING) USING DELTA")
    sql("INSERT INTO rslp_segments VALUES ('a',1,3),('a',2,1),('b',2,4)")
    sql("INSERT INTO rslp_entries VALUES ('a'),('a'),('b')")
    val input =
      s"SELECT pos, SUM(n) AS listed, SUM(active) AS live, CURRENT_TIMESTAMP() AS as_of " +
        s"FROM (${ranges("rslp_segments", "rslp_entries")}) r GROUP BY pos"
    val oracle = input.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP'2027-01-10 02:00:00'")
    val view   = "rslp_view"
    EvaluationClock.withFixedClock(Clock)(strict(view, input))
    assertMvCorrect(view, oracle)
    sql("INSERT INTO rslp_segments VALUES ('a',5,7)")
    EvaluationClock.withFixedClock(Clock)(refreshMv(view))
    assertMvCorrect(view, oracle)
    sql("INSERT INTO rslp_segments VALUES ('b',6,9)")
    EvaluationClock.withFixedClock(Clock)(losePublication(view))
    coldStart()
    EvaluationClock.withFixedClock(Clock)(refreshMv(view))
    assertMvCorrect(view, oracle)
  }
}
