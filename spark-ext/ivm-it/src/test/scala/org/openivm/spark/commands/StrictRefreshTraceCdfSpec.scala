package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A STRICT refresh repairs some window views by the window partitions a change reaches, and refuses a change it can't
  * trace there. CREATE and EXPLAIN build that trace for a change to each input and refuse such a view with the
  * refresh's reason, so a STRICT view is either refused up front or refreshes exactly after changes to its inputs.
  */
class StrictRefreshTraceCdfSpec extends IvmParitySpecBase("strict-refresh-trace") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** The refusal, if CREATE and EXPLAIN refuse the view alike; otherwise checks that it refreshes exactly. */
  private def refusedOrExact(view: String, query: String, changes: Seq[String]): Option[String] = {
    val plan = sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan")
    Try(
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    ) match {
      case Failure(error: AnalysisException) =>
        error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
        error.getMessage should include("can't trace")
        plan should include("- OPERATOR_NOT_INCREMENTALIZABLE: INCREMENTAL STRICT refreshes this view by the window")
        spark.catalog.tableExists(view) shouldBe false
        Some(error.getMessage)
      case Failure(error) => throw error
      case Success(_) =>
        plan should include("The Materialized View can be incrementally refreshed.")
        assertMvCorrect(view, query)
        changes.foreach { change =>
          sql(change)
          withClue(s"$view after $change: ") {
            refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
            assertMvCorrect(view, query)
          }
        }
        None
    }
  }

  it("refreshes the latest row per key over a range-only join, inner or outer, and refuses it over ranked readings") {
    def readings(t: String): Seq[String] = {
      sql(s"CREATE TABLE $t (k STRING, dt DATE, v INT) USING DELTA")
      sql(s"INSERT INTO $t VALUES ('a', DATE'2026-12-01', 1), ('b', DATE'2026-12-10', 2)")
      Seq(
        s"INSERT INTO $t VALUES ('a', DATE'2026-12-15', 7), ('c', DATE'2026-12-12', 3)",
        s"UPDATE $t SET v = 9 WHERE k = 'b'",
        s"DELETE FROM $t WHERE k = 'a' AND dt = DATE'2026-12-01'"
      )
    }
    def latest(t: String, join: String, on: String = "", rows: Option[String] = None) =
      s"""SELECT sd, k, v FROM (
         | SELECT d.sd, u.k, u.v, ROW_NUMBER() OVER (PARTITION BY d.sd, u.k ORDER BY u.dt DESC, STRUCT(*)) AS rn
         | FROM (SELECT DISTINCT ${if (on.isEmpty) "" else "k AS dk, "}dt AS sd FROM $t) d
         | $join JOIN ${rows.getOrElse(t)} u ON $on u.dt > DATE_SUB(d.sd, 28) AND u.dt < DATE_ADD(d.sd, 1)
         |) WHERE rn = 1""".stripMargin
    refusedOrExact("srt_a_range", latest("srt_a_r", "INNER"), readings("srt_a_r")) shouldBe None
    refusedOrExact("srt_a_keyed", latest("srt_a_k", "INNER", "u.k = d.dk AND"), readings("srt_a_k")) shouldBe None
    refusedOrExact("srt_a_outer", latest("srt_a_o", "LEFT"), readings("srt_a_o")) shouldBe None
    // The refresh would read the ranked side of a join on no equality whole, so CREATE refuses it.
    val ranked =
      "(SELECT k, dt, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k, dt ORDER BY v DESC, STRUCT(*)) AS rk " +
        "FROM srt_a_n) WHERE rk = 1)"
    refusedOrExact("srt_a_ranked", latest("srt_a_n", "LEFT", rows = Some(ranked)), readings("srt_a_n"))
      .getOrElse(fail("srt_a_ranked was created")) should include("Joined window requires an equality anchor")
  }

  it("refuses a global ROW_NUMBER ordered by a constant label of groups over a LAG, or refreshes it exactly") {
    sql("CREATE TABLE srt_b_t (g STRING, id STRING, ts TIMESTAMP) USING DELTA")
    sql(
      "INSERT INTO srt_b_t VALUES ('a', 'r1', TIMESTAMP'2026-12-01 00:00:00'), " +
        "('a', 'r2', TIMESTAMP'2026-12-01 06:00:00'), ('b', 'r3', TIMESTAMP'2026-12-02 00:00:00')"
    )
    refusedOrExact(
      "srt_b_scoped",
      """WITH w AS (SELECT g, ts, LAG(ts) OVER (PARTITION BY g ORDER BY ts, id, STRUCT(*)) AS prev_ts FROM srt_b_t),
        |s AS (
        | SELECT scope, g, COUNT(*) AS n, AVG(CAST(ts AS DOUBLE) - CAST(prev_ts AS DOUBLE)) AS avg_gap
        | FROM (SELECT 'X' AS scope, g, ts, prev_ts FROM w)
        | GROUP BY scope, g
        |)
        |SELECT ROW_NUMBER() OVER (ORDER BY scope, g) AS k, scope, g, n, avg_gap FROM s""".stripMargin,
      Seq(
        "INSERT INTO srt_b_t VALUES ('a', 'r4', TIMESTAMP'2026-12-03 00:00:00'), " +
          "('c', 'r5', TIMESTAMP'2026-12-03 01:00:00')",
        "DELETE FROM srt_b_t WHERE id = 'r2'"
      )
    )
  }
}
