package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

class LatestDateFilterWindowSpec    extends LatestDateFilterWindowScenarios with InterceptMode
class LatestDateFilterWindowCdfSpec extends LatestDateFilterWindowScenarios with CdfMode

/** Windows over the rows of a table's latest date that a scalar subquery over the same table picks, `WHERE dt =
  * (SELECT MAX(dt) FROM s)`. EXPLAIN gives each the verdict CREATE gives: both accept it, and every refresh keeps it
  * exact as the latest date moves, stays and moves back, or both refuse it with OPERATOR_NOT_INCREMENTALIZABLE.
  */
abstract class LatestDateFilterWindowScenarios extends IvmParitySpecBase("latest-date-filter-window") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val cdf  = changeFeedMode == ChangeFeedMode.Cdf

  private def latest(p: String) = s"dt = (SELECT MAX(dt) FROM ${p}_s)"

  // Two daily snapshots, the later one the latest, and the history of each snapshot row's key.
  private def tables(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_s (id STRING, dt DATE, t TIMESTAMP, a STRING, k STRING) USING DELTA")
    sql(
      s"INSERT INTO ${p}_s VALUES ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 01:00:00', 'x1', 'k1'), " +
        s"('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 03:00:00', 'x2', 'k2'), " +
        s"('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 02:00:00', 'y1', 'k3'), " +
        s"('i1', DATE'2026-12-19', TIMESTAMP'2026-12-19 05:00:00', 'z1', 'k1')"
    )
    sql(s"CREATE TABLE ${p}_h (k STRING, t TIMESTAMP, b STRING) USING DELTA")
    sql(
      s"INSERT INTO ${p}_h VALUES ('k1', TIMESTAMP'2026-12-18 00:00:00', 'b1'), " +
        s"('k3', TIMESTAMP'2026-12-19 00:00:00', 'b3')"
    )
  }

  // The latest date moves, then the latest snapshot grows, the history grows for a view that reads it, an older
  // snapshot changes, and the latest snapshot goes so the one before it is the latest again.
  private def rounds(p: String, history: Boolean): Seq[String] = Seq(
    s"INSERT INTO ${p}_s VALUES ('i1', DATE'2026-12-21', TIMESTAMP'2026-12-21 01:00:00', 'x3', 'k1')",
    s"INSERT INTO ${p}_s VALUES ('i3', DATE'2026-12-21', TIMESTAMP'2026-12-21 04:00:00', 'w1', 'k4')",
    if (history)
      s"INSERT INTO ${p}_h VALUES ('k1', TIMESTAMP'2026-12-20 12:00:00', 'b1b'), ('k4', TIMESTAMP'2026-12-20 06:00:00', 'b4')"
    else "",
    s"UPDATE ${p}_s SET a = 'z9' WHERE dt = DATE'2026-12-19'",
    s"DELETE FROM ${p}_s WHERE dt = DATE'2026-12-21'"
  )

  // EXPLAIN and CREATE under INCREMENTAL STRICT give `query` one verdict, `accepted` when it is fixed: a view they
  // accept stays exact through every round, and one they refuse names OPERATOR_NOT_INCREMENTALIZABLE in both.
  private def agrees(p: String, query: String, accepted: Option[Boolean], history: Boolean = false): Unit = {
    tables(p)
    val view = s"${p}_mv"
    val explain = new ObjectMapper().readTree(
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
        .head()
        .getAs[String]("explain")
    )
    val create = Try(
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    )
    withClue(s"$view: EXPLAIN blockers ${explain.get("blockers")}, CREATE ${create.failed.map(_.getMessage)}: ") {
      explain.get("eligible").asBoolean() shouldBe create.isSuccess
      accepted.foreach(create.isSuccess shouldBe _)
      if (create.isFailure) {
        create.failed.get.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
        explain.get("blockers").toString should include("OPERATOR_NOT_INCREMENTALIZABLE")
      }
    }
    if (create.isSuccess) {
      assertMvCorrect(view, query)
      rounds(p, history).filter(_.nonEmpty).foreach { change =>
        withClue(s"$view after $change: ") {
          sql(change)
          sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
            .head()
            .getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  // Refused under CDF, where the refresh traces each change to the partitions it repairs and can't trace one through
  // the subquery; either verdict elsewhere, as long as EXPLAIN and CREATE share it.
  private def untracedUnderCdf: Option[Boolean] = if (cdf) Some(false) else None

  it("accepts a window over all rows of the latest date") {
    agrees(
      "ldf_all",
      s"SELECT id, dt, t, a, MAX(t) OVER () AS last_t FROM ldf_all_s WHERE ${latest("ldf_all")}",
      Some(true)
    )
  }

  it("agrees on a window partitioned without the date") {
    agrees(
      "ldf_id",
      s"""WITH r AS (SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM ldf_id_s WHERE ${latest("ldf_id")})
         |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin,
      untracedUnderCdf
    )
  }

  it("agrees on every row of a window partitioned without the date") {
    agrees(
      "ldf_idall",
      s"SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM ldf_idall_s WHERE ${latest("ldf_idall")}",
      untracedUnderCdf
    )
  }

  it("accepts the distinct latest value of each key and date") {
    agrees(
      "ldf_first",
      s"""SELECT DISTINCT id, dt, FIRST_VALUE(a, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
         |  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fa
         |FROM ldf_first_s WHERE ${latest("ldf_first")}""".stripMargin,
      Some(true)
    )
  }

  it("accepts the distinct latest history value of each key and date") {
    agrees(
      "ldf_hist",
      s"""WITH l AS (SELECT id, dt, k FROM ldf_hist_s WHERE ${latest("ldf_hist")}),
         |m AS (SELECT l.id, l.dt, h.t, h.b FROM ldf_hist_h h INNER JOIN l ON h.k = l.k
         |  WHERE h.t <= CAST(l.dt AS TIMESTAMP))
         |SELECT DISTINCT id, dt, FIRST_VALUE(b, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
         |  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fb
         |FROM m""".stripMargin,
      Some(true),
      history = true
    )
  }

  it("agrees on a row number within the date") {
    agrees(
      "ldf_rank",
      s"""SELECT id, dt, t, a, ROW_NUMBER() OVER (PARTITION BY dt ORDER BY t DESC, STRUCT(*)) AS rn
         |FROM ldf_rank_s WHERE ${latest("ldf_rank")}""".stripMargin,
      untracedUnderCdf
    )
  }

  it("agrees on the latest date's rows outer-joined back onto a window over every date") {
    agrees(
      "ldf_back",
      s"""WITH f AS (SELECT id, dt, t, a FROM ldf_back_s WHERE ${latest("ldf_back")}),
         |w AS (SELECT DISTINCT id, MAX(t) OVER (PARTITION BY id) AS mt FROM ldf_back_s)
         |SELECT w.id, w.mt, f.dt, f.a FROM w LEFT JOIN f ON w.id = f.id AND w.mt = f.t""".stripMargin,
      untracedUnderCdf
    )
  }
}
