package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

/** Spark's constraint propagation copies an expression over n columns 2^n times where a projection renames them: a
  * refresh of a view that orders by whole rows must still be planned in seconds.
  */
class WideRowPlanningCdfSpec extends IvmParitySpecBase("wide-row-planning") with CdfMode {
  private val texts = (1 to 26).map(i => s"c$i")

  private def latest(source: String): String =
    s"""WITH ranked AS (
       |  SELECT id, seen, ${texts.take(9).mkString(", ")}, ts AS fetched, ROW_NUMBER() OVER (
       |    PARTITION BY id ORDER BY ts DESC NULLS LAST, seen DESC, STRUCT(*)) AS rn
       |  FROM $source
       |  WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 30), 'yyyyMMdd')
       |)
       |SELECT id, seen, ${texts.take(9).mkString(", ")}, fetched AS loaded FROM ranked
       |WHERE rn = 1 AND (c1 IS NOT NULL OR c2 IS NOT NULL)""".stripMargin

  private def refreshInTime(view: String): Unit =
    Await.result(Future(sql(s"REFRESH MATERIALIZED VIEW $view")), 3.minutes)

  private def rows(first: Int, n: Int): String =
    s"SELECT CAST(id + $first AS INT), 1, TIMESTAMP'2026-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id), " +
      s"${texts.map(c => s"concat('$c-', id)").mkString(", ")}, " +
      s"DATE_FORMAT(DATE_SUB(CURRENT_DATE(), CAST(id % 40 AS INT)), 'yyyyMMdd') FROM range($n)"

  private def source(name: String): Unit = {
    sql(
      s"CREATE TABLE $name (id INT, ts INT, seen TIMESTAMP, ${texts.map(c => s"$c STRING").mkString(", ")}, " +
        "event_date STRING) USING DELTA PARTITIONED BY (event_date)"
    )
    sql(s"INSERT INTO $name ${rows(0, 80)}")
  }

  it("refreshes a view ordered by whole wide rows after updates, a deletion and replacement characters") {
    source("wrp_rows")
    sql(s"CREATE MATERIALIZED VIEW wrp_latest REFRESH POLICY INCREMENTAL STRICT AS ${latest("wrp_rows")}")
    sql("UPDATE wrp_rows SET c3 = concat('a', decode(X'EFBFBD', 'UTF-8')), ts = 2 WHERE id IN (1, 2)")
    sql("DELETE FROM wrp_rows WHERE id = 5")
    sql("INSERT INTO wrp_rows SELECT * FROM wrp_rows WHERE id = 7")
    refreshInTime("wrp_latest")
    assertMvCorrect("wrp_latest", latest("wrp_rows"))
  }

  it("refreshes it after an update that its source skips, and again after an append") {
    source("wrp_skipped")
    val input = "wrp_skipped WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    sql(s"CREATE MATERIALIZED VIEW wrp_appends REFRESH POLICY INCREMENTAL STRICT AS ${latest(input)}")
    sql("CREATE TABLE wrp_accepted USING DELTA AS SELECT * FROM wrp_skipped")
    Seq(100, 200).foreach { base =>
      val more = rows(base, 8)
      Seq("wrp_skipped", "wrp_accepted").foreach(t => sql(s"INSERT INTO $t $more"))
      sql(s"UPDATE wrp_skipped SET c2 = 'skipped' WHERE id = $base OR id = 3")
      refreshInTime("wrp_appends")
      assertMvCorrect("wrp_appends", latest("wrp_accepted"))
    }
  }
}
