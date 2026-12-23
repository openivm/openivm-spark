package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** IVM-DS `fact_*_hist_12m`: counts over a history, LEFT JOINed to sums over its distinct
  * members on null-safe keys. The refresh compares the recomputed grouped snapshot with the
  * stored rows and writes only the rows that differ. On IVM-DS SF100 the single keyed-replace
  * MERGE of `terminalCurrentDiffMerge` recomputed the snapshot inside the MERGE and took 22 to
  * 200 s per view against 4 to 8 s for the stepwise program, so it stays opt-in.
  */
class GroupRecomputeHistoryCdfSpec extends IvmParitySpecBase("group-recompute-history") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")

  private val keys = "day, household, channel, role"

  private def query(source: String): String =
    s"""SELECT a.day, a.household, a.channel, a.role, TRY_CAST(a.members AS INT) AS members, a.units,
       |  TRY_CAST(COALESCE(m.capacity, 0) AS INT) AS capacity
       |FROM (SELECT $keys, COUNT(DISTINCT member) AS members, SUM(units) AS units FROM $source GROUP BY $keys) a
       |LEFT JOIN (
       |  SELECT $keys, SUM(capacity) AS capacity
       |  FROM (SELECT DISTINCT $keys, path, capacity FROM $source WHERE NOT path IS NULL) d GROUP BY $keys
       |) m
       |  ON a.day = m.day AND a.household IS NOT DISTINCT FROM m.household AND a.channel = m.channel
       |  AND COALESCE(a.role, '') = COALESCE(m.role, '')""".stripMargin

  private def insert(from: Int, to: Int): Unit =
    sql(
      s"""INSERT INTO history SELECT DATE'2002-01-01' + CAST(id % 9 AS INT),
         |  CASE WHEN id % 13 = 0 THEN NULL ELSE id % 6 END, CASE WHEN id % 2 = 0 THEN 'store' ELSE 'web' END,
         |  CASE WHEN id % 5 = 0 THEN NULL ELSE concat('r', id % 3) END, id % 40, CAST(id % 7 AS DOUBLE),
         |  CASE WHEN id % 4 = 0 THEN NULL ELSE concat('c', id % 11) END, id % 5
         |FROM range($from, $to)""".stripMargin
    )

  it("writes only the differing rows of a history count and matches a full recompute") {
    sql(
      """CREATE TABLE history (day DATE, household BIGINT, channel STRING, role STRING, member BIGINT,
        |  units DOUBLE, path STRING, capacity BIGINT) USING DELTA""".stripMargin
    )
    insert(0, 400)
    sql("CREATE MATERIALIZED VIEW history_rows REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM history")
    sql(s"CREATE MATERIALIZED VIEW history_counts REFRESH POLICY INCREMENTAL STRICT AS ${query("history_rows")}")

    insert(400, 430)
    sql("DELETE FROM history WHERE member = 3 AND day = DATE'2002-01-04'")
    refreshMv("history_rows")
    refreshMv("history_counts")
    assertMvCorrect("history_counts", query("history"))

    insert(430, 445)
    refreshMv("history_rows")
    refreshMv("history_counts")
    assertMvCorrect("history_counts", query("history"))

    val profile =
      sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith("history_counts"))
    profile.map(_.getAs[String]("detail")).filter(_.startsWith("refresh_type=")).distinct.foreach { detail =>
      detail should include("refresh_type=GROUP_RECOMPUTE")
    }
    profile.count(_.getAs[String]("step_name") == "terminal_current_diff_merge") shouldBe 0
    profile.count(_.getAs[String]("step_name") == "group_recompute_diff") shouldBe 2
    profile
      .filter(_.getAs[String]("step_name") == "execute_refresh_sql_stmt")
      .count(_.getAs[String]("detail").contains("stmt_kind=view_delta_ctas")) shouldBe 0
  }
}
