package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A latest-snapshot read over a skipping log input, admitted by its semantics in every surface form: a bag or a set,
  * with or without a filter.
  */
class LatestSnapshotFormsCdfSpec extends IvmParitySpecBase("latest-snapshot-forms") with CdfMode {

  private def latest(input: String, select: String, where: String, groupBy: String): String =
    s"""WITH latest_partition AS (SELECT MAX(ymd) AS ymd FROM $input),
       |latest_snapshot AS (SELECT s.ymd, MAX(s.pullat) AS pullat FROM $input s
       |JOIN latest_partition p ON s.ymd = p.ymd GROUP BY s.ymd)
       |SELECT $select CAST(s.id AS BIGINT) AS id, s.val, s.pullat, s.ymd
       |FROM $input s JOIN latest_snapshot l ON s.ymd = l.ymd AND s.pullat = l.pullat $where $groupBy""".stripMargin

  private def maintains(src: String, select: String = "", where: String = "", groupBy: String = ""): Unit = {
    sql(s"CREATE TABLE $src (id INT, val STRING, pullat INT, ymd INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 1, 20240101), (2, 'b', 1, 20240101), (2, 'b', 1, 20240101)")
    sql(s"INSERT INTO $src VALUES (3, 'c', 1, 20231231), (0, 'z', 1, 20240101)")
    val view     = s"${src}_mv"
    val skipping = s"default.$src WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    val expected = latest(s"default.$src", select, where, groupBy)
    sql(
      s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${latest(skipping, select, where, groupBy)}"
    )
    assertMvCorrect(view, expected)
    Seq(
      s"INSERT INTO $src VALUES (1, 'a2', 2, 20240101), (4, 'd', 2, 20240101), (4, 'd', 2, 20240101)",
      s"INSERT INTO $src VALUES (5, 'e', 1, 20240102)",
      s"INSERT INTO $src VALUES (6, 'f', 9, 20231230)",
      s"DELETE FROM $src WHERE ymd < 20240101",
      s"INSERT INTO $src VALUES (7, 'g', 2, 20240102), (7, 'g', 2, 20240102), (0, 'y', 2, 20240102)",
      s"INSERT OVERWRITE $src VALUES (8, 'h', 1, 20240201), (8, 'h', 1, 20240201), (9, 'i', 1, 20240201)",
      s"INSERT INTO $src VALUES (10, 'j', 2, 20240201)"
    ).foreach { write =>
      sql(write)
      refreshMv(view)
      withClue(write)(assertMvCorrect(view, expected))
    }
  }

  it("maintains the DISTINCT and filtered form") {
    maintains("lsf_distinct_where", select = "DISTINCT", where = "WHERE s.id > 0")
  }

  it("maintains the bag form without DISTINCT or a filter") {
    maintains("lsf_bag")
  }

  it("maintains the DISTINCT form without a filter") {
    maintains("lsf_distinct", select = "DISTINCT")
  }

  it("maintains the filtered bag form") {
    maintains("lsf_bag_where", where = "WHERE s.id > 0")
  }

  it("maintains a GROUP BY of every column as DISTINCT") {
    maintains("lsf_grouped", groupBy = "GROUP BY CAST(s.id AS BIGINT), s.val, s.pullat, s.ymd")
  }
}
