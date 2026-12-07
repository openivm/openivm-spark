package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A whole-target window program over a source that only received copies of rows it already
  * held is skipped without a commit; any other change keeps the full program.
  */
class WindowDuplicateInsertsCdfSpec extends IvmParitySpecBase("window-duplicate-inserts") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.openivm.refresh.windowDuplicateInserts.enabled" -> "true",
      FeatureGate.ProfileRefreshKey                          -> "true"
    )

  // A rank-one dedupe, a GROUP BY and a global ROW_NUMBER, like a monthly snapshot.
  private val snapshotSql =
    """WITH latest AS (
      |  SELECT t, hh, path, u, d,
      |         ROW_NUMBER() OVER (PARTITION BY path, d ORDER BY t DESC) AS rn
      |  FROM (SELECT t, hh, path, u, CAST(t / 10 AS INT) AS d FROM wdi_tx) WHERE t >= 0
      |), deduped AS (SELECT t, hh, path, u, d FROM latest WHERE rn = 1),
      |agg AS (
      |  SELECT d, hh, COUNT(DISTINCT path) AS n, SUM(u) AS s FROM deduped GROUP BY d, hh
      |)
      |SELECT ROW_NUMBER() OVER (ORDER BY d NULLS FIRST, hh NULLS FIRST) AS pk, d, hh, n, s
      |FROM agg WHERE n > 0""".stripMargin
  private val downstreamSql = "SELECT d, COUNT(*) AS groups, SUM(n) AS n FROM wdi_snapshot GROUP BY d"

  private def steps(): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.split("\\.").last == "wdi_snapshot" && r.stepName == "window_duplicate_inserts")
      .map(_.detail)

  private def refreshBoth(): Seq[String] = {
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("wdi_snapshot")
    assertMvCorrect("wdi_snapshot", snapshotSql)
    val recorded = steps()
    refreshMv("wdi_downstream")
    assertMvCorrect("wdi_downstream", downstreamSql)
    recorded
  }

  describe("whole-target window refresh over repeated insertions") {
    it("skips copies of held rows and keeps the program for new rows, deletes and updates") {
      sql("CREATE TABLE wdi_tx(path STRING, t INT, hh INT, u DOUBLE, note STRING) USING DELTA")
      sql(
        "INSERT INTO wdi_tx VALUES ('a', 1, 1, 1.5, 'x'), ('a', 3, 1, 2.0, 'x'), ('a', 12, 2, 0.0, 'x'), " +
          "('b', 5, 1, 3.0, 'x'), ('b', 15, NULL, 1.0, 'x'), (NULL, 7, 2, 4.0, 'x'), ('c', -1, 3, 9.0, 'x'), " +
          "('d', 22, 4, 2.5, 'x'), ('d', 22, 4, 2.5, 'x')"
      )
      sql(s"CREATE MATERIALIZED VIEW wdi_snapshot AS $snapshotSql")
      sql(s"CREATE MATERIALIZED VIEW wdi_downstream AS $downstreamSql")

      // Copies of held rows, one of them a winner tied with its own copy and one differing
      // only in a column the view does not read: no commit.
      val version = mvDataVersion("wdi_snapshot")
      sql("INSERT INTO wdi_tx SELECT * FROM wdi_tx WHERE t IN (3, 12, 22)")
      sql("INSERT INTO wdi_tx SELECT path, t, hh, u, 'other' FROM wdi_tx WHERE t = 5")
      val skipped = refreshBoth()
      skipped match {
        case Seq(detail) => detail should startWith("proven;sources=1;")
        case other       => fail(s"unexpected window_duplicate_inserts steps: $other")
      }
      mvDataVersion("wdi_snapshot") shouldBe version

      // A new winner among copies: the proof fails and the program runs.
      sql("INSERT INTO wdi_tx SELECT * FROM wdi_tx WHERE t = 1")
      sql("INSERT INTO wdi_tx VALUES ('a', 14, 2, 6.0, 'x')")
      refreshBoth() shouldBe Seq("rejected=new_rows;source=" + qualified("wdi_tx"))

      // Deletes and updates are not insertions: no proof is attempted.
      sql("DELETE FROM wdi_tx WHERE path = 'b' AND t = 5")
      sql("UPDATE wdi_tx SET u = 7.0 WHERE path = 'c'")
      refreshBoth() shouldBe empty

      // Repeated new rows: present twice after the insert, absent before it.
      sql("INSERT INTO wdi_tx VALUES ('e', 31, 5, 1.0, 'x'), ('e', 31, 5, 1.0, 'x')")
      refreshBoth() shouldBe Seq("rejected=new_rows;source=" + qualified("wdi_tx"))
    }
  }

  private def qualified(table: String): String =
    org.openivm.spark.common.MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("wdi_snapshot"))
      .get
      .sourceTables
      .find(_.split("\\.").last == table)
      .get
}
