package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Rank-one windows joined to lookups on non-key columns compile to a native result-diff
  * scope. Spark runs them as the equivalent whole-target program.
  */
class WindowResultDiffWholeTargetCdfSpec extends IvmParitySpecBase("window-result-diff-whole-target") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true


  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.openivm.refresh.windowResultDiffWholeTarget.enabled" -> "true",
      FeatureGate.ProfileRefreshKey                               -> "true"
    )

  // A composite-key window joined to a lookup and a dimension on lookup columns.
  private val histSql =
    """SELECT lis.d, lis.k, lis.a, COALESCE(dim.name, 'unknown') AS name, ei.mode, ms.flag
      |FROM (
      |  SELECT d, k, a FROM (
      |    SELECT c.d, c.k, c.a,
      |           ROW_NUMBER() OVER (PARTITION BY c.d, c.k ORDER BY COALESCE(c.ts, 0) DESC, c.a DESC) AS rn
      |    FROM rd_cand AS c
      |  ) ranked WHERE rn = 1
      |) AS lis
      |INNER JOIN rd_ei AS ei ON lis.k = ei.k
      |LEFT JOIN rd_dim AS dim ON COALESCE(ei.hh, -1) = dim.hh
      |LEFT JOIN rd_ms AS ms ON lis.a = ms.a""".stripMargin
  // A single-key window over a UNION ALL of source-lookup joins.
  private val pitSql =
    """SELECT lis.k, lis.a, ei.mode, COALESCE(dim.name, 'unknown') AS name FROM (
      |  SELECT k, a FROM (
      |    SELECT csr.k, csr.a, ROW_NUMBER() OVER (PARTITION BY csr.k ORDER BY csr.ts DESC, csr.a DESC) AS rn
      |    FROM (
      |      SELECT e.k, e.ts, e.a FROM rd_cand e INNER JOIN rd_ei i ON e.k = i.k WHERE i.mode = 'observed'
      |      UNION ALL
      |      SELECT e.k, e.ts, e.a FROM rd_cand e INNER JOIN rd_ei i ON e.k = i.k WHERE i.mode = 'reported'
      |    ) csr
      |  ) x WHERE x.rn = 1
      |) lis INNER JOIN rd_ei ei ON lis.k = ei.k
      |LEFT JOIN rd_dim AS dim ON COALESCE(ei.hh, -1) = dim.hh""".stripMargin
  private val downstreamSql = "SELECT k, COUNT(*) AS n, MAX(a) AS a FROM rd_hist GROUP BY k"

  private def steps(view: String): Seq[(String, String)] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.split("\\.").last == view && r.stepName.startsWith("window"))
      .map(r => r.stepName -> r.detail)

  private def refreshAll(): Unit = {
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("rd_hist")
    assertMvCorrect("rd_hist", histSql)
    refreshMv("rd_pit")
    assertMvCorrect("rd_pit", pitSql)
    refreshMv("rd_down")
    assertMvCorrect("rd_down", downstreamSql)
    Seq("rd_hist", "rd_pit").foreach { view =>
      steps(view).map(_._1) should contain("window_result_diff_whole_target")
      steps(view) should contain("window_recompute_scope" -> "compiled_scope=whole_target")
      // One whole-target replacement instead of the scoped MERGE delete and INSERT.
      val kinds = RefreshProfileCatalog
        .scanAll(spark)
        .filter(r => r.viewName.split("\\.").last == view && r.stepName == "execute_refresh_sql_stmt")
        .flatMap(r => "stmt_kind=([a-z_]+)".r.findFirstMatchIn(r.detail).map(_.group(1)))
      kinds should contain("replace_where_overwrite")
      kinds should not contain "merge"
    }
  }

  describe("result-diff WINDOW_PARTITION programs") {
    it("run as whole-target refreshes with exact parent and downstream results") {
      sql("CREATE TABLE rd_cand(d INT, k INT, ts INT, a INT) USING DELTA")
      sql("CREATE TABLE rd_ei(k INT, hh INT, mode STRING) USING DELTA")
      sql("CREATE TABLE rd_dim(hh INT, name STRING) USING DELTA")
      sql("CREATE TABLE rd_ms(a INT, flag STRING) USING DELTA")
      sql(
        "INSERT INTO rd_cand VALUES (1, 10, 5, 100), (1, 10, 7, 101), (1, 11, 3, 102), (2, 10, 1, 103), " +
          "(2, 12, NULL, 104), (3, NULL, 4, 105), (3, 11, 9, 106), (3, 11, 9, 107)"
      )
      sql("INSERT INTO rd_ei VALUES (10, 1, 'observed'), (11, NULL, 'reported'), (12, 2, 'observed')")
      sql("INSERT INTO rd_dim VALUES (1, 'one'), (2, 'two'), (-1, 'none')")
      sql("INSERT INTO rd_ms VALUES (101, 'x'), (104, 'y'), (107, 'z')")
      sql(s"CREATE MATERIALIZED VIEW rd_hist AS $histSql")
      sql(s"CREATE MATERIALIZED VIEW rd_pit AS $pitSql")
      sql(s"CREATE MATERIALIZED VIEW rd_down AS $downstreamSql")

      // New winners, a NULL key and appended copies that tie with stored winners.
      sql("INSERT INTO rd_cand VALUES (1, 10, 8, 200), (4, NULL, 1, 201), (5, 12, 0, 202)")
      sql("INSERT INTO rd_cand SELECT * FROM rd_cand WHERE a IN (101, 104)")
      refreshAll()

      // Deletes and updates on the window source and the lookup.
      sql("DELETE FROM rd_cand WHERE d = 1 AND k = 11")
      sql("UPDATE rd_cand SET ts = 10 WHERE a = 106")
      sql("UPDATE rd_ei SET hh = 1 WHERE k = 12")
      sql("DELETE FROM rd_ei WHERE k = 11")
      refreshAll()

      // Dimension and side-lookup changes.
      sql("UPDATE rd_dim SET name = 'uno' WHERE hh = 1")
      sql("UPDATE rd_ms SET flag = 'w' WHERE a = 104")
      sql("INSERT INTO rd_ms VALUES (200, 'n')")
      refreshAll()
    }
  }
}
