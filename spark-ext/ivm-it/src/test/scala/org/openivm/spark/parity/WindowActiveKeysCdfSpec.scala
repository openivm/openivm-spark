package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A rank-one window joined to an inner lookup and an unchanged dimension compiles to a
  * whole-target program. With `windowActiveKeys` the refresh replaces only the partitions
  * its changed sources reach, and commits nothing when their rows are unchanged.
  */
class WindowActiveKeysCdfSpec extends IvmParitySpecBase("window-active-keys") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.openivm.refresh.windowActiveKeys.enabled"            -> "true",
      "spark.openivm.refresh.windowResultDiffWholeTarget.enabled" -> "true",
      FeatureGate.ProfileRefreshKey                               -> "true"
    )

  private val viewSql =
    """SELECT lis.d, lis.k, lis.a, COALESCE(dim.name, 'unknown') AS name, ei.mode
      |FROM (
      |  SELECT d, k, a FROM (
      |    SELECT c.d, c.k, c.a,
      |           ROW_NUMBER() OVER (PARTITION BY c.d, c.k ORDER BY COALESCE(c.ts, 0) DESC, c.a DESC) AS rn
      |    FROM wak_cand AS c
      |  ) ranked WHERE rn = 1
      |) AS lis
      |INNER JOIN wak_ei AS ei ON lis.k = ei.k
      |LEFT JOIN wak_dim AS dim ON COALESCE(ei.hh, -1) = dim.hh""".stripMargin
  private val downstreamSql = "SELECT k, COUNT(*) AS n, MAX(a) AS a FROM wak_mv GROUP BY k"

  private def activeKeysSteps(): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.split("\\.").last == "wak_mv" && r.stepName == "window_active_keys")
      .map(_.detail)

  // The result-diff scope native main compiles for this shape runs as a whole-target
  // program, which is what the active-key rewrite replaces.
  private def expectSteps(check: Seq[String] => Unit): Unit = {
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r =>
        r.viewName.split("\\.").last == "wak_mv" && r.stepName == "window_recompute_scope" &&
          r.detail == "compiled_scope=whole_target"
      ) shouldBe true
    check(activeKeysSteps())
  }

  private def refreshBoth(): Unit = {
    refreshMv("wak_mv")
    assertMvCorrect("wak_mv", viewSql)
    refreshMv("wak_downstream")
    assertMvCorrect("wak_downstream", downstreamSql)
  }

  describe("WINDOW_PARTITION refresh keyed by the changed sources") {
    it("replaces changed partitions, skips unchanged ones and falls back for unkeyed sources") {
      sql("CREATE TABLE wak_cand(d INT, k INT, ts INT, a INT) USING DELTA")
      sql("CREATE TABLE wak_ei(k INT, hh INT, mode STRING) USING DELTA")
      sql("CREATE TABLE wak_dim(hh INT, name STRING) USING DELTA")
      sql(
        "INSERT INTO wak_cand VALUES (1, 10, 5, 100), (1, 10, 7, 101), (1, 11, 3, 102), (2, 10, 1, 103), " +
          "(2, 12, NULL, 104), (3, NULL, 4, 105), (3, 11, 9, 106)"
      )
      // Untouched partitions keep every refresh below the affected-fraction fallback.
      sql("INSERT INTO wak_cand SELECT 6, CAST(id AS INT), 1, CAST(300 + id AS INT) FROM range(20, 30)")
      sql("INSERT INTO wak_ei SELECT CAST(id AS INT), 2, 'observed' FROM range(20, 30)")
      sql("INSERT INTO wak_ei VALUES (10, 1, 'observed'), (11, NULL, 'reported'), (12, 2, 'observed')")
      sql("INSERT INTO wak_dim VALUES (1, 'one'), (2, 'two'), (-1, 'none')")
      sql(s"CREATE MATERIALIZED VIEW wak_mv AS $viewSql")
      sql(s"CREATE MATERIALIZED VIEW wak_downstream AS $downstreamSql")
      MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("wak_mv"))
        .get
        .refreshType shouldBe RefreshTypeCode.WindowPartition

      // New winners and a NULL key on the window source; the lookup rewrites a row to the
      // same content, so its signed changes cancel and it does not widen the keys.
      sql("INSERT INTO wak_cand VALUES (1, 10, 8, 200), (4, NULL, 1, 201), (5, 12, 0, 202)")
      sql("UPDATE wak_cand SET ts = 10 WHERE a = 106")
      sql("UPDATE wak_ei SET mode = 'x' WHERE k = 10")
      sql("UPDATE wak_ei SET mode = 'observed' WHERE k = 10")
      RefreshProfileCatalog.removeAll(spark)
      refreshBoth()
      expectSteps {
        case Seq(detail) =>
          detail should startWith("eligible;keys=d+k;changed_sources=1;")
          detail should include("under_window=true")
          detail should include("write=replace_where")
        case other => fail(s"unexpected window_active_keys steps: $other")
      }

      // Appended copies tie with the stored winners: no partition changes, no commit.
      val version = mvDataVersion("wak_mv")
      sql("INSERT INTO wak_cand SELECT * FROM wak_cand WHERE a IN (101, 104)")
      RefreshProfileCatalog.removeAll(spark)
      refreshBoth()
      expectSteps { steps =>
        mvDataVersion("wak_mv") shouldBe version
        steps.head should include("changed=0;")
        steps.head should include("write=none")
      }

      // Deletes on the window source and a real lookup change narrow the keys to `k`.
      sql("DELETE FROM wak_cand WHERE d = 1 AND k = 11")
      sql("UPDATE wak_ei SET hh = 1 WHERE k = 12")
      sql("DELETE FROM wak_ei WHERE k = 11")
      RefreshProfileCatalog.removeAll(spark)
      refreshBoth()
      expectSteps(_.head should startWith("eligible;keys=k;changed_sources=2;"))

      // The dimension joins through a COALESCE of a lookup column: whole-target fallback.
      sql("UPDATE wak_dim SET name = 'uno' WHERE hh = 1")
      RefreshProfileCatalog.removeAll(spark)
      refreshBoth()
      expectSteps(_ shouldBe Seq("rejected=unkeyed_source:" + qualified("wak_dim")))
    }
  }

  private def qualified(table: String): String =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("wak_mv"))
      .get
      .sourceTables
      .find(_.split("\\.").last == table)
      .get
}
