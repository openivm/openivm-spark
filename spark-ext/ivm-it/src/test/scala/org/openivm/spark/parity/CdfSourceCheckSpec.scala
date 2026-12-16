package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{ChangeWatermark, MvCatalog, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Validates that under CDF mode, `CREATE MATERIALIZED VIEW` fails loudly
  * with a clear error when any source Delta table does NOT have
  * `delta.enableChangeDataFeed = true`, unless the view is declared
  * `REFRESH POLICY FULL`.  Tests are CDF-only because the intercept path does
  * not enforce the check.
  */
class CdfSourceCheckSpec extends IvmParitySpecBase("cdf-source-check") with CdfMode {

  /** Bypass the base's CDF-injection of TBLPROPERTIES — we want to deliberately
    * create a Delta source WITHOUT change-data-feed enabled to assert the
    * validation hook trips.
    */
  private def sqlRaw(q: String): Unit = {
    spark.sql(q).collect()
    ()
  }

  describe("CDF mode source-property validation") {

    it("CREATE MV throws AnalysisException when the source has no CDF") {
      sqlRaw("CREATE TABLE cdf_chk_src(id INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_src VALUES (1, 10)")

      val ex = intercept[AnalysisException] {
        sqlRaw("CREATE MATERIALIZED VIEW cdf_chk_mv AS SELECT id, v FROM cdf_chk_src")
      }
      val msg = Option(ex.getMessage).getOrElse("")
      withClue(s"actual exception message: $msg") {
        msg.toLowerCase should include("change")
      }
    }

    it("CREATE MV lists EVERY missing source in a single error") {
      sqlRaw("CREATE TABLE cdf_chk_a(id INT, v INT) USING DELTA")
      sqlRaw("CREATE TABLE cdf_chk_b(id INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_a VALUES (1, 10)")
      sqlRaw("INSERT INTO cdf_chk_b VALUES (1, 20)")

      val ex = intercept[AnalysisException] {
        sqlRaw(
          "CREATE MATERIALIZED VIEW cdf_chk_join AS " +
            "SELECT a.id, a.v + b.v AS s FROM cdf_chk_a a JOIN cdf_chk_b b ON a.id = b.id"
        )
      }
      val msg = Option(ex.getMessage).getOrElse("")
      withClue(s"actual exception message: $msg") {
        msg should include("cdf_chk_a")
        msg should include("cdf_chk_b")
      }
    }

    it("CREATE MV succeeds when CDF is enabled (sanity)") {
      sqlRaw(
        "CREATE TABLE cdf_chk_ok(id INT, v INT) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      )
      sqlRaw("INSERT INTO cdf_chk_ok VALUES (1, 10)")
      sqlRaw("CREATE MATERIALIZED VIEW cdf_chk_ok_mv AS SELECT id, v FROM cdf_chk_ok")

      assertMvCorrect("cdf_chk_ok_mv", "SELECT id, v FROM cdf_chk_ok")
    }

    it("REFRESH POLICY FULL reads a source without CDF through a view and feeds a STRICT consumer") {
      sqlRaw("CREATE TABLE cdf_chk_full_src(id INT, k INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_full_src VALUES (1, 1, 10), (2, 1, 5), (3, 2, 7)")
      sqlRaw("CREATE VIEW cdf_chk_full_v AS SELECT id, k, v FROM cdf_chk_full_src")
      sqlRaw("CREATE MATERIALIZED VIEW cdf_chk_full_mv REFRESH POLICY FULL AS SELECT id, k, v FROM cdf_chk_full_v")
      sqlRaw(
        "CREATE MATERIALIZED VIEW cdf_chk_full_child REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT k, SUM(v) AS total FROM cdf_chk_full_mv GROUP BY k"
      )
      val childId   = spark.sessionState.sqlParser.parseTableIdentifier("cdf_chk_full_child")
      def childMeta = MvCatalog.lookup(spark, childId).get
      childMeta.refreshType should not be RefreshTypeCode.FullRefresh

      sqlRaw("INSERT INTO cdf_chk_full_src VALUES (4, 3, 100), (5, 1, 2)")
      sqlRaw("UPDATE cdf_chk_full_src SET k = 2, v = 8 WHERE id = 1")
      sqlRaw("DELETE FROM cdf_chk_full_src WHERE id = 3")
      refreshMv("cdf_chk_full_mv")
      refreshMv("cdf_chk_full_child")

      assertMvCorrect("cdf_chk_full_mv", "SELECT id, k, v FROM cdf_chk_full_src")
      assertMvCorrect("cdf_chk_full_child", "SELECT k, SUM(v) AS total FROM cdf_chk_full_src GROUP BY k")
      childMeta.changeWatermarks.get(childMeta.sourceTables.head) shouldBe
        Some(ChangeWatermark.DeltaVersion(mvDataVersion("cdf_chk_full_mv")))
    }

    it("incremental policies still require CDF on the source, including ALTER from FULL") {
      sqlRaw("CREATE TABLE cdf_chk_inc_src(id INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_inc_src VALUES (1, 10)")
      for ((policy, mv) <- Seq("INCREMENTAL" -> "cdf_chk_inc_mv", "INCREMENTAL STRICT" -> "cdf_chk_strict_mv")) {
        val ex = intercept[AnalysisException] {
          sqlRaw(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS SELECT id, v FROM cdf_chk_inc_src")
        }
        ex.getMessage should include("cdf_chk_inc_src")
      }

      sqlRaw("CREATE MATERIALIZED VIEW cdf_chk_inc_full REFRESH POLICY FULL AS SELECT id, v FROM cdf_chk_inc_src")
      val ex = intercept[AnalysisException] {
        sqlRaw("ALTER MATERIALIZED VIEW cdf_chk_inc_full SET REFRESH POLICY INCREMENTAL STRICT")
      }
      ex.getMessage should include("delta.enableChangeDataFeed")
      val fullId = spark.sessionState.sqlParser.parseTableIdentifier("cdf_chk_inc_full")
      MvCatalog.lookup(spark, fullId).get.refreshPolicy shouldBe RefreshPolicy.Full
      assertMvCorrect("cdf_chk_inc_full", "SELECT id, v FROM cdf_chk_inc_src")
    }
  }
}
