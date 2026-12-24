package org.openivm.spark.parity

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{ChangeWatermark, DeltaSourcePolicy, MvCatalog, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** Under CDF mode, `CREATE MATERIALIZED VIEW` reads a source Delta table without
  * `delta.enableChangeDataFeed = true` through its Delta log, as a relation-local
  * input, instead of refusing it. A `REFRESH POLICY FULL` view reads source
  * snapshots and keeps its usual path. Tests are CDF-only because the intercept
  * path does not read change feeds.
  */
class CdfSourceCheckSpec extends IvmParitySpecBase("cdf-source-check") with CdfMode {

  /** Bypass the base's CDF-injection of TBLPROPERTIES — we want to deliberately
    * create a Delta source WITHOUT change-data-feed enabled.
    */
  private def sqlRaw(q: String): Unit = {
    spark.sql(q).collect()
    ()
  }

  /** Each input's recorded change-feed mode and whether it skips change commits. */
  private def inputs(view: String): Map[String, (String, Boolean)] = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    new ObjectMapper()
      .readTree(meta.properties(DeltaSourcePolicy.Property))
      .get("sources")
      .elements()
      .asScala
      .map { source =>
        source.get("name").asText().split('.').last ->
          (source.get("change_feed_mode").asText()  -> source.get("skip_change_commits").asBoolean())
      }
      .toMap
  }

  describe("CDF mode source-property validation") {

    it("reads a source without CDF through its Delta log instead of refusing CREATE") {
      sqlRaw("CREATE TABLE cdf_chk_src(id INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_src VALUES (1, 10), (2, 20)")
      sqlRaw("CREATE MATERIALIZED VIEW cdf_chk_mv AS SELECT id, v FROM cdf_chk_src")
      inputs("cdf_chk_mv") shouldBe Map("cdf_chk_src" -> ("log" -> false))

      sqlRaw("INSERT INTO cdf_chk_src VALUES (3, 30)")
      sqlRaw("UPDATE cdf_chk_src SET v = 11 WHERE id = 1")
      sqlRaw("DELETE FROM cdf_chk_src WHERE id = 2")
      refreshMv("cdf_chk_mv")
      assertMvCorrect("cdf_chk_mv", "SELECT id, v FROM cdf_chk_src")
    }

    it("reads every source without CDF through its Delta log") {
      sqlRaw("CREATE TABLE cdf_chk_a(id INT, v INT) USING DELTA")
      sqlRaw("CREATE TABLE cdf_chk_b(id INT, label STRING) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_a VALUES (1, 10), (1, 5), (2, 20)")
      sqlRaw("INSERT INTO cdf_chk_b VALUES (1, 'x'), (2, 'y')")
      val query =
        "SELECT a.id, b.label, SUM(a.v) AS total FROM cdf_chk_a a LEFT JOIN cdf_chk_b b ON a.id = b.id " +
          "GROUP BY a.id, b.label"
      sqlRaw(s"CREATE MATERIALIZED VIEW cdf_chk_join AS $query")
      inputs("cdf_chk_join") shouldBe Map("cdf_chk_a" -> ("log" -> false), "cdf_chk_b" -> ("log" -> false))

      sqlRaw("INSERT INTO cdf_chk_a VALUES (3, 30)")
      sqlRaw("UPDATE cdf_chk_b SET label = 'z' WHERE id = 2")
      refreshMv("cdf_chk_join")
      assertMvCorrect("cdf_chk_join", query)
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

    it("reads a source without CDF through its log under incremental policies, but ALTER from FULL needs CDF") {
      sqlRaw("CREATE TABLE cdf_chk_inc_src(id INT, v INT) USING DELTA")
      sqlRaw("INSERT INTO cdf_chk_inc_src VALUES (1, 10)")
      for ((policy, mv) <- Seq("INCREMENTAL" -> "cdf_chk_inc_mv", "INCREMENTAL STRICT" -> "cdf_chk_strict_mv")) {
        sqlRaw(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS SELECT id, v FROM cdf_chk_inc_src")
        inputs(mv) shouldBe Map("cdf_chk_inc_src" -> ("log" -> false))
        assertMvCorrect(mv, "SELECT id, v FROM cdf_chk_inc_src")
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
