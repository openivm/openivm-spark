package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view the compiler maintains by GROUP_RECOMPUTE whose outer HAVING uses an aggregate or grouping key that the
  * SELECT list omits. The compiler stores that value in a hidden column of the backing table, so the view stays
  * incremental and exact as groups leave and enter the HAVING set. A value that no stored column computes is
  * recomputed in full under AUTO and refused, with its cause, under INCREMENTAL STRICT.
  */
abstract class GroupRecomputeHiddenHavingScenarios extends IvmParitySpecBase("group-recompute-hidden-having") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def meta(view: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def create(view: String, policy: String, body: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $body"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** Seeds `table`, creates `body` over it and checks the view after CREATE, after `exit` moves a group out of the
    * HAVING set and after `entry` moves one into it.
    */
  private def crossing(policy: String, table: String, rows: String, body: String, exit: String, entry: String): Unit = {
    sql(s"CREATE TABLE $table (id INT, g INT, a INT, b INT, s STRING) USING DELTA")
    sql(s"INSERT INTO $table VALUES $rows")
    val view = s"${table}_mv"
    create(view, policy, body)
    meta(view).refreshType shouldBe RefreshTypeCode.GroupRecompute
    assertMvCorrect(view, body)
    Seq(exit, entry).foreach { step =>
      sql(step)
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }
  }

  for ((policy, slug) <- Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict"))
    it(s"keeps an unprojected COUNT(DISTINCT) HAVING incremental and exact under $policy") {
      val table = s"grhh_cd_$slug"
      val view  = s"${table}_mv"
      val body  = s"SELECT g, count(*) AS c, sum(b) AS sb FROM $table GROUP BY g HAVING count(DISTINCT a) >= 2"
      sql(s"CREATE TABLE $table (id INT, g INT, a INT, b INT) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1, 1, 10, 1), (2, 1, 20, 2), (3, 2, 10, 3), (4, 2, 20, 4), (5, 3, 10, 5)")
      create(view, policy, body)
      meta(view).refreshType shouldBe RefreshTypeCode.GroupRecompute
      spark.table(view).columns.toSeq shouldBe Seq("g", "c", "sb")
      assertMvCorrect(view, body)
      sql(s"DELETE FROM $table WHERE id = 4")
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
      sql(s"INSERT INTO $table VALUES (6, 3, 30, 6)")
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }

  it("reads unprojected MIN, MAX, SUM and COUNT(*) HAVING aggregates from stored columns") {
    crossing(
      "INCREMENTAL STRICT",
      "grhh_minmax",
      "(1, 1, 10, 1, 'p'), (2, 1, NULL, 2, NULL), (3, 2, NULL, 3, NULL), (4, 3, 5, 9, 'p')",
      "SELECT g, count(DISTINCT a) AS da FROM grhh_minmax GROUP BY g HAVING min(a) IS NOT NULL AND max(b) < 9",
      "DELETE FROM grhh_minmax WHERE id = 1",
      "INSERT INTO grhh_minmax VALUES (5, 2, 7, 1, 'q')"
    )
    crossing(
      "INCREMENTAL STRICT",
      "grhh_sum",
      "(1, 1, 10, 1, 'p'), (2, 1, 20, 2, 'q'), (3, 2, NULL, 3, NULL), (4, 2, 5, 4, 'p')",
      "SELECT g, count(DISTINCT a) AS da FROM grhh_sum GROUP BY g HAVING sum(a) > 25",
      "DELETE FROM grhh_sum WHERE id = 2",
      "INSERT INTO grhh_sum VALUES (5, 2, 30, 5, 'r')"
    )
    crossing(
      "INCREMENTAL STRICT",
      "grhh_count",
      "(1, 1, 10, 1, 'p'), (2, 1, 20, 2, 'q'), (3, 2, NULL, 3, NULL)",
      "SELECT g, count(DISTINCT a) AS da FROM grhh_count GROUP BY g HAVING count(*) > 1",
      "DELETE FROM grhh_count WHERE id = 2",
      "INSERT INTO grhh_count VALUES (4, 2, 5, 4, 'p')"
    )
  }

  it("reads stored HAVING values inside expressions, beside projected outputs and for an omitted grouping key") {
    crossing(
      "INCREMENTAL STRICT",
      "grhh_expr",
      "(1, 1, 10, 1, 'p'), (2, 1, 20, 3, 'P'), (3, 2, NULL, 1, 'x'), (4, 2, 5, 1, 'y')",
      "SELECT g, count(DISTINCT a) AS da FROM grhh_expr GROUP BY g HAVING count(DISTINCT lower(s)) + max(b) > 3",
      "DELETE FROM grhh_expr WHERE id = 2",
      "INSERT INTO grhh_expr VALUES (5, 2, 6, 1, 'z')"
    )
    crossing(
      "INCREMENTAL STRICT",
      "grhh_mixed",
      "(1, 1, 10, 2, 'p'), (2, 1, 20, 2, 'q'), (3, 2, 4, 5, 'p')",
      "SELECT g, count(DISTINCT a) AS da, sum(b) AS sb FROM grhh_mixed GROUP BY g HAVING sum(b) > 3 AND min(a) > 5",
      "DELETE FROM grhh_mixed WHERE id = 2",
      "UPDATE grhh_mixed SET a = 8 WHERE id = 3"
    )
    crossing(
      "INCREMENTAL STRICT",
      "grhh_key",
      "(1, 1, 10, 1, 'p'), (2, 2, 20, 2, 'q')",
      "SELECT count(DISTINCT a) AS da FROM grhh_key GROUP BY g HAVING g > 1",
      "UPDATE grhh_key SET g = 1 WHERE id = 2",
      "INSERT INTO grhh_key VALUES (3, 3, 30, 3, 'r')"
    )
  }

  it("binds an unprojected HAVING aggregate through a join and a CTE") {
    sql("CREATE TABLE grhh_dim (g INT, w INT) USING DELTA")
    sql("INSERT INTO grhh_dim VALUES (1, 2), (2, 1)")
    crossing(
      "INCREMENTAL STRICT",
      "grhh_join",
      "(1, 1, 10, 1, 'p'), (2, 2, 20, 2, 'q')",
      """SELECT f.g, count(DISTINCT f.a) AS da FROM grhh_join f JOIN grhh_dim d ON f.g = d.g
        |GROUP BY f.g HAVING sum(d.w) > 1""".stripMargin,
      "UPDATE grhh_dim SET w = 1 WHERE g = 1",
      "INSERT INTO grhh_dim VALUES (2, 5)"
    )
    crossing(
      "INCREMENTAL STRICT",
      "grhh_cte",
      "(1, 1, 10, 1, 'p'), (2, 1, 20, 1, 'q'), (3, 2, 10, 1, 'p'), (4, 2, 20, 0, 'q')",
      """WITH kept AS (SELECT g, a FROM grhh_cte WHERE b > 0)
        |SELECT g, count(*) AS c FROM kept GROUP BY g HAVING count(DISTINCT a) >= 2""".stripMargin,
      "DELETE FROM grhh_cte WHERE id = 2",
      "UPDATE grhh_cte SET b = 1 WHERE id = 4"
    )
  }

  private val unstored = Seq(
    "avg"    -> "HAVING avg(a) > 15",
    "filter" -> "HAVING count(*) FILTER (WHERE b > 1) > 1"
  )

  it("recomputes in full under AUTO when no stored column computes the HAVING value") {
    unstored.foreach { case (slug, having) =>
      val table = s"grhh_auto_$slug"
      val view  = s"${table}_mv"
      val body  = s"SELECT g, count(DISTINCT a) AS da FROM $table GROUP BY g $having"
      withClue(body) {
        sql(s"CREATE TABLE $table (id INT, g INT, a INT, b INT) USING DELTA")
        sql(s"INSERT INTO $table VALUES (1, 1, 10, 2), (2, 1, 30, 3), (3, 2, 10, 2)")
        create(view, "AUTO", body)
        meta(view).refreshType shouldBe RefreshTypeCode.FullRefresh
        meta(view).properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("group_having_unbound")
        assertMvCorrect(view, body)
        sql(s"DELETE FROM $table WHERE id = 2")
        refresh(view)
        assertMvCorrect(view, body)
        sql(s"INSERT INTO $table VALUES (4, 2, 40, 5)")
        refresh(view)
        assertMvCorrect(view, body)
      }
    }
  }

  it("refuses under INCREMENTAL STRICT, naming the HAVING value and the ways to keep the view") {
    sql("CREATE TABLE grhh_strict (id INT, g INT, a INT, b INT) USING DELTA")
    sql("INSERT INTO grhh_strict VALUES (1, 1, 10, 2), (2, 1, 30, 3), (3, 2, 10, 2)")
    unstored.foreach { case (slug, having) =>
      val view  = s"grhh_strict_${slug}_mv"
      val body  = s"SELECT g, count(DISTINCT a) AS da FROM grhh_strict GROUP BY g $having"
      val error = intercept[AnalysisException](create(view, "INCREMENTAL STRICT", body)).getMessage
      withClue(error) {
        error should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
        error should include("group_having_unbound")
        error should include("REFRESH POLICY FULL")
        if (slug == "avg") error should include("avg(a)")
      }
      spark.catalog.tableExists(view) shouldBe false
      spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
    }
    val projected = "SELECT g, count(DISTINCT a) AS da, avg(a) AS mean FROM grhh_strict GROUP BY g HAVING avg(a) > 15"
    create("grhh_strict_projected_mv", "INCREMENTAL STRICT", projected)
    meta("grhh_strict_projected_mv").refreshType shouldBe RefreshTypeCode.GroupRecompute
    sql("DELETE FROM grhh_strict WHERE id = 2")
    refresh("grhh_strict_projected_mv") shouldBe "incremental_executed"
    assertMvCorrect("grhh_strict_projected_mv", projected)
    sql("INSERT INTO grhh_strict VALUES (4, 2, 40, 5)")
    refresh("grhh_strict_projected_mv") shouldBe "incremental_executed"
    assertMvCorrect("grhh_strict_projected_mv", projected)
  }
}

class GroupRecomputeHiddenHavingSpec    extends GroupRecomputeHiddenHavingScenarios with InterceptMode
class GroupRecomputeHiddenHavingCdfSpec extends GroupRecomputeHiddenHavingScenarios with CdfMode
