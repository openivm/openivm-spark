package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{MaterializedViewLifecycle, RefreshFailureInjection}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Three-way joins whose second join is a FULL OUTER JOIN after an outer first join (#308). The compiler rebuilds a
  * source's earlier rows with a DuckDB column exclusion over a lateral view, which the Spark rewrite translates, so
  * these views stay incremental and exact under AUTO and INCREMENTAL STRICT. When Spark cannot run a view's program,
  * AUTO recomputes the view in full and INCREMENTAL and INCREMENTAL STRICT refuse it, at CREATE, EXPLAIN and ALTER.
  */
abstract class FullOuterJoinChainScenarios extends IvmParitySpecBase("full-outer-join-chain") {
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

  private def seed(prefix: String): Unit =
    Seq(
      1 -> "(1, 1, 1), (2, 2, 1), (3, 3, 2)",
      2 -> "(11, 1, 1), (12, 2, 2), (13, 4, 2)",
      3 -> "(21, 1, 1), (22, 5, 2), (23, 6, 3)"
    ).foreach { case (n, rows) =>
      sql(s"CREATE TABLE ${prefix}_t$n (id INT, k INT, g INT) USING DELTA")
      sql(s"INSERT INTO ${prefix}_t$n VALUES $rows")
    }

  private def chain(prefix: String, first: String, second: String, secondOn: String): String =
    s"SELECT t1.id AS a, t2.id AS b, t3.id AS c FROM ${prefix}_t1 t1 $first ${prefix}_t2 t2 ON t1.k = t2.k " +
      s"$second ${prefix}_t3 t3 ON $secondOn"

  /** Creates the view, then appends, updates join keys and deletes on every source, checking each refresh. */
  private def maintain(prefix: String, policy: String, body: String): Unit = {
    val view = s"${prefix}_mv"
    create(view, policy, body)
    meta(view).refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect(view, body)
    Seq(
      Seq(
        s"INSERT INTO ${prefix}_t1 VALUES (4, 4, 3), (5, 9, 9)",
        s"INSERT INTO ${prefix}_t2 VALUES (14, 3, 3)",
        s"INSERT INTO ${prefix}_t3 VALUES (24, 2, 2), (25, 9, 9)"
      ),
      Seq(
        s"UPDATE ${prefix}_t2 SET g = 3 WHERE id = 12",
        s"UPDATE ${prefix}_t1 SET k = 2 WHERE id = 3",
        s"UPDATE ${prefix}_t3 SET g = 1, k = 4 WHERE id = 23"
      ),
      Seq(
        s"DELETE FROM ${prefix}_t3 WHERE id = 21",
        s"DELETE FROM ${prefix}_t1 WHERE id = 2",
        s"DELETE FROM ${prefix}_t2 WHERE id = 11"
      )
    ).foreach { batch =>
      batch.foreach(statement => sql(statement))
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }
  }

  for (
    (shape, first, secondOn) <- Seq(
      ("lf", "LEFT JOIN", "t3.g = t2.g"),
      ("rf", "RIGHT JOIN", "t3.g = t2.g"),
      ("ff", "FULL OUTER JOIN", "t3.k = t1.k")
    )
  )
    it(s"keeps $first then FULL OUTER JOIN incremental and exact under AUTO and INCREMENTAL STRICT") {
      for ((policy, slug) <- Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict")) {
        val prefix = s"fojc_${shape}_$slug"
        seed(prefix)
        maintain(prefix, policy, chain(prefix, first, "FULL OUTER JOIN", secondOn))
      }
    }

  it("keeps LEFT then LEFT, FULL OUTER then LEFT, inner then FULL OUTER and a two-way FULL OUTER JOIN unchanged") {
    Seq(
      ("ll", "LEFT JOIN", "LEFT JOIN", "t3.g = t2.g"),
      ("fl", "FULL OUTER JOIN", "LEFT JOIN", "t3.k = t1.k"),
      ("if", "JOIN", "FULL OUTER JOIN", "t3.g = t2.g")
    ).foreach { case (shape, first, second, secondOn) =>
      val prefix = s"fojc_$shape"
      seed(prefix)
      maintain(prefix, "AUTO", chain(prefix, first, second, secondOn))
    }
    seed("fojc_f2")
    maintain(
      "fojc_f2",
      "AUTO",
      "SELECT t1.id AS a, t2.id AS b FROM fojc_f2_t1 t1 FULL OUTER JOIN fojc_f2_t2 t2 ON t1.k = t2.k"
    )
  }

  it("recomputes a view whose program Spark cannot run in full under AUTO and refuses it under INCREMENTAL") {
    seed("fojc_inv")
    val body = "SELECT t1.id AS a, t2.id AS b FROM fojc_inv_t1 t1 LEFT JOIN fojc_inv_t2 t2 ON t1.k = t2.k"
    RefreshFailureInjection.withInvalidRefreshProgram(spark)(create("fojc_inv_auto", "AUTO", body))
    meta("fojc_inv_auto").refreshType shouldBe RefreshTypeCode.FullRefresh
    meta("fojc_inv_auto").properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("refresh_sql_invalid")
    assertMvCorrect("fojc_inv_auto", body)
    sql("INSERT INTO fojc_inv_t1 VALUES (6, 2, 2)")
    sql("DELETE FROM fojc_inv_t2 WHERE id = 12")
    refresh("fojc_inv_auto") shouldBe "full_refresh_executed"
    assertMvCorrect("fojc_inv_auto", body)
    for (policy <- Seq("INCREMENTAL", "INCREMENTAL STRICT"); _ <- 1 to 2) {
      val refused = intercept[AnalysisException] {
        RefreshFailureInjection.withInvalidRefreshProgram(spark)(create("fojc_inv_refused", policy, body))
      }.getMessage
      refused should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
      refused should include(s"cannot use $policy: refresh_sql_invalid")
      refused should include("PARSE_SYNTAX_ERROR")
      spark.catalog.tableExists("fojc_inv_refused") shouldBe false
      MvCatalog.lookup(spark, TableIdentifier("fojc_inv_refused")) shouldBe None
    }
    create("fojc_inv_refused", "INCREMENTAL STRICT", body)
    meta("fojc_inv_refused").refreshType should not be RefreshTypeCode.FullRefresh
  }

  it("applies the same rule to EXPLAIN and to a refresh-policy change") {
    seed("fojc_alt")
    val body = "SELECT t1.id AS a, t2.id AS b FROM fojc_alt_t1 t1 LEFT JOIN fojc_alt_t2 t2 ON t1.k = t2.k"
    val explained = RefreshFailureInjection.withInvalidRefreshProgram(spark) {
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW fojc_alt_explained AS $body").head().getString(0)
    }
    explained should include("\"refresh_type_name\":\"FULL_REFRESH\"")
    explained should include("\"reason\":\"refresh_sql_invalid\"")
    create("fojc_alt_mv", "FULL", body)
    val refused = intercept[AnalysisException] {
      RefreshFailureInjection.withInvalidRefreshProgram(spark) {
        sql("ALTER MATERIALIZED VIEW fojc_alt_mv SET REFRESH POLICY INCREMENTAL STRICT")
      }
    }.getMessage
    refused should include("Cannot set REFRESH POLICY INCREMENTAL STRICT")
    refused should include("refresh_sql_invalid")
    RefreshFailureInjection.withInvalidRefreshProgram(spark) {
      sql("ALTER MATERIALIZED VIEW fojc_alt_mv SET REFRESH POLICY AUTO")
    }
    meta("fojc_alt_mv").refreshType shouldBe RefreshTypeCode.FullRefresh
    meta("fojc_alt_mv").properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("refresh_sql_invalid")
    sql("INSERT INTO fojc_alt_t1 VALUES (6, 2, 2)")
    refresh("fojc_alt_mv") shouldBe "full_refresh_executed"
    assertMvCorrect("fojc_alt_mv", body)
    sql("ALTER MATERIALIZED VIEW fojc_alt_mv SET REFRESH POLICY FULL")
    sql("ALTER MATERIALIZED VIEW fojc_alt_mv SET REFRESH POLICY INCREMENTAL STRICT")
    meta("fojc_alt_mv").refreshType should not be RefreshTypeCode.FullRefresh
    sql("DELETE FROM fojc_alt_t2 WHERE id = 12")
    refresh("fojc_alt_mv") shouldBe "incremental_executed"
    assertMvCorrect("fojc_alt_mv", body)
  }
}
