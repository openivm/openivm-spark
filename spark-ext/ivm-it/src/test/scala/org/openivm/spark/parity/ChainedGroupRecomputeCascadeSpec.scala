package org.openivm.spark.parity

import org.openivm.spark.common.RefreshTypeCode
import org.openivm.spark.parity.base.InterceptMode

/** Intercept-mode entry point for [[ChainedGroupRecomputeCascadeScenarios]]. */
class ChainedGroupRecomputeCascadeSpec extends ChainedGroupRecomputeCascadeScenarios with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.openivm.refresh.signedGroupApply.enabled" -> "true")

  it("reuses the signed group cascade for one target write across successive strict refreshes") {
    sql("CREATE TABLE cgrc_signed_src (region STRING, amount INT) USING DELTA")
    sql("INSERT INTO cgrc_signed_src VALUES (NULL, 10), ('removed', 20), ('untouched', 40), ('unchanged', 50)")
    val query = "SELECT region, SUM(DISTINCT amount) AS amount FROM cgrc_signed_src GROUP BY region"
    val hash = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW cgrc_signed $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW cgrc_signed_leaf $props REFRESH POLICY INCREMENTAL STRICT AS " +
      "SELECT region, amount FROM cgrc_signed")
    mvRefreshType("cgrc_signed") shouldBe RefreshTypeCode.GroupRecompute

    def refreshAndCheck(): Unit = {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW cgrc_signed EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val id = receipt.getAs[String]("refresh_id")
      val statements = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getString(0) == id).map(_.getString(9))
      withClue(statements.mkString("\n")) {
        statements.count(s => s.startsWith("MERGE INTO") && s.contains("d.added IS NULL")) shouldBe 1
        statements.count(s => s.startsWith("INSERT INTO") && s.contains("FROM openivm_new_cgrc_signed")) shouldBe 0
      }
      refreshChain("cgrc_signed_leaf")
      assertMvCorrect("cgrc_signed", query)
      assertMvCorrect("cgrc_signed_leaf", query)
    }

    sql("DELETE FROM cgrc_signed_src WHERE region = 'removed'")
    sql("INSERT INTO cgrc_signed_src VALUES (NULL, 30), ('created', 60), ('unchanged', 50)")
    refreshAndCheck()

    sql("DELETE FROM cgrc_signed_src WHERE amount = 30")
    sql("INSERT INTO cgrc_signed_src VALUES ('removed', 25)")
    refreshAndCheck()
  }
}
