package org.openivm.spark.parity

import org.openivm.spark.parity.base.InterceptMode

/** Intercept-mode entry point for [[SimpleProjectionDmlScenarios]]. */
class SimpleProjectionDmlSpec extends SimpleProjectionDmlScenarios with InterceptMode {
  describe("sparse INSERT into a tracked source") {
    it("stages the committed row including omitted nullable columns") {
      spark.conf.set("spark.openivm.stateSync.async.enabled", "false")
      val hash = "0123456789abcdef0123456789abcdef"
      sql("CREATE TABLE sp_sparse_src(k STRING, opt STRING, extra STRING) USING DELTA")
      sql("INSERT INTO sp_sparse_src VALUES ('a', 'A', 'first')")
      val body = "SELECT k, lower(opt) AS v FROM sp_sparse_src"
      sql(
        s"CREATE MATERIALIZED VIEW sp_sparse_mv TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') AS $body"
      )
      sql("INSERT INTO sp_sparse_src(extra,k) VALUES ('second','b')")
      val result = sql(s"REFRESH MATERIALIZED VIEW sp_sparse_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      result.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("sp_sparse_mv", body)
    }
  }
}
