package org.openivm.spark.commands

import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.{DeltaTableVersion, OpenIvmRetainedInputWriteException}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class RetainedInputInterceptWriteGuardSpec
    extends IvmParitySpecBase("retained-input-intercept-write-guard")
    with InterceptMode {
  it("guards subscription inputs independently of the session's DML interception mode") {
    sql("CREATE TABLE riiwg_source (k INT, v INT) USING DELTA")
    sql("INSERT INTO riiwg_source VALUES (1, 10), (2, 20)")
    sql(
      "CREATE MATERIALIZED VIEW riiwg_skip_mv AS SELECT k, v FROM riiwg_source " +
        "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    sql("CREATE MATERIALIZED VIEW riiwg_exact_mv AS SELECT k, v FROM riiwg_source")
    MvCommandHelper.withSessionConf(spark, Map(RetainedInputWriteGuard.EnabledSetting -> "true")) {
      val before  = DeltaTableVersion.requireLatest(spark, "riiwg_source")
      val failure = intercept[Exception](sql("DELETE FROM riiwg_source").collect())
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[OpenIvmRetainedInputWriteException]) shouldBe true
      DeltaTableVersion.requireLatest(spark, "riiwg_source") shouldBe before
      sql("DELETE FROM riiwg_source WHERE k = 1")
      sql("INSERT INTO riiwg_source VALUES (3, 30)")
      refreshMv("riiwg_skip_mv")
      refreshMv("riiwg_exact_mv")
      assertMvCorrect("riiwg_skip_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS expected(k, v)")
      assertMvCorrect("riiwg_exact_mv", "SELECT * FROM riiwg_source")
    }
  }
}
