package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.OpenIvmRetainedInputWriteException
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
    val location = spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier("riiwg_source"))
      .location
    val log = DeltaLog.forTable(spark, new Path(location))
    spark.conf.set(RetainedInputWriteGuard.EnabledSetting, "true")
    try {
      val before  = log.update().version
      val failure = intercept[Exception](sql("DELETE FROM riiwg_source").collect())
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[OpenIvmRetainedInputWriteException]) shouldBe true
      log.update().version shouldBe before
      sql("DELETE FROM riiwg_source WHERE k = 1")
      sql("INSERT INTO riiwg_source VALUES (3, 30)")
      refreshMv("riiwg_skip_mv")
      refreshMv("riiwg_exact_mv")
      assertMvCorrect("riiwg_skip_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS expected(k, v)")
      assertMvCorrect("riiwg_exact_mv", "SELECT * FROM riiwg_source")
    } finally spark.conf.unset(RetainedInputWriteGuard.EnabledSetting)
  }
}
