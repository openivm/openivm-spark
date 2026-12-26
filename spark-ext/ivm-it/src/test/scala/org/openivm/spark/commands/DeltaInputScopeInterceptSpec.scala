package org.openivm.spark.commands

import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Under write interception a view's changes are staged DML, which no Delta input scope describes. With
  * `spark.openivm.retention.requireScope`, its CREATE and REFRESH are refused, naming the input and the remedy.
  */
class DeltaInputScopeInterceptSpec extends IvmParitySpecBase("delta-input-scope-intercept") with InterceptMode {
  private val require = "spark.openivm.retention.requireScope"

  private def refusals(statement: String): Seq[String] = {
    spark.conf.set(require, "true")
    try
      Seq(
        intercept[IllegalArgumentException](DeltaInputPlan.explain(spark, statement)).getMessage,
        intercept[IllegalArgumentException](spark.sql(statement).collect()).getMessage
      )
    finally spark.conf.unset(require)
  }

  it("refuses CREATE and REFRESH of a view whose changes write interception stages") {
    sql("CREATE TABLE dsci_src (k INT, v INT) USING DELTA")
    spark.sql("INSERT INTO dsci_src VALUES (1, 10)")
    val create = "CREATE MATERIALIZED VIEW dsci_v REFRESH POLICY INCREMENTAL AS SELECT k, v FROM dsci_src"
    refusals(create).foreach { message =>
      message should include("Delta input scope unavailable")
      message should include("dsci_src")
      message should include("through write interception")
      message should include("spark.openivm.changeFeed.mode=cdf")
    }
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("dsci_v")) shouldBe None
    spark.sql(create).collect()
    spark.sql("INSERT INTO dsci_src VALUES (2, 20)")
    refusals("REFRESH MATERIALIZED VIEW dsci_v").foreach(_ should include("through write interception"))
    refreshMv("dsci_v")
    assertMvCorrect("dsci_v", "SELECT k, v FROM dsci_src")
  }
}
