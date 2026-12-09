package org.openivm.spark.parity

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DoubleReductionReproSpec extends IvmParitySpecBase("double-reduction-repro") with CdfMode {
  private def inputs(largeAt: Int): String =
    s"SELECT CASE WHEN id = $largeAt THEN 1E16D ELSE 1D END AS value FROM range(0, 3, 1, 1)"

  private def aggregates(inputsSql: String): String =
    s"SELECT SUM(value) AS total, AVG(value) AS mean FROM ($inputsSql) t"

  it("can return different DOUBLE SUM and AVG for exactly the same Spark input bag") {
    val first = sql(inputs(0))
    val last  = sql(inputs(2))
    first.exceptAll(last).count() shouldBe 0L
    last.exceptAll(first).count() shouldBe 0L

    val aggregateSql = aggregates("SELECT value FROM drr_scan")
    first.createOrReplaceTempView("drr_scan")
    val firstResult = sql(aggregateSql).head()
    last.createOrReplaceTempView("drr_scan")
    val lastResult = sql(aggregateSql).head()
    firstResult.getDouble(0) shouldBe 1e16
    lastResult.getDouble(0) shouldBe (1e16 + 2)
    firstResult.getDouble(1) should not be lastResult.getDouble(1)
  }

  it("combines a rounded previous group state with the signed DOUBLE batch") {
    sql("CREATE TABLE drr_values (grp INT, value DOUBLE) USING DELTA")
    sql("INSERT INTO drr_values VALUES (1, 1E16D)")
    val body = "SELECT grp, SUM(value) AS total, AVG(value) AS mean FROM drr_values GROUP BY grp"
    sql(s"CREATE MATERIALIZED VIEW drr_group REFRESH POLICY INCREMENTAL STRICT AS $body")
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("drr_group"))
      .getOrElse(fail("Missing drr_group metadata"))
      .refreshType shouldBe RefreshTypeCode.AggregateGroup
    assertMvCorrect("drr_group", body)

    sql("INSERT INTO drr_values VALUES (1, 1D), (1, 1D)")
    refreshMv("drr_group")

    val expectedInput = sql(inputs(0))
    val actualInput   = sql("SELECT value FROM drr_values")
    actualInput.exceptAll(expectedInput).count() shouldBe 0L
    expectedInput.exceptAll(actualInput).count() shouldBe 0L

    val maintained = sql("SELECT total, mean FROM drr_group").head()
    val compacted  = sql(aggregates(inputs(0))).head()
    maintained.getDouble(0) shouldBe (1e16 + 2)
    maintained.getDouble(1) shouldBe (1e16 + 2) / 3d
    compacted.getDouble(0) shouldBe 1e16
    compacted.getDouble(1) shouldBe 1e16 / 3d
  }
}
