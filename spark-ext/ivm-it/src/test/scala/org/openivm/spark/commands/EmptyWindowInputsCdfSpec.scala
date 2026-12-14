package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class EmptyWindowInputsCdfSpec extends IvmParitySpecBase("empty-window-inputs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )
  it("keeps projected CDF verdicts separate for sibling rankings and observes filters") {
    sql("CREATE TABLE offers(id INT, offer STRING, workload STRING, active BOOLEAN) USING DELTA")
    sql("INSERT INTO offers VALUES (1,'a','dev',true),(2,'b',NULL,true),(3,'a','ops',false)")
    def ranked(column: String): String =
      s"""SELECT v, ROW_NUMBER() OVER (ORDER BY v) AS rn
         |FROM (SELECT DISTINCT $column AS v FROM offers WHERE active) t""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW offer_rank $policy AS ${ranked("offer")}")
    sql(s"CREATE MATERIALIZED VIEW workload_rank $policy AS ${ranked("workload")}")

    val initialVersion = mvDataVersion("offer_rank")
    sql("UPDATE offers SET workload='prod' WHERE id=1")
    refreshMv("offer_rank")
    mvDataVersion("offer_rank") shouldBe initialVersion
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r =>
        r.viewName.endsWith("offer_rank") &&
          r.stepName == "total_refresh" && r.detail.contains("outcome=cdf_net_zero_skip")
      ) shouldBe true
    refreshMv("workload_rank")
    assertMvCorrect("offer_rank", ranked("offer"))
    assertMvCorrect("workload_rank", ranked("workload"))

    sql("UPDATE offers SET active=false WHERE id=2")
    refreshMv("offer_rank")
    refreshMv("workload_rank")
    assertMvCorrect("offer_rank", ranked("offer"))
    assertMvCorrect("workload_rank", ranked("workload"))
  }

  it("proves emptiness across a filtered union and left join until the first late fact") {
    sql("CREATE TABLE recent(k INT, d DATE) USING DELTA")
    sql("CREATE TABLE archive(k INT, d DATE) USING DELTA")
    sql("CREATE TABLE labels(k INT, label STRING) USING DELTA")
    sql("INSERT INTO recent VALUES (1, DATE'2025-01-02')")
    sql("INSERT INTO archive VALUES (2, NULL)")
    sql("INSERT INTO labels VALUES (1,'one')")
    val query = """
      |WITH events AS (
      |  SELECT a.k, a.d, l.label FROM recent a LEFT JOIN labels l ON a.k = l.k
      |  WHERE a.d < DATE'2025-01-01'
      |  UNION ALL
      |  SELECT k, d, 'archived' AS label FROM archive WHERE d < DATE'2025-01-01'
      |)
      |SELECT k, d, label, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d) AS rn FROM events
      |""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW history REFRESH POLICY INCREMENTAL STRICT AS $query")
    def skips = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "window_empty_input_skip")
    def check(): Unit = {
      refreshMv("history")
      assertMvCorrect("history", query)
      skips shouldBe 1
    }
    sql("INSERT INTO labels VALUES (2,'two')")
    sql("INSERT INTO recent VALUES (2, DATE'2025-01-01')")
    check()
    sql("INSERT INTO archive VALUES (3, DATE'2024-12-01')")
    check()
    sql("UPDATE recent SET d = DATE'2024-11-30' WHERE k = 2")
    check()
    sql("DELETE FROM archive WHERE k = 3")
    sql("DELETE FROM recent WHERE k = 2")
    check()
  }
}
