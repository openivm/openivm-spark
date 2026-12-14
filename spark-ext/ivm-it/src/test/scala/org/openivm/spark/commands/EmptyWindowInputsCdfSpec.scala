package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class EmptyWindowInputsCdfSpec extends IvmParitySpecBase("empty-window-inputs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )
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
